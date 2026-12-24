#!/bin/bash

# Script to run all test scripts in test_scripts/ directory sequentially
# Stops on first failure due to set -e

set -e

# -------------------------------------------------------
# Preflight: fail fast when a required tool is missing,
# instead of letting individual tests fail (or falsely pass)
# halfway through the suite.
# -------------------------------------------------------
missing=()
for cmd in docker cargo protoc curl jq nc openssl python3 aws ss; do
    command -v "$cmd" >/dev/null 2>&1 || missing+=("$cmd")
done
if ! python3 -c "import boto3, botocore, jwt, cryptography" >/dev/null 2>&1; then
    missing+=("python packages (pip install -r test_scripts/requirements.txt)")
fi
if [ ${#missing[@]} -gt 0 ]; then
    echo "❌ Missing test dependencies:"
    printf '   - %s\n' "${missing[@]}"
    exit 1
fi

# The S3 gateway needs an SSE master key (compose requires it); one per run.
source "$(dirname "$0")/test_scripts/lib/gateway.sh"

# -------------------------------------------------------
# Wait for Docker to be available (Lima VM can temporarily
# lose SSH connectivity during heavy Docker operations).
# -------------------------------------------------------
wait_for_docker() {
    local max_wait=120
    local waited=0
    while ! docker ps >/dev/null 2>&1; do
        if [ $waited -ge $max_wait ]; then
            echo "❌ Docker not available after ${max_wait}s, aborting."
            exit 1
        fi
        echo "⏳ Waiting for Docker... (${waited}s)"
        sleep 5
        waited=$((waited + 5))
    done
}

# -------------------------------------------------------
# Global Docker cleanup: run before each test to ensure
# no stale containers or ports from a previous test cause
# the next one to fail.
# -------------------------------------------------------
docker_cleanup() {
    echo "🧹 [run_all_tests] Cleaning up Docker state before next test..."
    wait_for_docker
    # Bring down all known compose stacks
    docker compose                               down -v 2>/dev/null || true
    docker compose -f docker-compose.shards.yml down -v 2>/dev/null || true
    docker compose -f docker-compose.toxiproxy-sharded.yml down -v 2>/dev/null || true
    if [ -f docker-compose.auto-scaling.yml ]; then
        docker compose -f docker-compose.auto-scaling.yml down -v 2>/dev/null || true
    fi
    # Remove any remaining project containers by label
    docker ps -aq --filter "name=dfs-" | xargs docker rm -f 2>/dev/null || true
    # NOTE: docker network prune is intentionally omitted - it can temporarily
    # destabilize the Lima VM's network and break the Docker socket connection.
    # Prune unused images/build cache to prevent disk exhaustion in the Lima VM.
    # (Disk full caused VM crashes - 75%+ usage observed before adding this.)
    docker image prune -f 2>/dev/null || true
    echo "🧹 [run_all_tests] Docker cleanup done."
}

echo "🧪 Running all test scripts in test_scripts/ directory..."
echo "======================================================="

# -------------------------------------------------------
# Reserve ports used by TLS/manual tests so the Lima VM
# kernel never assigns them as ephemeral ports to k3s or
# other processes.  This prevents "address already in use"
# errors when local binaries bind to these ports.
# -------------------------------------------------------
docker run --rm --net=host --privileged alpine \
    sysctl -w net.ipv4.ip_local_reserved_ports=50050-50082,8085,9000 \
    2>/dev/null || true

# -------------------------------------------------------
# Pre-build all Docker images once before running any tests.
# Individual test scripts use 'docker compose up -d --no-build'
# to avoid SSL/cache issues during cargo compilation inside Docker.
# -------------------------------------------------------
# The compose files mount ./ca.pem as an optional BuildKit secret (custom CA for
# SSL-inspecting proxies). An empty file means "no custom CA".
[ -f ca.pem ] || touch ca.pem

# Every internal port requires mutual TLS: fresh certificates of a throwaway
# cluster CA for this run, in certs/ (gitignored), which the compose files mount.
bash test_scripts/generate_certs.sh >/dev/null

# Per-step timing, printed as a table at the end (also when a test fails).
SUITE_START=$(date +%s)
TIMINGS=()
print_timings() {
    echo ""
    echo "⏱️  Timing (seconds):"
    if [ ${#TIMINGS[@]} -gt 0 ]; then
        printf '   %6s  %s\n' "${TIMINGS[@]}"
    fi
    echo "   total: $(( $(date +%s) - SUITE_START ))s"
}
trap print_timings EXIT

echo "🔨 Pre-building Docker images..."
step_start=$(date +%s)
docker compose build
docker compose -f docker-compose.shards.yml build
echo "✅ Docker images built successfully"
TIMINGS+=("$(( $(date +%s) - step_start ))" "docker build")
if [ -f docker-compose.auto-scaling.yml ]; then
    docker compose -f docker-compose.auto-scaling.yml build
fi

# Tag main images for the spark-s3-test compose (same Dockerfile, different
# project name). Compose names images after the project, the directory name.
echo "🏷️  Tagging images for spark-s3-test..."
project=$(basename "$PWD")
for svc in config-server master1-shard1 master1-shard2 chunkserver1-shard1 chunkserver1-shard2 s3-server; do
    docker tag "$project-$svc:latest" "spark-s3-test-$svc:latest"
done

# Initial cleanup before the first test
docker_cleanup

# Get the list of scripts in alphabetical order
scripts=$(ls test_scripts/*.sh | sort)

# Resume from a given script (e.g. START_FROM=chaos_test.sh) after fixing a failure.
skipping=${START_FROM:+1}
for script in $scripts; do
    if [ -n "$skipping" ]; then
        [ "$(basename "$script")" = "$START_FROM" ] || continue
        skipping=
    fi
    echo ""
    echo "▶️  Running $script..."
    echo "----------------------------------------"
    step_start=$(date +%s)
    if ! bash "$script"; then
        TIMINGS+=("$(( $(date +%s) - step_start ))" "$(basename "$script") (FAILED)")
        exit 1
    fi
    TIMINGS+=("$(( $(date +%s) - step_start ))" "$(basename "$script")")
    echo "✅ $script completed successfully"
    # Cleanup Docker state between tests
    step_start=$(date +%s)
    docker_cleanup
    TIMINGS+=("$(( $(date +%s) - step_start ))" "  cleanup")
done

echo ""
echo "🎉 All test scripts completed successfully!"
