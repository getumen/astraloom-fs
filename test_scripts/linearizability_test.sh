#!/bin/bash
set -e
source "$(dirname "$0")/lib/tls.sh"

echo "=== Linearizability Testing Framework ==="

COMPOSE_FILE="docker-compose.toxiproxy-sharded.yml"

cleanup() {
    echo "Cleaning up..."
    docker compose -f $COMPOSE_FILE down -v 2>/dev/null || true
}
trap cleanup EXIT

TOXIPROXY_API="http://localhost:8474"

# Operation histories are copied here for post-mortem analysis.
ARTIFACT_DIR="${LIN_ARTIFACT_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/linearizability.XXXXXX")}"
mkdir -p "$ARTIFACT_DIR"
echo "Histories: $ARTIFACT_DIR"

# Toxiproxy helpers (HTTP API; any failure aborts the test so faults are never silently skipped)
toxic_add() { # proxy name type attributes-json
    curl -fsS -X POST "$TOXIPROXY_API/proxies/$1/toxics" \
        -d "{\"name\":\"$2\",\"type\":\"$3\",\"stream\":\"downstream\",\"attributes\":$4}" >/dev/null
}
toxic_remove() { # proxy name
    curl -fsS -X DELETE "$TOXIPROXY_API/proxies/$1/toxics/$2" >/dev/null
}

# Start Toxiproxy first: every service advertises/dials toxiproxy:601xx,
# so the proxies must exist before the DFS services start.
echo "Starting Toxiproxy..."
docker compose -f $COMPOSE_FILE up -d --no-build toxiproxy
for i in $(seq 1 30); do
    curl -fsS "$TOXIPROXY_API/version" >/dev/null 2>&1 && break
    [ "$i" -eq 30 ] && { echo "Error: Toxiproxy API not reachable"; exit 1; }
    sleep 1
done
for spec in config-server:60150:dfs-config-server:50050 \
            master1-shard1:60151:dfs-master1-shard1:50051 \
            master1-shard2:60161:dfs-master1-shard2:50051 \
            chunkserver1-shard1:60152:dfs-chunkserver1-shard1:50052; do
    IFS=: read -r name listen host port <<< "$spec"
    curl -fsS -X POST "$TOXIPROXY_API/proxies" \
        -d "{\"name\":\"$name\",\"listen\":\"0.0.0.0:$listen\",\"upstream\":\"$host:$port\",\"enabled\":true}" >/dev/null
done
echo "Toxiproxy proxies created"

echo "Starting cluster..."
docker compose -f $COMPOSE_FILE up -d --no-build

# Both shards must be registered in the Config Server; otherwise clients fall
# back to a default address and every operation fails (a vacuous history).
echo "Waiting for both shards to register..."
for i in $(seq 1 60); do
    n=$(curl -fsS https://localhost:8080/shards 2>/dev/null | jq '.shards | length' 2>/dev/null || echo 0)
    [ "$n" -ge 2 ] && { echo "  $n shards registered (attempt $i)"; break; }
    [ "$i" -eq 60 ] && { echo "Error: shards did not register (got $n)"; curl -s https://localhost:8080/shards; exit 1; }
    sleep 1
done
sleep 5

# Self-test the checker
echo ""
echo "=== Checker Self-Test ==="
docker exec dfs-chunkserver-extra /app/dfs_cli check-history --self-test
echo "Checker self-test PASSED"

# Helper: cleanup test files between scenarios.
# The checker assumes every key starts absent, so the cleanup must leave no
# file behind: neither a visible one nor one still under construction (an
# abandoned put), and no late cross-shard rename commit may resurrect one.
# A key is clean when delete answers "not found"; all keys must be clean in
# two consecutive passes 3s apart.
cleanup_test_files() {
    echo "Cleaning test files..."
    local paths="/a/lin_0 /a/lin_1 /a/lin_2 /a/lin_3 /z/lin_0 /z/lin_1 /z/lin_2 /z/lin_3"
    local clean_passes=0
    for attempt in $(seq 1 15); do
        local dirty=0
        for path in $paths; do
            out=$(docker exec dfs-chunkserver-extra /app/dfs_cli --config-servers config-server:50050 \
                delete "$path" 2>&1) && dirty=1 && continue
            grep -q "not found" <<< "$out" || dirty=1
        done
        if [ "$dirty" -eq 0 ]; then
            clean_passes=$((clean_passes + 1))
            [ "$clean_passes" -ge 2 ] && return 0
        else
            clean_passes=0
        fi
        sleep 3
    done
    echo "Error: test files could not be cleaned up:"
    echo "$out"
    exit 1
}

# Helper: run workload and check
run_scenario() {
    local name=$1
    echo ""
    echo "=== Scenario: $name ==="

    cleanup_test_files

    # Run workload (50 ops x 5 clients, 4 keys, 30% rename)
    docker exec dfs-chunkserver-extra /app/dfs_cli \
        --config-servers config-server:50050 \
        workload --ops 50 --clients 5 --key-space 4 --rename-ratio 0.3 \
        --history /tmp/hist_${name}.jsonl &
    WORKLOAD_PID=$!

    # Wait for workload to warm up
    sleep 5

    # Inject fault (caller sets up inject/heal functions)
    if type inject_${name} &>/dev/null; then
        inject_${name}
    fi

    # Wait for fault duration
    if type duration_${name} &>/dev/null; then
        duration_${name}
    fi

    # Heal fault
    if type heal_${name} &>/dev/null; then
        heal_${name}
    fi

    # Wait for workload to finish
    wait $WORKLOAD_PID || true

    # Keep the history on the host: the containers are removed on exit.
    docker cp "dfs-chunkserver-extra:/tmp/hist_${name}.jsonl" "$ARTIFACT_DIR/hist_${name}.jsonl"

    # Check linearizability
    echo "Checking linearizability for $name..."
    docker exec dfs-chunkserver-extra /app/dfs_cli check-history /tmp/hist_${name}.jsonl

    # Guard against vacuous passes: a history where (almost) every op failed is
    # trivially linearizable. Require at least 10% successful operations.
    local total succeeded
    total=$(docker exec dfs-chunkserver-extra cat /tmp/hist_${name}.jsonl | jq -s '[.[] | select(.type == "return")] | length')
    succeeded=$(docker exec dfs-chunkserver-extra cat /tmp/hist_${name}.jsonl | jq -s '[.[] | select(.type == "return") | select(.result == "ok" or .result == "not_found" or (.result | startswith("put_ok:")) or (.result | startswith("get_ok:")))] | length')
    echo "Successful operations: $succeeded / $total returned"
    if [ "$succeeded" -lt 25 ]; then
        echo "Error: too few successful operations; the scenario did not exercise the cluster"
        exit 1
    fi

    echo "=== $name: PASSED ==="
}

# ===== Scenario definitions =====

# 1. Baseline (no fault)
run_scenario "baseline"

# 2. Coordinator kill
inject_coordinator_kill() {
    echo "Killing coordinator (master1-shard1)..."
    docker kill dfs-master1-shard1 2>/dev/null || true
}
duration_coordinator_kill() { sleep 30; }
heal_coordinator_kill() {
    echo "Restarting coordinator..."
    docker compose -f $COMPOSE_FILE start master1-shard1
    sleep 15
}
run_scenario "coordinator_kill"

# 3. Participant kill
inject_participant_kill() {
    echo "Killing participant (master1-shard2)..."
    docker kill dfs-master1-shard2 2>/dev/null || true
}
duration_participant_kill() { sleep 30; }
heal_participant_kill() {
    echo "Restarting participant..."
    docker compose -f $COMPOSE_FILE start master1-shard2
    sleep 15
}
run_scenario "participant_kill"

# 4. Network partition (cross-shard)
inject_network_partition() {
    echo "Injecting network partition (timeout on shard1 proxy)..."
    toxic_add master1-shard1 timeout_downstream timeout '{"timeout":0}'
}
duration_network_partition() { sleep 30; }
heal_network_partition() {
    echo "Healing network partition..."
    toxic_remove master1-shard1 timeout_downstream
    sleep 5
}
run_scenario "network_partition"

# 5. ChunkServer kill
inject_chunkserver_kill() {
    echo "Killing chunkserver1-shard1..."
    docker kill dfs-chunkserver1-shard1 2>/dev/null || true
}
duration_chunkserver_kill() { sleep 15; }
heal_chunkserver_kill() {
    echo "Restarting chunkserver..."
    docker compose -f $COMPOSE_FILE start chunkserver1-shard1
    sleep 10
}
run_scenario "chunkserver_kill"

# 6. Leader failover (graceful stop)
inject_leader_failover() {
    echo "Stopping master1-shard1 (graceful)..."
    docker stop dfs-master1-shard1 2>/dev/null || true
}
duration_leader_failover() { sleep 20; }
heal_leader_failover() {
    echo "Restarting master..."
    docker compose -f $COMPOSE_FILE start master1-shard1
    sleep 15
}
run_scenario "leader_failover"

# 7. Delayed commit RPC
inject_delayed_commit() {
    echo "Adding 10s latency to shard2 proxy..."
    toxic_add master1-shard2 latency_downstream latency '{"latency":10000}'
    sleep 3
    echo "Killing coordinator during delayed commit..."
    docker kill dfs-master1-shard1 2>/dev/null || true
}
duration_delayed_commit() { sleep 15; }
heal_delayed_commit() {
    echo "Removing latency and restarting..."
    toxic_remove master1-shard2 latency_downstream
    docker compose -f $COMPOSE_FILE start master1-shard1
    sleep 20
}
run_scenario "delayed_commit"

echo ""
echo "=== All linearizability tests PASSED ==="
