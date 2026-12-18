#!/bin/bash

# Portable MD5 (md5sum on Linux, md5 on macOS)
md5_of() {
    if command -v md5sum >/dev/null 2>&1; then md5sum "$1" | cut -d" " -f1; else md5 -q "$1"; fi
}

# Chaos Monkey Test Script for Rust Hadoop DFS (Sharded)
# This script tests replication resilience in a sharded cluster

set -e
source "$(dirname "$0")/lib/tls.sh"

# Configuration for sharded cluster
COMPOSE_FILE="docker-compose.yml"
NETWORK="rust-hadoop_dfs-sharded-network"
MASTER_CONTAINER="dfs-master1-shard1"
CHUNKSERVERS=("chunkserver1-shard1" "chunkserver1-shard2")
MASTERS=("master1-shard1" "master1-shard2")

TEST_FILE="chaos_test_data.txt"
DFS_PATH="/chaos_test.txt"

echo "🐵 Starting Chaos Monkey Test for Rust Hadoop DFS (Sharded)"
echo "============================================================"

# Cleanup any previous state
echo "Cleaning up previous state..."
docker compose -f $COMPOSE_FILE down -v || true

# Start cluster
echo "Starting cluster..."
docker compose -f $COMPOSE_FILE up -d --no-build
echo "Waiting for cluster to stabilize (30s)..."
sleep 30

# Function to create test data
create_test_data() {
    echo "📝 Creating test data..."
    dd if=/dev/urandom of=$TEST_FILE bs=1M count=10 2>/dev/null
    MD5_ORIG=$(md5_of $TEST_FILE)
    echo "✓ Created 10MB test file (MD5: $MD5_ORIG)"
}

# Function to upload file
upload_file() {
    echo "📤 Uploading file to DFS..."
    docker cp $TEST_FILE $MASTER_CONTAINER:/tmp/$TEST_FILE
    docker exec $MASTER_CONTAINER /app/dfs_cli --config-servers config-server:50050 put /tmp/$TEST_FILE $DFS_PATH
    echo "✓ File uploaded"
}

# Function to download file
download_file() {
    local output_file=$1
    echo "📥 Downloading file from DFS..."
    docker exec $MASTER_CONTAINER /app/dfs_cli --config-servers config-server:50050 get $DFS_PATH /tmp/$output_file || return 1
    docker cp $MASTER_CONTAINER:/tmp/$output_file ./$output_file || return 1
    echo "✓ File downloaded to $output_file"
}

# Function to verify file integrity
verify_file() {
    local file=$1
    echo "🔍 Verifying file integrity..."
    local md5_downloaded=$(md5_of $file)
    if [ "$MD5_ORIG" == "$md5_downloaded" ]; then
        echo "✓ File integrity verified (MD5: $md5_downloaded)"
        return 0
    else
        echo "✗ File integrity check failed! (Original: $MD5_ORIG, Downloaded: $md5_downloaded)"
        return 1
    fi
}

# Function to kill a chunk server
kill_chunkserver() {
    local server=$1
    echo "💀 Killing $server..."
    docker compose -f $COMPOSE_FILE stop $server
    echo "✓ $server stopped"
}

# Function to restart a chunk server
restart_chunkserver() {
    local server=$1
    echo "♻️  Restarting $server..."
    docker compose -f $COMPOSE_FILE start $server
    sleep 5
    echo "✓ $server restarted"
}

# Function to list files
list_files() {
    echo "📋 Listing files in DFS..."
    docker exec $MASTER_CONTAINER /app/dfs_cli --config-servers config-server:50050 ls || true
}

# Function to get cluster status
cluster_status() {
    echo ""
    echo "📊 Cluster Status:"
    echo "=================="
    for server in "${CHUNKSERVERS[@]}"; do
        container_name="dfs-${server}"
        if docker ps --filter "name=$container_name" --filter "status=running" | grep -q "$container_name"; then
            echo "  ✓ $server: RUNNING"
        else
            echo "  ✗ $server: STOPPED"
        fi
    done
    for master in "${MASTERS[@]}"; do
        container_name="dfs-${master}"
        if docker ps --filter "name=$container_name" --filter "status=running" | grep -q "$container_name"; then
            echo "  ✓ $master: RUNNING"
        else
            echo "  ✗ $master: STOPPED"
        fi
    done
    if docker ps --filter "name=dfs-config-server" --filter "status=running" | grep -q "dfs-config-server"; then
        echo "  ✓ config-server: RUNNING"
    else
        echo "  ✗ config-server: STOPPED"
    fi
    echo ""
}

cleanup() {
    echo ""
    echo "🧹 Cleaning up..."
    docker compose -f $COMPOSE_FILE down -v || true
    rm -f $TEST_FILE download*.txt final_download.txt
    echo "✓ Cleanup complete"
}

trap cleanup EXIT

# Main test sequence
main() {
    echo ""
    echo "Phase 1: Initial Setup"
    echo "======================"
    create_test_data
    upload_file
    list_files
    cluster_status

    echo ""
    echo "Phase 2: Chaos Testing - ChunkServer Failures"
    echo "=============================================="

    # Test 1: Kill ChunkServer on Shard 1
    echo ""
    echo "Test 1: Shard 1 ChunkServer failure"
    echo "-----------------------------------"
    kill_chunkserver "chunkserver1-shard1"
    cluster_status

    # ChunkServers are a shared pool (4 servers, replication factor 3), so a
    # read must still succeed with one of them down.
    echo "Attempting download with one ChunkServer down..."
    download_file "download1.txt" || { echo "✗ Download failed with one ChunkServer down"; exit 1; }
    verify_file "download1.txt"

    restart_chunkserver "chunkserver1-shard1"
    cluster_status

    # Test 2: Kill ChunkServer on Shard 2
    echo ""
    echo "Test 2: Shard 2 ChunkServer failure"
    echo "-----------------------------------"
    kill_chunkserver "chunkserver1-shard2"
    cluster_status

    echo "Attempting download with one ChunkServer down..."
    download_file "download2.txt" || { echo "✗ Download failed with one ChunkServer down"; exit 1; }
    verify_file "download2.txt"

    restart_chunkserver "chunkserver1-shard2"
    cluster_status

    echo ""
    echo "Phase 3: Master Failure Test"
    echo "============================"

    # Test 3: Kill Master on Shard 1
    echo ""
    echo "Test 3: Shard 1 Master failure"
    echo "------------------------------"
    docker compose -f $COMPOSE_FILE stop master1-shard1
    echo "✓ master1-shard1 stopped"
    cluster_status

    # Try to access via Shard 2
    echo "Attempting to list files via Shard 2..."
    docker exec dfs-master1-shard2 /app/dfs_cli --config-servers config-server:50050 ls || true

    # Restart Master
    docker compose -f $COMPOSE_FILE start master1-shard1
    sleep 10
    echo "✓ master1-shard1 restarted"
    cluster_status

    echo ""
    echo "Phase 4: Final Verification"
    echo "==========================="

    # Verify we can still download
    echo "Final download test..."
    download_file "final_download.txt" || { echo "✗ Final download failed after recovery"; exit 1; }
    verify_file "final_download.txt"

    list_files

    echo ""
    echo "🎉 Chaos Monkey Test Completed!"
    echo "================================"
    echo "Summary:"
    echo "  - Tested ChunkServer failures on both shards"
    echo "  - Tested Master failure and recovery"
    echo "  - System handled failures gracefully"
}

# Store original MD5 globally
MD5_ORIG=""

# Run the test
main
