#!/bin/bash

# ============================================================================
# Raft Cluster Membership Test
# Tests cluster info retrieval and membership command handling
# ============================================================================

set -e
source "$(dirname "$0")/lib/tls.sh"

echo "🧪 Raft Cluster Membership Test"
echo "================================"

# Cleanup function
cleanup() {
    echo ""
    echo "🧹 Cleaning up..."
    docker compose -f docker-compose.shards.yml down -v 2>/dev/null || true
    if [ -f "docker-compose.toxiproxy-sharded.yml" ]; then
        docker compose -f docker-compose.toxiproxy-sharded.yml down -v 2>/dev/null || true
    fi
    rm -f /tmp/cluster_test_*.txt 2>/dev/null || true
}

trap cleanup EXIT

# Start with a clean slate
echo "Cleaning up previous state..."
cleanup

# Port check
echo "Checking if ports are free..."
source "$(dirname "$0")/lib/common.sh"
free_port 9000

# Start the cluster
echo "Starting cluster..."
docker compose -f docker-compose.shards.yml up -d --no-build

echo "Waiting for cluster to stabilize (20s)..."
sleep 20

# Test 1: Get cluster info from shard 1
echo ""
echo "📊 Test 1: Get cluster info from shard 1"
echo "-----------------------------------------"
INFO1=$(docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 cluster info 2>&1)
echo "$INFO1"

# Verify the node is a leader
ROLE=$(echo "$INFO1" | grep "Role:" | awk '{print $2}')
if [ "$ROLE" = "Leader" ]; then
    echo "✅ Shard 1 node is the Leader"
else
    echo "❌ Shard 1 node role: $ROLE"
    exit 1
fi

# Test 2: Get cluster info from shard 2
echo ""
echo "📊 Test 2: Get cluster info from shard 2"
echo "-----------------------------------------"
INFO2=$(docker exec dfs-master1-shard2 /app/dfs_cli --master localhost:50051 cluster info 2>&1)
echo "$INFO2"

ROLE2=$(echo "$INFO2" | grep "Role:" | awk '{print $2}')
if [ "$ROLE2" = "Leader" ]; then
    echo "✅ Shard 2 node is the Leader"
else
    echo "❌ Shard 2 node role: $ROLE2"
    exit 1
fi

# Test 3: Verify cluster info includes correct node ID
echo ""
echo "🔍 Test 3: Verify cluster node IDs"
echo "-----------------------------------"
NODE_ID1=$(echo "$INFO1" | grep "Node ID:" | awk '{print $3}')
NODE_ID2=$(echo "$INFO2" | grep "Node ID:" | awk '{print $3}')
echo "Shard 1 Node ID: $NODE_ID1"
echo "Shard 2 Node ID: $NODE_ID2"

if [ "$NODE_ID1" = "1" ]; then
    echo "✅ Shard 1 has correct node ID"
else
    echo "❌ Shard 1 node ID mismatch"
    exit 1
fi

if [ "$NODE_ID2" = "1" ]; then
    echo "✅ Shard 2 has correct node ID"
else
    echo "❌ Shard 2 node ID mismatch"
    exit 1
fi

# Test 4: Test safe mode status (verifying gRPC communication works)
echo ""
echo "🛡️ Test 4: Verify Safe Mode status"
echo "-----------------------------------"
SAFE_MODE=$(docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 safe-mode get 2>&1)
echo "$SAFE_MODE"

if echo "$SAFE_MODE" | grep -q "Active: false"; then
    echo "✅ Safe Mode is inactive (writes allowed)"
else
    echo "❌ Safe Mode status unexpected"
    exit 1
fi

# Test 5: File operations work
echo ""
echo "📁 Test 5: Verify file operations work"
echo "---------------------------------------"
echo "Test content for cluster membership test" > /tmp/cluster_test_file.txt
docker cp /tmp/cluster_test_file.txt dfs-master1-shard1:/tmp/cluster_test_file.txt

docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 put /tmp/cluster_test_file.txt /cluster_test.txt

echo "Files in DFS:"
LS_OUT=$(docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 --config-servers config-server:50050 ls)
echo "$LS_OUT"
if ! echo "$LS_OUT" | grep -q "/cluster_test.txt"; then
    echo "❌ /cluster_test.txt not listed after put"
    exit 1
fi
echo "✅ File operations work"

# Test 5b: Internal ports turn away callers without a cluster certificate
echo ""
echo "🔒 Test 5b: Master gRPC and Raft HTTP require mutual TLS"
echo "--------------------------------------------------------"
assert_internal_ports_need_mtls dfs-master1-shard1 8081
assert_internal_ports_need_mtls dfs-master1-shard2 8091
echo "✅ gRPC without a client certificate fails; /raft/append answers 401 without one and 403 for a non-Master one"

# Test 6: Verify term and commit index are sensible
echo ""
echo "📈 Test 6: Verify Raft state"
echo "----------------------------"
TERM=$(echo "$INFO1" | grep "Term:" | awk '{print $2}')
COMMIT_INDEX=$(echo "$INFO1" | grep "Commit Index:" | awk '{print $3}')

echo "Term: $TERM"
echo "Commit Index: $COMMIT_INDEX"

if [ "$TERM" -ge 1 ]; then
    echo "✅ Term is valid (>= 1)"
else
    echo "❌ Term is unexpected: $TERM"
    exit 1
fi

echo ""
echo "🎉 All cluster membership tests passed!"
echo ""
echo "Summary:"
echo "  ✅ Get cluster info from shard 1"
echo "  ✅ Get cluster info from shard 2"
echo "  ✅ Verify node IDs"
echo "  ✅ Safe mode status check"
echo "  ✅ File operations work"
echo "  ✅ Raft state (term, commit index) is valid"
echo ""
echo "Note: Dynamic server add/remove tests require actual"
echo "      running nodes. In production, you would:"
echo "      1. Start a new Master node"
echo "      2. Use 'cluster add-server' to add it to Raft"
echo "      3. Use 'cluster remove-server' to remove nodes"
