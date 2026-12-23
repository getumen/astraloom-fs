#!/bin/bash
set -e
source "$(dirname "$0")/lib/tls.sh"

echo "=== Transaction Recovery Test ==="
echo "Tests: (1) normal cross-shard rename, (2) coordinator restart durability"

COMPOSE_FILE="docker-compose.shards.yml"

cleanup() {
    echo "Cleaning up..."
    docker compose -f $COMPOSE_FILE down -v 2>/dev/null || true
    rm -f /tmp/recovery_test_*.txt 2>/dev/null || true
}
trap cleanup EXIT

# Start cluster
echo "Starting cluster..."
docker compose -f $COMPOSE_FILE up -d --no-build
source "$(dirname "$0")/lib/common.sh"
wait_shards_cluster

# A master queried WITHOUT --config-servers lists only the files its own shard stores.
shard_ls() { # container
    docker exec "$1" /app/dfs_cli --master localhost:50051 ls
}
# Container whose shard stores path $1 (fails if neither does).
owner_of() {
    if shard_ls dfs-master1-shard1 | grep -qF "$1"; then echo dfs-master1-shard1
    elif shard_ls dfs-master1-shard2 | grep -qF "$1"; then echo dfs-master1-shard2
    else echo "FAIL: $1 not stored by any shard" >&2; exit 1
    fi
}
CLI="/app/dfs_cli --config-servers config-server:50050"

# ========================================
# Test 1: Normal cross-shard rename
# ========================================
echo ""
echo "--- Test 1: Normal cross-shard rename ---"
docker exec dfs-master1-shard1 sh -c 'echo "recovery test data" > /tmp/test_file.txt'
docker exec dfs-master1-shard1 $CLI put /tmp/test_file.txt /a_recovery_test.txt
SRC_OWNER=$(owner_of /a_recovery_test.txt)

# Range split at /m: /a_... and /z_... live on different shards.
docker exec dfs-master1-shard1 $CLI rename /a_recovery_test.txt /z_recovery_test.txt

DST_OWNER=$(owner_of /z_recovery_test.txt)
[ "$SRC_OWNER" != "$DST_OWNER" ] || { echo "FAIL: rename stayed on $SRC_OWNER (not cross-shard)"; exit 1; }
if shard_ls "$SRC_OWNER" | grep -qF "/a_recovery_test.txt"; then
    echo "FAIL: source still exists"; exit 1
fi
echo "PASS: Normal cross-shard rename succeeded ($SRC_OWNER -> $DST_OWNER)"

# ========================================
# Test 2: Coordinator restart durability
# ========================================
echo ""
echo "--- Test 2: Coordinator restart durability ---"

docker exec dfs-master1-shard1 sh -c 'echo "restart test" > /tmp/restart_file.txt'
docker exec dfs-master1-shard1 $CLI put /tmp/restart_file.txt /a_restart_test.txt
COORD=$(owner_of /a_restart_test.txt)
COORD_SERVICE=${COORD#dfs-}

# Kill the shard that stores the file (it coordinates the rename) abruptly
echo "Killing coordinator ($COORD)..."
docker kill "$COORD"
sleep 5

echo "Restarting coordinator..."
docker compose -f $COMPOSE_FILE start "$COORD_SERVICE"
wait_shards_cluster

echo "Verifying file survives coordinator restart..."
shard_ls "$COORD" | grep -qF "/a_restart_test.txt" || { echo "FAIL: file lost after restart"; exit 1; }

echo "Cross-shard rename after restart..."
docker exec dfs-master1-shard1 $CLI rename /a_restart_test.txt /z_restart_test.txt
[ "$(owner_of /z_restart_test.txt)" != "$COORD" ] || { echo "FAIL: rename after restart was not cross-shard"; exit 1; }
if shard_ls "$COORD" | grep -qF "/a_restart_test.txt"; then
    echo "FAIL: source still exists after rename"; exit 1
fi
echo "PASS: Cross-shard rename after coordinator restart succeeded"

echo ""
echo "=== Transaction Recovery Test PASSED ==="
