#!/bin/bash

# Cross-Shard Rename Test Script
# Tests renaming a file across different shards using Transaction Record pattern

set -e
source "$(dirname "$0")/lib/tls.sh"

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

pass() { echo -e "${GREEN}✓ $1${NC}"; }
fail() {
    echo -e "${RED}✗ $1${NC}"
    echo "=== FAILING STATE DIAGNOSTICS ==="
    echo "=== SHARD MAP ==="
    docker exec dfs-config-server curl -s --cacert /certs/ca.crt https://localhost:8080/shards | jq . || echo "Failed to fetch map"
    echo "=== CONFIG SERVER LOGS ==="
    docker logs dfs-config-server 2>&1 | tail -n 100
    exit 1
}

echo "🧪 Cross-Shard Rename Test"
echo "=========================="

# Start sharded cluster
echo "🚀 Starting sharded cluster..."
docker compose -f docker-compose.shards.yml up -d --no-build

# Wait for cluster
echo "Waiting for cluster to be ready..."
sleep 10

# Wait for shards to register (with retry)
MAX_RETRIES=30
RETRY_COUNT=0
while [ $RETRY_COUNT -lt $MAX_RETRIES ]; do
    SHARD_MAP=$(docker exec dfs-config-server curl -s --cacert /certs/ca.crt https://localhost:8080/shards)
    SHARD_COUNT=$(echo "$SHARD_MAP" | jq '.shards | length')

    if [ "$SHARD_COUNT" -ge 2 ]; then
        echo "✓ Both shards registered!"
        echo "=== SHARD MAP ==="
        echo "$SHARD_MAP" | jq .
        break
    fi

    RETRY_COUNT=$((RETRY_COUNT + 1))
    if [ $RETRY_COUNT -lt $MAX_RETRIES ]; then
        echo "Waiting for shards to register... ($RETRY_COUNT/$MAX_RETRIES, currently $SHARD_COUNT shards)"
        sleep 2
    else
        echo "Timeout waiting for shards to register"
        echo "=== SHARD MAP ==="
        echo "$SHARD_MAP" | jq . || echo "Failed to fetch map"
        fail "Shards did not register in time"
    fi
done

# Create test file
echo "Content of file1" > file1.txt
# Copy test file to container
docker cp file1.txt dfs-master1-shard1:/file1.txt

# Generate unique filename to avoid conflicts
UNIQUE_ID=$(date +%s%N)
SOURCE_FILE="/file1_${UNIQUE_ID}.txt"
TARGET_FILE="/target_${UNIQUE_ID}.txt"

# 1. Upload file
echo "Uploading $SOURCE_FILE..."
# We upload to port 50051 (Shard 1).
docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 --config-servers config-server:50050 put /file1.txt $SOURCE_FILE

# 2. Determine where the file landed.
# A master queried WITHOUT --config-servers lists only the files its own shard stores.
shard_ls() { # container
    docker exec "$1" /app/dfs_cli --master localhost:50051 ls
}
echo "Checking file location..."
if shard_ls dfs-master1-shard1 | grep -qF "$SOURCE_FILE"; then
    SOURCE_CONTAINER=dfs-master1-shard1; DEST_CONTAINER=dfs-master1-shard2
elif shard_ls dfs-master1-shard2 | grep -qF "$SOURCE_FILE"; then
    SOURCE_CONTAINER=dfs-master1-shard2; DEST_CONTAINER=dfs-master1-shard1
else
    fail "File not found on either shard"
fi
echo "Source file is stored by $SOURCE_CONTAINER"

# 3. Pick a destination on the OTHER side of the range split at /m.
case "$SOURCE_FILE" in
    /[a-l]*) TARGET_PATH="/z_target_${UNIQUE_ID}.txt" ;;
    *)       TARGET_PATH="/a_target_${UNIQUE_ID}.txt" ;;
esac
echo "Target path: $TARGET_PATH"

# Execute rename from inside container
echo "Executing rename: $SOURCE_FILE -> $TARGET_PATH"
docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 --config-servers config-server:50050 rename $SOURCE_FILE $TARGET_PATH

pass "Rename command executed"

# 4. Verify result
echo "Verifying result..."

# Check if file exists at new path (querying Shard 1, should redirect if needed)
docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 --config-servers config-server:50050 get $TARGET_PATH /downloaded.txt
pass "File downloaded from new path"

# Verify content
docker cp dfs-master1-shard1:/downloaded.txt downloaded.txt
if diff file1.txt downloaded.txt > /dev/null; then
    pass "Content matches!"
else
    fail "Content mismatch!"
fi

# The rename must really have crossed shards: the destination shard now stores the
# target and the source shard no longer stores the source.
if ! shard_ls "$DEST_CONTAINER" | grep -qF "$TARGET_PATH"; then
    fail "Target $TARGET_PATH is not stored by $DEST_CONTAINER (rename was not cross-shard)"
fi
pass "Target is stored by the other shard ($DEST_CONTAINER)"
if shard_ls "$SOURCE_CONTAINER" | grep -qF "$SOURCE_FILE"; then
    fail "Source $SOURCE_FILE still stored by $SOURCE_CONTAINER"
fi

# Check if old file is gone
if docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 --config-servers config-server:50050 get $SOURCE_FILE /tmp/gone.txt 2>&1 | grep -q "not found"; then
    pass "Old file is gone"
else
    fail "Old file is still readable (or failed for an unexpected reason)"
fi

# Cleanup
echo "🧹 Cleanup..."
docker compose -f docker-compose.shards.yml down -v
rm -f file1.txt downloaded.txt

echo ""
echo "============================================"
echo -e "${GREEN}🎉 Cross-Shard Rename Test Passed!${NC}"
echo "============================================"
