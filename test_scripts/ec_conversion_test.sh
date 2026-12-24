#!/bin/bash

# EC conversion of cold files
#
# Runs the default cluster with thresholds of 0 s, a 5 s tiering scan and
# EC(2,1), so a file that was read once is moved to the cold tier and then
# converted. Checks that:
#   1. the file becomes EC RS(2,1), with a new block id, and reads back intact;
#   2. the old replicas are deleted from the ChunkServers;
#   3. it is still readable with one shard server stopped;
#   4. all of this also for an object of the S3 gateway, whole and in ranges.

set -eu
source "$(dirname "$0")/lib/tls.sh"
source "$(dirname "$0")/lib/common.sh"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

pass() { echo -e "${GREEN}✓ $1${NC}"; }
fail() { echo -e "${RED}✗ $1${NC}"; exit 1; }
info() { echo -e "${YELLOW}  $1${NC}"; }

MASTER_CONTAINER="dfs-master1"
CLI=(docker exec "$MASTER_CONTAINER" /app/dfs_cli)
FILE=/conv/data.bin
WORK=$(mktemp -d)
STOPPED=""

cleanup() {
    echo ""
    echo "🧹 Cleaning up..."
    if [ -n "$STOPPED" ]; then
        docker start "$STOPPED" > /dev/null 2>&1 || true
    fi
    docker compose -f docker-compose.yml down -v 2>/dev/null || true
    rm -rf "$WORK"
}
trap cleanup EXIT

echo "🧪 EC conversion test"
echo "====================="

export COLD_THRESHOLD_SECS=0 EC_THRESHOLD_SECS=0 EC_DATA_SHARDS=2 EC_PARITY_SHARDS=1 TIERING_SCAN_INTERVAL_SECS=5
# The replicas are garbage once the block is converted.
export GC_GRACE_SECS=5 GC_INTERVAL_SECS=2
# Versions that were replaced are not kept, or their blocks would be, too.
export VERSION_KEEP_SECS=0
docker compose -f docker-compose.yml down -v 2>/dev/null || true
docker compose -f docker-compose.yml up -d --no-build
echo "Waiting for cluster to be ready (20s)..."
sleep 20
"${CLI[@]}" ls > /dev/null 2>&1 || fail "Cluster failed to start"
pass "Cluster started"

python3 -c "
import sys
sys.stdout.buffer.write(bytes((i * 7 + i // 251) % 256 for i in range(300_000)))
" > "$WORK/original.bin"
docker cp "$WORK/original.bin" "$MASTER_CONTAINER:/conv_original.bin"
"${CLI[@]}" put /conv_original.bin "$FILE" > /dev/null
# A file becomes cold only after it has been read.
"${CLI[@]}" get "$FILE" /conv_first.bin > /dev/null
BEFORE=$("${CLI[@]}" inspect "$FILE")
echo "$BEFORE" | grep -q "Storage: Replicated" || { echo "$BEFORE"; fail "file is not replicated after the write"; }
OLD_ID=$(echo "$BEFORE" | grep -oE 'ID=[^,]+' | head -1 | cut -d= -f2)
[ -n "$OLD_ID" ] || { echo "$BEFORE"; fail "no block id in inspect output"; }
pass "Replicated file written and read (block $OLD_ID)"

# An object of several chunks, each of its two data shards too (1 MiB are read
# at once).
S3=(aws --endpoint-url http://localhost:9000 s3api)
wait_s3_ready
"${S3[@]}" create-bucket --bucket conv > /dev/null
head -c 5000000 /dev/urandom > "$WORK/object.bin"
"${S3[@]}" put-object --bucket conv --key object.bin --body "$WORK/object.bin" > /dev/null
check_object() {
    local range first last
    "${S3[@]}" get-object --bucket conv --key object.bin "$WORK/got.bin" > /dev/null || fail "GET of the object $1"
    cmp -s "$WORK/object.bin" "$WORK/got.bin" || fail "the object differs $1"
    for range in 0-0 100-70000 2400000-2600000 4999990-4999999; do
        first=${range%-*} last=${range#*-}
        "${S3[@]}" get-object --bucket conv --key object.bin --range "bytes=$range" "$WORK/got.bin" > /dev/null \
            || fail "GET of $range of the object $1"
        cmp -s <(tail -c +$((first + 1)) "$WORK/object.bin" | head -c $((last - first + 1))) "$WORK/got.bin" \
            || fail "$range of the object differs $1"
    done
    pass "The object and its ranges are intact $1"
}
check_object "before the conversion"

# Test 1: converted, with a new block id, and intact.
echo ""
echo "⏳ Test 1: waiting for the conversion (up to 120 s)"
AFTER=""
for _ in $(seq 1 60); do
    AFTER=$("${CLI[@]}" inspect "$FILE")
    if echo "$AFTER" | grep -q "Storage: EC RS(2,1)"; then
        break
    fi
    sleep 2
done
echo "$AFTER" | grep -q "Storage: EC RS(2,1)" || { echo "$AFTER"; fail "file was not converted"; }
NEW_ID=$(echo "$AFTER" | grep -oE 'ID=[^,]+' | head -1 | cut -d= -f2)
[ "$NEW_ID" != "$OLD_ID" ] || fail "the EC block reuses the replica's id $OLD_ID"
pass "Converted to EC RS(2,1) as block $NEW_ID"

"${CLI[@]}" get "$FILE" /conv_after.bin > /dev/null
docker cp "$MASTER_CONTAINER:/conv_after.bin" "$WORK/after.bin"
cmp -s "$WORK/original.bin" "$WORK/after.bin" || fail "content differs after the conversion"
pass "Content intact after the conversion"
for _ in $(seq 1 60); do
    OBJECT=$("${CLI[@]}" inspect /conv/object.bin)
    if echo "$OBJECT" | grep -q "Storage: EC RS(2,1)"; then
        break
    fi
    sleep 2
done
echo "$OBJECT" | grep -q "Storage: EC RS(2,1)" || { echo "$OBJECT"; fail "the object was not converted"; }
check_object "after the conversion"

# Test 2: the old replicas are deleted.
echo ""
echo "🗑  Test 2: old replicas deleted"
CHUNKSERVERS=$(docker ps --format '{{.Names}}' | grep chunkserver)
remaining=""
for _ in $(seq 1 15); do
    remaining=""
    for cs in $CHUNKSERVERS; do
        if docker exec "$cs" sh -c "ls /data/*/$OLD_ID /data/*/*/$OLD_ID 2>/dev/null" | grep -q .; then
            remaining="$remaining $cs"
        fi
    done
    [ -z "$remaining" ] && break
    sleep 2
done
[ -z "$remaining" ] || fail "old replica $OLD_ID still on:$remaining"
shards=0
for cs in $CHUNKSERVERS; do
    if docker exec "$cs" sh -c "ls /data/*/$NEW_ID /data/*/*/$NEW_ID 2>/dev/null" | grep -q .; then
        shards=$((shards + 1))
    fi
done
[ "$shards" -eq 3 ] || fail "expected 3 shards of $NEW_ID, found $shards"
pass "Old replicas deleted; 3 shards stored"

# Test 3: readable with one shard server stopped.
echo ""
echo "💥 Test 3: degraded read"
STOPPED=$(echo "$AFTER" | grep -oE 'Shards=\[[^]]*\]' | grep -oE '"[^"]+"' | head -1 | tr -d '"' | cut -d: -f1)
[ -n "$STOPPED" ] || { echo "$AFTER"; fail "no shard locations in inspect output"; }
info "Stopping $STOPPED"
docker stop "$STOPPED" > /dev/null
docker exec "$MASTER_CONTAINER" rm -f /conv_degraded.bin
"${CLI[@]}" get "$FILE" /conv_degraded.bin > /dev/null || fail "read failed with $STOPPED stopped"
docker cp "$MASTER_CONTAINER:/conv_degraded.bin" "$WORK/degraded.bin"
cmp -s "$WORK/original.bin" "$WORK/degraded.bin" || fail "degraded read returned other content"
docker start "$STOPPED" > /dev/null
STOPPED=""
pass "Readable with one shard server stopped"
# The server of the object's first data shard.
STOPPED=$(echo "$OBJECT" | grep -oE 'Shards=\[[^]]*\]' | grep -oE '"[^"]+"' | head -1 | tr -d '"' | cut -d: -f1)
info "Stopping $STOPPED"
docker stop "$STOPPED" > /dev/null
check_object "with $STOPPED stopped"
docker start "$STOPPED" > /dev/null
STOPPED=""

echo ""
echo -e "${GREEN}✅ EC conversion test passed${NC}"
