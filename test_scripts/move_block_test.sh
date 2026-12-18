#!/bin/bash
# Block move test.
#
# Moves one replica of a block with `dfs_cli move-block` (the same path the
# balancer and shuffler use) and checks the whole protocol:
#   - the block's locations list the target in place of the source;
#   - the target has the block on disk and the source no longer does (the
#     Master told the source to delete its copy);
#   - the file reads back intact;
#   - a move back to the source is accepted once the source confirmed the
#     deletion, and ends with the block on the source again.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

COMPOSE="docker compose -f docker-compose.yml"
CLI=(/app/dfs_cli --config-servers config-server:50050)
CLIENT=dfs-master1-shard1 # any container with dfs_cli; routing uses the ShardMap
SERVERS=(dfs-chunkserver1-shard1 dfs-chunkserver1-shard2 dfs-chunkserver-extra dfs-chunkserver-extra2)
WORK=$(mktemp -d)

cleanup() {
    $COMPOSE down -v >/dev/null 2>&1 || true
    rm -rf "$WORK"
}
trap cleanup EXIT

echo "=== Block move test ==="
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d --no-build --force-recreate
wait_default_cluster
sleep 5 # let every ChunkServer heartbeat in

FILE="/move_block/data.bin"
dd if=/dev/urandom of="$WORK/data.bin" bs=1024 count=1024 status=none # 1 MiB
docker cp "$WORK/data.bin" "$CLIENT:/data.bin"
docker exec "$CLIENT" "${CLI[@]}" put /data.bin "$FILE" >/dev/null

# "<block id> <location>,<location>,..." for the file's first block.
block_line() {
    docker exec "$CLIENT" "${CLI[@]}" inspect "$FILE" 2>/dev/null |
        sed -n 's/.*ID=\([^,]*\),.*Locations=\[\(.*\)\].*/\1 \2/p' | head -1 |
        while read -r id locs; do echo "$id $(echo "$locs" | tr -d '" ')"; done
}
has_block() { docker exec "$1" sh -c "ls /data/*/$BLOCK" >/dev/null 2>&1; }
listed() { echo "$1" | tr ',' '\n' | grep -qx "$2"; }

# Move the replica on $1 to $2 and wait until the protocol has completed.
move_and_check() {
    local from=$1 to=$2 locs=""
    docker exec "$CLIENT" "${CLI[@]}" move-block "$FILE" "$BLOCK" "$from:50052" "$to:50052" |
        grep -q "Scheduled move" || fail "move-block $from -> $to was rejected"
    for _ in $(seq 1 60); do
        locs=$(block_line | cut -d' ' -f2)
        if listed "$locs" "$to:50052" && ! listed "$locs" "$from:50052" && ! has_block "$from"; then
            break
        fi
        sleep 1
    done
    listed "$locs" "$to:50052" || fail "$to not listed after the move: $locs"
    ! listed "$locs" "$from:50052" || fail "$from still listed after the move: $locs"
    [ "$(echo "$locs" | tr ',' '\n' | grep -c .)" -eq 3 ] || fail "expected 3 replicas: $locs"
    has_block "$to" || fail "$to is listed but has no copy of $BLOCK"
    ! has_block "$from" || fail "$from still has its copy of $BLOCK (no DELETE)"
    pass "moved $from -> $to: listed $locs; only the target has the copy"

    docker exec "$CLIENT" "${CLI[@]}" get "$FILE" /data.out.bin >/dev/null
    docker cp "$CLIENT:/data.out.bin" "$WORK/data.out.bin"
    cmp -s "$WORK/data.bin" "$WORK/data.out.bin" || fail "content differs after the move"
    pass "file reads back intact"
}

LINE=$(block_line)
BLOCK=${LINE%% *}
LOCS=${LINE#* }
[ -n "$BLOCK" ] || fail "inspect returned no block for $FILE"
SOURCE=$(echo "$LOCS" | cut -d, -f1)
SOURCE=${SOURCE%%:*}
TARGET=""
for s in "${SERVERS[@]}"; do
    listed "$LOCS" "$s:50052" || TARGET=$s
done
[ -n "$TARGET" ] || fail "every ChunkServer holds the block: $LOCS"
has_block "$SOURCE" || fail "$SOURCE is listed but has no copy before the move"
echo "Block $BLOCK on $LOCS; moving $SOURCE -> $TARGET"

move_and_check "$SOURCE" "$TARGET"
# The source confirmed its deletion in a heartbeat, so it is a valid target again.
for _ in $(seq 1 15); do
    if docker exec "$CLIENT" "${CLI[@]}" move-block "$FILE" "$BLOCK" "$TARGET:50052" "$SOURCE:50052" \
        2>&1 | grep -q "Scheduled move"; then
        moved_back=1
        break
    fi
    sleep 1
done
[ -n "${moved_back:-}" ] || fail "moving back to $SOURCE was never accepted"
for _ in $(seq 1 60); do
    locs=$(block_line | cut -d' ' -f2)
    listed "$locs" "$SOURCE:50052" && ! has_block "$TARGET" && break
    sleep 1
done
listed "$locs" "$SOURCE:50052" || fail "$SOURCE not listed after moving back: $locs"
has_block "$SOURCE" || fail "$SOURCE is listed but has no copy after moving back"
! has_block "$TARGET" || fail "$TARGET kept its copy after moving back"
pass "moved back $TARGET -> $SOURCE; the new copy on $SOURCE survived"

echo "✅ Block move test passed"
