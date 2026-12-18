#!/bin/bash
# Replica healing test.
#
# Stops a ChunkServer that holds a replica and checks that the Master really
# heals the block, not just that it schedules a copy:
#   - the dead server's location is replaced by a live server in the block's
#     metadata (the ChunkServer reports the copy; the Master records it);
#   - the new holder has the block on disk;
#   - the file reads back intact while the dead server is still down.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

COMPOSE="docker compose -f docker-compose.yml"
CLI=(/app/dfs_cli --config-servers config-server:50050)
CLIENT=dfs-master1-shard1 # any container with dfs_cli; routing uses the ShardMap
WORK=$(mktemp -d)

cleanup() {
    $COMPOSE down -v >/dev/null 2>&1 || true
    rm -rf "$WORK"
}
trap cleanup EXIT

echo "=== Replica healing test ==="
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d --no-build --force-recreate
wait_default_cluster
sleep 5 # let every ChunkServer heartbeat in, so all three replicas get placed

FILE="/replica_healing/data.bin"
dd if=/dev/urandom of="$WORK/data.bin" bs=1024 count=1024 status=none # 1 MiB
docker cp "$WORK/data.bin" "$CLIENT:/data.bin"
docker exec "$CLIENT" "${CLI[@]}" put /data.bin "$FILE" >/dev/null

# "<block id> <location>,<location>,..." for the file's first block.
block_line() {
    docker exec "$CLIENT" "${CLI[@]}" inspect "$FILE" 2>/dev/null |
        sed -n 's/.*ID=\([^,]*\),.*Locations=\[\(.*\)\].*/\1 \2/p' | head -1 |
        while read -r id locs; do echo "$id $(echo "$locs" | tr -d '" ')"; done
}
LINE=$(block_line)
BLOCK=${LINE%% *}
LOCS=${LINE#* }
[ -n "$BLOCK" ] || fail "inspect returned no block for $FILE"
[ "$(echo "$LOCS" | tr ',' '\n' | grep -c .)" -eq 3 ] || fail "expected 3 replicas, got: $LOCS"
echo "Block $BLOCK on $LOCS"

VICTIM_ADDR=$(echo "$LOCS" | cut -d, -f1)
VICTIM=${VICTIM_ADDR%%:*} # container name = advertised host
docker stop "$VICTIM" >/dev/null
pass "stopped $VICTIM, which holds a replica"

# Dead after 15s without heartbeats, then copy + report over two heartbeats.
healed=""
for _ in $(seq 1 90); do
    LOCS_NOW=$(block_line | cut -d' ' -f2)
    if [ -n "$LOCS_NOW" ] && ! echo "$LOCS_NOW" | tr ',' '\n' | grep -qx "$VICTIM_ADDR" &&
        [ "$(echo "$LOCS_NOW" | tr ',' '\n' | grep -c .)" -eq 3 ]; then
        healed=1
        break
    fi
    sleep 1
done
[ -n "$healed" ] || fail "dead replica on $VICTIM_ADDR was not replaced within 90s; locations: $(block_line)"
pass "metadata now lists $LOCS_NOW"

NEW_ADDR=$(echo "$LOCS_NOW" | tr ',' '\n' | grep -vxF -f <(echo "$LOCS" | tr ',' '\n') || true)
[ -n "$NEW_ADDR" ] || fail "no new location in $LOCS_NOW (was $LOCS)"
NEW=${NEW_ADDR%%:*}
docker exec "$NEW" sh -c "ls /data/*/$BLOCK" >/dev/null 2>&1 ||
    fail "$NEW is listed as a holder but has no copy of block $BLOCK"
pass "$NEW holds the new copy on disk"

docker exec "$CLIENT" "${CLI[@]}" get "$FILE" /data.out.bin >/dev/null
docker cp "$CLIENT:/data.out.bin" "$WORK/data.out.bin"
cmp -s "$WORK/data.bin" "$WORK/data.out.bin" || fail "file content differs after healing"
pass "file reads back intact with $VICTIM down"

echo "✅ Replica healing test passed"
