#!/bin/bash
# Shard split data shuffling test.
#
# Triggers background shuffling for a prefix (as a shard split does through
# IngestMetadata) and checks what the shuffler actually did:
#   - it must run and finish (StopShuffle) for the prefix;
#   - every block it scheduled to move must end up on the target ChunkServer;
#   - if it scheduled nothing, block locations must be unchanged;
#   - the file must read back intact.
# Whether a move is needed depends on the ChunkServers' free space, so the test
# accepts both outcomes but never an unexplained one.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

COMPOSE="docker compose -f docker-compose.shards.yml"
CLI=(/app/dfs_cli --config-servers config-server:50050)
CLIENT=dfs-master1-shard1   # any container with dfs_cli; routing uses the ShardMap
WORK=$(mktemp -d)

cleanup() {
    $COMPOSE down -v >/dev/null 2>&1 || true
    rm -rf "$WORK"
}
trap cleanup EXIT

echo "=== Shard split data shuffling test ==="
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d --no-build --force-recreate
wait_shards_cluster

PREFIX="/data_shuffling_test/"
FILE="${PREFIX}bigfile.bin"
dd if=/dev/urandom of="$WORK/test_data.bin" bs=1024 count=4096 status=none # 4 MiB
docker cp "$WORK/test_data.bin" "$CLIENT:/test_data.bin"

docker exec "$CLIENT" "${CLI[@]}" put /test_data.bin "$FILE"

# Block lines: "Block i: ID=<id>, Size=<n>, Locations=[...]" -> "<id> <sorted locations>"
block_locations() {
    docker exec "$CLIENT" "${CLI[@]}" inspect "$FILE" |
        sed -n 's/.*ID=\([^,]*\),.*Locations=\[\(.*\)\].*/\1 \2/p' |
        while read -r id locs; do
            echo "$id $(echo "$locs" | tr -d '" ' | tr ',' '\n' | sort | paste -sd, -)"
        done
}
INITIAL=$(block_locations)
[ -n "$INITIAL" ] || fail "inspect returned no blocks for $FILE"
echo "Initial locations:"; echo "$INITIAL" | sed 's/^/  /'

# The owning shard's Master runs the shuffler and logs what it does.
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
# The CLI returns only after TriggerShuffle is committed by the owning shard.
docker exec "$CLIENT" "${CLI[@]}" shuffle "$PREFIX" | grep -q "Triggered background shuffling for prefix: $PREFIX" ||
    fail "shuffle was not triggered for $PREFIX"
pass "shuffle triggered for $PREFIX"
master_logs() {
    for m in dfs-master1-shard1 dfs-master1-shard2; do docker logs --since "$since" "$m" 2>&1; done
}

# The shuffler runs every 10s; it stops once no block of the prefix needs moving.
for i in $(seq 1 24); do
    # grep the captured logs: with pipefail, `docker logs | grep -q` fails when
    # grep exits on the first match and docker logs gets SIGPIPE.
    grep -q "Shuffle: no block to move for prefix $PREFIX, stopping" <<< "$(master_logs)" && break
    [ "$i" -eq 24 ] && fail "shuffling for $PREFIX did not finish within 120s"
    sleep 5
done
pass "shuffling for $PREFIX finished"

MOVES=$(master_logs | sed -n "s/.*Shuffle: Scheduled move of block \([^ ]*\) (prefix: ${PREFIX//\//\\/}) from \([^ ]*\) to \([^ ]*\).*/\1 \2 \3/p" | sort -u)

if [ -z "$MOVES" ]; then
    FINAL=$(block_locations)
    [ "$FINAL" = "$INITIAL" ] || fail "no move was scheduled but block locations changed:\n$FINAL"
    pass "no block needed moving (the least-full ChunkServer already held every block); locations unchanged"
else
    echo "Scheduled moves:"; echo "$MOVES" | sed 's/^/  /'
    # The target reports the new replica through its block report (heartbeat).
    for i in $(seq 1 24); do
        FINAL=$(block_locations)
        missing=0
        while read -r block _src target; do
            line=$(grep "^$block " <<< "$FINAL" || true)
            [[ ",${line#* }," == *",$target,"* ]] || missing=1
        done <<< "$MOVES"
        [ "$missing" -eq 0 ] && break
        [ "$i" -eq 24 ] && fail "scheduled moves not reflected in block locations after 120s:\n$FINAL"
        sleep 5
    done
    echo "Final locations:"; echo "$FINAL" | sed 's/^/  /'
    pass "every scheduled block is now on its target ChunkServer"
fi

docker exec "$CLIENT" rm -f /downloaded_file.bin
docker exec "$CLIENT" "${CLI[@]}" get "$FILE" /downloaded_file.bin
docker cp "$CLIENT:/downloaded_file.bin" "$WORK/downloaded_file.bin"
cmp -s "$WORK/test_data.bin" "$WORK/downloaded_file.bin" || fail "downloaded data differs from the upload"
pass "data integrity verified"

echo ""
echo "✅ Shard split data shuffling test passed"
