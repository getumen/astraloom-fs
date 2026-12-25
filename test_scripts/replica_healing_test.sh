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
CLI=(/app/dfs_cli)
CLIENT=dfs-master1 # any container with dfs_cli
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

# The sum of a gauge over the Masters.
gauge() {
    local port
    for port in 8081 8091 8101; do
        curl -fsS -m 3 "https://localhost:$port/metrics" 2>/dev/null || true
    done | awk -v name="$1" '$1 == name { sum += $2; seen = 1 } END { print seen ? sum : "none" }'
}
wait_gauge() { # name, "0" or "some"
    local value
    for _ in $(seq 1 90); do
        value=$(gauge "$1")
        case "$2:$value" in
        *:none) ;;
        0:0) return 0 ;;
        0:* | some:0) ;;
        some:*) return 0 ;;
        esac
        sleep 1
    done
    fail "$1 is $value, not $2"
}
wait_gauge dfs_master_blocks some
wait_gauge dfs_master_blocks_short 0

VICTIM_ADDR=$(echo "$LOCS" | cut -d, -f1)
VICTIM=${VICTIM_ADDR%%:*} # container name = advertised host
docker stop "$VICTIM" >/dev/null
pass "stopped $VICTIM, which holds a replica"

wait_gauge dfs_master_blocks_short some
pass "the metrics report the missing copy"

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
wait_gauge dfs_master_blocks_short 0
pass "the metrics report it as healed"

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

# A server that is down for a moment misses a write. The Master must not list
# it as a holder, and must get the block back to 3 copies: with the server
# listed, the block would stay one copy short for good, since the server is
# soon alive again.
docker start "$VICTIM" >/dev/null
SHORT=()
for attempt in 1 2 3 4 5; do
    sleep 12 # let every server heartbeat in
    # The next writes most likely go to the same servers as this one: stop
    # the second of its pipeline.
    docker exec "$CLIENT" "${CLI[@]}" put /data.bin "/replica_healing/probe$attempt" >/dev/null
    FILE="/replica_healing/probe$attempt"
    VICTIM_ADDR=$(block_line | cut -d' ' -f2 | cut -d, -f2)
    VICTIM=${VICTIM_ADDR%%:*}
    docker kill "$VICTIM" >/dev/null
    for i in 1 2 3; do
        F="/replica_healing/short$attempt-$i"
        if docker exec "$CLIENT" "${CLI[@]}" put /data.bin "$F" >"$WORK/put.log" 2>&1 &&
            grep -q "written to [12]/3 replicas" "$WORK/put.log"; then
            SHORT+=("$F")
        fi
    done
    docker start "$VICTIM" >/dev/null
    [ ${#SHORT[@]} -eq 0 ] || break
done
[ ${#SHORT[@]} -gt 0 ] || fail "no write missed a copy, so nothing was tested"
pass "${#SHORT[@]} writes succeeded without a copy on $VICTIM, which is back up"

# Prints the holders of $1 on disk that are also listed, and fails if a listed
# server does not have the block.
listed_holders() {
    local line id locs loc
    line=$(docker exec "$CLIENT" "${CLI[@]}" inspect "$1" 2>/dev/null |
        sed -n 's/.*ID=\([^,]*\),.*Locations=\[\(.*\)\].*/\1 \2/p' | head -1 | tr -d '",')
    id=${line%% *}
    locs=${line#* }
    [ -n "$id" ] || return 1
    for loc in $locs; do
        docker exec "${loc%%:*}" sh -c "ls /data/*/$id" >/dev/null 2>&1 || return 1
        echo "$loc"
    done
}
for f in "${SHORT[@]}"; do
    n=0
    for _ in $(seq 1 90); do
        n=$(listed_holders "$f" | wc -l) || n=0
        [ "$n" -eq 3 ] && break
        sleep 1
    done
    [ "$n" -eq 3 ] || fail "$f did not get back to 3 listed copies on disk"
done
pass "each of them now has 3 listed copies, all on disk"

# With three servers left, every one of them holds every new block. One loses
# its files and is back at once: the Master must find out by asking, and the
# server must get its own copies back, since no other server can take them.
# Servers are chosen by their free space, so the first one of a write is most
# likely the first one of the next writes: stop that one. The order can change
# when something else uses the disk, so try again if it did.
for attempt in 1 2 3 4 5; do
    FILE="/replica_healing/order$attempt"
    docker exec "$CLIENT" "${CLI[@]}" put /data.bin "$FILE" >/dev/null
    GONE=$(block_line | cut -d' ' -f2 | cut -d, -f1)
    GONE=${GONE%%:*}
    STOPPED=$(date +%s)
    docker stop "$GONE" >/dev/null
    # Nobody has noticed yet. The writes go on, also those whose pipeline
    # begins with the server that is gone.
    first=0
    for i in $(seq 1 12); do
        docker exec "$CLIENT" "${CLI[@]}" put /data.bin "/replica_healing/gone$attempt-$i" >"$WORK/put.log" 2>&1 ||
            fail "a write failed after $GONE stopped: $(cat "$WORK/put.log")"
        ! grep -q "$GONE:50052 cannot be reached" "$WORK/put.log" || first=$((first + 1))
    done
    [ "$first" -eq 0 ] || break
    docker start "$GONE" >/dev/null
    sleep 12 # let it heartbeat in
done
[ "$first" -gt 0 ] || fail "no pipeline began with the stopped server, so nothing was tested"
pass "12 writes succeeded, $first of them past a stopped first server"
# Any Master may lead the range of /replica_healing, and each notices by itself.
# The same server may have been stopped and missed before: that does not count.
for master in dfs-master1 dfs-master2 dfs-master3; do
    noticed=""
    for _ in $(seq 1 60); do
        if grep -q "ChunkServer $GONE:50052 is dead" <(docker logs --since "$STOPPED" "$master" 2>&1); then
            noticed=1
            break
        fi
        sleep 1
    done
    [ -n "$noticed" ] || fail "$master does not notice that $GONE is gone"
done
FILE="/replica_healing/three"
docker exec "$CLIENT" "${CLI[@]}" put /data.bin "$FILE" >/dev/null
[ "$(listed_holders "$FILE" | wc -l)" -eq 3 ] || fail "$FILE does not start with 3 copies"
LINE=$(block_line)
BLOCK=${LINE%% *}
LOCS_NOW=${LINE#* }
LOSER=${LOCS_NOW%%:*} # any of the three
docker exec "$LOSER" sh -c 'rm -f /data/*/????????-????-*' # blocks and their hash files
! docker exec "$LOSER" sh -c "ls /data/*/$BLOCK" >/dev/null 2>&1 || fail "the block is still there"
docker restart -t 1 "$LOSER" >/dev/null
back=""
for _ in $(seq 1 90); do
    if docker exec "$LOSER" sh -c "ls /data/*/$BLOCK" >/dev/null 2>&1; then
        back=1
        break
    fi
    sleep 1
done
[ -n "$back" ] || fail "$LOSER lost block $BLOCK and did not get it back"
[ "$(listed_holders "$FILE" | wc -l)" -eq 3 ] || fail "$FILE does not have 3 copies again"
pass "$LOSER lost its blocks, was asked, and has them again"

# A copy whose bytes changed on disk is repaired where it is. A reader finds
# it: the client reads from the first listed server first.
LOSER=$(block_line | cut -d' ' -f2 | cut -d, -f1)
LOSER=${LOSER%%:*}
docker exec "$LOSER" sh -c "f=\$(ls /data/*/$BLOCK | head -1); printf X | dd of=\$f bs=1 seek=1000 conv=notrunc status=none"
good=$(sha256sum <"$WORK/data.bin")
[ "$(docker exec "$LOSER" sh -c "cat /data/*/$BLOCK" | sha256sum)" != "$good" ] || fail "the copy was not corrupted"
docker restart -t 1 "$LOSER" >/dev/null # its block cache may hold the good bytes
for _ in $(seq 1 90); do
    docker exec "$CLIENT" "${CLI[@]}" get "$FILE" /data.out.bin >/dev/null 2>&1 || true
    now=$(docker exec "$LOSER" sh -c "cat /data/*/$BLOCK" 2>/dev/null | sha256sum)
    [ "$now" = "$good" ] && break
    sleep 1
done
[ "$now" = "$good" ] || fail "the corrupt copy on $LOSER was not repaired"
pass "a corrupt copy on $LOSER was repaired in place"

echo "✅ Replica healing test passed"
