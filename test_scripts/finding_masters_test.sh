#!/bin/bash
# ChunkServers and the gateway find the Masters by themselves
# (docs/finding_masters.md). They are started with the first three Masters, and
# never again:
#   - the Master they ask first is cut off from the others, but still answers
#     them, with an old list; they learn of a new Master all the same;
#   - every first Master is lost and replaced, one after the other; at the end
#     no address that they were started with exists;
#   - then all Masters stop at once, and find each other again.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"
source "$(dirname "$0")/lib/gateway.sh"
cd "$(dirname "$0")/.."

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

export RANGE_SPLIT_BYTES=3000 HEAL_INTERVAL_SECS=3 HEAL_SETTLE_SECS=5 NODE_DEAD_SECS=20
COMPOSE="docker compose --profile fourth"
source test_scripts/lib/masters.sh
trap remove_extra EXIT
READERS=(dfs-chunkserver1 dfs-chunkserver2 dfs-chunkserver-extra dfs-chunkserver-extra2 dfs-s3-server)
S3=(aws --endpoint-url http://localhost:9000 --cli-read-timeout 60)
WORK=$(mktemp -d)

started() { docker inspect -f '{{.State.StartedAt}} {{.RestartCount}}' "${READERS[@]}"; }

# Files of a round go through the gateway to keys all over the ranges; a range
# whose leader hears no ChunkServer cannot place their blocks.
write_round() { # round
    local i key
    for i in 0 1 2 3 4 5 6 7 8 9; do
        key="s3://files/dir$((i % 5))/$1-$i"
        echo "content $1 $i" >"$WORK/in"
        for try in $(seq 1 30); do
            "${S3[@]}" s3 cp "$WORK/in" "$key" >/dev/null 2>"$WORK/err" && break
            [ "$try" -lt 30 ] || fail "round $1: no write of $key: $(cat "$WORK/err")"
            sleep 1
        done
        echo "$key content $1 $i" >>"$WORK/written"
    done
}
check_all() {
    local key content got
    while read -r key content; do
        got=$("${S3[@]}" s3 cp "$key" - 2>/dev/null) || true
        [ "$got" = "$content" ] || fail "$key reads '$got' ($1)"
    done <"$WORK/written"
    pass "$(wc -l <"$WORK/written") files are readable through the gateway ($1)"
}

echo "=== Finding the Masters ==="
remove_extra
$COMPOSE build master4 >/dev/null 2>&1
$COMPOSE up -d --no-build --force-recreate $($COMPOSE config --services | grep -v master4)
for i in $(seq 1 60); do
    "${S3[@]}" s3 mb s3://files >/dev/null 2>&1 && break
    [ "$i" -lt 60 ] || fail "no bucket within a minute"
    sleep 1
done
BEFORE=$(started)
write_round first
write_round second
n=0
for _ in $(seq 1 60); do
    n=$(for m in 1 2 3; do led_by "dfs-master$m"; done | grep -c . || true)
    [ "$n" -ge 4 ] && break
    sleep 1
done
[ "$n" -ge 4 ] || fail "only $n ranges"
pass "$n ranges on the first three Masters"

# Master 1 moves to a network where the readers are, but no other Master.
docker network create "$SIDE" >/dev/null
for c in "${READERS[@]}"; do docker network connect "$SIDE" "$c"; done
docker network disconnect "$NETWORK" dfs-master1
docker network connect --alias master1 --alias dfs-master1 "$SIDE" dfs-master1
docker exec dfs-chunkserver1 curl -ksf -m 5 https://dfs-master1:8080/health >/dev/null ||
    fail "the readers do not reach the Master that is cut off"
$COMPOSE up -d --no-build --no-deps master4 >/dev/null 2>&1
MEMBERS=2,3,4 wait_members "$n" dfs-master2 dfs-master3 dfs-master4 || fail "node 4 did not take over"
docker exec dfs-master1 curl -ksf -m 5 https://master3:8080/health >/dev/null &&
    fail "Master 1 is not cut off from the others"
# Files in all ranges, also those that Master 4 leads now or soon.
docker pause dfs-master2 >/dev/null && sleep 4 && docker unpause dfs-master2 >/dev/null
write_round cut-off
check_all "the first Master cut off, its place taken"

docker rm -fv dfs-master1 >/dev/null
docker network disconnect "$SIDE" dfs-s3-server
new_master 5 "3=https://master3:8080,4=https://master4:8080"
docker rm -fv dfs-master2 >/dev/null
MEMBERS=3,4,5 wait_members "$n" dfs-master3 dfs-master4 dfs-master5 || fail "node 5 did not take over"
write_round two-gone
new_master 6 "4=https://master4:8080,5=https://master5:8080"
docker rm -fv dfs-master3 >/dev/null
MEMBERS=4,5,6 wait_members "$n" dfs-master4 dfs-master5 dfs-master6 || fail "node 6 did not take over"
pass "all first Masters are gone; nodes 4, 5 and 6 have all ranges"
sleep 6 # a heartbeat comes every 5 seconds
write_round all-gone
check_all "none of the first Masters exists"

# None of the three has a --peers that all of the others are in.
docker kill dfs-master4 dfs-master5 dfs-master6 >/dev/null
docker start dfs-master4 dfs-master5 dfs-master6 >/dev/null
write_round power-failure
check_all "all Masters lost power at once, long after the first ones were gone"
[ "$(started)" = "$BEFORE" ] || fail "a reader was restarted"

CLI=(docker exec -e MASTERS=dfs-master5:50051 dfs-chunkserver1 /app/dfs_cli)
for id in 1 2 3; do "${CLI[@]}" forget "$id" >/dev/null 2>&1 || fail "Master $id is not forgotten"; done
[ "$("${CLI[@]}" nodes 2>/dev/null | grep -vc forgotten)" -eq 3 ] || fail "the list: $("${CLI[@]}" nodes 2>&1)"
sleep 6
write_round forgotten
check_all "the first Masters forgotten"
rm -rf "$WORK"
echo "✅ Finding the Masters test passed"
