#!/bin/bash
# Three Masters whose metadata is in ranges (docs/multi_raft.md):
#   - ranges split by themselves, and every node serves every file;
#   - histories of concurrent clients are linearizable while ranges split and
#     Masters are paused, killed, cut off and stopped, and a ChunkServer is killed;
#   - a file that was deleted can be restored;
#   - a node that is lost with its disk is replaced by a new one: every range
#     gets three replicas again, without help;
#   - an empty disk is refused under the id of the lost one.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"
cd "$(dirname "$0")/.."

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

export RANGE_SPLIT_BYTES=3000 HEAL_INTERVAL_SECS=3 HEAL_SETTLE_SECS=5 NODE_DEAD_SECS=20 VERSION_KEEP_SECS=600
COMPOSE="docker compose --profile fourth"
CLIENT=dfs-chunkserver-extra # any container with dfs_cli that is never stopped
CLI=(docker exec "$CLIENT" /app/dfs_cli)
trap '$COMPOSE down -v >/dev/null 2>&1 || true' EXIT

# "<range> <start> <leads> <member>,..." for each replica of the Master on port $1.
ranges() {
    curl -fsS -m 3 "https://localhost:$1/raft/state" 2>/dev/null |
        jq -r '.ranges[] | "\(.range) \(.start | @json) \(.leads) \(.members | join(","))"'
}
leader() { # container of a Master that leads a range
    local m
    for m in 8081:dfs-master1 8091:dfs-master2 8101:dfs-master3; do
        if [[ "$(ranges "${m%%:*}")" == *" true "* ]]; then echo "${m#*:}" && return; fi
    done
}
files() { "${CLI[@]}" ls 2>/dev/null | grep '^/' | grep -v lin_ | sort; }

echo "=== Ranges test ==="
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE build master4 >/dev/null 2>&1
$COMPOSE up -d --no-build --force-recreate $($COMPOSE config --services | grep -v master4)
for i in $(seq 1 60); do
    docker exec "$CLIENT" sh -c 'echo seed > /tmp/seed'
    "${CLI[@]}" put /tmp/seed /seed >/dev/null 2>&1 && break
    [ "$i" -lt 60 ] || fail "no write succeeded within a minute"
    sleep 1
done
pass "the cluster takes writes"

for i in $(seq -w 1 40); do
    docker exec "$CLIENT" sh -c "echo content-$i > /tmp/f"
    "${CLI[@]}" put /tmp/f "/dir$((10#$i % 5))/file$i" >/dev/null 2>&1 || fail "put $i"
done
EXPECTED=$(files)
[ "$(echo "$EXPECTED" | wc -l)" -eq 41 ] || fail "expected 41 files, got: $EXPECTED"
n=0
for _ in $(seq 1 60); do
    n=$(ranges 8081 | wc -l)
    [ "$n" -ge 4 ] && break
    sleep 1
done
[ "$n" -ge 4 ] || fail "only $n ranges after 41 files"
[ "$(files)" = "$EXPECTED" ] || fail "a listing over the ranges differs"
pass "the metadata split into $n ranges, and a listing has all files"

# A file that was deleted by mistake comes back.
docker exec "$CLIENT" sh -c "echo precious > /tmp/f"
"${CLI[@]}" put /tmp/f /precious >/dev/null 2>&1
"${CLI[@]}" delete /precious >/dev/null 2>&1
version=$("${CLI[@]}" versions /precious 2>/dev/null | grep ETag | cut -f1)
[ -n "$version" ] || fail "the deleted version is not kept"
"${CLI[@]}" restore /precious "$version" >/dev/null 2>&1 || fail "the version was not restored"
"${CLI[@]}" get /precious /tmp/got >/dev/null 2>&1
[ "$(docker exec "$CLIENT" cat /tmp/got)" = precious ] || fail "the restored file is another one"
"${CLI[@]}" delete /precious >/dev/null 2>&1
pass "a deleted file was restored"

NETWORK="$(basename "$PWD")_dfs-network"
round=0
for fault in pause kill cut-off stop chunkserver; do
    round=$((round + 1))
    for f in $("${CLI[@]}" ls 2>/dev/null | grep lin_ || true); do "${CLI[@]}" delete "$f" >/dev/null 2>&1; done
    "${CLI[@]}" workload --ops 100 --clients 5 --key-space 4 --rename-ratio 0.3 \
        --history "/tmp/h$round.jsonl" >/dev/null 2>&1 &
    workload=$!
    sleep 1
    victim=$(leader)
    case $fault in
        pause) docker pause "$victim" >/dev/null && sleep 4 && docker unpause "$victim" >/dev/null ;;
        kill) docker kill "$victim" >/dev/null && sleep 4 && docker start "$victim" >/dev/null ;;
        cut-off)
            docker network disconnect "$NETWORK" "$victim" && sleep 8
            docker network connect --alias "$victim" --alias "${victim#dfs-}" "$NETWORK" "$victim"
            ;;
        stop) docker stop "$victim" >/dev/null && sleep 4 && docker start "$victim" >/dev/null ;;
        chunkserver)
            docker kill dfs-chunkserver1 >/dev/null && sleep 4 && docker start dfs-chunkserver1 >/dev/null
            ;;
    esac
    wait $workload || fail "the workload of round $round ($fault) failed"
    checked=$("${CLI[@]}" check-history "/tmp/h$round.jsonl" 2>&1) || true
    [[ "$checked" == *PASSED* ]] || fail "round $round ($fault) is not linearizable: $checked"
    # A history in which everything failed is linearizable too.
    done_ok=$(docker exec "$CLIENT" cat "/tmp/h$round.jsonl" | jq -s '[.[] | select(.type == "return")
        | select(.result == "ok" or .result == "not_found" or (.result | test("^(put|get)_ok:")))] | length')
    [ "$done_ok" -ge 25 ] || fail "only $done_ok operations of round $round ($fault) succeeded"
done
pass "$round histories are linearizable with a leader paused, killed, cut off or stopped, or a ChunkServer killed"

docker rm -f dfs-master3 >/dev/null
docker volume rm "$(basename "$PWD")_master3-data" >/dev/null
$COMPOSE up -d --no-build --no-deps master4 >/dev/null 2>&1
healthy=""
for _ in $(seq 1 180); do
    all=$( (ranges 8081; ranges 8091; ranges 8111) || true)
    led=$(echo "$all" | grep -c " true " || true)
    good=$(echo "$all" | grep " true " | grep -c " 1,2,4$" || true)
    if [ "$led" -ge "$n" ] && [ "$led" -eq "$good" ]; then
        healthy=1
        break
    fi
    sleep 1
done
[ -n "$healthy" ] || fail "not all ranges moved to the new node: $all"
pass "all $led ranges have three replicas again, on nodes 1, 2 and 4"
[ "$(files)" = "$EXPECTED" ] || fail "files are missing after the replacement"

# Node 1 goes too: what is left was made by the replacement.
docker stop dfs-master1 >/dev/null
for i in 07 23 40; do
    got=""
    for _ in $(seq 1 20); do
        if "${CLI[@]}" get "/dir$((10#$i % 5))/file$i" /tmp/got >/dev/null 2>&1; then
            got=$(docker exec "$CLIENT" cat /tmp/got) && break
        fi
        sleep 1
    done
    [ "$got" = "content-$i" ] || fail "file$i is lost or wrong: $got"
done
[ "$(files)" = "$EXPECTED" ] || fail "files are missing with nodes 2 and 4 only"
pass "everything is there with the new node and one old one"
docker start dfs-master1 >/dev/null

$COMPOSE up -d --no-build --no-deps master3 >/dev/null 2>&1
refused=""
for _ in $(seq 1 60); do
    logs=$(docker logs dfs-master3 2>&1)
    [[ "$logs" == *"needs a new id"* ]] && refused=1 && break
    sleep 1
done
[ -n "$refused" ] || fail "an empty disk was let in under the id of the lost one"
pass "an empty disk is refused under the old id"

echo "✅ Ranges test passed"
