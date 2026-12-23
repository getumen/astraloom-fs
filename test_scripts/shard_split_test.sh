#!/bin/bash
# Moving a key range to a standby shard (`dfs_cli split`).
#
# The cluster has shard-1 ["", /m), shard-2 [/m, end) and a standby shard-3.
# Splitting shard-2 at /t must move [/t, end) to shard-3 while a client keeps
# writing into that range:
#   - the Config Server maps /t to shard-3 and the split is committed;
#   - shard-2 keeps exactly the files in [/m, /t), shard-3 exactly the files
#     in [/t, end), the writes made during the split included;
#   - every file, written before or during the split, reads back intact;
#   - new writes on both sides of the split key succeed afterwards.
# The protocol is model-checked in formal/tla/ShardSplit.tla.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

pass() { echo "✅ $1"; }
fail() {
    echo -e "❌ FAIL: $1"
    echo "--- Config Server: $(curl -s https://localhost:8080/shards)"
    for port in 8091 8093; do echo "--- Master :$port: $(curl -s "https://localhost:$port/shards")"; done
    docker logs dfs-master1-shard2 2>&1 | grep -iE 'split|range' | tail -20 || true
    exit 1
}

COMPOSE="docker compose -f docker-compose.shards.yml -f test_scripts/compose/standby-shard.override.yml"
CLI=(/app/dfs_cli --config-servers config-server:50050)
CLIENT=dfs-master1-shard1 # any container with dfs_cli; routing uses the ShardMap
trap '$COMPOSE down -v >/dev/null 2>&1 || true' EXIT

echo "=== Shard split test ==="
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE build master1-shard3 >/dev/null # same image as the other Masters (cached)
$COMPOSE up -d --no-build --force-recreate
wait_shards_cluster
wait_raft_leader 8093
for i in $(seq 1 60); do
    [ "$(curl -s https://localhost:8080/shards | jq '.shards | length')" -eq 3 ] && break
    [ "$i" -eq 60 ] && fail "shard-3 did not register"
    sleep 1
done
[ "$(curl -s https://localhost:8080/shards | jq -c '.ranges')" = '{"":"shard-1","/m":"shard-2"}' ] ||
    fail "unexpected initial layout"
wait_master_shard_map 8091 3
pass "shard-1 [\"\", /m), shard-2 [/m, end), shard-3 standby"

put() { # path content
    docker exec "$CLIENT" sh -c "printf '%s' '$2' > /tmp/put.txt && ${CLI[*]} put /tmp/put.txt $1" >/dev/null
}
check() { # path content
    local out
    docker exec "$CLIENT" "${CLI[@]}" get "$1" /tmp/get.txt >/dev/null 2>&1 || fail "$1 is unreadable"
    out=$(docker exec "$CLIENT" cat /tmp/get.txt)
    [ "$out" = "$2" ] || fail "$1 has the wrong content: $out"
}

LEFT=(/n/one.txt /s/two.txt)        # stay on shard-2
RIGHT=(/t/three.txt /x/four.txt)    # move to shard-3
for f in "${LEFT[@]}" "${RIGHT[@]}"; do put "$f" "content of $f" || fail "put $f"; done
pass "wrote ${#LEFT[@]} files below /t and ${#RIGHT[@]} at or above it"

# Writes into the moving range while the split runs. Each must succeed: the
# client retries while the range is frozen.
WRITES=12
docker exec -d "$CLIENT" sh -c "
    rm -f /tmp/live.done
    for i in \$(seq 1 $WRITES); do
        printf 'live %s' \$i > /tmp/live.txt
        ${CLI[*]} put /tmp/live.txt /x/live-\$i.txt >/tmp/live-\$i.log 2>&1 || echo \$i >> /tmp/live.failed
        sleep 0.5
    done
    touch /tmp/live.done"
sleep 1

out=$(docker exec "$CLIENT" "${CLI[@]}" split /t) || fail "split /t failed"
echo "$out"
echo "$out" | grep -q "moving \[/t, end) from shard-2 to shard-3" || fail "unexpected split: $out"

for i in $(seq 1 90); do
    ranges=$(curl -s https://localhost:8080/shards | jq -c '.ranges')
    decision=$(curl -s https://localhost:8080/shards | jq -r '.splits[0].decision')
    s2=$(curl -s https://localhost:8091/shards | jq -c '.self')
    s3=$(curl -s https://localhost:8093/shards | jq -c '.self')
    if [ "$decision" = "Committed" ] && [ "$(echo "$s2" | jq -r .outgoing)" = null ] &&
        [ "$(echo "$s3" | jq -r .incoming)" = null ]; then
        break
    fi
    [ "$decision" = "Aborted" ] && fail "the split was aborted"
    [ "$i" -eq 90 ] && fail "the split did not finish in 90s"
    sleep 1
done
[ "$ranges" = '{"":"shard-1","/m":"shard-2","/t":"shard-3"}' ] || fail "unexpected ranges: $ranges"
owned() { echo "$1" | jq -c '[.owned[] | [.start, .end]]'; } # [[start, end or null], ...]
[ "$(owned "$s2")" = '[["/m","/t"]]' ] || fail "shard-2 owns $(owned "$s2")"
[ "$(owned "$s3")" = '[["/t",null]]' ] || fail "shard-3 owns $(owned "$s3")"
pass "split committed: shard-2 owns [/m, /t), shard-3 owns [/t, end)"

for i in $(seq 1 60); do
    docker exec "$CLIENT" test -f /tmp/live.done && break
    [ "$i" -eq 60 ] && fail "the writes during the split did not finish"
    sleep 1
done
if docker exec "$CLIENT" test -f /tmp/live.failed; then
    for i in $(docker exec "$CLIENT" cat /tmp/live.failed); do docker exec "$CLIENT" cat "/tmp/live-$i.log"; done
    fail "writes during the split failed: $(docker exec "$CLIENT" cat /tmp/live.failed | paste -sd' ')"
fi
pass "all $WRITES writes during the split succeeded"

for f in "${LEFT[@]}" "${RIGHT[@]}"; do check "$f" "content of $f"; done
for i in $(seq 1 $WRITES); do check "/x/live-$i.txt" "live $i"; done
pass "every file reads back intact"

n2=$(curl -s https://localhost:8091/shards | jq .self.file_count)
n3=$(curl -s https://localhost:8093/shards | jq .self.file_count)
[ "$n2" -eq "${#LEFT[@]}" ] || fail "shard-2 holds $n2 files, expected ${#LEFT[@]}"
[ "$n3" -eq $((${#RIGHT[@]} + WRITES)) ] || fail "shard-3 holds $n3 files, expected $((${#RIGHT[@]} + WRITES))"
pass "shard-2 holds $n2 files, shard-3 holds $n3"

put /p/after.txt "after p" || fail "write to shard-2 after the split"
put /y/after.txt "after y" || fail "write to shard-3 after the split"
check /p/after.txt "after p"
check /y/after.txt "after y"
[ "$(curl -s https://localhost:8093/shards | jq .self.file_count)" -eq $((n3 + 1)) ] ||
    fail "the write to /y did not go to shard-3"
pass "writes on both sides of /t succeed after the split"

echo "✅ Shard split test passed"
