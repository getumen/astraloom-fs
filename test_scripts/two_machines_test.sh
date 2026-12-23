#!/bin/bash
# Two machines and nothing else (docs/two_machines.md): a Master on each, and
# writes that need copies on both. One machine is lost with all of its disks
# while clients write; the other goes on alone, and has every file whose write
# was acknowledged.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"
cd "$(dirname "$0")/.."

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

export TWO_FLAGS="${TWO_FLAGS---survive-rack-loss}"
COMPOSE="docker compose -f docker-compose.yml -f test_scripts/compose/two-machines.override.yml"
CLIENT=dfs-chunkserver-extra # on the machine that is left
CLI=(docker exec "$CLIENT" timeout 60 /app/dfs_cli --config-servers config-server:50050)
WORK=$(mktemp -d)
trap '$COMPOSE down -v >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT
put() { # name; its content is its name
    docker exec "$CLIENT" sh -c "echo content-$1 > /tmp/$1"
    "${CLI[@]}" put "/tmp/$1" "/f/$1" >/dev/null 2>&1
}

echo "=== Two machines test ==="
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d --no-build --force-recreate config-server master1 master2 \
    chunkserver1-shard1 chunkserver1-shard2 chunkserver-extra
for i in $(seq 1 60); do
    put first && break
    [ "$i" -lt 60 ] || fail "no write succeeded within a minute"
    sleep 1
done
echo first >>"$WORK/acknowledged"
pass "the cluster of two takes writes"

# Copies on one machine are not enough.
docker stop dfs-chunkserver-extra >/dev/null
sleep 1
docker exec dfs-chunkserver1-shard1 sh -c 'echo x > /tmp/x'
for _ in 1 2 3; do
    if docker exec dfs-chunkserver1-shard1 timeout 60 /app/dfs_cli --config-servers config-server:50050 \
        put /tmp/x /f/one-machine >/dev/null 2>&1; then
        fail "a write with copies on one machine was acknowledged"
    fi
    sleep 6
done
docker start dfs-chunkserver-extra >/dev/null
for i in $(seq 1 60); do
    put second && break
    [ "$i" -lt 60 ] || fail "no write after both machines were back"
    sleep 1
done
echo second >>"$WORK/acknowledged"
pass "a write waits for the second machine"

writer() {
    local i
    for i in $(seq 1 200); do
        [ -e "$WORK/stop" ] && break
        if put "w$1-$i"; then echo "w$1-$i" >>"$WORK/acknowledged"; fi
    done
}
for w in 1 2 3; do writer "$w" & done
sleep 12
docker kill dfs-master1 dfs-chunkserver1-shard1 dfs-chunkserver1-shard2 >/dev/null
touch "$WORK/stop"
wait
$COMPOSE rm -fsv master1 chunkserver1-shard1 chunkserver1-shard2 >/dev/null 2>&1
docker volume ls -q | grep -E "^$(basename "$PWD")_(master1|cs1|cs2)" | xargs docker volume rm >/dev/null
count=$(wc -l <"$WORK/acknowledged")
[ "$count" -ge 10 ] || fail "only $count writes were acknowledged before the loss"
pass "one machine is gone, after $count acknowledged writes"
if put alone; then fail "a write succeeded with one Master of two"; fi

docker stop dfs-master2 >/dev/null
said=$($COMPOSE run --rm --no-deps -T master2 $($COMPOSE config --format json | jq -r '.services.master2.command | join(" ")') --recover-alone 2>&1) ||
    fail "it does not recover: $said"
[[ "$said" == *"only member"* ]] || fail "unexpected: $said"
# Without a second machine new writes can have copies here only.
TWO_FLAGS="--min-write-replicas 1" $COMPOSE up -d --no-build --no-deps master2 >/dev/null 2>&1
for i in $(seq 1 60); do
    put after && break
    [ "$i" -lt 60 ] || fail "no write after the recovery"
    sleep 1
done
pass "the machine that is left takes writes again"
lost=0
while read -r name; do
    got=""
    if "${CLI[@]}" get "/f/$name" /tmp/got >/dev/null 2>&1; then got=$(docker exec "$CLIENT" cat /tmp/got); fi
    [ "$got" = "content-$name" ] || { echo "lost: $name ($got)"; lost=$((lost + 1)); }
done <"$WORK/acknowledged"
[ "$lost" -eq 0 ] || fail "$lost of $count acknowledged files are lost"
pass "all $count acknowledged files are there"
echo "✅ Two machines test passed"
