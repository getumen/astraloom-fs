#!/bin/bash
# A Master that leads ranges, and does not hear the ChunkServers of one rack,
# leaves the copies there in place (docs/finding_masters.md, "What a Master may
# do about a server that it does not hear"): no block loses its second rack.
#
# Master 4 comes in on a network that rack b is not on. When it leads ranges, the
# servers of rack b are silent for it, and live for the other Masters.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"
source "$(dirname "$0")/lib/gateway.sh"
cd "$(dirname "$0")/.."

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1" >&2; exit 1; }

export RANGE_SPLIT_BYTES=3000 HEAL_INTERVAL_SECS=3 HEAL_SETTLE_SECS=5 NODE_DEAD_SECS=300
# Without the rule the test must fail: RACK_FLAGS="" $0
export RACK_FLAGS="${RACK_FLAGS---survive-rack-loss}"
COMPOSE="docker compose --profile fourth -f docker-compose.yml -f test_scripts/compose/silent-rack.override.yml"
source test_scripts/lib/masters.sh
trap remove_extra EXIT
CLI=(docker exec dfs-chunkserver1 /app/dfs_cli) # in rack a
RACK_B=dfs-chunkserver-extra2                  # the only one there

# The files whose blocks have no copy in rack b.
one_rack() {
    local f shown
    for f in $FILES; do
        shown=$("${CLI[@]}" inspect "$f" 2>/dev/null) || fail "inspect $f"
        [[ "$shown" == *Locations=*"$RACK_B:"* ]] || echo "$f"
    done
}

echo "=== Silent rack test ==="
remove_extra
$COMPOSE build master4 >/dev/null 2>&1
$COMPOSE up -d --no-build --force-recreate $($COMPOSE config --services | grep -v -e master4 -e s3-server)
docker exec dfs-chunkserver1 sh -c 'echo content > /tmp/f'
for i in $(seq 1 60); do
    "${CLI[@]}" put /tmp/f /seed >/dev/null 2>&1 && break
    [ "$i" -lt 60 ] || fail "no write succeeded within a minute"
    sleep 1
done
sleep 10 # all ChunkServers have reported
FILES=$(seq -f "/dir%02g/file" 1 40)
for f in $FILES; do "${CLI[@]}" put /tmp/f "$f" >/dev/null 2>&1 || fail "put $f"; done
for _ in $(seq 1 60); do
    n=$(for m in 1 2 3; do led_by "dfs-master$m"; done | grep -c . || true)
    [ "$n" -ge 4 ] && [ -z "$(one_rack)" ] && break
    sleep 1
done
[ "$n" -ge 4 ] || fail "only $n ranges"
[ -z "$(one_rack)" ] || fail "without a copy in rack b before anything happened: $(one_rack)"
pass "$n ranges; every block has a copy in rack b"

docker network create "$SIDE" >/dev/null
for m in 1 2 3; do docker network connect --alias "master$m" "$SIDE" "dfs-master$m"; done
for c in dfs-chunkserver1 dfs-chunkserver2 dfs-chunkserver-extra; do docker network connect "$SIDE" "$c"; done
$COMPOSE up --no-start --no-build --no-deps master4 >/dev/null 2>&1
docker network disconnect "$NETWORK" dfs-master4
docker network connect --alias master4 "$SIDE" dfs-master4
docker start dfs-master4 >/dev/null
"${CLI[@]}" drain 1 >/dev/null 2>&1 || fail "drain 1"
MEMBERS=2,3,4 wait_members "$n" dfs-master2 dfs-master3 dfs-master4 || fail "node 4 did not take over"
if docker exec "$RACK_B" curl -ks -m 3 https://dfs-master4:8080/health >/dev/null 2>&1; then
    fail "rack b reaches Master 4"
fi

# Elections, until Master 4 leads some of the ranges. The Masters share the
# leading among themselves, so it gets no more than its part.
lead=0
for i in $(seq 1 40); do
    lead=$(led_by dfs-master4 | grep -c . || true)
    [ "$lead" -ge 2 ] && break
    m=dfs-master$((2 + i % 2))
    docker pause "$m" >/dev/null && sleep 4 && docker unpause "$m" >/dev/null
    sleep 2
done
[ "$lead" -ge 2 ] || fail "Master 4 leads only $lead of $n ranges"
# Its healer has settled, and has looked at the blocks several times.
for _ in $(seq 1 10); do
    sleep 3
    gone=$(one_rack)
    [ -z "$gone" ] || fail "no copy in rack b any more:\n$gone"
done
lead=$(led_by dfs-master4 | grep -c . || true)
[ "$lead" -ge 1 ] || fail "Master 4 leads nothing any more"
pass "Master 4 led ranges without hearing rack b, and every block kept its copy there"
echo "✅ Silent rack test passed"
