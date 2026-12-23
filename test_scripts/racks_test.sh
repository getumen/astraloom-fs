#!/bin/bash
# The replicas of ranges spread over racks (docs/multi_raft.md): three Masters
# are in two racks, and when one in a third rack comes, every range gets a
# replica in each. Evening out alone would leave some ranges on both Masters
# of the first rack.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"
cd "$(dirname "$0")/.."

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

export RANGE_SPLIT_BYTES=3000
export MASTER1_RACK=${RACKS-a} MASTER2_RACK=${RACKS-a} MASTER3_RACK=${RACKS-b} MASTER4_RACK=${RACKS-c}
COMPOSE="docker compose --profile fourth"
CLIENT=dfs-chunkserver-extra # any container with dfs_cli
CLI=(docker exec "$CLIENT" /app/dfs_cli --config-servers config-server:50050)
trap '$COMPOSE down -v >/dev/null 2>&1 || true' EXIT

# "<range> <members>" for each range that a Master leads.
led() {
    local port
    for port in 8081 8091 8101 8111; do
        curl -fsS -m 3 "https://localhost:$port/raft/state" 2>/dev/null |
            jq -r '.ranges[] | select(.leads) | "\(.range) \(.members | sort | join(","))"' || true
    done
}

echo "=== Racks test ==="
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE build master4 >/dev/null 2>&1
$COMPOSE up -d --no-build --force-recreate $($COMPOSE config --services | grep -v master4)
docker exec "$CLIENT" sh -c 'echo content > /tmp/f'
for i in $(seq 1 60); do
    "${CLI[@]}" put /tmp/f /seed >/dev/null 2>&1 && break
    [ "$i" -lt 60 ] || fail "no write succeeded within a minute"
    sleep 1
done
for i in $(seq -w 1 40); do
    "${CLI[@]}" put /tmp/f "/dir$((10#$i % 5))/file$i" >/dev/null 2>&1 || fail "put $i"
done
n=0
for _ in $(seq 1 60); do
    n=$(led | wc -l)
    [ "$n" -ge 4 ] && break
    sleep 1
done
[ "$n" -ge 4 ] || fail "only $n ranges after 41 files"
pass "$n ranges on Masters in two racks"

$COMPOSE up -d --no-build --no-deps master4 >/dev/null 2>&1
spread=""
for _ in $(seq 1 180); do
    now=$(led)
    apart=$(echo "$now" | grep -cE ' (1|2),3,4$' || true)
    total=$(echo "$now" | grep -c . || true)
    if [ "$total" -ge "$n" ] && [ "$total" -eq "$apart" ]; then
        spread=1
        break
    fi
    sleep 1
done
[ -n "$spread" ] || fail "ranges with two replicas in one rack:\n$now"
pass "all $total ranges have a replica in each of the three racks"
[[ "$("${CLI[@]}" nodes 2>/dev/null)" == *'rack "c"'* ]] || fail "dfs_cli nodes does not show the racks"
[ "$("${CLI[@]}" ls 2>/dev/null | grep -c '^/')" -eq 41 ] || fail "files are missing after the moves"
echo "✅ Racks test passed"
