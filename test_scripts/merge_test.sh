#!/bin/bash
# Ranges that have become small merge again (docs/multi_raft.md): files make the
# metadata split, most of them are deleted, and the ranges merge while clients
# work, whose history has to be linearizable.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"
cd "$(dirname "$0")/.."

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

export RANGE_SPLIT_BYTES=8000 HEAL_INTERVAL_SECS=3 HEAL_SETTLE_SECS=5
export VERSION_KEEP_SECS=0 GC_GRACE_SECS=1 GC_INTERVAL_SECS=1
CLIENT=dfs-chunkserver-extra # any container with dfs_cli
CLI=(docker exec "$CLIENT" /app/dfs_cli --config-servers config-server:50050)
trap 'docker compose down -v >/dev/null 2>&1 || true' EXIT

# How many ranges there are, by who leads them.
count() {
    local port
    for port in 8081 8091 8101; do
        curl -fsS -m 3 "https://localhost:$port/raft/state" 2>/dev/null |
            jq -r '.ranges[] | select(.leads) | .range' || true
    done | sort -u | wc -l
}

echo "=== Merge test ==="
docker compose down -v >/dev/null 2>&1 || true
docker compose up -d --no-build --force-recreate
docker exec "$CLIENT" sh -c 'echo seed > /tmp/f'
for i in $(seq 1 60); do
    "${CLI[@]}" put /tmp/f /seed >/dev/null 2>&1 && break
    [ "$i" -lt 60 ] || fail "no write succeeded within a minute"
    sleep 1
done
for i in $(seq -w 1 90); do
    docker exec "$CLIENT" sh -c "echo content-$i > /tmp/f"
    "${CLI[@]}" put /tmp/f "/dir$((10#$i % 9))/file$i" >/dev/null 2>&1 || fail "put $i"
done
most=0
for _ in $(seq 1 60); do
    most=$(count)
    [ "$most" -ge 4 ] && break
    sleep 1
done
[ "$most" -ge 4 ] || fail "only $most ranges after 90 files"
pass "the metadata split into $most ranges"

"${CLI[@]}" workload --ops 400 --clients 5 --key-space 4 --rename-ratio 0.3 \
    --history /tmp/h.jsonl >/dev/null 2>&1 &
workload=$!
for i in $(seq -w 1 90); do
    [ $((10#$i % 30)) -eq 0 ] || "${CLI[@]}" delete "/dir$((10#$i % 9))/file$i" >/dev/null 2>&1 || fail "delete $i"
done
wait $workload || fail "the workload failed"
checked=$("${CLI[@]}" check-history /tmp/h.jsonl 2>&1) || true
[[ "$checked" == *PASSED* ]] || fail "not linearizable: $checked"
pass "the history of the clients is linearizable"

left=$most
for _ in $(seq 1 120); do
    left=$(count)
    [ "$left" -ge 1 ] && [ "$left" -le 2 ] && break
    sleep 1
done
[ "$left" -ge 1 ] && [ "$left" -le 2 ] || fail "still $left ranges of $most"
[[ "$(docker logs dfs-master1 2>&1; docker logs dfs-master2 2>&1; docker logs dfs-master3 2>&1)" == *"Merging range"* ]] ||
    fail "no Master says that it merges a range"
pass "$left ranges are left"
for i in 30 60 90; do
    "${CLI[@]}" get "/dir$((i % 9))/file$i" /tmp/got >/dev/null 2>&1 || fail "file$i cannot be read"
    [ "$(docker exec "$CLIENT" cat /tmp/got)" = "content-$i" ] || fail "file$i is another one"
done
docker restart dfs-master1 dfs-master2 dfs-master3 >/dev/null
for _ in $(seq 1 60); do
    [ "$("${CLI[@]}" ls 2>/dev/null | grep -c '^/dir')" -eq 3 ] && break
    sleep 1
done
[ "$("${CLI[@]}" ls 2>/dev/null | grep -c '^/dir')" -eq 3 ] || fail "files are missing after a restart"
pass "the files that were kept are there, also after a restart"
echo "✅ Merge test passed"
