#!/bin/bash
# Rename within one shard of the sharded cluster.
#
# The default layout gives ["", /m) to shard-1, so /file1.txt and
# /file1-renamed.txt are both on shard-1. After the rename the new path must
# read back the content, the old path must be gone, and shard-1 must still
# hold the one file (no cross-shard move to shard-2). A rename onto a file that
# exists is refused, and leaves both.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

COMPOSE="docker compose -f docker-compose.shards.yml"
CLI=(/app/dfs_cli --config-servers config-server:50050)
CLIENT=dfs-master1-shard1
trap '$COMPOSE down -v >/dev/null 2>&1 || true' EXIT

echo "=== Same-shard rename test ==="
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d --no-build --force-recreate
wait_shards_cluster
ranges=$(curl -s https://localhost:8080/shards | jq -c .ranges)
[ "$ranges" = '{"":"shard-1","/m":"shard-2"}' ] || fail "unexpected layout: $ranges"

file_count() { curl -s "https://localhost:$1/shards" | jq .self.file_count; }

docker exec "$CLIENT" sh -c "echo 'Content of file1' > /tmp/file1.txt"
docker exec "$CLIENT" "${CLI[@]}" put /tmp/file1.txt /file1.txt >/dev/null
[ "$(file_count 8081)" -eq 1 ] || fail "shard-1 holds $(file_count 8081) files after the upload, expected 1"
pass "/file1.txt is on shard-1"

docker exec "$CLIENT" "${CLI[@]}" rename /file1.txt /file1-renamed.txt
docker exec "$CLIENT" "${CLI[@]}" get /file1-renamed.txt /tmp/out.txt >/dev/null ||
    fail "/file1-renamed.txt is unreadable"
[ "$(docker exec "$CLIENT" cat /tmp/out.txt)" = "Content of file1" ] || fail "content mismatch"
pass "the new path reads back the content"

if out=$(docker exec "$CLIENT" "${CLI[@]}" get /file1.txt /tmp/gone.txt 2>&1); then
    fail "the old path is still readable"
fi
echo "$out" | grep -qi "not found" || fail "unexpected error for the old path: $out"
pass "the old path is gone"

[ "$(file_count 8081)" -eq 1 ] || fail "shard-1 holds $(file_count 8081) files, expected 1"
[ "$(file_count 8091)" -eq 0 ] || fail "shard-2 holds $(file_count 8091) files, expected 0"
pass "the file stayed on shard-1"

docker exec "$CLIENT" sh -c "echo 'Content of file2' > /tmp/file2.txt"
docker exec "$CLIENT" "${CLI[@]}" put /tmp/file2.txt /file2.txt >/dev/null
if out=$(docker exec "$CLIENT" "${CLI[@]}" rename /file2.txt /file1-renamed.txt 2>&1); then
    fail "a rename replaced an existing file"
fi
echo "$out" | grep -q "already exists" || fail "unexpected error for the existing destination: $out"
for want in "/file1-renamed.txt:Content of file1" "/file2.txt:Content of file2"; do
    docker exec "$CLIENT" "${CLI[@]}" get "${want%%:*}" /tmp/kept.txt >/dev/null || fail "${want%%:*} is gone"
    [ "$(docker exec "$CLIENT" cat /tmp/kept.txt)" = "${want#*:}" ] || fail "${want%%:*} has other content"
done
pass "a rename onto an existing file is refused, and both are kept"

echo "✅ Same-shard rename test passed"
