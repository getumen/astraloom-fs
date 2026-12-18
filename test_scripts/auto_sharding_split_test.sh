#!/bin/bash
# Automatic shard split (--auto-split).
#
# One shard owns every path and a standby shard waits. Hot load on /hot/ must
# make the Master split at the hot prefix and move [/hot/, end) to the standby,
# and files before, under and after the hot prefix must still read back
# intact, the moved ones from the standby shard.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
COMPOSE="docker compose -f docker-compose.auto-scaling.yml -f test_scripts/compose/auto-sharding.override.yml"
source test_scripts/lib/auto_scaling.sh
trap '$COMPOSE down -v >/dev/null 2>&1 || true' EXIT

echo "=== Automatic shard split ==="
$COMPOSE build standby-master >/dev/null # same image as the Master (cached)
start_auto_scaling_cluster
put_files
check_files "before the split"

echo "Hot load on /hot/ for 20s..."
hot_load 20
for _ in $(seq 1 60); do
    [ "$(curl -s https://localhost:8090/shards | jq -r '.splits[0].decision // empty')" = Committed ] &&
        [ "$(curl -s https://localhost:8093/shards | jq -r .self.incoming)" = null ] && break
    sleep 1
done
ranges=$(curl -s https://localhost:8090/shards | jq -c .ranges)
[ "$ranges" = '{"":"shard-1","/hot/":"shard-2"}' ] || fail "the shard did not split at /hot/: $ranges"
pass "the shard split at /hot/: $ranges"
check_files "after the split"
n=$(curl -s https://localhost:8093/shards | jq .self.file_count)
[ "$n" -eq 2 ] || fail "the standby shard holds $n files, expected 2 (/hot/keep.txt, /zzz-after/keep.txt)"
pass "the standby shard holds the 2 files at or after /hot/"

echo "✅ Automatic shard split test passed"
