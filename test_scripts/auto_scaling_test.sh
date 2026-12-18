#!/bin/bash
# Automatic shard split is off by default.
#
# The Master runs with a split threshold far below the load (2 RPS) but without
# --auto-split. Hot load must not split the shard, and files before, under and
# after the hot prefix must read back intact. The automatic split itself is
# tested by auto_sharding_split_test.sh.
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
COMPOSE="docker compose -f docker-compose.auto-scaling.yml"
source test_scripts/lib/auto_scaling.sh
trap '$COMPOSE down -v >/dev/null 2>&1 || true' EXIT

echo "=== Automatic shard split disabled by default ==="
start_auto_scaling_cluster
# grep captured logs: with pipefail, `docker logs | grep -q` fails when grep
# exits on the first match and docker logs gets SIGPIPE.
grep -q "Automatic shard split disabled" <<< "$(docker logs dfs-master-test 2>&1)" ||
    fail "the Master did not report automatic splits as disabled"
pass "the Master reports automatic splits as disabled"

put_files
check_files "before load"

echo "Hot load on /hot/ for 20s (split threshold 2 RPS)..."
hot_load 20
sleep 12 # longer than the split cooldown and one detector cycle

if grep -q "Triggering shard split" <<< "$(docker logs dfs-master-test 2>&1)"; then
    fail "the Master tried to split without --auto-split"
fi
[ "$(range_count)" -eq 1 ] || fail "range count changed to $(range_count)"
pass "no split under load; still one range"
check_files "after load"

echo "✅ Automatic split disabled test passed"
