#!/bin/bash
# Deleting the blocks of discarded versions (formal/tla/BlockGc.tla). The
# Masters run with a 5 s grace period, a 2 s GC interval and a 5 s limit on
# uncompleted single writes; see
# block_gc_test.py for the checks.
set -e
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

S3_ENDPOINT="http://localhost:9000"
export S3_ENDPOINT AWS_ACCESS_KEY_ID=dummy AWS_SECRET_ACCESS_KEY=dummy AWS_DEFAULT_REGION=us-east-1
export GC_GRACE_SECS=5 GC_INTERVAL_SECS=2 STAGED_WRITE_TTL_SECS=5
# Versions that were replaced are not kept, or their blocks would be, too.
export VERSION_KEEP_SECS=0

cleanup() {
    docker compose down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker compose down -v >/dev/null 2>&1 || true
docker compose up -d --no-build
wait_s3_ready "$S3_ENDPOINT"
wait_default_cluster

if ! python3 test_scripts/block_gc_test.py; then
    echo "--- Master Logs ---"
    docker compose logs --tail 50 master1
    exit 1
fi
