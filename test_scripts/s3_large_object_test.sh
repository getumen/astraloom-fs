#!/bin/bash
# Objects and parts larger than one block: the gateway runs with 1 MiB
# blocks, so every object here spans several blocks; one PUT is larger than
# a gRPC message (100 MiB).
set -e
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

S3_ENDPOINT="http://localhost:9000"
export S3_ENDPOINT AWS_ACCESS_KEY_ID=dummy AWS_SECRET_ACCESS_KEY=dummy AWS_DEFAULT_REGION=us-east-1
export S3_BLOCK_SIZE_BYTES=1048576

cleanup() {
    docker compose down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker compose down -v >/dev/null 2>&1 || true
docker compose up -d --no-build
wait_s3_ready "$S3_ENDPOINT"
wait_default_cluster

if ! python3 test_scripts/s3_large_object_test.py; then
    echo "--- S3 Server Logs ---"
    docker compose logs --tail 50 s3-server
    exit 1
fi
