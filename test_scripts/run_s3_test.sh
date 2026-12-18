#!/bin/bash
# S3 gateway integration test (boto3 API coverage) plus presigned URL checks.
# Runs against the default cluster with SigV4 authentication ENABLED, so signatures
# (including presigned URLs) are really verified.
set -e
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

COMPOSE="docker compose -f docker-compose.yml -f test_scripts/compose/s3-auth.override.yml"
S3_ENDPOINT="http://localhost:9000"
export S3_ENDPOINT
export AWS_ACCESS_KEY_ID=testaccesskey
export AWS_SECRET_ACCESS_KEY=testsecretkey0123456789
export AWS_REGION=us-east-1
export AWS_DEFAULT_REGION=us-east-1

echo "=== S3 Integration Test Runner ==="

python3 -c "import boto3, botocore" || {
    echo "Error: boto3/botocore not installed. Run: pip install -r test_scripts/requirements.txt"
    exit 1
}

cleanup() {
    $COMPOSE down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

# 1. Start cluster
echo "Starting cluster (S3 auth enabled)..."
$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d --no-build
wait_s3_ready "$S3_ENDPOINT"
wait_default_cluster

# 2. boto3 API coverage
echo "Running Integration Test..."
if ! python3 test_scripts/s3_integration_test.py; then
    echo "=== TEST FAILED ==="
    echo "--- S3 Server Logs ---"
    $COMPOSE logs --tail 100 s3-server
    exit 1
fi

# 3. Presigned URL Test
echo ""
echo "=== Presigned URL Test ==="

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'
pass() { echo -e "${GREEN}✓ $1${NC}"; }
fail() { echo -e "${RED}✗ $1${NC}"; exit 1; }

PRESIGN_BUCKET="presign-test-bucket"
PRESIGN_KEY="presign-test-object.txt"
PRESIGN_CONTENT="Hello from presigned URL test"
DFS_CLI="./target/release/dfs_cli"

# Always (re)build so a stale binary is never tested; a no-op when up to date.
cargo build -p dfs-client --release --bin dfs_cli

aws_cmd() { aws --endpoint-url "$S3_ENDPOINT" "$@"; }

# 3a. Create bucket and object with signed requests
aws_cmd s3 mb "s3://$PRESIGN_BUCKET"
printf '%s' "$PRESIGN_CONTENT" | aws_cmd s3 cp - "s3://$PRESIGN_BUCKET/$PRESIGN_KEY"
pass "Object uploaded to s3://$PRESIGN_BUCKET/$PRESIGN_KEY"

# 3b. Unsigned access must be rejected (auth is really on)
STATUS=$(curl -s -o /dev/null -w '%{http_code}' "$S3_ENDPOINT/$PRESIGN_BUCKET/$PRESIGN_KEY")
[ "$STATUS" = "403" ] || fail "Unsigned GET returned HTTP $STATUS (expected 403)"
pass "Unsigned GET rejected (403)"

# 3c. Presigned GET works without auth headers
PRESIGNED_GET_URL=$("$DFS_CLI" presign "s3://$PRESIGN_BUCKET/$PRESIGN_KEY" --method GET --expires 300)
[ -n "$PRESIGNED_GET_URL" ] || fail "Empty presigned GET URL"
DOWNLOADED_CONTENT=$(curl -sf "$PRESIGNED_GET_URL") || fail "Presigned GET failed"
[ "$DOWNLOADED_CONTENT" = "$PRESIGN_CONTENT" ] || fail "Presigned GET returned '$DOWNLOADED_CONTENT'"
pass "Presigned GET returned correct content"

# 3d. A tampered signature must be rejected (flip the first hex digit of the signature)
TAMPERED_URL=$(python3 -c '
import sys, re
url = sys.argv[1]
m = re.search(r"X-Amz-Signature=([0-9a-f])", url)
flipped = "0" if m.group(1) != "0" else "1"
print(url[:m.start(1)] + flipped + url[m.end(1):])
' "$PRESIGNED_GET_URL")
STATUS=$(curl -s -o /dev/null -w '%{http_code}' "$TAMPERED_URL")
[ "$STATUS" = "403" ] || fail "Tampered presigned URL returned HTTP $STATUS (expected 403)"
pass "Tampered presigned URL rejected (403)"

# 3e. Presigned DELETE
PRESIGNED_DELETE_URL=$("$DFS_CLI" presign "s3://$PRESIGN_BUCKET/$PRESIGN_KEY" --method DELETE --expires 300)
STATUS=$(curl -s -o /dev/null -w '%{http_code}' -X DELETE "$PRESIGNED_DELETE_URL")
if [ "$STATUS" != "204" ] && [ "$STATUS" != "200" ]; then
    fail "Presigned DELETE returned HTTP $STATUS"
fi
pass "Presigned DELETE succeeded (HTTP $STATUS)"

# 3f. Object is gone: a valid presigned GET now returns 404
STATUS=$(curl -s -o /dev/null -w '%{http_code}' "$PRESIGNED_GET_URL")
[ "$STATUS" = "404" ] || fail "GET after DELETE returned HTTP $STATUS (expected 404)"
pass "Object not found after DELETE (404)"

echo "=== TEST PASSED ==="
