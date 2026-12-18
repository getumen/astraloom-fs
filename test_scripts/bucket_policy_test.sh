#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

ENDPOINT="http://localhost:9000"

# Authentication is enabled via the s3-auth overlay so policies are enforced.
COMPOSE="docker compose -f docker-compose.yml -f test_scripts/compose/s3-auth.override.yml"
export AWS_ACCESS_KEY_ID=testaccesskey
export AWS_SECRET_ACCESS_KEY=testsecretkey0123456789
export AWS_DEFAULT_REGION=us-east-1

aws_cmd() {
    aws --endpoint-url "$ENDPOINT" --no-verify-ssl "$@"
}

cleanup() {
    echo "🧹 Cleaning up Docker cluster..."
    $COMPOSE down -v 2>/dev/null || true
}
trap cleanup EXIT

echo "=== Bucket Policy Integration Test ==="

source "$SCRIPT_DIR/lib/common.sh"

# Start cluster
echo "🚀 Starting cluster (S3 auth enabled)..."
$COMPOSE down -v 2>/dev/null || true
$COMPOSE up -d --no-build
wait_s3_ready "$ENDPOINT"
wait_default_cluster

# Sanity: auth must really be on, otherwise policy checks below prove nothing.
if aws --endpoint-url "$ENDPOINT" s3 ls --no-sign-request >/dev/null 2>&1; then
    echo "FAIL: anonymous request accepted; S3 auth is not enabled"
    exit 1
fi
echo "✓ Anonymous requests are rejected (auth enabled)"

BUCKET="policy-test-bucket-$$"

# Create bucket
aws_cmd s3 mb "s3://${BUCKET}"
echo "✓ Bucket created: ${BUCKET}"

# Upload a test object
echo "test-content" | aws_cmd s3 cp - "s3://${BUCKET}/test-obj.txt"
echo "✓ Test object uploaded"

# --- Test 1: GET on non-existent policy returns NoSuchBucketPolicy ---
echo ""
echo "Test 1: GET non-existent policy"
STATUS=$(aws_cmd s3api get-bucket-policy --bucket "${BUCKET}" 2>&1 || true)
if echo "$STATUS" | grep -q "NoSuchBucketPolicy"; then
    echo "✓ NoSuchBucketPolicy returned"
else
    echo "FAIL: unexpected response: $STATUS"; exit 1
fi

# --- Test 2: PUT a valid bucket policy ---
echo ""
echo "Test 2: PUT bucket policy (Deny DeleteObject)"
POLICY=$(cat <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:DeleteObject",
      "Resource": "arn:dfs:s3:::${BUCKET}/*"
    }
  ]
}
EOF
)
echo "$POLICY" > /tmp/bucket_policy_$$.json
aws_cmd s3api put-bucket-policy --bucket "${BUCKET}" --policy file:///tmp/bucket_policy_$$.json
echo "✓ Bucket policy PUT succeeded"

# --- Test 3: GET the policy back ---
echo ""
echo "Test 3: GET bucket policy"
RETRIEVED=$(aws_cmd s3api get-bucket-policy --bucket "${BUCKET}" 2>/dev/null || true)
if echo "$RETRIEVED" | grep -q "Deny"; then
    echo "✓ Policy retrieved and contains Deny statement"
else
    echo "FAIL: policy not retrieved correctly: $RETRIEVED"; exit 1
fi

# --- Test 3b: the Deny policy is enforced ---
echo ""
echo "Test 3b: DeleteObject denied by policy"
if OUT=$(aws_cmd s3 rm "s3://${BUCKET}/test-obj.txt" 2>&1); then
    echo "FAIL: DeleteObject succeeded despite Deny policy"; exit 1
fi
if echo "$OUT" | grep -q "AccessDenied\|403"; then
    echo "✓ DeleteObject denied (AccessDenied)"
else
    echo "FAIL: DeleteObject failed for an unexpected reason: $OUT"; exit 1
fi
aws_cmd s3 ls "s3://${BUCKET}/test-obj.txt" | grep -q "test-obj.txt" || { echo "FAIL: object gone after denied delete"; exit 1; }
echo "✓ Object still present"

# --- Test 4: DELETE the policy ---
echo ""
echo "Test 4: DELETE bucket policy"
aws_cmd s3api delete-bucket-policy --bucket "${BUCKET}"
echo "✓ Bucket policy deleted"

# --- Test 5: GET after DELETE returns NoSuchBucketPolicy ---
echo ""
echo "Test 5: GET after DELETE"
STATUS=$(aws_cmd s3api get-bucket-policy --bucket "${BUCKET}" 2>&1 || true)
if echo "$STATUS" | grep -q "NoSuchBucketPolicy"; then
    echo "✓ NoSuchBucketPolicy after delete"
else
    echo "FAIL: unexpected response after delete: $STATUS"; exit 1
fi

# --- Test 6: PUT malformed JSON returns error ---
echo ""
echo "Test 6: PUT malformed policy JSON"
STATUS=$(aws_cmd s3api put-bucket-policy --bucket "${BUCKET}" --policy 'not-valid-json' 2>&1 || true)
if echo "$STATUS" | grep -qE "MalformedPolicy|InvalidArgument"; then
    echo "✓ Malformed policy rejected"
else
    echo "FAIL: expected MalformedPolicy/InvalidArgument for malformed JSON: $STATUS"; exit 1
fi

# --- Test 7: without the policy, DeleteObject is allowed again ---
echo ""
echo "Test 7: DeleteObject allowed after policy removal"
aws_cmd s3 rm "s3://${BUCKET}/test-obj.txt"
echo "✓ DeleteObject succeeded without policy"

rm -f /tmp/bucket_policy_$$.json

echo ""
echo "=== BUCKET POLICY TEST PASSED ==="
