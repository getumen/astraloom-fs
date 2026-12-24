#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

ENDPOINT="http://localhost:9000"


aws_cmd() {
    aws --endpoint-url "$ENDPOINT" --no-verify-ssl "$@"
}

source "$SCRIPT_DIR/lib/common.sh"

cleanup() {
    docker compose down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "=== SSE-S3 Integration Test ==="

docker compose down -v >/dev/null 2>&1 || true
docker compose up -d --no-build
wait_s3_ready "$ENDPOINT"
wait_default_cluster

# Create bucket
aws_cmd s3 mb s3://sse-test-bucket

CONTENT="secret-data-$(date +%s)"
TMPFILE=$(mktemp)
echo "$CONTENT" > "$TMPFILE"

echo "Uploading with SSE-S3..."
aws_cmd s3 cp "$TMPFILE" s3://sse-test-bucket/sse-obj.txt \
    --sse AES256

echo "Downloading and verifying content..."
OUTFILE=$(mktemp)
aws_cmd s3 cp s3://sse-test-bucket/sse-obj.txt "$OUTFILE"
RESULT=$(cat "$OUTFILE")
EXPECTED=$(cat "$TMPFILE")
if [ "$RESULT" != "$EXPECTED" ]; then
    echo "FAIL: content mismatch."
    echo "  Expected: $EXPECTED"
    echo "  Got:      $RESULT"
    exit 1
fi
echo "✓ Content matches after SSE round-trip"

# Encryption at rest: the plaintext must not appear in any ChunkServer's block files.
# Positive control: a file written directly through the DFS client (bypassing the S3
# gateway, which encrypts every object when a master key is set) must be found in
# plaintext, which proves the scan actually covers where blocks are stored.
CHUNKSERVERS="dfs-chunkserver1 dfs-chunkserver2 dfs-chunkserver-extra dfs-chunkserver-extra2"
found_on_disk() {
    local needle=$1 cs
    for cs in $CHUNKSERVERS; do
        if docker exec "$cs" grep -rqF "$needle" /data 2>/dev/null; then
            return 0
        fi
    done
    return 1
}
PLAIN_CONTENT="plain-control-$(date +%s)-$$"
docker exec dfs-chunkserver1 sh -c \
    "printf '%s\n' '$PLAIN_CONTENT' > /tmp/plain-control.txt && /app/dfs_cli put /tmp/plain-control.txt /sse-plain-control.txt" \
    >/dev/null 2>&1 || { echo "FAIL: could not write the plaintext control file"; exit 1; }
sleep 2
if ! found_on_disk "$PLAIN_CONTENT"; then
    echo "FAIL: control object not found in plaintext on any ChunkServer; the at-rest scan is not looking at block storage"
    exit 1
fi
echo "✓ Control: unencrypted object is visible on disk"
if found_on_disk "$CONTENT"; then
    echo "FAIL: SSE object stored in plaintext on a ChunkServer"
    exit 1
fi
echo "✓ SSE object is not stored in plaintext"

echo "Verifying SSE response header..."
HEAD_RESP=$(aws_cmd s3api head-object --bucket sse-test-bucket --key sse-obj.txt)
if echo "$HEAD_RESP" | grep -q "AES256"; then
    echo "✓ x-amz-server-side-encryption: AES256 present in HeadObject response"
else
    echo "FAIL: x-amz-server-side-encryption: AES256 missing from HeadObject response"
    echo "$HEAD_RESP"
    exit 1
fi

echo "Testing overwrite (SSE preserved)..."
NEW_CONTENT="updated-content-$(date +%s)"
echo "$NEW_CONTENT" > "$TMPFILE"
aws_cmd s3 cp "$TMPFILE" s3://sse-test-bucket/sse-obj.txt --sse AES256
aws_cmd s3 cp s3://sse-test-bucket/sse-obj.txt "$OUTFILE"
RESULT=$(cat "$OUTFILE")
EXPECTED="$NEW_CONTENT"
if [ "$RESULT" != "$NEW_CONTENT" ]; then
    echo "FAIL: overwrite content mismatch."
    echo "  Expected: $NEW_CONTENT"
    echo "  Got:      $RESULT"
    exit 1
fi
echo "✓ Overwrite with SSE works"

echo "Testing default encryption (no SSE header)..."
DEFAULT_CONTENT="default-sse-$(date +%s)-$$"
echo "$DEFAULT_CONTENT" > "$TMPFILE"
PUT_HEADERS=$(aws_cmd s3api put-object --bucket sse-test-bucket --key default-obj.txt --body "$TMPFILE")
if ! echo "$PUT_HEADERS" | grep -q "AES256"; then
    echo "FAIL: PutObject without SSE header did not report ServerSideEncryption AES256"
    echo "$PUT_HEADERS"
    exit 1
fi
aws_cmd s3 cp s3://sse-test-bucket/default-obj.txt "$OUTFILE"
[ "$(cat "$OUTFILE")" = "$DEFAULT_CONTENT" ] || { echo "FAIL: default-SSE object content mismatch"; exit 1; }
if ! aws_cmd s3api head-object --bucket sse-test-bucket --key default-obj.txt | grep -q "AES256"; then
    echo "FAIL: HeadObject of a plain PUT lacks AES256"
    exit 1
fi
sleep 1
if found_on_disk "$DEFAULT_CONTENT"; then
    echo "FAIL: a PUT without SSE header is stored in plaintext"
    exit 1
fi
echo "✓ PutObject without an SSE header is encrypted"

aws_cmd s3api copy-object --bucket sse-test-bucket --key default-copy.txt \
    --copy-source sse-test-bucket/default-obj.txt | grep -q "ETag" || { echo "FAIL: CopyObject"; exit 1; }
aws_cmd s3api head-object --bucket sse-test-bucket --key default-copy.txt | grep -q "AES256" \
    || { echo "FAIL: copy is not encrypted"; exit 1; }
echo "✓ CopyObject result is encrypted"

# What is stored for one object is not served as another one.
CLI=(docker exec dfs-chunkserver1 /app/dfs_cli)
"${CLI[@]}" rename /sse-test-bucket/default-copy.txt /sse-test-bucket/moved.txt >/dev/null
if aws_cmd s3api get-object --bucket sse-test-bucket --key moved.txt "$OUTFILE" >/dev/null 2>&1; then
    echo "FAIL: an object's stored data is served under another name"
    exit 1
fi
"${CLI[@]}" rename /sse-test-bucket/moved.txt /sse-test-bucket/default-copy.txt >/dev/null
aws_cmd s3api get-object --bucket sse-test-bucket --key default-copy.txt "$OUTFILE" >/dev/null
[ "$(cat "$OUTFILE")" = "$DEFAULT_CONTENT" ] || { echo "FAIL: the object moved back differs"; exit 1; }
echo "✓ Stored data is bound to its object"

MP_FILE=$(mktemp)
# 6,750,000 random bytes are exactly 9,000,000 base64 bytes; no pipe stage closes early under pipefail.
head -c 6750000 /dev/urandom | base64 -w0 > "$MP_FILE"
aws_cmd s3 cp "$MP_FILE" s3://sse-test-bucket/default-mp.bin --cli-read-timeout 0 >/dev/null
aws_cmd s3api head-object --bucket sse-test-bucket --key default-mp.bin | grep -q "AES256" \
    || { echo "FAIL: multipart object is not encrypted"; exit 1; }
aws_cmd s3 cp s3://sse-test-bucket/default-mp.bin "$OUTFILE" >/dev/null
cmp -s "$MP_FILE" "$OUTFILE" || { echo "FAIL: multipart round trip mismatch"; exit 1; }
rm -f "$MP_FILE"
echo "✓ Multipart object is encrypted and reads back"

# Cleanup
aws_cmd s3 rm s3://sse-test-bucket/sse-obj.txt 2>/dev/null || true
aws_cmd s3 rb s3://sse-test-bucket --force 2>/dev/null || true
rm -f "$TMPFILE" "$OUTFILE"

echo "=== SSE TEST PASSED ==="
