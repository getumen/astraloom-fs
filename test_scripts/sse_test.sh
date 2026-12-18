#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

ENDPOINT="http://localhost:9000"

export AWS_ACCESS_KEY_ID=dummy
export AWS_SECRET_ACCESS_KEY=dummy
export AWS_DEFAULT_REGION=us-east-1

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
CHUNKSERVERS="dfs-chunkserver1-shard1 dfs-chunkserver1-shard2 dfs-chunkserver-extra dfs-chunkserver-extra2"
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
docker exec dfs-chunkserver1-shard1 sh -c \
    "printf '%s\n' '$PLAIN_CONTENT' > /tmp/plain-control.txt && /app/dfs_cli --config-servers config-server:50050 put /tmp/plain-control.txt /sse-plain-control.txt" \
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

# Cleanup
aws_cmd s3 rm s3://sse-test-bucket/sse-obj.txt 2>/dev/null || true
aws_cmd s3 rb s3://sse-test-bucket --force 2>/dev/null || true
rm -f "$TMPFILE" "$OUTFILE"

echo "=== SSE TEST PASSED ==="
