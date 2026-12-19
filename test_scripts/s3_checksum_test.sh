#!/bin/bash
# S3 additional checksums (x-amz-checksum-*) through boto3 and the AWS CLI,
# over HTTPS with SigV4 authentication on, so the SDKs send their checksums
# as aws-chunked trailers as they do against S3.
set -e
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

COMPOSE="docker compose -f docker-compose.yml -f test_scripts/compose/s3-auth.override.yml -f test_scripts/compose/s3-https.override.yml"
S3_ENDPOINT="https://localhost:9000"
S3_CA_BUNDLE="$CERTS_DIR/s3-https.crt"
export S3_ENDPOINT S3_CA_BUNDLE
export AWS_ACCESS_KEY_ID=testaccesskey
export AWS_SECRET_ACCESS_KEY=testsecretkey0123456789
export AWS_DEFAULT_REGION=us-east-1
# No profile of the user's may change the CLI's defaults.
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null

python3 -c "import boto3, botocore, awscrt" || {
    echo "Error: boto3, botocore and awscrt are needed: pip install -r test_scripts/requirements.txt"
    exit 1
}
command -v aws >/dev/null || { echo "Error: the aws CLI is needed"; exit 1; }

# A self-signed certificate for the S3 port (certs/ is gitignored).
if [ ! -f "$S3_CA_BUNDLE" ]; then
    openssl req -x509 -nodes -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
        -keyout "$CERTS_DIR/s3-https.key" -out "$S3_CA_BUNDLE" -days 365 -subj "/CN=localhost" \
        -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" 2>/dev/null
    chmod 600 "$CERTS_DIR/s3-https.key"
fi

cleanup() {
    $COMPOSE down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

$COMPOSE down -v >/dev/null 2>&1 || true
$COMPOSE up -d --no-build
CURL_CA_BUNDLE="$S3_CA_BUNDLE" wait_s3_ready "$S3_ENDPOINT"
wait_default_cluster

if ! python3 test_scripts/s3_checksum_test.py; then
    echo "--- S3 Server Logs ---"
    $COMPOSE logs --tail 50 s3-server
    exit 1
fi
