#!/bin/bash
# S3 authentication and authorization against a real cluster: what the gateway
# needs to start, access keys with rights per bucket, OIDC, STS
# (AssumeRoleWithWebIdentity), role and bucket policies, and what a signature
# has to cover. See iam_credential_test.py and s3_keys_test.py.
set -eu
source "$(dirname "$0")/lib/tls.sh"
cd "$(dirname "$0")/.."
source test_scripts/lib/common.sh

python3 -c "import jwt; import cryptography" || {
    echo "Error: pyjwt/cryptography not installed. Run: pip install -r test_scripts/requirements.txt"
    exit 1
}
free_port 18080 # the mock OIDC provider

S3_TEST_DIR="$(mktemp -d)"
STS_SIGNING_KEY="$(openssl rand -hex 32)"
export S3_TEST_DIR STS_SIGNING_KEY OIDC_ISSUER_URL="http://host.docker.internal:18080"
python3 test_scripts/iam_credential_test.py --write-config "$S3_TEST_DIR"
COMPOSE="docker compose -f docker-compose.yml -f test_scripts/compose/s3-iam.override.yml"

cleanup() {
    $COMPOSE down -v >/dev/null 2>&1 || true
    rm -rf "$S3_TEST_DIR"
}
trap cleanup EXIT
$COMPOSE down -v >/dev/null 2>&1 || true

# The gateway does not start with settings that would let in more, or fewer,
# than was meant: $1 is in its last words, the rest are its settings.
refuses() {
    local want=$1 out rc=0
    shift
    out=$(timeout 30 docker compose run --rm --no-deps -T "$@" s3-server 2>&1) || rc=$?
    if [ "$rc" -eq 0 ] || [ "$rc" -eq 124 ] || ! grep -q "$want" <<<"$out"; then
        echo "FAIL: expected the gateway to refuse to start ($want), got $rc:"
        tail -5 <<<"$out"
        failed=1
    else
        echo "✓ The gateway does not start: $want"
    fi
}
failed=
refuses "set S3_ACCESS_KEY" -e S3_ACCESS_KEY= -e S3_SECRET_KEY=
refuses "belong together" -e S3_SECRET_KEY=
refuses "has to be true or false" -e S3_AUTH_ENABLED=no
refuses "S3_KEYS_FILE" -e S3_KEYS_FILE=/none
refuses "IAM_CONFIG_PATH" -e IAM_CONFIG_PATH=/none
refuses "STS_SIGNING_KEY" -e STS_SIGNING_KEY=short
refuses "S3_DOMAINS" -e S3_DOMAINS=http://s3.test

$COMPOSE up -d --no-build
wait_s3_ready
wait_default_cluster
if ! python3 test_scripts/iam_credential_test.py; then
    $COMPOSE logs --tail 60 s3-server
    exit 1
fi
[ -z "$failed" ]
