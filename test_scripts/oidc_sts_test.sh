#!/bin/bash
set -e
source "$(dirname "$0")/lib/tls.sh"

# Change to project root
cd "$(dirname "$0")/.."

source "test_scripts/lib/common.sh"

# Cleanup function
cleanup() {
    echo "Cleaning up..."
    [ ! -z "$S3_PID" ] && kill $S3_PID 2>/dev/null || true
    [ ! -z "$MOCK_PID" ] && kill $MOCK_PID 2>/dev/null || true
    rm -f /tmp/iam_config.json /tmp/hello.txt
    # Kill any remaining processes on our ports (skip SSH to avoid breaking Lima's Docker socket forwarding)
    for _port in 8085 9000; do free_port $_port; done
}

trap cleanup EXIT

# Start with a clean slate
echo "Cleaning up previous state..."
cleanup

echo "=== OIDC & STS E2E Test ==="

# 1. Check Python dependencies (mock OIDC server and token generation)
python3 -c "import jwt, cryptography, boto3" || {
    echo "Error: pyjwt/cryptography/boto3 not installed. Run: pip install -r test_scripts/requirements.txt"
    exit 1
}

OIDC_PORT=8085
# 2. Start Mock OIDC Server
echo "Starting Mock OIDC Server on port $OIDC_PORT..."
OIDC_PORT=$OIDC_PORT python3 test_scripts/mock_oidc.py &
MOCK_PID=$!

# Wait for mock to start
for i in $(seq 1 30); do
    nc -z 127.0.0.1 "$OIDC_PORT" 2>/dev/null && break
    [ "$i" -eq 30 ] && { echo "Error: mock OIDC server did not start"; exit 1; }
    sleep 0.5
done

# 3. Prepare IAM Config
cat <<EOF > /tmp/iam_config.json
{
  "Roles": [
    {
      "RoleName": "tenant-a-role",
      "Arn": "arn:dfs:iam:::role/tenant-a-role",
      "AssumeRolePolicyDocument": {
        "Statement": [
          {
            "Effect": "Allow",
            "Principal": { "Federated": "http://localhost:$OIDC_PORT" },
            "Action": "sts:AssumeRoleWithWebIdentity",
            "Condition": {
              "ForAnyValue:StringEquals": {
                "OIDC_ISSUER:groups": ["tenant-a"]
              }
            }
          }
        ]
      },
      "Policies": [
        {
          "PolicyName": "TenantAReadWrite",
          "PolicyDocument": {
            "Statement": [
              {
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
                "Resource": ["arn:dfs:s3:::tenant-a*"]
              }
            ]
          }
        }
      ]
    }
  ]
}
EOF

# 4. Start S3 Server with OIDC/STS enabled
echo "Starting S3 Server..."
cargo build -p s3-server
S3_AUTH_ENABLED=true \
OIDC_ISSUER_URL=http://localhost:$OIDC_PORT \
OIDC_CLIENT_ID=test-client \
STS_SIGNING_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff \
IAM_CONFIG_PATH=/tmp/iam_config.json \
S3_REGION=us-east-1 \
MASTER_ADDR=localhost:50051 \
DFS_TLS_CERT="$CERTS_DIR/client.crt" \
DFS_TLS_KEY="$CERTS_DIR/client.key" \
AUDIT_HMAC_SECRET=test_audit_hmac_secret_key_16bytes \
./target/debug/s3-server &
S3_PID=$!

# Wait for S3 server to start
wait_s3_ready http://localhost:9000

# 5. Generate JWT Token from the running OIDC server's /token endpoint
echo "Generating JWT Token from Mock OIDC..."
TOKEN=$(curl -s http://localhost:$OIDC_PORT/token)
echo "Token: ${TOKEN:0:20}..."

# 6. Call AssumeRoleWithWebIdentity (STS)
echo "Calling AssumeRoleWithWebIdentity..."
RESPONSE=$(curl -s "http://localhost:9000/?Action=AssumeRoleWithWebIdentity&DurationSeconds=3600&RoleArn=arn:dfs:iam:::role/tenant-a-role&RoleSessionName=test-session&WebIdentityToken=${TOKEN}")

# Extract credentials (simplistic regex for bash, normally use xmllint or similar)
AK=$(echo "$RESPONSE" | sed -n 's/.*<AccessKeyId>\(.*\)<\/AccessKeyId>.*/\1/p')
SK=$(echo "$RESPONSE" | sed -n 's/.*<SecretAccessKey>\(.*\)<\/SecretAccessKey>.*/\1/p')
ST=$(echo "$RESPONSE" | sed -n 's/.*<SessionToken>\(.*\)<\/SessionToken>.*/\1/p')

if [ -z "$AK" ] || [ -z "$SK" ] || [ -z "$ST" ]; then
    echo "Error: Failed to get STS credentials"
    echo "Response: $RESPONSE"
    exit 1
fi

echo "STS Credentials Acquired: $AK"

# 7. Verify STS credentials are valid by checking their format
echo "Verifying STS credentials format..."
if [[ ! "$AK" =~ ^ASIA ]]; then
    echo "Error: Access Key should start with 'ASIA' for temporary credentials"
    exit 1
fi

if [ ${#ST} -lt 50 ]; then
    echo "Error: SessionToken seems too short"
    exit 1
fi

echo "✓ STS credentials format validated"
echo "✓ AccessKeyId: $AK"
echo "✓ SessionToken length: ${#ST}"

# 8. The STS action skips authentication only on the STS endpoint ("/"):
# on a bucket or object path it is an ordinary, unsigned S3 request.
echo "Checking that the STS action does not bypass authentication elsewhere..."
for url in "http://localhost:9000/some-bucket" \
    "http://localhost:9000/some-bucket?Action=AssumeRoleWithWebIdentity" \
    "http://localhost:9000/some-bucket/key?Action=AssumeRoleWithWebIdentity&WebIdentityToken=${TOKEN}"; do
    code=$(curl -s -o /dev/null -w '%{http_code}' "$url")
    if [ "$code" != "403" ]; then
        echo "Error: unsigned request to $url returned $code, expected 403"
        exit 1
    fi
done
echo "✓ Unsigned S3 requests are rejected, with or without the STS action"


# This test validates the OIDC → STS → Credential issuance flow
echo ""
echo "Note: S3 operations (bucket creation, object uploads) require a running Master server."
echo "This test successfully validates:"
echo "  1. OIDC Discovery and JWKS retrieval"
echo "  2. JWT token generation and validation"
echo "  3. AssumeRoleWithWebIdentity (STS)"
echo "  4. Temporary credential issuance"

# 9. Test passed
echo "=== E2E TEST PASSED ==="
exit 0
