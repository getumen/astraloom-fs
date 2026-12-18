#!/bin/bash
set -e
source "$(dirname "$0")/lib/tls.sh"

# Functional tests of S3 authentication and authorization: OIDC, STS
# (AssumeRoleWithWebIdentity), SigV4 with temporary credentials and the
# policy engine. See test_scripts/iam_credential_test.py.
#
# Requires:
#   - Python 3.8+ with test_scripts/requirements.txt installed
#   - cargo (the S3 gateway is built and started locally)
#   - no Metaserver: SigV4, STS and policy evaluation run without a backend

cd "$(dirname "$0")/.."
SCRIPT_DIR="$(pwd)"

# Kill any stale processes on the ports used by this test (mock OIDC: 18080, S3: 19000 and 19001)
source "$SCRIPT_DIR/test_scripts/lib/common.sh"
for _port in 18080 19000 19001; do free_port $_port; done

echo "========================================"
echo " S3 authentication and authorization tests"
echo "========================================"
echo ""

# 1. Check Python dependencies
echo "[PREP] Checking Python dependencies..."
python3 -c "import jwt; import cryptography" || {
    echo "Error: pyjwt/cryptography not installed. Run: pip install -r test_scripts/requirements.txt"
    exit 1
}

# 2. Build
echo "[PREP] Building project..."
cargo build -p s3-server

# 3. Run tests
echo ""
echo "[RUN] Starting functional tests..."
echo ""
python3 test_scripts/iam_credential_test.py
EXIT_CODE=$?

exit $EXIT_CODE
