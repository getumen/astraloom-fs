#!/usr/bin/env python3
"""
Functional tests of S3 authentication and authorization

Covers OIDC, STS, the policy engine and the auth middleware.

Test cases:
  [OIDC]
    TC-01: AssumeRoleWithWebIdentity succeeds with a valid JWT
    TC-02: an expired JWT is refused
    TC-03: a JWT with a bad signature is refused
    TC-04: a JWT for another audience is refused
  [STS]
    TC-05: a SigV4 request with STS temporary credentials succeeds
    TC-06: an expired session token is refused
    TC-07: a tampered session token is refused
    TC-08: a missing RoleArn or WebIdentityToken is an error
  [Policy engine]
    TC-09: an operation on an allowed bucket succeeds
    TC-10: an operation on a bucket that is not allowed is refused
    TC-11: an action that is not allowed (DeleteObject) is refused
    TC-12: AssumeRole is refused to a user outside the trust policy's groups
  [Middleware]
    TC-13: static (administrator) credentials skip authorization
    TC-14: an unknown access key is refused
  [Keys and requests] s3_keys_test.py

run_iam_credential_test.sh starts the cluster, whose gateway has the files that
`--write-config DIR` makes, and reaches the mock OIDC provider of this process.
"""

import base64
import hashlib
import hmac
import http.server
import json
import os
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import s3_keys_test

# --- Mock OIDC Provider ---

try:
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.hazmat.primitives import serialization
    import jwt as pyjwt
except ImportError:
    print("ERROR: pip install pyjwt cryptography")
    sys.exit(1)

MOCK_OIDC_PORT = 18080
S3_PORT = 9000
MOCK_ISSUER = os.environ["OIDC_ISSUER_URL"]
CLIENT_ID = "test-client"
S3_REGION = "us-east-1"
ADMIN_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
ADMIN_SECRET_KEY = os.environ["S3_SECRET_KEY"]

# RSA keypair for the mock OIDC
_private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
_public_key = _private_key.public_key()


def _to_base64url(n: int) -> str:
    b = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return base64.urlsafe_b64encode(b).decode("utf-8").rstrip("=")


def _jwks():
    nums = _public_key.public_numbers()
    return {
        "keys": [
            {
                "kty": "RSA",
                "kid": "test-kid",
                "use": "sig",
                "alg": "RS256",
                "n": _to_base64url(nums.n),
                "e": _to_base64url(nums.e),
            }
        ]
    }


class _MockOidcHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass  # suppress logs

    def do_GET(self):
        if self.path == "/.well-known/openid-configuration":
            body = json.dumps({"issuer": MOCK_ISSUER, "jwks_uri": f"{MOCK_ISSUER}/jwks"})
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body.encode())
        elif self.path == "/jwks":
            body = json.dumps(_jwks())
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body.encode())
        else:
            self.send_response(404)
            self.end_headers()


def generate_jwt(sub="user-1", groups=None, aud=CLIENT_ID, iss=MOCK_ISSUER,
                 exp_offset=3600, key=_private_key):
    """Generate a valid JWT. exp_offset < 0 means expired."""
    now = int(time.time())
    payload = {
        "sub": sub,
        "aud": aud,
        "iss": iss,
        "iat": now,
        "exp": now + exp_offset,
        "groups": groups or [],
    }
    return pyjwt.encode(payload, key, algorithm="RS256", headers={"kid": "test-kid"})


# --- SigV4 helper (minimal) ---

def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _get_signature_key(secret: str, date: str, region: str, service: str) -> bytes:
    k = _sign(("AWS4" + secret).encode("utf-8"), date)
    k = _sign(k, region)
    k = _sign(k, service)
    k = _sign(k, "aws4_request")
    return k


AUTH_ERROR_CODES = (
    "AccessDenied", "AuthorizationHeaderMalformed", "ExpiredToken", "InvalidAccessKeyId",
    "InvalidTokenId", "RequestTimeTooSkewed", "SignatureDoesNotMatch",
)


def auth_passed(status, body):
    """True if the request got past authentication/authorization.

    It may fail later, e.g. if there is no such bucket. Auth failures are 400/401/403
    or carry an S3 auth error code in the body.
    """
    if status in (400, 401, 403):
        return False
    text = body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body)
    return not any(f"<Code>{c}</Code>" in text for c in AUTH_ERROR_CODES)


def sigv4_request(method, path, access_key, secret_key, session_token=None,
                  host="127.0.0.1", port=S3_PORT, body=b"", extra_headers=None):
    """Perform a SigV4-signed HTTP request and return (status, headers, body)."""
    now = datetime.now(timezone.utc)
    date_stamp = now.strftime("%Y%m%d")
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")

    headers_to_sign = {
        "host": f"{host}:{port}",
        "x-amz-date": amz_date,
        "x-amz-content-sha256": hashlib.sha256(body).hexdigest(),
    }
    if session_token:
        headers_to_sign["x-amz-security-token"] = session_token

    if extra_headers:
        headers_to_sign.update(extra_headers)

    signed_header_names = sorted(headers_to_sign.keys())
    signed_headers_str = ";".join(signed_header_names)

    canonical_headers = "".join(f"{k}:{headers_to_sign[k]}\n" for k in signed_header_names)
    payload_hash = hashlib.sha256(body).hexdigest()

    # no query string for simplicity
    canonical_request = f"{method}\n{path}\n\n{canonical_headers}\n{signed_headers_str}\n{payload_hash}"
    credential_scope = f"{date_stamp}/{S3_REGION}/s3/aws4_request"
    string_to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{hashlib.sha256(canonical_request.encode()).hexdigest()}"

    signing_key = _get_signature_key(secret_key, date_stamp, S3_REGION, "s3")
    signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    auth_header = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers_str}, Signature={signature}"
    )

    url = f"http://{host}:{port}{path}"
    req = urllib.request.Request(url, data=body if body else None, method=method)
    req.add_header("Authorization", auth_header)
    for k, v in headers_to_sign.items():
        req.add_header(k, v)

    try:
        resp = urllib.request.urlopen(req)
        return resp.status, dict(resp.headers), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode("utf-8", errors="replace")


def signed_put(path, signed_body, sent_body, chunk_size=None, tamper=None, drop_final=False,
               amz_date=None):
    """PUT `sent_body` with a SigV4 header signature over `signed_body`.

    With chunk_size, the body is sent aws-chunked
    (STREAMING-AWS4-HMAC-SHA256-PAYLOAD) with chunk signatures over
    `signed_body`'s chunks; tamper(i, chunk) may change chunk i after signing.
    Returns (status, error code).
    """
    now = datetime.now(timezone.utc)
    date_stamp = now.strftime("%Y%m%d")
    amz_date = amz_date or now.strftime("%Y%m%dT%H%M%SZ")
    host = f"127.0.0.1:{S3_PORT}"
    scope = f"{date_stamp}/{S3_REGION}/s3/aws4_request"
    streaming = chunk_size is not None
    payload_hash = ("STREAMING-AWS4-HMAC-SHA256-PAYLOAD" if streaming
                    else hashlib.sha256(signed_body).hexdigest())
    headers = {"host": host, "x-amz-date": amz_date, "x-amz-content-sha256": payload_hash}
    if streaming:
        headers["x-amz-decoded-content-length"] = str(len(signed_body))
        headers["content-encoding"] = "aws-chunked"
    names = sorted(headers)
    canonical = (f"PUT\n{path}\n\n" + "".join(f"{k}:{headers[k]}\n" for k in names)
                 + f"\n{';'.join(names)}\n{payload_hash}")
    string_to_sign = (f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
                      f"{hashlib.sha256(canonical.encode()).hexdigest()}")
    key = _get_signature_key(ADMIN_SECRET_KEY, date_stamp, S3_REGION, "s3")
    signature = hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()
    if streaming:
        chunks = [signed_body[i:i + chunk_size] for i in range(0, len(signed_body), chunk_size)]
        if not drop_final:
            chunks.append(b"")
        body, prev = b"", signature
        for i, chunk in enumerate(chunks):
            to_sign = (f"AWS4-HMAC-SHA256-PAYLOAD\n{amz_date}\n{scope}\n{prev}\n"
                       f"{hashlib.sha256(b'').hexdigest()}\n{hashlib.sha256(chunk).hexdigest()}")
            prev = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
            if tamper:
                chunk = tamper(i, chunk)
            body += f"{len(chunk):x};chunk-signature={prev}\r\n".encode() + chunk + b"\r\n"
        sent_body = body
    req = urllib.request.Request(f"http://{host}{path}", data=sent_body, method="PUT")
    req.add_header("Authorization", f"AWS4-HMAC-SHA256 Credential={ADMIN_ACCESS_KEY}/{scope}, "
                                    f"SignedHeaders={';'.join(names)}, Signature={signature}")
    for k, v in headers.items():
        req.add_header(k, v)
    try:
        resp = urllib.request.urlopen(req)
        return resp.status, ""
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        code = body.split("<Code>")[1].split("</Code>")[0] if "<Code>" in body else ""
        return e.code, code


def sts_assume_role(jwt_token, role_arn, duration=3600):
    """Call AssumeRoleWithWebIdentity and return parsed credentials or error."""
    params = urllib.parse.urlencode({
        "Action": "AssumeRoleWithWebIdentity",
        "RoleArn": role_arn,
        "RoleSessionName": "test-session",
        "WebIdentityToken": jwt_token,
        "DurationSeconds": str(duration),
    })
    url = f"http://127.0.0.1:{S3_PORT}/?{params}"
    try:
        resp = urllib.request.urlopen(url)
        body = resp.read().decode()
        return resp.status, body
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        return e.code, body


def extract_creds(xml_body):
    """Rough XML parsing to extract credentials from STS response."""
    import re
    ak = re.search(r"<AccessKeyId>(.*?)</AccessKeyId>", xml_body)
    sk = re.search(r"<SecretAccessKey>(.*?)</SecretAccessKey>", xml_body)
    st = re.search(r"<SessionToken>(.*?)</SessionToken>", xml_body)
    exp = re.search(r"<Expiration>(.*?)</Expiration>", xml_body)
    if ak and sk and st:
        return {
            "AccessKeyId": ak.group(1),
            "SecretAccessKey": sk.group(1),
            "SessionToken": st.group(1),
            "Expiration": exp.group(1) if exp else "",
        }
    return None


# --- Test Infrastructure ---

class TestResult:
    def __init__(self):
        self.passed = 0
        self.failed = 0
        self.errors = []

    def ok(self, name):
        self.passed += 1
        print(f"  ✅ PASS: {name}")

    def fail(self, name, reason=""):
        self.failed += 1
        self.errors.append((name, reason))
        print(f"  ❌ FAIL: {name} — {reason}")

    def summary(self):
        total = self.passed + self.failed
        print(f"\n{'='*60}")
        print(f"Results: {self.passed}/{total} passed, {self.failed} failed")
        if self.errors:
            print("Failures:")
            for name, reason in self.errors:
                print(f"  - {name}: {reason}")
        print(f"{'='*60}")
        return self.failed == 0


# --- IAM Config ---

IAM_CONFIG = {
    "Roles": [
        {
            "RoleName": "tenant-a-role",
            "Arn": "arn:dfs:iam:::role/tenant-a-role",
            "AssumeRolePolicyDocument": {
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": "sts:AssumeRoleWithWebIdentity",
                        "Condition": {
                            "ForAnyValue:StringEquals": {
                                "OIDC_ISSUER:groups": ["tenant-a"]
                            }
                        },
                    }
                ]
            },
            "Policies": [
                {
                    "PolicyName": "TenantAPolicy",
                    "PolicyDocument": {
                        "Statement": [
                            {
                                "Effect": "Allow",
                                "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
                                "Resource": ["arn:dfs:s3:::tenant-a-*"],
                            }
                        ]
                    },
                }
            ],
        }
    ]
}
IAM_CONFIG["Roles"] += s3_keys_test.ROLES


# --- Main ---

def main():
    results = TestResult()

    # 2. Start Mock OIDC server
    print("[SETUP] Starting Mock OIDC Server...")
    mock_server = http.server.ThreadingHTTPServer(("0.0.0.0", MOCK_OIDC_PORT), _MockOidcHandler)
    mock_thread = threading.Thread(target=mock_server.serve_forever, daemon=True)
    mock_thread.start()
    time.sleep(0.5)

    try:
        # First, while the gateway has not seen the administrator's key.
        s3_keys_test.signing_keys(results)

        # ================================================================
        # OIDC
        # ================================================================
        print("=" * 60)
        print("[Phase 1] OIDC Validation Tests")
        print("=" * 60)

        # TC-01: AssumeRoleWithWebIdentity succeeds with a valid JWT
        token_ok = generate_jwt(sub="user-1", groups=["tenant-a"])
        status, body = sts_assume_role(token_ok, "arn:dfs:iam:::role/tenant-a-role")
        if status == 200 and "<AccessKeyId>" in body:
            results.ok("TC-01: Valid JWT → AssumeRole succeeds")
        else:
            results.fail("TC-01: Valid JWT → AssumeRole succeeds", f"status={status}, body={body[:200]}")

        # TC-02: an expired JWT is refused (leeway is 60s, so use -120s)
        token_expired = generate_jwt(sub="user-1", groups=["tenant-a"], exp_offset=-120)
        status, body = sts_assume_role(token_expired, "arn:dfs:iam:::role/tenant-a-role")
        if status == 403:
            results.ok("TC-02: Expired JWT → Rejected (403)")
        else:
            results.fail("TC-02: Expired JWT → Rejected (403)", f"status={status}")

        # TC-03: a JWT with a bad signature is refused
        bad_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        token_bad_sig = generate_jwt(sub="user-1", groups=["tenant-a"], key=bad_key)
        status, body = sts_assume_role(token_bad_sig, "arn:dfs:iam:::role/tenant-a-role")
        if status == 403:
            results.ok("TC-03: Invalid signature JWT → Rejected (403)")
        else:
            results.fail("TC-03: Invalid signature JWT → Rejected (403)", f"status={status}")

        # TC-04: a JWT for another audience is refused
        token_bad_aud = generate_jwt(sub="user-1", groups=["tenant-a"], aud="wrong-client")
        status, body = sts_assume_role(token_bad_aud, "arn:dfs:iam:::role/tenant-a-role")
        if status == 403:
            results.ok("TC-04: Wrong audience JWT → Rejected (403)")
        else:
            results.fail("TC-04: Wrong audience JWT → Rejected (403)", f"status={status}")

        # ================================================================
        # STS
        # ================================================================
        print()
        print("=" * 60)
        print("[Phase 2] STS Token Tests")
        print("=" * 60)

        # TC-05: a SigV4 request with STS temporary credentials succeeds
        token_ok = generate_jwt(sub="user-1", groups=["tenant-a"])
        status, body = sts_assume_role(token_ok, "arn:dfs:iam:::role/tenant-a-role")
        creds = extract_creds(body) if status == 200 else None
        if creds:
            # Use temp creds for an authenticated request on allowed resource
            st, _, resp_body = sigv4_request(
                "GET", "/tenant-a-bucket",
                creds["AccessKeyId"], creds["SecretAccessKey"],
                session_token=creds["SessionToken"],
            )
            # There is no such bucket; auth must have passed.
            if auth_passed(st, resp_body):
                results.ok("TC-05: STS creds → SigV4 auth passes")
            else:
                results.fail("TC-05: STS creds → SigV4 auth passes", f"status={st}, body={resp_body[:200]}")
        else:
            results.fail("TC-05: STS creds → SigV4 auth passes", "Could not obtain STS creds")

        # TC-06: an expired session token is refused
        # Generate a token with 1-second duration, then wait
        token_short = generate_jwt(sub="user-1", groups=["tenant-a"])
        status, body = sts_assume_role(token_short, "arn:dfs:iam:::role/tenant-a-role", duration=1)
        creds_short = extract_creds(body) if status == 200 else None
        if creds_short:
            time.sleep(2)  # wait for expiration
            st, _, resp_body = sigv4_request(
                "GET", "/",
                creds_short["AccessKeyId"], creds_short["SecretAccessKey"],
                session_token=creds_short["SessionToken"],
            )
            if st == 403:
                results.ok("TC-06: Expired SessionToken → Rejected (403)")
            else:
                results.fail("TC-06: Expired SessionToken → Rejected (403)", f"status={st}")
        else:
            results.fail("TC-06: Expired SessionToken → Rejected (403)", "Could not obtain STS creds")

        # TC-07: a tampered session token is refused
        if creds:
            tampered_token = creds["SessionToken"][:-4] + "XXXX"
            st, _, _ = sigv4_request(
                "GET", "/",
                creds["AccessKeyId"], creds["SecretAccessKey"],
                session_token=tampered_token,
            )
            if st == 403:
                results.ok("TC-07: Tampered SessionToken → Rejected (403)")
            else:
                results.fail("TC-07: Tampered SessionToken → Rejected (403)", f"status={st}")
        else:
            results.fail("TC-07: Tampered SessionToken → Rejected (403)", "No creds available")

        # TC-08: a missing RoleArn or WebIdentityToken is an error
        # Missing RoleArn
        params_no_role = urllib.parse.urlencode({
            "Action": "AssumeRoleWithWebIdentity",
            "WebIdentityToken": token_ok,
        })
        try:
            resp = urllib.request.urlopen(f"http://127.0.0.1:{S3_PORT}/?{params_no_role}")
            st = resp.status
        except urllib.error.HTTPError as e:
            st = e.code
        if st == 400:
            results.ok("TC-08: Missing RoleArn → 400 Bad Request")
        else:
            results.fail("TC-08: Missing RoleArn → 400 Bad Request", f"status={st}")

        # ================================================================
        # Policy engine
        # ================================================================
        print()
        print("=" * 60)
        print("[Phase 3] Policy Engine Tests")
        print("=" * 60)

        # Get valid creds for tenant-a
        token_a = generate_jwt(sub="user-1", groups=["tenant-a"])
        status, body = sts_assume_role(token_a, "arn:dfs:iam:::role/tenant-a-role")
        creds_a = extract_creds(body) if status == 200 else None

        if creds_a:
            # TC-09: an operation on an allowed bucket succeeds
            st, _, body_a = sigv4_request(
                "GET", "/tenant-a-bucket",
                creds_a["AccessKeyId"], creds_a["SecretAccessKey"],
                session_token=creds_a["SessionToken"],
            )
            # There is no such bucket; auth must have passed.
            if auth_passed(st, body_a):
                results.ok("TC-09: Allowed bucket access → not denied")
            else:
                results.fail("TC-09: Allowed bucket access → not denied", f"status={st}")

            # TC-10: an operation on a bucket that is not allowed is refused
            st, _, _ = sigv4_request(
                "GET", "/other-bucket",
                creds_a["AccessKeyId"], creds_a["SecretAccessKey"],
                session_token=creds_a["SessionToken"],
            )
            if st == 403:
                results.ok("TC-10: Unauthorized bucket → denied (403)")
            else:
                results.fail("TC-10: Unauthorized bucket → denied (403)", f"status={st}")

            # TC-11: an action that is not allowed (DELETE) is refused
            st, _, _ = sigv4_request(
                "DELETE", "/tenant-a-bucket/file.txt",
                creds_a["AccessKeyId"], creds_a["SecretAccessKey"],
                session_token=creds_a["SessionToken"],
            )
            if st == 403:
                results.ok("TC-11: Unauthorized action (DELETE) → denied (403)")
            else:
                results.fail("TC-11: Unauthorized action (DELETE) → denied (403)", f"status={st}")

            # TC-20/21: a copy also needs s3:GetObject on its source.
            for name, source, allowed in [
                ("TC-20: a copy from a bucket the role cannot read is refused",
                 "/other-bucket/secret", False),
                ("TC-21: a copy from a bucket the role can read passes authorization",
                 "/tenant-a-bucket/src", True),
            ]:
                st, _, body_c = sigv4_request(
                    "PUT", "/tenant-a-bucket/copy",
                    creds_a["AccessKeyId"], creds_a["SecretAccessKey"],
                    session_token=creds_a["SessionToken"],
                    extra_headers={"x-amz-copy-source": source},
                )
                if (auth_passed(st, body_c) if allowed else st == 403):
                    results.ok(name)
                else:
                    results.fail(name, f"status={st}")
        else:
            results.fail("TC-09: Allowed bucket access", "No creds")
            results.fail("TC-10: Unauthorized bucket", "No creds")
            results.fail("TC-11: Unauthorized action", "No creds")

        # TC-12: AssumeRole is refused to a user outside the trust policy's groups
        token_no_group = generate_jwt(sub="user-2", groups=["other-group"])
        status, body = sts_assume_role(token_no_group, "arn:dfs:iam:::role/tenant-a-role")
        if status == 403:
            results.ok("TC-12: Wrong group → AssumeRole denied (403)")
        else:
            results.fail("TC-12: Wrong group → AssumeRole denied (403)", f"status={status}")

        # ================================================================
        # Middleware
        # ================================================================
        print()
        print("=" * 60)
        print("[Middleware Integration] Tests")
        print("=" * 60)

        # TC-13: static (administrator) credentials skip authorization
        st, _, body_admin = sigv4_request(
            "GET", "/any-bucket",
            ADMIN_ACCESS_KEY, ADMIN_SECRET_KEY,
        )
        # There is no such bucket; auth must have passed.
        if auth_passed(st, body_admin):
            results.ok("TC-13: Admin static creds → full access")
        else:
            results.fail("TC-13: Admin static creds → full access", f"status={st}")

        # TC-14: an unknown access key is refused
        st, _, _ = sigv4_request(
            "GET", "/",
            "INVALID_KEY", "INVALID_SECRET",
        )
        if st == 403:
            results.ok("TC-14: Invalid static creds → denied (403)")
        else:
            results.fail("TC-14: Invalid static creds → denied (403)", f"status={st}")

        # The body: SigV4 signs only its hash, or the seed of its chunk signatures.
        # CreateBucket (PUT /body) reads its body at once; s3_integration_test.py
        # covers the body checks of a PutObject, which streams it.
        data = b"0123456789" * 1000
        payload_cases = [
            ("TC-15: a body that is not the signed one is refused",
             signed_put("/body", data, data[:-1] + b"X"), (400, "XAmzContentSHA256Mismatch")),
            ("TC-16: a signed aws-chunked body passes authentication",
             signed_put("/body", data, None, chunk_size=4096), None),
            ("TC-17: a changed chunk of an aws-chunked body is refused",
             signed_put("/body", data, None, chunk_size=4096,
                        tamper=lambda i, c: c[:-1] + b"X" if i == 1 else c),
             (403, "SignatureDoesNotMatch")),
            ("TC-18: an aws-chunked body without its final chunk is refused",
             signed_put("/body", data, None, chunk_size=4096, drop_final=True),
             (400, "IncompleteBody")),
            ("TC-19: a request time that does not parse is refused",
             signed_put("/body", data, data, amz_date="yesterday"), (403, "AccessDenied")),
        ]
        # TC-23: a CORS preflight carries no signature; it is answered by the
        # bucket's CORS rules (none here: AccessForbidden), not by SigV4.
        pre = urllib.request.Request(
            f"http://127.0.0.1:{S3_PORT}/body/k", method="OPTIONS",
            headers={"Origin": "https://app.example.com", "Access-Control-Request-Method": "GET"})
        try:
            urllib.request.urlopen(pre)
            pre_st, pre_body = 200, ""
        except urllib.error.HTTPError as e:
            pre_st, pre_body = e.code, e.read().decode("utf-8", errors="replace")
        name = "TC-23: a CORS preflight is not refused for lacking a signature"
        if pre_st == 403 and "<Code>AccessForbidden</Code>" in pre_body:
            results.ok(name)
        else:
            results.fail(name, f"status={pre_st} body={pre_body[:120]}")

        for name, (st, code), expected in payload_cases:
            if expected is None:
                ok = st not in (400, 401, 403)
            else:
                ok = (st, code) == expected
            if ok:
                results.ok(name)
            else:
                results.fail(name, f"status={st} code={code}")

        s3_keys_test.keys(results)
        s3_keys_test.requests(results)
        s3_keys_test.hosts(results)
    finally:
        mock_server.shutdown()

    # Summary
    success = results.summary()
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--write-config"]:
        for name, content in [("iam.json", IAM_CONFIG), ("keys.json", s3_keys_test.KEYS)]:
            with open(os.path.join(sys.argv[2], name), "w") as f:
                json.dump(content, f)
    else:
        main()
