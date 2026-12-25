# S3 Signature Version 4 Authentication Specification

This document specifies how the S3 server of Rust Hadoop DFS verifies AWS Signature Version 4 (SigV4) requests.

---

## 1. Overview
The signing primitives live in `dfs-common` (`dfs/common/src/auth/`: `signing.rs`, `encoding.rs`, `cache.rs`, `presign.rs`, `chunked.rs`) and are applied to requests by the middleware in `s3-server` (`dfs/s3_server/src/auth_middleware.rs`).

### 1.1 Scope
- **Included**: header-signed requests (`Authorization: AWS4-HMAC-SHA256 ...`), presigned URLs (`X-Amz-Algorithm` query parameters), signing key derivation and caching, temporary credentials carried in a session token.
- **Excluded**: the `STREAMING-*-TRAILER` and `STREAMING-UNSIGNED-PAYLOAD-TRAILER` payload modes (refused with `501 NotImplemented`). How temporary credentials are issued (STS `AssumeRoleWithWebIdentity`) and how role and bucket policies are evaluated are described separately.

---

## 2. Request Normalization

### 2.1 Canonical URI
The canonical URI is the request path exactly as received, without decoding or re-encoding. S3 does not double-encode paths, so a client that encodes each path segment per RFC 3986 (unreserved characters `A-Z a-z 0-9 - . _ ~` kept, everything else `%XX` with uppercase hex, `/` between segments kept) produces the same string the server uses. If the host names the bucket (`S3_DOMAINS`), the path is still the one received, without the bucket; which one it is, is signed with the header `host`.

`uri_encode` in `encoding.rs` implements these rules; it is used when generating presigned URLs (`dfs_cli`), not when verifying.

### 2.2 Canonical Headers
Only the headers listed in `SignedHeaders` are included:
1. **Lowercase**: header names are lowercased.
2. **Sort**: headers are sorted by name.
3. **Whitespace**: leading and trailing whitespace is removed and internal runs of whitespace are collapsed to one space.
4. **Multi-value**: a header that appears several times has its values joined with `,` in the order received.

### 2.3 Canonical Query String
1. The raw query string is split into `name=value` pairs; the pairs are used as sent, already percent-encoded, without decoding or re-encoding.
2. `X-Amz-Signature` is removed.
3. Pairs are sorted by name, then by value.
4. A parameter without a value (e.g. `?acl`) is serialized as `name=`.

### 2.4 Hashed Payload
`HashedPayload` is the value of the `x-amz-content-sha256` header, or `UNSIGNED-PAYLOAD` if the header is absent.

---

## 3. Authentication Algorithm

### Step 1: Canonical Request
```
CanonicalRequest =
  HTTPMethod + "\n" +
  CanonicalURI + "\n" +
  CanonicalQueryString + "\n" +
  CanonicalHeaders + "\n" +
  SignedHeaders + "\n" +
  HashedPayload
```

### Step 2: String to Sign
```
StringToSign =
  "AWS4-HMAC-SHA256" + "\n" +
  Timestamp + "\n" +
  CredentialScope + "\n" +
  hex(SHA256(CanonicalRequest))
```
`CredentialScope` format: `YYYYMMDD/<region>/s3/aws4_request`. `Timestamp` is `x-amz-date` (or `Date` if absent) for header-signed requests and `X-Amz-Date` for presigned URLs.

### Step 3: Deriving Signing Key
1. `kDate = HMAC-SHA256("AWS4" + SecretKey, "YYYYMMDD")`
2. `kRegion = HMAC-SHA256(kDate, Region)`
3. `kService = HMAC-SHA256(kRegion, "s3")`
4. `kSigning = HMAC-SHA256(kService, "aws4_request")`

### Step 4: Final Signature
`Signature = hex(HMAC-SHA256(kSigning, StringToSign))`
The comparison with the received signature is constant-time.

---

## 4. Server Integration & Security

### 4.1 Middleware Checks
In order:
- **TLS**: if `S3_REQUIRE_TLS=true`, the gateway must serve TLS itself (`TLS_CERT`, `TLS_KEY`), or the request must come from one of `S3_TRUSTED_PROXIES` with the header `X-Forwarded-Proto: https`; otherwise `AccessDenied`. From anybody else the header does not count.
- **Credentials**: parsed from the `Authorization` header, or from `X-Amz-Algorithm`, `X-Amz-Credential`, `X-Amz-SignedHeaders`, `X-Amz-Signature` and `X-Amz-Date` query parameters.
- **Presigned expiry**: `X-Amz-Date` must parse and `X-Amz-Expires` must be between 1 and 604800 seconds; a URL used after `X-Amz-Date + X-Amz-Expires` is rejected with `ExpiredToken`, and one dated more than 15 minutes ahead with `RequestTimeTooSkewed`.
- **Date of the key**: the date in the credential must be the day of the timestamp; otherwise `AccessDenied`.
- **Signed headers**: `host` and every `x-amz-*` header of the request must be in `SignedHeaders`; otherwise `AccessDenied`. Excepted are `x-amz-content-sha256` and `x-amz-date`, which are in the canonical request or the string to sign by themselves, and `x-amz-security-token`, whose secret the signature needs.
- **Clock skew**: a header-signed request is rejected with `RequestTimeTooSkewed` if its timestamp (`YYYYMMDDTHHMMSSZ` or RFC 3339) is more than 15 minutes from server time, and with `AccessDenied` if the timestamp does not parse.
- **Credential scope**: the region and service in the credential must equal `S3_REGION` and `s3`.
- **Secret key**: if the request carries a session token (`x-amz-security-token` header or `X-Amz-Security-Token` query parameter), the secret comes from the decrypted token and the token must not be expired; and the access key must be the one it was issued with; otherwise the access key must be `S3_ACCESS_KEY` or one of `S3_KEYS_FILE`.
- **Unsigned payload**: if `S3_ALLOW_UNSIGNED_PAYLOAD=false`, a header-signed request with `UNSIGNED-PAYLOAD` is rejected. Presigned URLs are exempt.
- **Signature**: verified as in section 3.

`/?Action=AssumeRoleWithWebIdentity` (STS) is not SigV4-authenticated; it carries an OIDC token instead.

### 4.2 Configuration
- `S3_AUTH_ENABLED` (default `true`): only `false` turns authentication off. The gateway does not start if it is on and there is no key.
- `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_KEYS_FILE`: see [S3_COMPATIBILITY.md](../S3_COMPATIBILITY.md#access-keys).
- `S3_REGION` (default `us-east-1`): the region expected in the credential scope.
- `S3_REQUIRE_TLS` (default off), `S3_TRUSTED_PROXIES` (default none): see 4.1. The gateway does not start if the first is on and no request could pass.
- `S3_ALLOW_UNSIGNED_PAYLOAD` (default `true`): see 4.1.

### 4.3 Payload Integrity
The signature covers the body only through `x-amz-content-sha256`, so after the signature verifies the middleware checks the body against it, before the request reaches a handler:
- A SHA-256 (64 hex digits) must be the SHA-256 of the body; otherwise `400 XAmzContentSHA256Mismatch`.
- `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`: the body is `aws-chunked`, each chunk `<hex size>;chunk-signature=<signature>\r\n<data>\r\n`, ending with a chunk of size 0. Each chunk's signature is `HMAC(signing key, "AWS4-HMAC-SHA256-PAYLOAD\n" + timestamp + "\n" + scope + "\n" + previous signature + "\n" + hex(SHA256("")) + "\n" + hex(SHA256(data)))`, the first previous signature being the request's. A wrong or missing chunk signature is `403 SignatureDoesNotMatch`; a malformed body, one without its final chunk, or one whose data length differs from `x-amz-decoded-content-length` is `400 IncompleteBody`. The handler receives the data without the framing.
- `UNSIGNED-PAYLOAD` is not checked (allowed only with `S3_ALLOW_UNSIGNED_PAYLOAD`, or in presigned URLs). Any other value is `501 NotImplemented`.
- With authentication off, nothing is checked, but `aws-chunked` framing is still removed.
- `PutObject` checks a `Content-MD5` header against the body when present (`BadDigest` on mismatch).

---

## 5. Error Handling
Authentication errors are returned as S3 XML error responses:

| Code | Status | Cause |
| --- | --- | --- |
| `AccessDenied` | 403 | A header that has to be signed and is not, missing or malformed credentials, invalid presigned parameters, refused unsigned payload, unparseable timestamp, TLS required, or a policy denial |
| `InvalidAccessKeyId` | 403 | Unknown access key |
| `SignatureDoesNotMatch` | 403 | Signature or chunk signature mismatch (the canonical request and string to sign are logged by the server, not returned) |
| `RequestTimeTooSkewed` | 403 | Clock skew over 15 minutes |
| `AuthorizationHeaderMalformed` | 400 | Region or service in the credential scope does not match |
| `InvalidTokenId` | 403 | Session token cannot be decrypted |
| `ExpiredToken` | 403 | Session token or presigned URL expired |
| `InternalError` | 500 | Session token sent to a server without STS configured |
| `XAmzContentSHA256Mismatch` | 400 | The body's SHA-256 is not `x-amz-content-sha256` |
| `IncompleteBody` | 400 | Malformed or incomplete `aws-chunked` body |
| `EntityTooLarge` | 400 | Body over 5 GiB |
| `NotImplemented` | 501 | Unsupported `x-amz-content-sha256` value |

---

## 6. Performance Optimization
Derived signing keys (`kSigning`) are cached in a thread-safe LRU cache (`SigningKeyCache`, 100 entries) keyed by the secret and the date (not by the access key, which any session can name), with a 24-hour TTL, so repeated requests from one client skip the four-step derivation.
