# S3 API compatibility

The S3 gateway (`dfs/s3_server`, port 9000) serves the DFS through the S3 REST API, for the AWS CLI, SDKs and Spark (S3A). This page states what an object is, which guarantees the gateway gives, and how it compares with Amazon S3 and Google Cloud Storage (GCS).

## Objects

An object `<bucket>/<key>` is one DFS file, `/<bucket>/<key>`. Its data and its metadata are one version, recorded in one Raft command:

- the S3 ETag, the checksum (see below), the generation (`x-amz-version-id`), the creation time;
- user metadata (`x-amz-meta-*`), `Content-Type`, `Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language`;
- with SSE, the encrypted data keys.

A write first stages its blocks where readers cannot see them, then commits. The commit checks the request's precondition against the current version and installs the new version in the same step. `formal/tla/ObjectPut.tla` checks this protocol with TLC (see `formal/README.md`), together with the former delete-then-create gateway as a variant TLC must break. As a result:

- **Atomic overwrite.** A reader gets the old version or the new one, never a 404 in between, and never one version's data with another's metadata or SSE key.
- **Conditional writes.** `If-None-Match: *` (create only) and `If-Match: <etag>` on PutObject, CopyObject and CompleteMultipartUpload are decided at the commit. Of concurrent creates of a missing key, exactly one succeeds; the others get `412 PreconditionFailed`. `If-Match` compares ETags, as in S3, so it cannot tell apart two versions with the same content. GCS's `x-goog-if-generation-match: <generation>` compares versions (the generation is the `x-amz-version-id` a PUT returns; `0` means the object must not exist), on writes and on GetObject/HeadObject.
- **Retried commits.** A commit retried after a lost reply (the gateway retries on a timeout or a leader change) reports the first attempt's success, even if another write or a delete has happened since; it does not commit twice.
- **Strong consistency.** A read or list after a successful write sees it (the Master serves reads from committed Raft state).
- **Object tagging.** Tags (at most 10; keys up to 128 characters, values up to 256) are given with `x-amz-tagging` on PutObject, CopyObject (with `x-amz-tagging-directive: REPLACE`; otherwise a copy keeps the source's tags) and CreateMultipartUpload, and changed with PutObjectTagging and DeleteObjectTagging. A tagging change replaces the whole tag set of the current version in one Raft step and makes no new version: the generation, ETag and data stay. GET and HEAD report `x-amz-tagging-count`.
- **Multipart uploads.** Each part is a sealed staged write of the object's path. CompleteMultipartUpload publishes exactly the parts listed in its body, in order, in one step, and discards the upload's other parts. The ETag is S3's: the MD5 of the parts' MD5s with `-<part count>`. Metadata given at CreateMultipartUpload is kept. Completing again returns the same object; completing an aborted or unknown upload, or uploading a part to one, returns `404 NoSuchUpload` (the Master checks the upload when it seals the part, so a part cannot slip in after an abort). UploadPartCopy makes a part of a range (`x-amz-copy-source-range`) of one version of another object, with the `x-amz-copy-source-if-match` and `-if-none-match` preconditions; like CopyObject it copies the bytes. ListParts shows the last upload of each part number (with `MaxParts` and `PartNumberMarker`), and ListMultipartUploads the bucket's uploads in progress (with `Prefix`, `Delimiter`, `MaxUploads`, `KeyMarker` and `UploadIdMarker`); both read the Master's committed state, so a part whose upload returned is listed and an aborted or completed upload is not.
- **Any key name.** No key suffix is reserved: the gateway keeps no sidecar files. A bucket reserves only the three keys `.s3keep` (the bucket marker), `.s3_bucket_policy` and `.s3_bucket_cors`: object requests that name them (including a copy source and DeleteObjects) are refused with `400 InvalidArgument`, so the object API cannot read, replace or delete the bucket's marker or policy.
- **CORS.** PutBucketCors, GetBucketCors and DeleteBucketCors keep a bucket's rules (1 to 100; `AllowedOrigin` and `AllowedHeader` with at most one `*`; methods GET, PUT, POST, DELETE, HEAD). A preflight (`OPTIONS` with `Origin` and `Access-Control-Request-Method`) needs no signature and is answered from the first rule that allows the origin, the method and every requested header, or refused with `403 AccessForbidden`. Other requests with `Origin` get `Access-Control-Allow-Origin` (and `-Expose-Headers`) when a rule allows the origin and method.
- **Listing.** ListObjects (V1 and V2) asks a Master for one page: it walks the files in key order, skips past a common prefix instead of reading the keys under it, and returns the keys' metadata with them, so a page costs about `MaxKeys` lookups, however many keys the bucket or a common prefix has. Listings read committed state. ListBuckets lists the top-level directories that have a bucket marker, with the marker's creation time.
- **ACLs** are disabled, as S3 does by default (Object Ownership `BucketOwnerEnforced`): access is decided by IAM and bucket policies only. GetBucketAcl and GetObjectAcl return the owner's `FULL_CONTROL` grant. A request that would grant anything else (`x-amz-acl` other than `private` or `bucket-owner-full-control`, `x-amz-grant-*` headers, or a PutBucketAcl/PutObjectAcl body with other grants) is refused with `400 AccessControlListNotSupported`, before anything is written.
- **Buckets.** A bucket exists while its marker does. Object, listing, multipart and policy requests to a missing bucket return `404 NoSuchBucket`, and HeadBucket returns `404`. Creating an existing bucket succeeds (as in us-east-1). DeleteBucket refuses a bucket with objects (`409 BucketNotEmpty`). Otherwise it closes the bucket to writes, and deletes the marker, the bucket's policy and its CORS rules (so a bucket created again under the same name starts without them) and aborts the bucket's incomplete uploads. A write publishes only while its bucket's marker exists, so no object is left in a deleted bucket, even if the write started before the deletion (`formal/tla/BucketClose.tla`).

- **The bucket in the host.** Requests name their bucket in the path (`http://s3.example.com/photos/k`) or, with `S3_DOMAINS=s3.example.com`, in the host as well (`http://photos.s3.example.com/k`); see [Addresses of buckets](#addresses-of-buckets).
- **Checksums.** S3's additional checksums: CRC32, CRC32C, CRC64NVME, SHA1 and SHA256. PutObject and UploadPart take one in an `x-amz-checksum-<algorithm>` header or as a trailer of an aws-chunked body (`x-amz-trailer`), checked against `x-amz-sdk-checksum-algorithm`; the gateway computes it as the body arrives and refuses a mismatch with `400 BadDigest`, before anything is published. Every object stores its checksum with its metadata: the client's, or CRC64NVME when the client sent none, as S3 does since 2025. GetObject and HeadObject return it (`x-amz-checksum-<algorithm>`, `x-amz-checksum-type`) with `x-amz-checksum-mode: ENABLED`, except for a range; PutObject, UploadPart, CompleteMultipartUpload, CopyObject, UploadPartCopy, ListParts and GetObjectAttributes return it too, and ListObjects names the algorithm. CreateMultipartUpload takes `x-amz-checksum-algorithm` and `x-amz-checksum-type`: COMPOSITE (the default except for CRC64NVME) is the checksum of the parts' checksums with `-<parts>`, FULL_OBJECT (CRCs only; CRC64NVME is FULL_OBJECT only) combines the parts' CRCs into the CRC of the whole object. Its parts must use its algorithm; an upload that names none takes parts of any algorithm and gets a CRC64NVME FULL_OBJECT checksum. CompleteMultipartUpload checks each part checksum its body lists (`InvalidPart`), requires them for a COMPOSITE upload as S3 does, and checks an object checksum given in its headers (`BadDigest`). CopyObject keeps the source's algorithm (and, for a FULL_OBJECT checksum, its value), or computes the one `x-amz-checksum-algorithm` names; a copy is one object, so a COMPOSITE source becomes FULL_OBJECT.
- **GetObjectAttributes** returns `ETag`, `Checksum`, `ObjectParts` (with `x-amz-max-parts` and `x-amz-part-number-marker`), `StorageClass` and `ObjectSize`.

Reads honour `Range` (`bytes=a-b`, `a-`, `-n`; `416` when not satisfiable), `If-Match`, `If-None-Match` (`304`), `If-Modified-Since` and `If-Unmodified-Since`. GetObject reads the blocks of the version whose metadata it returned, so its data and headers match even if the object is overwritten meanwhile. PutObject and UploadPart check `Content-MD5` (`400 BadDigest`).

PutObject and UploadPart bodies are streamed: the gateway encrypts the data and writes each block as it fills, and holds about one block per request, whatever the object's size. The body's checks are made as it arrives: a signed `x-amz-content-sha256` when the body ends, each aws-chunked chunk signature (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, and `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` with its trailer signature) when the chunk ends, `x-amz-decoded-content-length`, `Content-MD5`, the checksum and the 5 GiB limit. `STREAMING-UNSIGNED-PAYLOAD-TRAILER` (unsigned chunks with a checksum trailer, what the AWS SDKs and CLI send over HTTPS) is accepted where `UNSIGNED-PAYLOAD` is (`S3_ALLOW_UNSIGNED_PAYLOAD`). The write is published only after the whole body has passed them; a body that fails one, or that ends early, is answered with the check's error (`XAmzContentSHA256Mismatch`, `SignatureDoesNotMatch`, `IncompleteBody`, `MalformedTrailerError`, `BadDigest`, `EntityTooLarge`), and its staged blocks are discarded, so the object (or the upload's parts) stay as they were. Since the body is read only after the bucket is looked up and the write is staged, an upload to a missing bucket gets `NoSuchBucket` even if its body would fail a check. The bodies of other requests (policies, CORS, tagging, DeleteObjects, CompleteMultipartUpload) are read whole, up to 8 MiB, and checked before the request is handled.

GetObject answers are streamed too: the gateway reads at most 1 MiB at a time, and the next one when the client has taken the one before (or a little earlier, if there is room). A range is read without the rest of the object. All reads together, with those of CopyObject and UploadPartCopy, hold at most `S3_READ_BUFFER_BYTES` of data that is on its way to clients; a request that finds no room for 30 seconds gets `503 SlowDown`, as when many clients ask for objects and do not take them. An object that cannot be read is an error response if its first 1 MiB fails. If a later part fails, the status is already sent: the connection is closed before `Content-Length` bytes were sent, which clients report as an incomplete read.

Encryption (`dfs/s3_server/src/sealed.rs`): each write (an object, or a part) has a random data key, stored with the object, wrapped by `SSE_MASTER_KEY` together with the object's path. The data is encrypted with AES-256-GCM in segments of 64 KiB, each authenticated with its number and with whether it is the write's last. So stored data is served only under the name it was written for, in its order and with its end. An object that `dfs_cli rename` moves cannot be read through the gateway until it is moved back; use CopyObject to move objects. This is a check of each write by itself. Which version is the current one, and which parts an upload has, is metadata of the Masters.

## Comparison with S3 and GCS

| Capability | Amazon S3 | GCS | This gateway |
| :-- | :-- | :-- | :-- |
| Read-after-write and list-after-write consistency | yes | yes | yes |
| Atomic overwrite (no 404 window, metadata with data) | yes | yes | yes, model-checked |
| Create-only write | `If-None-Match: *` | `ifGenerationMatch=0` | `If-None-Match: *`, `x-goog-if-generation-match: 0` |
| Compare-and-swap write | `If-Match: <etag>` | `ifGenerationMatch=<gen>` | `If-Match: <etag>`, `x-goog-if-generation-match: <gen>` |
| Conditional GET/HEAD | yes | yes | yes |
| Multipart upload / compose | listed parts, atomic | compose, atomic | listed parts, atomic |
| User metadata, Content-Type | yes | yes | yes |
| SSE with per-object keys | SSE-S3, SSE-KMS, SSE-C | Google-managed, CMEK, CSEK | SSE-S3-style (gateway master key), on for every object as in S3 (a request needs no SSE header; responses carry `x-amz-server-side-encryption: AES256`); no way to turn it off. GetBucketEncryption is not implemented |
| Atomic rename | no | folders in HNS buckets | files, through the DFS client; not through the S3 API |
| Object versioning | yes | yes | no: only the generation number of the current version |
| Object tagging | yes | (labels on buckets) | yes: changed in place, no new version |
| Additional checksums | CRC32, CRC32C, CRC64NVME, SHA1, SHA256; COMPOSITE and FULL_OBJECT | CRC32C, MD5 | as S3, CRC64NVME by default |
| CORS | yes | yes | yes (bucket rules, preflight) |
| ACLs | yes (disabled by default since 2023) | uniform bucket-level access | disabled, as S3's default (`BucketOwnerEnforced`) |
| Lifecycle | yes | yes | no |
| Presigned URLs | yes | signed URLs | SigV4 query authentication |
| STS / identity federation | yes | yes | `AssumeRoleWithWebIdentity` (OIDC) |
| Bucket policies | yes | IAM | yes |
| Object size | 5 TiB; 5 GiB per PUT or part | 5 TiB | 5 GiB per PUT or part (`EntityTooLarge` above), stored as blocks of at most 64 MiB; up to 10,000 parts and 100,000 blocks |

## Known gaps

These are the gaps against S3 and GCS, in the order they are planned:

1. **Storage reclamation is partial.** The blocks of overwritten and deleted versions and of aborted uploads are deleted after a grace period (`GC_GRACE_SECS`, one hour by default; see `formal/tla/BlockGc.tla`). A write whose client went away before committing it is aborted after `STAGED_WRITE_TTL_SECS` (one day by default), and its blocks are collected. An incomplete multipart upload is aborted when it was begun, and its last part finished, more than `UPLOAD_TTL_SECS` ago (seven days by default; `formal/tla/UploadExpiry.tla`); its upload id then gives `NoSuchUpload`. S3 and GCS keep it for good without a lifecycle rule. Here the limit is one for the whole cluster: lifecycle rules (`AbortIncompleteMultipartUpload`) are not implemented. Blocks the Master does not know of (a copy made after its block became garbage) are not found.
2. **CopyObject** and UploadPartCopy read and rewrite the data instead of sharing blocks.
3. **Not implemented**: object versioning, lifecycle rules, SSE-KMS and SSE-C.
4. **Checksums, differences from S3.** GetObject with `partNumber` is not implemented, so a part's checksum is not returned on GET (GetObjectAttributes and ListParts return the parts'). A part uploaded without a checksum to an upload that names an algorithm gets one computed by the gateway (it is not refused). GetObjectAttributes returns a COMPOSITE checksum with its `-<parts>` suffix. The checksum is computed by the gateway on the plaintext and stored as metadata; the ChunkServers keep verifying blocks with their BLAKE3, not with it.

## Running

```bash
docker compose up -d s3-server
# or
DFS_CA_CERT=certs/ca.crt DFS_TLS_CERT=certs/client.crt DFS_TLS_KEY=certs/client.key \
  S3_ACCESS_KEY=admin S3_SECRET_KEY=$(openssl rand -hex 20) SSE_MASTER_KEY=$(openssl rand -hex 32) \
  AUDIT_HMAC_SECRET=$(openssl rand -hex 32) \
  MASTERS=localhost:50051 ./target/release/s3-server
```

### Authentication and settings

SigV4 is described in [docs/auth_v4_spec.md](docs/auth_v4_spec.md).

| Variable | Default | Meaning |
| :-- | :-- | :-- |
| `MASTERS` | `127.0.0.1:50051` | Addresses of some Masters, separated by commas; the gateway finds the others from them. |
| `S3_AUTH_ENABLED` | `true` | `false` turns authentication and authorization off: everybody who can reach the gateway may do everything. Any other value is refused. |
| `S3_REQUIRE_TLS` | `false` | Refuse requests that do not come over TLS. Needs `TLS_CERT` and `TLS_KEY`, or `S3_TRUSTED_PROXIES`. |
| `S3_TRUSTED_PROXIES` | (empty) | Addresses and networks of the proxies that end TLS, with commas between them (`10.1.0.0/16,192.168.0.7`). `X-Forwarded-Proto` counts only from these. |
| `S3_ALLOW_UNSIGNED_PAYLOAD` | `true` | Accept `UNSIGNED-PAYLOAD`. |
| `S3_MAX_CONNECTIONS` | `1024` | Connections held at once; further ones are closed. |
| `S3_IDLE_TIMEOUT_SECS` | `30` | A connection without a request whose head has arrived is closed after this time: before the first request and between two. |
| `S3_DOMAINS` | (empty) | Domains of the gateway, with commas between them (`s3.example.com,s3-server`), for buckets in the host; see [Addresses of buckets](#addresses-of-buckets). |
| `S3_REGION` | `us-east-1` | Region expected in the credential scope. |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | (required, or one of the next two) | The key pair that may do everything. |
| `S3_KEYS_FILE` | (empty) | JSON file with more keys, for single buckets; see [Access keys](#access-keys). |
| `OIDC_ISSUER_URL`, `OIDC_CLIENT_ID` | (empty) | OIDC provider for `AssumeRoleWithWebIdentity`. |
| `OIDC_JWKS_URL` | (empty) | Where the keys of the provider are, if on another server than the issuer. For Google: `https://www.googleapis.com/oauth2/v3/certs`. |
| `STS_SIGNING_KEY` | (empty) | Secret that encrypts STS session tokens: at least 32 characters, e.g. `openssl rand -hex 32`. |
| `IAM_CONFIG_PATH` | (empty) | `iam_config.json` with roles and policies. |
| `DFS_CA_CERT`, `DFS_TLS_CERT`, `DFS_TLS_KEY` | (required) | Cluster CA and the gateway's client certificate (role `client`) for its calls to the cluster; see [docs/internal_tls.md](docs/internal_tls.md). |
| `TLS_CERT`, `TLS_KEY` | (empty) | Server certificate of the S3 port; without them it serves plain HTTP. |
| `S3_BLOCK_SIZE_BYTES` | `67108864` | Largest block a PUT or part is split into. |
| `S3_READ_BUFFER_BYTES` | `67108864` | Data that all reads of objects together may hold in memory, at least 1048576. Each connection may hold about 1 MiB more, and a read around a lost erasure-coded shard needs several times its 1 MiB for a moment. |
| `SSE_MASTER_KEY` | (required) | 64 hex chars (32 bytes), e.g. `openssl rand -hex 32`. Every object is encrypted (SSE-S3) with a data key of its own, wrapped by this key. The gateway does not start without it; losing the key loses the data. |
| `AUDIT_LOG_ENABLED` | `true` | Record authentication and authorization events. |
| `AUDIT_HMAC_SECRET` | (required, unless the log is off) | Key of the audit log, at least 32 characters, e.g. `openssl rand -hex 32`. |
| `AUDIT_LOG_DIR` | `/tmp/s3_audit_log` | RocksDB directory of the audit log. |
| `AUDIT_LOG_RETENTION_DAYS` | `30` | Days the audit log is kept. |
| `AUDIT_LOG_BATCH_SIZE` | `100` | Audit log write batch size. |

The gateway does not start if nobody could use it (no key, and no OIDC with `STS_SIGNING_KEY`), nor if one of these settings or files is wrong.

### Addresses of buckets

AWS SDKs put the bucket into the host unless they are told otherwise. For this the gateway has to know its own names: set `S3_DOMAINS` to them, without ports. Then the host of a request decides:

| Host | Bucket |
| :-- | :-- |
| one of the domains (`s3.example.com`) | the first part of the path |
| a name in one of them (`photos.s3.example.com`, `my.photos.s3.example.com`) | `photos`, `my.photos`; the whole path is the key |
| an IP address | the first part of the path |
| any other, none, or two | refused with `400 InvalidRequest`, but for `/health` and `/metrics` |

- Name every host by which clients reach the gateway, also those inside the cluster (`s3-server`, `localhost`). No domain can be a name in another one.
- **Without `S3_DOMAINS` the host does not count**, and the bucket is always in the path. A client that puts it into the host then means one bucket and gets another: `PUT /a/b` for the bucket `photos` writes `b` to the bucket `a`. So set the domains, or path-style addressing in the clients (`addressing_style: path`, `forcePathStyle`, `fs.s3a.path.style.access`).
- The names have to lead to the gateway: a DNS record for `*.s3.example.com`, and, with TLS, a certificate for it (which stands for one label, so not for buckets with a dot).
- A proxy has to pass on `Host` as it is. The signature covers it, and `X-Forwarded-Host` does not count.

### Access keys

`S3_KEYS_FILE` names a file with a key for each application, and what the key may do in which bucket:

```json
{
  "keys": [
    {
      "name": "photo-app",
      "access_key": "photo-app",
      "secret_key": "<openssl rand -hex 20>",
      "buckets": { "photos": "write", "music": "read" }
    },
    {
      "name": "backup",
      "access_key": "backup",
      "secret_key": "<openssl rand -hex 20>",
      "buckets": { "*": "read" }
    }
  ]
}
```

| Level | In the bucket |
| :-- | :-- |
| `read` | list it; read objects, their tags and attributes |
| `write` | also write, copy and delete objects, and upload in parts |
| `admin` | also create and delete the bucket, and set its policy, ACL and CORS rules |

- `*` stands for all buckets. If a bucket has a level by its name, too, the higher one counts.
- What a key has no level for is refused with `AccessDenied`. A copy needs `read` for its source. The list of buckets has only those that the key may read.
- A bucket policy can take away from this (an explicit `Deny` with the principal `*`), and not add to it. Requests about the policy itself are not subject to it.
- A secret has at least 16 characters. The file is read at the start: after a change, restart the gateway. Keep it readable for the gateway only.

In Compose, mount the file into `s3-server` and set the variable, in a `docker-compose.override.yml`:

```yaml
services:
  s3-server:
    environment:
      - S3_KEYS_FILE=/keys.json
    volumes:
      - ./keys.json:/keys.json:ro
```

What the keys, roles and policies allow is proved in Lean ([formal/README.md](formal/README.md#lean-who-may-do-what-in-the-s3-gateway), which also says what is not proved).

`audit_reader` prints the audit log:

```bash
./target/debug/audit_reader /tmp/s3_audit_log --user my-user --action s3:GetObject --start 2024-03-19T00:00:00Z
./target/debug/audit_reader /tmp/s3_audit_log --json
```


### Clients

```bash
aws --endpoint-url http://localhost:9000 s3 mb s3://my-bucket
aws --endpoint-url http://localhost:9000 s3 cp file.txt s3://my-bucket/remote.txt
aws --endpoint-url http://localhost:9000 s3 ls s3://my-bucket/
```

To have the AWS CLI put the bucket into the host (`S3_DOMAINS`): `aws configure set default.s3.addressing_style virtual`.

Spark (S3A): set `fs.s3a.endpoint=http://<host>:9000` and `fs.s3a.path.style.access=true`.
