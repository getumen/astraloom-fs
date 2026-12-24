//! S3 object operations on top of the Master's staged writes.
//!
//! An object is one file, `/<bucket>/<key>`. Its data and its metadata (S3
//! ETag, user metadata, content type, SSE keys) are one version: a PUT
//! stages the data and publishes it with the metadata in one Master commit
//! (see formal/tla/ObjectPut.tla), so readers see the old object or the new
//! one, never a mix, and never no object. Conditional PUTs (If-None-Match:
//! *, If-Match) are checked by that commit. A multipart upload stages each
//! part as a sealed write of the object's path and publishes the parts
//! listed in CompleteMultipartUpload in one compose.

use crate::body::{BodyStream, Trailers};
use crate::checksum::{self, Algorithm, ChecksumType, Declared, Stored};
use crate::{s3_types::*, state::AppState as S3AppState};
use axum::http::header::{CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG, LAST_MODIFIED, RANGE};
use axum::{
    body::Body,
    http::{HeaderMap, StatusCode},
    response::Response,
};
use bytes::Bytes;
use dfs_client::dfs::write_precondition::Condition;
use dfs_client::dfs::{ComposeFileRequest, ComposePart, FileMetadata, WritePrecondition};
use dfs_client::WriteOptions;
use dfs_common::auth::sse::{DataKey, SseManager, NONCE_LEN, SEGMENT_OVERHEAD};
use futures_util::StreamExt;
use md5::{Digest, Md5};
use quick_xml::se::to_string;
use std::collections::HashMap;
use uuid::Uuid;

/// Attribute holding the SSE segments of the object's data: a JSON array of
/// `[ciphertext length, encrypted data key]`, one per encrypted piece (one
/// per block written; a multipart upload concatenates its parts' lists).
const SSE_SEGMENTS: &str = "s3:sse-segments";
/// The response header that names the object's encryption.
const SSE_HEADER: &str = "x-amz-server-side-encryption";
/// Attribute holding the object's Content-Type.
const CONTENT_TYPE_ATTR: &str = "s3:content-type";
/// Request headers stored with the object and returned by GET and HEAD.
const STORED_HEADERS: [&str; 4] = [
    "cache-control",
    "content-disposition",
    "content-encoding",
    "content-language",
];

pub fn object_path(bucket: &str, key: &str) -> String {
    format!("/{}/{}", bucket, key)
}

pub fn error(status: StatusCode, code: &str, message: &str, resource: &str) -> Response {
    let body = to_string(&S3Error {
        code: code.into(),
        message: message.into(),
        resource: resource.into(),
        request_id: String::new(),
    })
    .unwrap_or_default();
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap()
}

/// The S3 answer to a failed write or read of `resource`.
pub(crate) fn failure(e: &anyhow::Error, resource: &str) -> Response {
    let msg = format!("{:#}", e);
    if msg.contains(dfs_metaserver_errors::PRECONDITION_FAILED) {
        error(
            StatusCode::PRECONDITION_FAILED,
            "PreconditionFailed",
            "At least one of the preconditions you specified did not hold.",
            resource,
        )
    } else if msg.contains(dfs_metaserver_errors::NO_SUCH_CONTAINER) {
        error(
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "The specified bucket does not exist",
            resource,
        )
    } else if msg.contains(dfs_metaserver_errors::NO_SUCH_UPLOAD) {
        error(
            StatusCode::NOT_FOUND,
            "NoSuchUpload",
            "The specified multipart upload does not exist.",
            resource,
        )
    } else if msg.contains(dfs_metaserver_errors::INVALID_PART) {
        error(
            StatusCode::BAD_REQUEST,
            "InvalidPart",
            "One or more of the specified parts could not be found.",
            resource,
        )
    } else if msg.contains("File not found") {
        error(
            StatusCode::NOT_FOUND,
            "NoSuchKey",
            "The specified key does not exist.",
            resource,
        )
    } else {
        tracing::error!("{}: {}", resource, msg);
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            &msg,
            resource,
        )
    }
}

/// Error prefixes the Master uses (dfs-metaserver is not a dependency).
pub(crate) mod dfs_metaserver_errors {
    pub const PRECONDITION_FAILED: &str = "PRECONDITION_FAILED";
    pub const INVALID_PART: &str = "INVALID_PART";
    pub const NO_SUCH_UPLOAD: &str = "NO_SUCH_UPLOAD";
    pub const NO_SUCH_CONTAINER: &str = "NO_SUCH_CONTAINER";
    pub const NOT_EMPTY: &str = "NOT_EMPTY";
}

/// The marker whose existence makes `bucket` exist. Writes to the bucket
/// name it as their container, so none is published once it is deleted
/// (formal/tla/BucketDelete.tla).
/// The answer to an object request that names a reserved key.
pub(crate) fn reserved_key(resource: &str) -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        "This key is reserved.",
        resource,
    )
}

pub(crate) fn bucket_marker(bucket: &str) -> String {
    format!("/{}/.s3keep", bucket)
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn unquote(etag: &str) -> &str {
    etag.trim().trim_matches('"')
}

/// GCS's precondition on the version: `x-goog-if-generation-match: <n>`
/// holds only if the object's current generation (`x-amz-version-id`) is
/// n; 0 means the object must not exist.
const IF_GENERATION_MATCH: &str = "x-goog-if-generation-match";

fn not_implemented(message: &str) -> Response {
    error(StatusCode::NOT_IMPLEMENTED, "NotImplemented", message, "")
}

/// The precondition of a PUT: If-None-Match: *, If-Match: <etag> or
/// x-goog-if-generation-match: <generation>, at most one of them.
fn write_precondition(headers: &HeaderMap) -> Result<Option<WritePrecondition>, Response> {
    let given = [
        header(headers, "if-none-match"),
        header(headers, "if-match"),
        header(headers, IF_GENERATION_MATCH),
    ];
    if given.iter().flatten().count() > 1 {
        return Err(not_implemented(
            "only one of If-None-Match, If-Match and x-goog-if-generation-match is supported",
        ));
    }
    let condition = match given {
        [Some(v), _, _] if v.trim() == "*" => Condition::MustNotExist(true),
        [Some(_), _, _] => return Err(not_implemented("If-None-Match on PUT supports only *")),
        [_, Some(v), _] => Condition::EtagMatch(unquote(v).to_string()),
        [_, _, Some(v)] => Condition::GenerationMatch(generation(v)?),
        [None, None, None] => return Ok(None),
    };
    Ok(Some(WritePrecondition {
        condition: Some(condition),
    }))
}

fn generation(v: &str) -> Result<u64, Response> {
    v.trim().parse().map_err(|_| {
        error(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "x-goog-if-generation-match must be a generation number",
            "",
        )
    })
}

/// User metadata and stored headers of a request, as object attributes.
fn request_attributes(headers: &HeaderMap) -> HashMap<String, String> {
    let mut attributes = HashMap::new();
    for (name, value) in headers {
        let name = name.as_str();
        let Ok(value) = value.to_str() else { continue };
        if name.starts_with("x-amz-meta-") || STORED_HEADERS.contains(&name) {
            attributes.insert(name.to_string(), value.to_string());
        }
    }
    if let Some(ct) = header(headers, "content-type") {
        attributes.insert(CONTENT_TYPE_ATTR.to_string(), ct.to_string());
    }
    attributes
}

/// The checksums of a body being written.
pub(crate) struct BodyChecksums {
    /// The checksum the request declares, verified before publishing.
    pub declared: Option<Declared>,
    /// Where a declared trailer arrives.
    pub trailers: Option<Trailers>,
    /// The algorithm of the checksum stored with the write.
    pub store: Algorithm,
    /// The part number, for a part of a multipart upload.
    pub part: Option<i32>,
}

impl BodyChecksums {
    /// A body without a declared checksum.
    fn computed(store: Algorithm, part: Option<i32>) -> Self {
        BodyChecksums {
            declared: None,
            trailers: None,
            store,
            part,
        }
    }
}

/// What write_object wrote.
pub(crate) struct Written {
    /// The MD5 (hex) of the plaintext.
    pub md5: String,
    pub meta: FileMetadata,
    /// The checksum stored (an object's) or reported (a part's).
    pub checksum: Stored,
}

/// Writes `body` to `path` as one staged write with `opts`, block by block
/// as it arrives, so a request holds about one block. With SSE, each block
/// is one segment, encrypted with a data key of the write's own. The write
/// is published (or, with `stage_only`, sealed) only if the body ended
/// without an error, is at most MAX_OBJECT_BYTES and matches `content_md5`
/// and the declared checksum; otherwise it is aborted. The MD5 is the ETag
/// unless `opts` names one. An object stores its checksum of
/// `checksums.store`; a part stores every checksum computed, and its entry
/// of the object's list of parts.
async fn write_object(
    state: &S3AppState,
    path: &str,
    opts: WriteOptions,
    mut body: BodyStream,
    content_md5: Option<&str>,
    checksums: BodyChecksums,
) -> Result<Written, Response> {
    let bad_digest = || {
        error(
            StatusCode::BAD_REQUEST,
            "BadDigest",
            "The Content-MD5 you specified did not match what we received.",
            path,
        )
    };
    let content_md5 = match content_md5 {
        None => None,
        Some(v) => {
            use base64::Engine;
            let given = base64::engine::general_purpose::STANDARD.decode(v.trim());
            Some(given.map_err(|_| bad_digest())?)
        }
    };
    // Every object is encrypted (SSE-S3), whether or not the request asks.
    let mut sse = Segments::new(
        state.sse_manager.data_key().map_err(|e| sse_failed(&e))?,
        state.client.block_size(),
    );
    let mut write = state
        .client
        .begin_write(path, opts)
        .await
        .map_err(|e| failure(&e, path))?;
    let mut algorithms = vec![checksums.store];
    algorithms.extend(checksums.declared.as_ref().map(|d| d.algorithm));
    let result = async {
        let mut md5 = Md5::new();
        let mut computing = checksum::Computing::new(&algorithms);
        while let Some(piece) = body.next().await {
            let piece = piece.map_err(|e| e.response(path))?;
            if sse.plain_size + piece.len() as u64 > crate::handlers::MAX_OBJECT_BYTES {
                return Err(crate::body::entity_too_large(path));
            }
            md5.update(&piece);
            computing.update(&piece);
            let sealed = sse.write(&piece).map_err(|e| failure(&e, path))?;
            for segment in sealed {
                write
                    .write_vec(segment)
                    .await
                    .map_err(|e| failure(&e, path))?;
            }
        }
        for segment in sse.finish().map_err(|e| failure(&e, path))?.into_iter() {
            write
                .write_vec(segment)
                .await
                .map_err(|e| failure(&e, path))?;
        }
        let md5: [u8; 16] = md5.finalize().into();
        if content_md5.is_some_and(|given| given != md5) {
            return Err(bad_digest());
        }
        let computed = computing.finish();
        if let Some(declared) = &checksums.declared {
            let trailers = checksums.trailers.as_ref().and_then(Trailers::get);
            checksum::verify(declared, &computed, trailers.as_ref(), path)?;
        }
        let value = |a: Algorithm| checksum::encode(&computed[&a]);
        let etag = hex::encode(md5);
        let opts = write.options_mut();
        opts.etag_md5.get_or_insert_with(|| etag.clone());
        opts.attributes
            .insert(SSE_SEGMENTS.to_string(), sse.attribute());
        let reported = match checksums.part {
            None => {
                let stored = Stored {
                    algorithm: checksums.store,
                    kind: ChecksumType::FullObject,
                    value: Some(value(checksums.store)),
                };
                opts.attributes
                    .insert(checksum::ATTR.to_string(), stored.to_attribute());
                stored
            }
            Some(number) => {
                let all: std::collections::BTreeMap<&str, String> =
                    computed.keys().map(|&a| (a.name(), value(a))).collect();
                opts.attributes.insert(
                    checksum::PART_ATTR.to_string(),
                    serde_json::to_string(&all).unwrap_or_default(),
                );
                let entry = [(number, sse.plain_size, value(checksums.store))];
                opts.attributes.insert(
                    checksum::PARTS_ATTR.to_string(),
                    serde_json::to_string(&entry).unwrap_or_default(),
                );
                // A part reports the checksum its request declared.
                let algorithm = checksums
                    .declared
                    .as_ref()
                    .map_or(checksums.store, |d| d.algorithm);
                Stored {
                    algorithm,
                    kind: ChecksumType::FullObject,
                    value: Some(value(algorithm)),
                }
            }
        };
        let meta = write.finish().await.map_err(|e| failure(&e, path))?;
        Ok(Written {
            md5: etag,
            meta,
            checksum: reported,
        })
    }
    .await;
    if result.is_err() {
        write.abort().await;
    }
    result
}

fn sse_failed(e: &dfs_common::auth::AuthError) -> Response {
    tracing::error!("SSE encryption failed: {}", e);
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "InternalError",
        "encryption failed",
        "",
    )
}

/// The SSE segments of a write in progress: each holds the plaintext of one
/// block (less the segment overhead), so it is one block when encrypted.
struct Segments {
    key: DataKey,
    /// The plaintext of each segment.
    plain_len: usize,
    /// The segment being filled: NONCE_LEN reserved bytes, then plaintext.
    current: Vec<u8>,
    /// The stored length of each segment written.
    lengths: Vec<usize>,
    plain_size: u64,
}

impl Segments {
    fn new(key: DataKey, block_size: usize) -> Self {
        let plain_len = block_size.saturating_sub(SEGMENT_OVERHEAD).max(1);
        let mut s = Segments {
            key,
            plain_len,
            current: Vec::new(),
            lengths: Vec::new(),
            plain_size: 0,
        };
        s.current = s.empty();
        s
    }

    fn empty(&self) -> Vec<u8> {
        let mut segment = Vec::with_capacity(self.plain_len + SEGMENT_OVERHEAD);
        segment.resize(NONCE_LEN, 0);
        segment
    }

    /// Takes `plain`; the segments it completed, sealed, to be stored in order.
    fn write(&mut self, mut plain: &[u8]) -> anyhow::Result<Vec<Vec<u8>>> {
        let mut sealed = Vec::new();
        self.plain_size += plain.len() as u64;
        while !plain.is_empty() {
            let n = plain
                .len()
                .min(self.plain_len + NONCE_LEN - self.current.len());
            self.current.extend_from_slice(&plain[..n]);
            plain = &plain[n..];
            if self.current.len() == self.plain_len + NONCE_LEN {
                sealed.push(self.seal()?);
            }
        }
        Ok(sealed)
    }

    fn seal(&mut self) -> anyhow::Result<Vec<u8>> {
        let next = self.empty();
        let mut segment = std::mem::replace(&mut self.current, next);
        self.key
            .seal(&mut segment, self.lengths.len() as u64)
            .map_err(|e| anyhow::anyhow!("{}", e))?;
        self.lengths.push(segment.len());
        Ok(segment)
    }

    /// Seals the last segment; an empty object has one empty segment.
    fn finish(&mut self) -> anyhow::Result<Option<Vec<u8>>> {
        if self.current.len() > NONCE_LEN || self.lengths.is_empty() {
            return self.seal().map(Some);
        }
        Ok(None)
    }

    /// The SSE_SEGMENTS attribute.
    fn attribute(&self) -> String {
        let segments: Vec<(usize, &str)> = self
            .lengths
            .iter()
            .map(|&len| (len, self.key.wrapped.as_str()))
            .collect();
        serde_json::to_string(&segments).unwrap_or_default()
    }
}

/// The plaintext of a version's stored bytes.
fn decrypt(mgr: &SseManager, meta: &FileMetadata, data: Vec<u8>) -> anyhow::Result<Vec<u8>> {
    // Every object the gateway wrote is encrypted; one without segments was
    // not written by it, and is not served.
    let segments = meta
        .attributes
        .get(SSE_SEGMENTS)
        .ok_or_else(|| anyhow::anyhow!("the object is not encrypted"))?;
    let segments: Vec<(usize, String)> = serde_json::from_str(segments)?;
    let mut plain = Vec::with_capacity(data.len());
    let mut rest = &data[..];
    // Each write (an object, or a part of one) has its own data key, and
    // numbers its segments from 0.
    let mut index: std::collections::HashMap<String, u64> = Default::default();
    for (len, dek) in segments {
        anyhow::ensure!(len <= rest.len(), "SSE segment longer than the data");
        let (segment, tail) = rest.split_at(len);
        let i = index.entry(dek.clone()).or_insert(0);
        let n = *i;
        *i += 1;
        plain.extend(
            mgr.decrypt_object(segment, &dek, n)
                .map_err(|e| anyhow::anyhow!("{}", e))?,
        );
        rest = tail;
    }
    anyhow::ensure!(rest.is_empty(), "data beyond the SSE segments");
    Ok(plain)
}

fn http_date(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap_or_default()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

fn now_ms() -> u64 {
    chrono::Utc::now().timestamp_millis() as u64
}

/// Plaintext size of a version.
pub fn plain_size(meta: &FileMetadata) -> u64 {
    match meta.attributes.get(SSE_SEGMENTS) {
        // Each segment is [12-byte nonce][ciphertext][16-byte tag].
        Some(s) => {
            let n = serde_json::from_str::<Vec<(u64, String)>>(s).map_or(0, |v| v.len() as u64);
            meta.size.saturating_sub(28 * n)
        }
        None => meta.size,
    }
}

/// The headers GET and HEAD return for a version.
fn object_headers(meta: &FileMetadata) -> HeaderMap {
    let mut h = HeaderMap::new();
    let mut put = |name: &str, value: &str| {
        if let (Ok(n), Ok(v)) = (
            name.parse::<axum::http::HeaderName>(),
            value.parse::<axum::http::HeaderValue>(),
        ) {
            h.insert(n, v);
        }
    };
    put(ETAG.as_str(), &format!("\"{}\"", meta.etag_md5));
    put(LAST_MODIFIED.as_str(), &http_date(meta.created_at_ms));
    put("accept-ranges", "bytes");
    put(
        CONTENT_TYPE.as_str(),
        meta.attributes
            .get(CONTENT_TYPE_ATTR)
            .map_or("binary/octet-stream", String::as_str),
    );
    for (k, v) in &meta.attributes {
        if k.starts_with("x-amz-meta-") || STORED_HEADERS.contains(&k.as_str()) {
            put(k, v);
        }
    }
    put(SSE_HEADER, "AES256");
    put("x-amz-version-id", &meta.generation.to_string());
    let tags = crate::tagging::tags_of(meta).len();
    if tags > 0 {
        put("x-amz-tagging-count", &tags.to_string());
    }
    h
}

/// With `x-amz-checksum-mode: ENABLED`, a GET or HEAD of the whole object
/// reports its checksum (S3 reports none for a range).
fn add_checksum_headers(
    out: &mut HeaderMap,
    request: &HeaderMap,
    meta: &FileMetadata,
    range: bool,
) {
    let enabled = header(request, "x-amz-checksum-mode")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("ENABLED"));
    if !enabled || range {
        return;
    }
    if let Some(stored) = Stored::of(&meta.attributes) {
        add_headers(out, &stored);
    }
}

/// Adds the headers that report `stored`.
fn add_headers(out: &mut HeaderMap, stored: &Stored) {
    for (name, value) in stored.headers() {
        if let Ok(v) = value.parse() {
            out.insert(name, v);
        }
    }
}

/// Evaluates GET/HEAD conditional headers against a version: GCS's
/// x-goog-if-generation-match, then RFC 9110's order (If-Match,
/// If-Unmodified-Since, If-None-Match, If-Modified-Since).
fn read_precondition(headers: &HeaderMap, meta: &FileMetadata) -> Option<StatusCode> {
    let etag = &meta.etag_md5;
    let matches = |list: &str| {
        list.split(',')
            .any(|t| t.trim() == "*" || unquote(t) == etag)
    };
    let modified = meta.created_at_ms / 1000;
    let since = |v: &str| {
        chrono::DateTime::parse_from_rfc2822(v)
            .ok()
            .map(|d| d.timestamp() as u64)
    };
    if let Some(v) = header(headers, IF_GENERATION_MATCH) {
        if v.trim().parse::<u64>().ok() != Some(meta.generation) {
            return Some(StatusCode::PRECONDITION_FAILED);
        }
    }
    if let Some(v) = header(headers, "if-match") {
        if !matches(v) {
            return Some(StatusCode::PRECONDITION_FAILED);
        }
    } else if let Some(t) = header(headers, "if-unmodified-since").and_then(since) {
        if modified > t {
            return Some(StatusCode::PRECONDITION_FAILED);
        }
    }
    if let Some(v) = header(headers, "if-none-match") {
        if matches(v) {
            return Some(StatusCode::NOT_MODIFIED);
        }
    } else if let Some(t) = header(headers, "if-modified-since").and_then(since) {
        if modified <= t {
            return Some(StatusCode::NOT_MODIFIED);
        }
    }
    None
}

/// A byte range `bytes=a-b`, `bytes=a-` or `bytes=-n` of an object of
/// `size` bytes: Some(Ok((start, end inclusive))), Some(Err(())) if not
/// satisfiable, None if absent or not a single range (the whole object).
fn parse_range(headers: &HeaderMap, size: u64) -> Option<Result<(u64, u64), ()>> {
    let spec = header(headers, RANGE.as_str())?
        .trim()
        .strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (a, b) = spec.split_once('-')?;
    let (a, b) = (a.trim(), b.trim());
    let range = if a.is_empty() {
        let n: u64 = b.parse().ok()?;
        if n == 0 || size == 0 {
            return Some(Err(()));
        }
        (size.saturating_sub(n), size - 1)
    } else {
        let start: u64 = a.parse().ok()?;
        if start >= size {
            return Some(Err(()));
        }
        let end = if b.is_empty() {
            size - 1
        } else {
            b.parse::<u64>().ok()?.min(size - 1)
        };
        if end < start {
            return None;
        }
        (start, end)
    };
    Some(Ok(range))
}

pub async fn put_object(
    state: S3AppState,
    bucket: &str,
    key: &str,
    body: BodyStream,
    trailers: Trailers,
    headers: HeaderMap,
) -> Response {
    let path = object_path(bucket, key);
    let precondition = match write_precondition(&headers) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let declared = match checksum::declared(&headers, &path) {
        Ok(d) => d,
        Err(resp) => return resp,
    };
    // Without a checksum from the client, CRC64NVME (as S3 since 2025).
    let checksums = BodyChecksums {
        store: declared
            .as_ref()
            .map_or(Algorithm::Crc64nvme, |d| d.algorithm),
        declared,
        trailers: Some(trailers),
        part: None,
    };
    let mut attributes = request_attributes(&headers);
    match crate::tagging::header_tags(&headers) {
        Ok(tags) => attributes.extend(tags),
        Err(message) => return crate::tagging::invalid_tag(&message, &path),
    }
    let opts = WriteOptions {
        precondition,
        attributes,
        container: Some(bucket_marker(bucket)),
        ..Default::default()
    };
    let content_md5 = header(&headers, "content-md5");
    match write_object(&state, &path, opts, body, content_md5, checksums).await {
        Ok(written) => {
            let mut resp = Response::builder()
                .status(StatusCode::OK)
                .header(ETAG, format!("\"{}\"", written.meta.etag_md5))
                .header("x-amz-version-id", written.meta.generation.to_string())
                .header(SSE_HEADER, "AES256")
                .body(Body::empty())
                .unwrap();
            add_headers(resp.headers_mut(), &written.checksum);
            resp
        }
        Err(resp) => resp,
    }
}

pub async fn head_object(
    state: S3AppState,
    bucket: &str,
    key: &str,
    headers: HeaderMap,
) -> Response {
    let path = object_path(bucket, key);
    let meta = match state.client.get_file_info(&path).await {
        Ok(Some(meta)) => meta,
        Ok(None) => return empty(StatusCode::NOT_FOUND),
        Err(e) => return failure(&e, &path),
    };
    if let Some(status) = read_precondition(&headers, &meta) {
        return empty(status);
    }
    let mut resp = Response::builder().status(StatusCode::OK);
    let h = resp.headers_mut().unwrap();
    *h = object_headers(&meta);
    let range = header(&headers, RANGE.as_str()).is_some();
    add_checksum_headers(h, &headers, &meta, range);
    resp.header(CONTENT_LENGTH, plain_size(&meta))
        .body(Body::empty())
        .unwrap()
}

pub(crate) fn empty(status: StatusCode) -> Response {
    Response::builder()
        .status(status)
        .body(Body::empty())
        .unwrap()
}

pub async fn get_object(
    state: S3AppState,
    bucket: &str,
    key: &str,
    headers: HeaderMap,
) -> Response {
    let path = object_path(bucket, key);
    // Everything below reads this one version: its data and its metadata.
    let meta = match state.client.get_file_info(&path).await {
        Ok(Some(meta)) => meta,
        Ok(None) => {
            return error(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "The specified key does not exist.",
                &path,
            )
        }
        Err(e) => return failure(&e, &path),
    };
    if let Some(status) = read_precondition(&headers, &meta) {
        return empty(status);
    }
    let size = plain_size(&meta);
    let range = parse_range(&headers, size);
    if let Some(Err(())) = range {
        return Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header(CONTENT_RANGE, format!("bytes */{}", size))
            .body(Body::empty())
            .unwrap();
    }
    let range = range.map(|r| r.unwrap());
    // The data is decrypted whole, then sliced.
    let stored = if meta.size == 0 {
        Ok(vec![])
    } else {
        state.client.read_version_range(&meta, 0, meta.size).await
    };
    let data = match stored.and_then(|d| decrypt(&state.sse_manager, &meta, d)) {
        Ok(plain) => match range {
            Some((s, e)) => plain[s as usize..=e as usize].to_vec(),
            None => plain,
        },
        Err(e) => return failure(&e, &path),
    };
    let mut resp = Response::builder().status(if range.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    });
    let h = resp.headers_mut().unwrap();
    *h = object_headers(&meta);
    add_checksum_headers(h, &headers, &meta, range.is_some());
    if let Some((s, e)) = range {
        resp = resp.header(CONTENT_RANGE, format!("bytes {}-{}/{}", s, e, size));
    }
    resp.header(CONTENT_LENGTH, data.len())
        .body(Body::from(data))
        .unwrap()
}

/// Writes a setting of a bucket, instead of the one it may have, in one step.
pub async fn put_setting(
    state: &S3AppState,
    bucket: &str,
    path: &str,
    content: Vec<u8>,
) -> Response {
    let opts = dfs_client::WriteOptions {
        container: Some(bucket_marker(bucket)),
        ..Default::default()
    };
    match state.client.put_buffer(content, path, &opts).await {
        Ok(_) => empty(StatusCode::NO_CONTENT),
        Err(e) => failure(&e, &format!("/{bucket}")),
    }
}

pub async fn delete_setting(state: &S3AppState, bucket: &str, path: &str) -> Response {
    match state.client.delete_file(path).await {
        Ok(()) => empty(StatusCode::NO_CONTENT),
        Err(e) if format!("{:#}", e).contains("File not found") => empty(StatusCode::NO_CONTENT),
        Err(e) => failure(&e, &format!("/{bucket}")),
    }
}

pub async fn delete_object(state: S3AppState, bucket: &str, key: &str) -> Response {
    let path = object_path(bucket, key);
    match state.client.delete_file(&path).await {
        Ok(()) => empty(StatusCode::NO_CONTENT),
        // Deleting a missing key succeeds in S3.
        Err(e) if format!("{:#}", e).contains("File not found") => empty(StatusCode::NO_CONTENT),
        Err(e) => failure(&e, &path),
    }
}

pub async fn copy_object(
    state: S3AppState,
    bucket: &str,
    key: &str,
    source: &str,
    headers: HeaderMap,
) -> Response {
    let dest = object_path(bucket, key);
    let precondition = match write_precondition(&headers) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let requested = match header(&headers, "x-amz-checksum-algorithm") {
        None => None,
        Some(v) => match Algorithm::parse(v) {
            Some(a) => Some(a),
            None => return unsupported_algorithm(&dest),
        },
    };
    let (src, plain) = match read_copy_source(&state, source, &headers).await {
        Ok(x) => x,
        Err(resp) => return resp,
    };
    // The copy is one write: its checksum is computed again, of the
    // source's algorithm (the same value for a FULL_OBJECT checksum) or the
    // one requested.
    let algorithm = requested.unwrap_or_else(|| {
        Stored::of(&src.attributes).map_or(Algorithm::Crc64nvme, |s| s.algorithm)
    });
    let mut attributes = if header(&headers, "x-amz-metadata-directive") == Some("REPLACE") {
        request_attributes(&headers)
    } else {
        src.attributes.clone()
    };
    // The copy's own segments and checksum; it has no parts.
    attributes.remove(SSE_SEGMENTS);
    attributes.remove(checksum::ATTR);
    attributes.remove(checksum::PARTS_ATTR);
    // Tags follow x-amz-tagging-directive, apart from the metadata.
    attributes.retain(|k, _| !k.starts_with(crate::tagging::TAG_PREFIX));
    if header(&headers, "x-amz-tagging-directive") == Some("REPLACE") {
        match crate::tagging::header_tags(&headers) {
            Ok(tags) => attributes.extend(tags),
            Err(message) => return crate::tagging::invalid_tag(&message, &dest),
        }
    } else {
        attributes.extend(
            src.attributes
                .iter()
                .filter(|(k, _)| k.starts_with(crate::tagging::TAG_PREFIX))
                .map(|(k, v)| (k.clone(), v.clone())),
        );
    }
    let opts = WriteOptions {
        precondition,
        attributes,
        // A copy has the source's content, so the source's ETag (also for a
        // multipart object, as S3 keeps it only for single-part sources).
        etag_md5: Some(src.etag_md5.clone()),
        container: Some(bucket_marker(bucket)),
        ..Default::default()
    };
    let body = crate::body::whole(Bytes::from(plain));
    let checksums = BodyChecksums::computed(algorithm, None);
    match write_object(&state, &dest, opts, body, None, checksums).await {
        Ok(Written { meta, checksum, .. }) => match to_string(
            &CopyObjectResult {
                last_modified: chrono::DateTime::from_timestamp_millis(meta.created_at_ms as i64)
                    .unwrap_or_default()
                    .to_rfc3339(),
                etag: format!("\"{}\"", meta.etag_md5),
                ..Default::default()
            }
            .with_checksums(checksum.fields()),
        ) {
            Ok(xml) => Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "application/xml")
                .header(SSE_HEADER, "AES256")
                .body(Body::from(xml))
                .unwrap(),
            Err(_) => empty(StatusCode::INTERNAL_SERVER_ERROR),
        },
        Err(resp) => resp,
    }
}

fn unsupported_algorithm(resource: &str) -> Response {
    checksum::invalid_request(
        "Checksum algorithm provided is unsupported. Please try again with any of the valid types: [CRC32, CRC32C, CRC64NVME, SHA1, SHA256]",
        resource,
    )
}

/// The metadata and plaintext of one version of the object named by
/// `x-amz-copy-source`, if it meets the `x-amz-copy-source-if-*` headers.
async fn read_copy_source(
    state: &S3AppState,
    source: &str,
    headers: &HeaderMap,
) -> Result<(FileMetadata, Vec<u8>), Response> {
    let source_path = format!("/{}", crate::request::source_path(source));
    if source_path
        .splitn(3, '/')
        .nth(2)
        .is_some_and(crate::listing::is_reserved)
    {
        return Err(reserved_key(&source_path));
    }
    // The source's data and metadata are one version.
    let (src, data) = state
        .client
        .get_version(&source_path)
        .await
        .map_err(|e| failure(&e, &source_path))?;
    let refused = || failure(&anyhow::anyhow!("PRECONDITION_FAILED"), &source_path);
    if header(headers, "x-amz-copy-source-if-match").is_some_and(|v| unquote(v) != src.etag_md5) {
        return Err(refused());
    }
    if header(headers, "x-amz-copy-source-if-none-match")
        .is_some_and(|v| unquote(v) == src.etag_md5)
    {
        return Err(refused());
    }
    let plain = decrypt(&state.sse_manager, &src, data).map_err(|e| failure(&e, &source_path))?;
    Ok((src, plain))
}

/// The bytes `x-amz-copy-source-range: bytes=<first>-<last>` selects from
/// an object of `size` bytes (all of it without the header).
fn copy_range(headers: &HeaderMap, size: usize) -> Result<std::ops::Range<usize>, ()> {
    let Some(v) = header(headers, "x-amz-copy-source-range") else {
        return Ok(0..size);
    };
    let (first, last) = v
        .strip_prefix("bytes=")
        .and_then(|r| r.split_once('-'))
        .ok_or(())?;
    let first: usize = first.parse().map_err(|_| ())?;
    let last: usize = last.parse().map_err(|_| ())?;
    if first > last || last >= size {
        return Err(());
    }
    Ok(first..last + 1)
}

/// Writer-id prefix of the staged writes of a multipart upload. It starts
/// with the Master's MULTIPART_WRITE_PREFIX ("mpu:"): the Master never
/// expires such writes, only other staged writes.
pub(crate) fn upload_prefix(upload_id: &str) -> String {
    format!("mpu:{}:", upload_id)
}

/// Writer-id prefix of the staged writes of one part number.
fn part_prefix(upload_id: &str, part_number: i32) -> String {
    format!("{}{:05}:", upload_prefix(upload_id), part_number)
}

/// Writer id of the staged write that records an upload and its metadata.
pub(crate) fn upload_record(upload_id: &str) -> String {
    format!("{}init", upload_prefix(upload_id))
}

/// The checksum CreateMultipartUpload asks for (`x-amz-checksum-algorithm`,
/// `x-amz-checksum-type`); None for the default, CRC64NVME FULL_OBJECT.
fn upload_checksum_request(
    headers: &HeaderMap,
    resource: &str,
) -> Result<Option<Stored>, Response> {
    let algorithm = match header(headers, "x-amz-checksum-algorithm") {
        None => None,
        Some(v) => Some(Algorithm::parse(v).ok_or_else(|| unsupported_algorithm(resource))?),
    };
    let kind = match header(headers, "x-amz-checksum-type") {
        None => None,
        Some(v) => Some(ChecksumType::parse(v).ok_or_else(|| {
            checksum::invalid_request("Value for x-amz-checksum-type header is invalid.", resource)
        })?),
    };
    match (algorithm, kind) {
        (None, None) => Ok(None),
        (None, Some(_)) => Err(checksum::invalid_request(
            "The x-amz-checksum-type header can only be used with the x-amz-checksum-algorithm header.",
            resource,
        )),
        (Some(algorithm), kind) => {
            let kind = kind.unwrap_or(algorithm.default_type());
            if !algorithm.supports(kind) {
                return Err(checksum::invalid_request(
                    &format!(
                        "The {} checksum type cannot be used with the {} checksum algorithm.",
                        kind.name(),
                        algorithm.name().to_lowercase()
                    ),
                    resource,
                ));
            }
            Ok(Some(Stored {
                algorithm,
                kind,
                value: None,
            }))
        }
    }
}

/// The checksum of an upload's object, without its value: the one given
/// at CreateMultipartUpload, or the default.
fn upload_checksum(record: Option<&Stored>) -> Stored {
    record.cloned().unwrap_or(Stored {
        algorithm: Algorithm::Crc64nvme,
        kind: ChecksumType::FullObject,
        value: None,
    })
}

pub async fn initiate_multipart_upload(
    state: S3AppState,
    bucket: &str,
    key: &str,
    headers: HeaderMap,
) -> Response {
    let path = object_path(bucket, key);
    let upload_id = Uuid::new_v4().to_string();
    let requested = match upload_checksum_request(&headers, &path) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    // An empty sealed write records the upload and the object's metadata.
    let mut attributes = request_attributes(&headers);
    match crate::tagging::header_tags(&headers) {
        Ok(tags) => attributes.extend(tags),
        Err(message) => return crate::tagging::invalid_tag(&message, &path),
    }
    if let Some(c) = &requested {
        attributes.insert(checksum::ATTR.to_string(), c.to_attribute());
    }
    let opts = WriteOptions {
        attributes,
        writer_id: Some(upload_record(&upload_id)),
        stage_only: true,
        ..Default::default()
    };
    if let Err(e) = state.client.put_buffer(Vec::new(), &path, &opts).await {
        return failure(&e, &path);
    }
    let result = InitiateMultipartUploadResult {
        bucket: bucket.into(),
        key: key.into(),
        upload_id,
    };
    let c = upload_checksum(requested.as_ref());
    match to_string(&result) {
        Ok(xml) => Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml")
            .header("x-amz-checksum-algorithm", c.algorithm.name())
            .header("x-amz-checksum-type", c.kind.name())
            .body(Body::from(xml))
            .unwrap(),
        Err(_) => empty(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// The staged writes of an upload in progress (its record and parts), and
/// the checksum its record asks for; None without its record (the upload
/// is unknown, aborted or completed).
#[allow(clippy::type_complexity)]
async fn upload_writes(
    state: &S3AppState,
    path: &str,
    upload_id: &str,
) -> Result<Option<(Vec<dfs_client::dfs::StagedWrite>, Option<Stored>)>, Response> {
    let writes = state
        .client
        .list_staged_writes(path, &upload_prefix(upload_id))
        .await
        .map_err(|e| failure(&e, path))?;
    let writes: Vec<_> = writes
        .into_iter()
        .filter(|w| w.metadata.as_ref().is_some_and(|m| m.path == path))
        .collect();
    let Some(record) = writes
        .iter()
        .find(|w| w.writer_id == upload_record(upload_id))
        .and_then(|w| w.metadata.as_ref())
    else {
        return Ok(None);
    };
    let requested = Stored::of(&record.attributes);
    Ok(Some((writes, requested)))
}

/// The record of an upload in progress: the checksum it asks for.
async fn upload_record_checksum(
    state: &S3AppState,
    path: &str,
    upload_id: &str,
) -> Result<Option<Stored>, Response> {
    let writes = state
        .client
        .list_staged_writes(path, &upload_record(upload_id))
        .await
        .map_err(|e| failure(&e, path))?;
    let record = writes
        .iter()
        .find(|w| w.writer_id == upload_record(upload_id))
        .and_then(|w| w.metadata.as_ref())
        .filter(|m| m.path == path)
        .ok_or_else(|| failure(&anyhow::anyhow!("NO_SUCH_UPLOAD"), path))?;
    Ok(Stored::of(&record.attributes))
}

#[allow(clippy::too_many_arguments)]
pub async fn upload_part(
    state: S3AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: i32,
    body: BodyStream,
    trailers: Trailers,
    headers: HeaderMap,
) -> Response {
    let path = object_path(bucket, key);
    let content_md5 = header(&headers, "content-md5");
    let declared = match checksum::declared(&headers, &path) {
        Ok(d) => d,
        Err(resp) => return resp,
    };
    let part = PartBody {
        body,
        content_md5,
        declared,
        trailers: Some(trailers),
    };
    match stage_part(&state, &path, upload_id, part_number, part).await {
        Ok(written) => {
            let mut resp = Response::builder()
                .status(StatusCode::OK)
                .header(ETAG, format!("\"{}\"", written.md5))
                .header(SSE_HEADER, "AES256")
                .body(Body::empty())
                .unwrap();
            if let Some(v) = &written.checksum.value {
                if let Ok(v) = v.parse() {
                    resp.headers_mut()
                        .insert(written.checksum.algorithm.header(), v);
                }
            }
            resp
        }
        Err(resp) => resp,
    }
}

/// UploadPartCopy: a part made of a range of another object's content.
#[allow(clippy::too_many_arguments)]
pub async fn upload_part_copy(
    state: S3AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: i32,
    source: &str,
    headers: HeaderMap,
) -> Response {
    let path = object_path(bucket, key);
    let (_, plain) = match read_copy_source(&state, source, &headers).await {
        Ok(x) => x,
        Err(resp) => return resp,
    };
    let Ok(range) = copy_range(&headers, plain.len()) else {
        return error(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "The x-amz-copy-source-range is not a valid range of the source object.",
            &path,
        );
    };
    let part = PartBody {
        body: crate::body::whole(Bytes::from(plain).slice(range)),
        content_md5: None,
        declared: None,
        trailers: None,
    };
    match stage_part(&state, &path, upload_id, part_number, part).await {
        Ok(Written {
            md5,
            meta,
            checksum,
        }) => match to_string(
            &CopyPartResult {
                last_modified: chrono::DateTime::from_timestamp_millis(meta.created_at_ms as i64)
                    .unwrap_or_default()
                    .to_rfc3339(),
                etag: format!("\"{}\"", md5),
                ..Default::default()
            }
            .with_checksums(checksum::ChecksumFields {
                checksum_type: None,
                ..checksum.fields()
            }),
        ) {
            Ok(xml) => Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "application/xml")
                .header(SSE_HEADER, "AES256")
                .body(Body::from(xml))
                .unwrap(),
            Err(_) => empty(StatusCode::INTERNAL_SERVER_ERROR),
        },
        Err(resp) => resp,
    }
}

/// The body of a part and what it declares.
struct PartBody<'a> {
    body: BodyStream,
    content_md5: Option<&'a str>,
    declared: Option<Declared>,
    trailers: Option<Trailers>,
}

/// Stages one part of an upload in progress. The part stores its checksum
/// of the upload's algorithm, and the one its request declares: an upload
/// that named an algorithm takes parts of that algorithm only; one that
/// named none (CRC64NVME by default) takes any.
async fn stage_part(
    state: &S3AppState,
    path: &str,
    upload_id: &str,
    part_number: i32,
    part: PartBody<'_>,
) -> Result<Written, Response> {
    if !(1..=10000).contains(&part_number) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "Part number must be between 1 and 10000",
            path,
        ));
    }
    let requested = upload_record_checksum(state, path, upload_id).await?;
    let store = upload_checksum(requested.as_ref()).algorithm;
    if let (Some(r), Some(d)) = (&requested, &part.declared) {
        if r.algorithm != d.algorithm {
            return Err(checksum::invalid_request(
                &format!(
                    "Checksum Type mismatch occurred, expected checksum Type: {}, actual checksum Type: {}",
                    r.algorithm.name().to_lowercase(),
                    d.algorithm.name().to_lowercase()
                ),
                path,
            ));
        }
    }
    let opts = WriteOptions {
        // A part uploaded again gets a new id; complete picks it by ETag.
        writer_id: Some(format!(
            "{}{}",
            part_prefix(upload_id, part_number),
            Uuid::new_v4()
        )),
        stage_only: true,
        // Refused (NoSuchUpload) unless the upload is still in progress.
        part_of: Some(upload_record(upload_id)),
        ..Default::default()
    };
    let checksums = BodyChecksums {
        declared: part.declared,
        trailers: part.trailers,
        store,
        part: Some(part_number),
    };
    write_object(state, path, opts, part.body, part.content_md5, checksums).await
}

/// The checksums a part stored (by algorithm name), and its plaintext size.
fn part_checksums(meta: &FileMetadata) -> std::collections::BTreeMap<String, String> {
    meta.attributes
        .get(checksum::PART_ATTR)
        .and_then(|v| serde_json::from_str(v).ok())
        .unwrap_or_default()
}

/// The checksum of the object CompleteMultipartUpload makes of `listed`
/// (the parts of the request, each with its staged write). The checksums a
/// part lists must be the part's (InvalidPart); a COMPOSITE upload that
/// named its algorithm needs each part's checksum listed, as S3 does.
fn completed_checksum(
    upload: &Stored,
    named: bool,
    listed: &[(&Part, &FileMetadata)],
    resource: &str,
) -> Result<Stored, Response> {
    let algorithm = upload.algorithm;
    let mut digests = Vec::new();
    for (part, meta) in listed {
        let stored = part_checksums(meta);
        let given = part.checksums().given();
        for (a, v) in &given {
            if stored.get(a.name()).map(String::as_str) != Some(v.trim()) {
                return Err(failure(&anyhow::anyhow!("INVALID_PART"), resource));
            }
        }
        if named
            && upload.kind == ChecksumType::Composite
            && !given.iter().any(|(a, _)| *a == algorithm)
        {
            return Err(checksum::invalid_request(
                &format!(
                    "The upload was created using a {} checksum. The complete request must include the checksum for each part. It was missing for part {} in the request.",
                    algorithm.name().to_lowercase(),
                    part.part_number
                ),
                resource,
            ));
        }
        let digest = stored
            .get(algorithm.name())
            .and_then(|v| checksum::decode(algorithm, v))
            .ok_or_else(|| failure(&anyhow::anyhow!("INVALID_PART"), resource))?;
        digests.push((digest, plain_size(meta)));
    }
    let value = match upload.kind {
        ChecksumType::Composite => {
            let parts: Vec<Vec<u8>> = digests.into_iter().map(|(d, _)| d).collect();
            checksum::composite(algorithm, &parts)
        }
        ChecksumType::FullObject => checksum::full_object(algorithm, &digests)
            .ok_or_else(|| failure(&anyhow::anyhow!("INVALID_PART"), resource))?,
    };
    Ok(Stored {
        algorithm,
        kind: upload.kind,
        value: Some(value),
    })
}

/// Checks the object checksum a CompleteMultipartUpload declares in its
/// headers (`x-amz-checksum-type`, `x-amz-checksum-<algorithm>`) against
/// the one computed.
fn check_declared_object_checksum(
    headers: &HeaderMap,
    computed: &Stored,
    resource: &str,
) -> Result<(), Response> {
    if let Some(v) = header(headers, "x-amz-checksum-type") {
        if ChecksumType::parse(v) != Some(computed.kind) {
            return Err(checksum::invalid_request(
                &format!(
                    "The upload was created using the {} checksum mode. The complete request must use the same checksum mode.",
                    computed.kind.name()
                ),
                resource,
            ));
        }
    }
    for a in Algorithm::ALL {
        let Some(v) = header(headers, a.header()) else {
            continue;
        };
        if a != computed.algorithm {
            return Err(checksum::invalid_request(
                &format!(
                    "The upload was created using a {} checksum. The complete request must use the same checksum algorithm.",
                    computed.algorithm.name().to_lowercase()
                ),
                resource,
            ));
        }
        if computed.value.as_deref() != Some(v.trim()) {
            return Err(checksum::bad_digest(a, resource));
        }
    }
    Ok(())
}

pub async fn complete_multipart_upload(
    state: S3AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
    body: Bytes,
    headers: HeaderMap,
) -> Response {
    let path = object_path(bucket, key);
    let request: CompleteMultipartUpload = match std::str::from_utf8(&body)
        .ok()
        .and_then(|b| quick_xml::de::from_str(b).ok())
    {
        Some(r) => r,
        None => {
            return error(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "Cannot parse the request body",
                &path,
            )
        }
    };
    if request.parts.is_empty()
        || request
            .parts
            .windows(2)
            .any(|w| w[0].part_number >= w[1].part_number)
    {
        return error(
            StatusCode::BAD_REQUEST,
            "InvalidPartOrder",
            "Parts must be listed in ascending order",
            &path,
        );
    }
    let precondition = match write_precondition(&headers) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    // The parts' checksums give the object's. Without the upload's record,
    // the compose below reports the version a completion of the upload
    // made (a retry), or that the upload does not exist.
    let upload = match upload_writes(&state, &path, upload_id).await {
        Ok(x) => x,
        Err(resp) => return resp,
    };
    let mut attributes = HashMap::new();
    if let Some((writes, requested)) = upload {
        let mut listed = Vec::new();
        for part in &request.parts {
            let prefix = part_prefix(upload_id, part.part_number);
            let found = writes.iter().find_map(|w| {
                w.metadata.as_ref().filter(|m| {
                    w.writer_id.starts_with(&prefix)
                        && m.sealed
                        && m.etag_md5 == unquote(&part.etag)
                })
            });
            match found {
                Some(meta) => listed.push((part, meta)),
                None => return failure(&anyhow::anyhow!("INVALID_PART"), &path),
            }
        }
        let upload = upload_checksum(requested.as_ref());
        let object_checksum = match completed_checksum(&upload, requested.is_some(), &listed, &path)
        {
            Ok(c) => c,
            Err(resp) => return resp,
        };
        if let Err(resp) = check_declared_object_checksum(&headers, &object_checksum, &path) {
            return resp;
        }
        attributes.insert(checksum::ATTR.to_string(), object_checksum.to_attribute());
    }
    // S3 multipart ETag: MD5 of the concatenated binary part MD5s, "-<parts>".
    let mut md5s = Vec::new();
    for part in &request.parts {
        match hex::decode(unquote(&part.etag)) {
            Ok(b) => md5s.extend(b),
            Err(_) => return failure(&anyhow::anyhow!("INVALID_PART"), &path),
        }
    }
    let etag = format!("{:x}-{}", Md5::digest(&md5s), request.parts.len());
    let req = ComposeFileRequest {
        container: bucket_marker(bucket),
        path: path.clone(),
        writer_id: format!("{}complete", upload_prefix(upload_id)),
        parts: request
            .parts
            .iter()
            .map(|p| ComposePart {
                writer_id_prefix: part_prefix(upload_id, p.part_number),
                etag_md5: unquote(&p.etag).to_string(),
            })
            .collect(),
        precondition,
        attributes,
        etag_md5: etag,
        created_at_ms: now_ms(),
        discard_prefix: upload_prefix(upload_id),
        concat_attributes: vec![SSE_SEGMENTS.to_string(), checksum::PARTS_ATTR.to_string()],
        attributes_from: upload_record(upload_id),
        // Client::compose_file sets it.
        session: None,
    };
    match state.client.compose_file(req).await {
        Ok(meta) => {
            // A retried compose reports the version the first one made.
            let checksum = Stored::of(&meta.attributes);
            let result = CompleteMultipartUploadResult {
                location: path.clone(),
                bucket: bucket.into(),
                key: key.into(),
                etag: format!("\"{}\"", meta.etag_md5),
                ..Default::default()
            }
            .with_checksums(checksum.map(|c| c.fields()).unwrap_or_default());
            match to_string(&result) {
                Ok(xml) => Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/xml")
                    .header(SSE_HEADER, "AES256")
                    .body(Body::from(xml))
                    .unwrap(),
                Err(_) => empty(StatusCode::INTERNAL_SERVER_ERROR),
            }
        }
        Err(e) => failure(&e, &path),
    }
}

pub async fn abort_multipart_upload(
    state: S3AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Response {
    let path = object_path(bucket, key);
    match state
        .client
        .abort_writes(&path, &upload_prefix(upload_id), true)
        .await
    {
        Ok(()) => empty(StatusCode::NO_CONTENT),
        Err(e) => failure(&e, &path),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a plain PUT (no SSE header) stores for `plain`: the bytes sent to
    /// the ChunkServers, and the object's metadata.
    fn stored_by_a_plain_put(mgr: &SseManager, plain: &[u8]) -> (Vec<u8>, FileMetadata) {
        let mut sse = Segments::new(mgr.data_key().unwrap(), 64);
        let mut stored = Vec::new();
        for segment in sse.write(plain).unwrap() {
            stored.extend(segment);
        }
        stored.extend(sse.finish().unwrap().into_iter().flatten());
        let meta = FileMetadata {
            size: stored.len() as u64,
            etag_md5: "e".into(),
            attributes: HashMap::from([(SSE_SEGMENTS.to_string(), sse.attribute())]),
            ..Default::default()
        };
        (stored, meta)
    }

    #[test]
    fn test_a_plain_put_is_stored_encrypted_and_reads_back() {
        let mgr = SseManager::new([7u8; 32]);
        let plain = b"the quick brown fox jumps over the lazy dog, again and again and again";
        let (stored, meta) = stored_by_a_plain_put(&mgr, plain);
        assert_ne!(stored, plain);
        assert!(!stored.windows(8).any(|w| w == &plain[..8]));
        assert_eq!(plain_size(&meta), plain.len() as u64);
        assert_eq!(decrypt(&mgr, &meta, stored.clone()).unwrap(), plain);
        // The wrong master key does not read it.
        assert!(decrypt(&SseManager::new([8u8; 32]), &meta, stored).is_err());
        // The headers of GET and HEAD name the encryption.
        assert_eq!(
            object_headers(&meta)["x-amz-server-side-encryption"],
            "AES256"
        );
    }

    #[test]
    fn test_an_empty_put_is_encrypted_too() {
        let mgr = SseManager::new([7u8; 32]);
        let (stored, meta) = stored_by_a_plain_put(&mgr, b"");
        assert_eq!(stored.len(), SEGMENT_OVERHEAD);
        assert!(decrypt(&mgr, &meta, stored).unwrap().is_empty());
    }

    #[test]
    fn test_an_object_without_segments_is_not_served() {
        let mgr = SseManager::new([7u8; 32]);
        let meta = FileMetadata::default();
        assert!(decrypt(&mgr, &meta, b"plain".to_vec()).is_err());
    }

    #[test]
    fn test_copy_range_selects_inclusive_bytes() {
        let with = |v: &str| {
            let mut h = HeaderMap::new();
            h.insert("x-amz-copy-source-range", v.parse().unwrap());
            h
        };
        assert_eq!(copy_range(&HeaderMap::new(), 10), Ok(0..10));
        assert_eq!(copy_range(&with("bytes=2-5"), 10), Ok(2..6));
        assert_eq!(copy_range(&with("bytes=0-9"), 10), Ok(0..10));
        assert_eq!(copy_range(&with("bytes=0-10"), 10), Err(()));
        assert_eq!(copy_range(&with("bytes=6-5"), 10), Err(()));
        assert_eq!(copy_range(&with("bytes=-5"), 10), Err(()));
        assert_eq!(copy_range(&with("5-6"), 10), Err(()));
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                k.parse::<axum::http::HeaderName>().unwrap(),
                v.parse().unwrap(),
            );
        }
        h
    }

    #[test]
    fn test_parse_range() {
        let r = |v: &str| parse_range(&headers(&[("range", v)]), 10);
        assert_eq!(r("bytes=0-3"), Some(Ok((0, 3))));
        assert_eq!(r("bytes=7-"), Some(Ok((7, 9))));
        assert_eq!(r("bytes=-4"), Some(Ok((6, 9))));
        assert_eq!(r("bytes=5-100"), Some(Ok((5, 9))));
        assert_eq!(r("bytes=10-"), Some(Err(())));
        assert_eq!(r("bytes=-0"), Some(Err(())));
        assert_eq!(r("bytes=0-1,3-4"), None);
        assert_eq!(parse_range(&HeaderMap::new(), 10), None);
    }

    #[test]
    fn test_read_preconditions() {
        let meta = FileMetadata {
            etag_md5: "abc".into(),
            created_at_ms: 1_700_000_000_000,
            generation: 4,
            ..Default::default()
        };
        let check = |pairs: &[(&str, &str)]| read_precondition(&headers(pairs), &meta);
        assert_eq!(check(&[(IF_GENERATION_MATCH, "4")]), None);
        assert_eq!(
            check(&[(IF_GENERATION_MATCH, "3")]),
            Some(StatusCode::PRECONDITION_FAILED)
        );
        assert_eq!(check(&[("if-match", "\"abc\"")]), None);
        assert_eq!(
            check(&[("if-match", "\"x\"")]),
            Some(StatusCode::PRECONDITION_FAILED)
        );
        assert_eq!(
            check(&[("if-none-match", "\"abc\"")]),
            Some(StatusCode::NOT_MODIFIED)
        );
        assert_eq!(check(&[("if-none-match", "\"x\"")]), None);
        assert_eq!(
            check(&[("if-modified-since", "Tue, 14 Nov 2023 22:13:20 GMT")]),
            Some(StatusCode::NOT_MODIFIED)
        );
        assert_eq!(
            check(&[("if-modified-since", "Mon, 13 Nov 2023 00:00:00 GMT")]),
            None
        );
        assert_eq!(
            check(&[("if-unmodified-since", "Mon, 13 Nov 2023 00:00:00 GMT")]),
            Some(StatusCode::PRECONDITION_FAILED)
        );
    }

    #[test]
    fn test_write_precondition() {
        let p = |pairs: &[(&str, &str)]| {
            write_precondition(&headers(pairs))
                .ok()
                .flatten()
                .and_then(|p| p.condition)
        };
        assert_eq!(
            p(&[("if-none-match", "*")]),
            Some(Condition::MustNotExist(true))
        );
        assert_eq!(
            p(&[("if-match", "\"e1\"")]),
            Some(Condition::EtagMatch("e1".into()))
        );
        assert_eq!(
            p(&[(IF_GENERATION_MATCH, "7")]),
            Some(Condition::GenerationMatch(7))
        );
        assert_eq!(
            p(&[(IF_GENERATION_MATCH, "0")]),
            Some(Condition::GenerationMatch(0))
        );
        assert_eq!(p(&[]), None);
        assert!(write_precondition(&headers(&[("if-none-match", "\"e\"")])).is_err());
        assert!(write_precondition(&headers(&[(IF_GENERATION_MATCH, "x")])).is_err());
        assert!(write_precondition(&headers(&[
            ("if-match", "\"e\""),
            (IF_GENERATION_MATCH, "1")
        ]))
        .is_err());
    }
}
