use crate::{listing, objects, s3_types::*, state::AppState as S3AppState, sts_handler};
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use quick_xml::de::from_str;
use quick_xml::se::to_string;
use serde::Deserialize;
use tracing::Instrument;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct S3Query {
    #[serde(rename = "Action")]
    pub action: Option<String>,
    pub uploads: Option<String>,
    pub tagging: Option<String>,
    pub delete: Option<String>,
    #[serde(rename = "uploadId")]
    pub upload_id: Option<String>,
    #[serde(rename = "partNumber")]
    pub part_number: Option<i32>,
    pub prefix: Option<String>,
    pub delimiter: Option<String>,
    #[serde(rename = "list-type")]
    pub list_type: Option<i32>, // 2 for V2
    #[serde(rename = "continuation-token")]
    pub continuation_token: Option<String>,
    #[serde(rename = "start-after")]
    pub start_after: Option<String>,
    #[serde(rename = "max-keys")]
    pub max_keys: Option<i32>,
    pub marker: Option<String>,
    pub policy: Option<String>,
    pub cors: Option<String>,
    pub acl: Option<String>,
    pub attributes: Option<String>,
    #[serde(rename = "max-parts")]
    pub max_parts: Option<usize>,
    #[serde(rename = "part-number-marker")]
    pub part_number_marker: Option<i32>,
    #[serde(rename = "max-uploads")]
    pub max_uploads: Option<usize>,
    #[serde(rename = "key-marker")]
    pub key_marker: Option<String>,
    #[serde(rename = "upload-id-marker")]
    pub upload_id_marker: Option<String>,
}

// Helper to return XML response
fn xml_response(status: StatusCode, body: String) -> Response {
    Response::builder()
        .status(status)
        .header("Content-Type", "application/xml")
        .body(Body::from(body))
        .unwrap()
}

fn empty_response(status: StatusCode) -> Response {
    Response::builder()
        .status(status)
        .body(Body::empty())
        .unwrap()
}

pub async fn handle_root(
    State(state): State<S3AppState>,
    connect_info: axum::extract::ConnectInfo<std::net::SocketAddr>,
    headers: axum::http::HeaderMap,
    method: Method,
    Query(params): Query<S3Query>,
    full_query: Query<sts_handler::StsQueryParams>,
) -> Response {
    if let Some(action) = &params.action {
        if action == "AssumeRoleWithWebIdentity" {
            return sts_handler::handle_sts(State(state), connect_info, headers, full_query).await;
        }
    }

    let res = match method {
        Method::GET => list_buckets(state).await,
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    let status = res.status().as_u16().to_string();
    crate::S3_REQUESTS
        .with_label_values(&[method.as_str(), "/", &status])
        .inc();
    res
}

fn s3_time(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

/// The buckets: the top-level directories with a bucket marker, created
/// when their marker was.
async fn list_buckets(state: S3AppState) -> Response {
    let mut buckets = Vec::new();
    let mut after = String::new();
    loop {
        let page = match state.client.list_page("/", "/", &after, 1000, &[]).await {
            Ok(page) => page,
            Err(e) => {
                tracing::error!("Failed to list buckets: {:#}", e);
                return empty_response(StatusCode::INTERNAL_SERVER_ERROR);
            }
        };
        for dir in &page.common_prefixes {
            let name = dir.trim_matches('/');
            match state
                .client
                .get_file_info(&objects::bucket_marker(name))
                .await
            {
                Ok(Some(marker)) => buckets.push(Bucket {
                    name: name.to_string(),
                    creation_date: s3_time(marker.created_at_ms),
                }),
                Ok(None) => {}
                Err(e) => {
                    tracing::error!("Failed to list buckets: {:#}", e);
                    return empty_response(StatusCode::INTERNAL_SERVER_ERROR);
                }
            }
        }
        match page
            .common_prefixes
            .last()
            .or(page.files.last().map(|f| &f.path))
        {
            Some(last) if page.truncated => after = last.clone(),
            _ => break,
        }
    }
    let result = ListAllMyBucketsResult {
        owner: Owner {
            id: "dfs".into(),
            display_name: "dfs".into(),
        },
        buckets: Buckets { bucket: buckets },
    };
    match to_string(&result) {
        Ok(xml) => xml_response(StatusCode::OK, xml),
        Err(_) => empty_response(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// The largest PutObject or UploadPart body: S3's limit. These bodies are
/// written as they arrive, never held whole.
pub const MAX_OBJECT_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// The largest body of any other request (bucket policy, CORS, tagging,
/// DeleteObjects, CompleteMultipartUpload): read whole before the request
/// is handled.
pub const MAX_SMALL_BODY_BYTES: usize = 8 * 1024 * 1024;

/// Reads a request body of at most `limit` bytes; a larger one is refused
/// with EntityTooLarge, never truncated.
async fn read_body(body: Body, limit: usize, path: &str) -> Result<Bytes, Response> {
    crate::body::read_all(body, limit)
        .await
        .map_err(|e| e.response(&format!("/{}", path)))
}

/// A request whose body is an object's or a part's data, streamed to the
/// write.
enum Upload {
    /// PutObject.
    Object,
    /// UploadPart: the upload id and the part number.
    Part(String, i32),
}

fn copy_source(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-amz-copy-source")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

fn upload(method: &Method, key: &str, params: &S3Query, headers: &HeaderMap) -> Option<Upload> {
    if method != Method::PUT
        || key.is_empty()
        || params.tagging.is_some()
        || params.acl.is_some()
        || copy_source(headers).is_some()
    {
        return None;
    }
    match (&params.upload_id, params.part_number) {
        (None, _) => Some(Upload::Object),
        (Some(upload_id), Some(part)) => Some(Upload::Part(upload_id.clone(), part)),
        (Some(_), None) => None,
    }
}

#[axum::debug_handler]
pub async fn handle_request(
    State(state): State<S3AppState>,
    Path(path): Path<String>,
    Query(params): Query<S3Query>,
    headers: HeaderMap,
    method: Method,
    body: Body,
) -> Response {
    let request_id = headers
        .get(dfs_common::telemetry::REQUEST_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let span =
        tracing::info_span!("s3_request", method = %method, path = %path, request_id = %request_id);

    let method_metrics = method.clone();
    let path_metrics = path.split('/').next().unwrap_or("unknown").to_string();

    let response = async move {
        let parts: Vec<&str> = path.splitn(2, '/').collect();
        let bucket = parts[0];
        let key = if parts.len() > 1 { parts[1] } else { "" };

        if let Some(upload) = upload(&method, key, &params, &headers) {
            if listing::is_reserved(key) {
                return objects::reserved_key(&path);
            }
            if let Err(r) = require_bucket(&state, bucket).await {
                return r;
            }
            let declared = headers
                .get(axum::http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok());
            if declared.is_some_and(|n| n > MAX_OBJECT_BYTES) {
                return crate::body::entity_too_large(&format!("/{}", path));
            }
            if let Err(r) = crate::acl::check_headers(&headers, &format!("/{}", path)) {
                return r;
            }
            let (body, trailers) = crate::body::with_trailers(body);
            return match upload {
                Upload::Object => {
                    objects::put_object(state, bucket, key, body, trailers, headers).await
                }
                Upload::Part(upload_id, part) => {
                    objects::upload_part(
                        state, bucket, key, &upload_id, part, body, trailers, headers,
                    )
                    .await
                }
            };
        }
        let body_bytes = match read_body(body, MAX_SMALL_BODY_BYTES, &path).await {
            Ok(b) => b,
            Err(response) => return response,
        };

        if key.is_empty() {
            let needs_bucket = params.policy.is_some()
                || params.cors.is_some()
                || params.acl.is_some()
                || (params.delete.is_some() && method == Method::POST);
            if needs_bucket {
                if let Err(r) = require_bucket(&state, bucket).await {
                    return r;
                }
            }
            if params.policy.is_some() {
                return match method {
                    Method::GET => get_bucket_policy(state, bucket).await,
                    Method::PUT => put_bucket_policy(state, bucket, body_bytes).await,
                    Method::DELETE => delete_bucket_policy(state, bucket).await,
                    _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                };
            }
            if params.acl.is_some() {
                return match method {
                    Method::GET => crate::acl::get_acl(),
                    Method::PUT => {
                        crate::acl::put_acl(&headers, body_bytes, &format!("/{}", bucket))
                    }
                    _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                };
            }
            if params.cors.is_some() {
                return match method {
                    Method::GET => crate::cors::get_bucket_cors(state, bucket).await,
                    Method::PUT => crate::cors::put_bucket_cors(state, bucket, body_bytes).await,
                    Method::DELETE => crate::cors::delete_bucket_cors(state, bucket).await,
                    _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                };
            }
            if params.delete.is_some() && method == Method::POST {
                return delete_multiple_objects(state, bucket, body_bytes).await;
            }
            if params.uploads.is_some() && method == Method::GET {
                if let Err(r) = require_bucket(&state, bucket).await {
                    return r;
                }
                return crate::uploads::list_multipart_uploads(
                    state,
                    bucket,
                    params.prefix,
                    params.delimiter,
                    params.key_marker,
                    params.upload_id_marker,
                    params.max_uploads,
                )
                .await;
            }
            match method {
                Method::PUT => match crate::acl::check_headers(&headers, &format!("/{}", bucket)) {
                    Ok(()) => create_bucket(state, bucket).await,
                    Err(r) => r,
                },
                Method::DELETE => delete_bucket(state, bucket).await,
                Method::HEAD => head_bucket(state, bucket).await,
                Method::GET => {
                    let v2 = params.list_type == Some(2);
                    list_objects(state, bucket, params, v2).await
                }
                _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
            }
        } else {
            if listing::is_reserved(key) {
                return objects::reserved_key(&path);
            }
            if let Err(r) = require_bucket(&state, bucket).await {
                return if method == Method::HEAD {
                    empty_response(r.status())
                } else {
                    r
                };
            }
            if params.acl.is_some() {
                let resource = format!("/{}", path);
                match state
                    .client
                    .get_file_info(&objects::object_path(bucket, key))
                    .await
                {
                    Ok(Some(_)) => {}
                    Ok(None) => {
                        return objects::error(
                            StatusCode::NOT_FOUND,
                            "NoSuchKey",
                            "The specified key does not exist.",
                            &resource,
                        )
                    }
                    Err(e) => return objects::failure(&e, &resource),
                }
                return match method {
                    Method::GET => crate::acl::get_acl(),
                    Method::PUT => crate::acl::put_acl(&headers, body_bytes, &resource),
                    _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                };
            }
            let acl_set = matches!(method, Method::PUT | Method::POST);
            if acl_set {
                if let Err(r) = crate::acl::check_headers(&headers, &format!("/{}", path)) {
                    return r;
                }
            }
            if params.uploads.is_some() && method == Method::POST {
                return objects::initiate_multipart_upload(state, bucket, key, headers).await;
            }
            if params.attributes.is_some() && method == Method::GET {
                return crate::attributes::get_object_attributes(state, bucket, key, &headers)
                    .await;
            }
            if params.tagging.is_some() {
                return match method {
                    Method::GET => crate::tagging::get_object_tagging(state, bucket, key).await,
                    Method::PUT => {
                        crate::tagging::set_object_tagging(state, bucket, key, Some(body_bytes))
                            .await
                    }
                    Method::DELETE => {
                        crate::tagging::set_object_tagging(state, bucket, key, None).await
                    }
                    _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                };
            }
            if let Some(upload_id) = params.upload_id {
                // UploadPart itself is streamed above.
                return match (method, params.part_number, copy_source(&headers)) {
                    (Method::PUT, Some(part), Some(source)) => {
                        objects::upload_part_copy(
                            state, bucket, key, &upload_id, part, &source, headers,
                        )
                        .await
                    }
                    (Method::POST, _, _) => {
                        objects::complete_multipart_upload(
                            state, bucket, key, &upload_id, body_bytes, headers,
                        )
                        .await
                    }
                    (Method::DELETE, _, _) => {
                        objects::abort_multipart_upload(state, bucket, key, &upload_id).await
                    }
                    (Method::GET, _, _) => {
                        crate::uploads::list_parts(
                            state,
                            bucket,
                            key,
                            &upload_id,
                            params.max_parts,
                            params.part_number_marker,
                        )
                        .await
                    }
                    _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                };
            }
            // PutObject itself is streamed above.
            match method {
                Method::PUT => match copy_source(&headers) {
                    Some(source) => {
                        objects::copy_object(state, bucket, key, &source, headers).await
                    }
                    None => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                },
                Method::GET => objects::get_object(state, bucket, key, headers).await,
                Method::DELETE => objects::delete_object(state, bucket, key).await,
                Method::HEAD => objects::head_object(state, bucket, key, headers).await,
                _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
            }
        }
    }
    .instrument(span)
    .await;

    let status = response.status().as_u16().to_string();
    crate::S3_REQUESTS
        .with_label_values(&[method_metrics.as_str(), &path_metrics, &status])
        .inc();

    response
}

async fn delete_multiple_objects(state: S3AppState, bucket: &str, body: Bytes) -> Response {
    let body_str = match std::str::from_utf8(&body) {
        Ok(s) => s,
        Err(_) => return empty_response(StatusCode::BAD_REQUEST),
    };

    let req: DeleteObjectsRequest = match from_str(body_str) {
        Ok(r) => r,
        Err(e) => {
            tracing::error!("Failed to parse DeleteObjects request: {}", e);
            return empty_response(StatusCode::BAD_REQUEST);
        }
    };

    let mut deleted = Vec::new();
    let mut errors = Vec::new();

    for obj in req.objects {
        if listing::is_reserved(&obj.key) {
            errors.push(DeleteError {
                key: obj.key,
                code: "InvalidArgument".into(),
                message: "This key is reserved.".into(),
            });
            continue;
        }
        let path = format!("/{}/{}", bucket, obj.key);
        match state.client.delete_file(&path).await {
            Ok(_) => {
                deleted.push(DeletedObject { key: obj.key });
            }
            Err(e) => {
                if e.to_string().contains("not found") || e.to_string().contains("File not found") {
                    // S3: deleting non-existent object is a success
                    deleted.push(DeletedObject { key: obj.key });
                } else {
                    errors.push(DeleteError {
                        key: obj.key,
                        code: "InternalError".into(),
                        message: e.to_string(),
                    });
                }
            }
        }
    }

    let result = DeleteObjectsResult { deleted, errors };

    match to_string(&result) {
        Ok(xml) => xml_response(StatusCode::OK, xml),
        Err(_) => empty_response(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn get_bucket_policy(state: S3AppState, bucket: &str) -> Response {
    let path = format!("/{bucket}/.s3_bucket_policy");
    match state.client.get_file_content(&path).await {
        Ok(data) => {
            if serde_json::from_slice::<serde_json::Value>(&data).is_err() {
                return bucket_policy_not_found(bucket);
            }
            Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "application/json")
                .body(Body::from(data))
                .unwrap()
        }
        Err(_) => bucket_policy_not_found(bucket),
    }
}

async fn put_bucket_policy(state: S3AppState, bucket: &str, body: Bytes) -> Response {
    use dfs_common::auth::bucket_policy::BucketPolicyDocument;
    if serde_json::from_slice::<BucketPolicyDocument>(&body).is_err() {
        return xml_response(
            StatusCode::BAD_REQUEST,
            "<Error><Code>MalformedPolicy</Code><Message>Bucket policy must be valid JSON</Message></Error>".to_string(),
        );
    }
    let path = format!("/{bucket}/.s3_bucket_policy");
    match state
        .client
        .create_file_from_buffer(body.to_vec(), &path)
        .await
    {
        Ok(_) => empty_response(StatusCode::NO_CONTENT),
        Err(e) => {
            tracing::error!("Failed to write bucket policy: {}", e);
            xml_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "<Error><Code>InternalError</Code><Message>Failed to store bucket policy</Message></Error>".to_string(),
            )
        }
    }
}

async fn delete_bucket_policy(state: S3AppState, bucket: &str) -> Response {
    let path = format!("/{bucket}/.s3_bucket_policy");
    let _ = state.client.delete_file(&path).await;
    empty_response(StatusCode::NO_CONTENT)
}

fn bucket_policy_not_found(bucket: &str) -> Response {
    xml_response(
        StatusCode::NOT_FOUND,
        format!(
            "<Error><Code>NoSuchBucketPolicy</Code><Message>The bucket policy does not exist</Message><BucketName>{bucket}</BucketName></Error>"
        ),
    )
}

/// Whether `bucket` exists; an error response if the Master cannot tell.
async fn bucket_exists(state: &S3AppState, bucket: &str) -> Result<bool, Response> {
    match state
        .client
        .get_file_info(&objects::bucket_marker(bucket))
        .await
    {
        Ok(info) => Ok(info.is_some()),
        Err(e) => {
            tracing::error!("Looking up bucket {} failed: {:#}", bucket, e);
            Err(objects::error(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                "Please reduce your request rate.",
                &format!("/{}", bucket),
            ))
        }
    }
}

fn no_such_bucket(bucket: &str) -> Response {
    objects::error(
        StatusCode::NOT_FOUND,
        "NoSuchBucket",
        "The specified bucket does not exist",
        &format!("/{}", bucket),
    )
}

/// Fails with NoSuchBucket unless `bucket` exists.
async fn require_bucket(state: &S3AppState, bucket: &str) -> Result<(), Response> {
    match bucket_exists(state, bucket).await? {
        true => Ok(()),
        false => Err(no_such_bucket(bucket)),
    }
}

async fn create_bucket(state: S3AppState, bucket: &str) -> Response {
    // Creating a bucket that exists succeeds, as in us-east-1; the marker is
    // not replaced.
    let opts = dfs_client::WriteOptions {
        precondition: Some(dfs_client::dfs::WritePrecondition {
            condition: Some(dfs_client::dfs::write_precondition::Condition::MustNotExist(true)),
        }),
        ..Default::default()
    };
    match state
        .client
        .put_buffer(Vec::new(), &objects::bucket_marker(bucket), &opts)
        .await
    {
        Ok(_) => empty_response(StatusCode::OK),
        Err(e)
            if format!("{:#}", e).contains(objects::dfs_metaserver_errors::PRECONDITION_FAILED) =>
        {
            empty_response(StatusCode::OK)
        }
        Err(e) => {
            tracing::error!("CreateBucket {} failed: {:#}", bucket, e);
            empty_response(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

fn bucket_not_empty(bucket: &str) -> Response {
    objects::error(
        StatusCode::CONFLICT,
        "BucketNotEmpty",
        "The bucket you tried to delete is not empty",
        &format!("/{}", bucket),
    )
}

async fn delete_bucket(state: S3AppState, bucket: &str) -> Response {
    if let Err(r) = require_bucket(&state, bucket).await {
        return r;
    }
    // The Master's step below decides for the shard of the bucket's marker.
    // If a split put some of the bucket's keys on another shard, only this
    // listing sees them, and a write there can still race the delete.
    let prefix = format!("/{}/", bucket);
    let has_objects = match state
        .client
        .list_page(&prefix, "", "", 1, &reserved_paths(bucket))
        .await
    {
        Ok(page) => !page.files.is_empty(),
        Err(e) => {
            tracing::error!("DeleteBucket {} failed: {:#}", bucket, e);
            return empty_response(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };
    if has_objects {
        return bucket_not_empty(bucket);
    }
    // One step at the Master: the marker goes only if the bucket is still
    // empty, with the policy and CORS configuration (so a new bucket of
    // the same name does not inherit them) and the bucket's incomplete uploads. Writes name the
    // marker as their container, so none is published after it.
    let policy = format!("{}.s3_bucket_policy", prefix);
    let cors = crate::cors::config_path(bucket);
    if let Err(e) = state
        .client
        .delete_file_if_empty(&objects::bucket_marker(bucket), &prefix, &[policy, cors])
        .await
    {
        let msg = format!("{:#}", e);
        if msg.contains(objects::dfs_metaserver_errors::NOT_EMPTY) {
            return bucket_not_empty(bucket);
        }
        if msg.contains("not found") {
            return no_such_bucket(bucket);
        }
        tracing::error!("DeleteBucket {} failed: {}", bucket, msg);
        return empty_response(StatusCode::INTERNAL_SERVER_ERROR);
    }
    empty_response(StatusCode::NO_CONTENT)
}

async fn head_bucket(state: S3AppState, bucket: &str) -> Response {
    match require_bucket(&state, bucket).await {
        Ok(()) => empty_response(StatusCode::OK),
        // HEAD has no body.
        Err(r) => empty_response(r.status()),
    }
}

/// The paths of `bucket`'s reserved keys, left out of its listings.
fn reserved_paths(bucket: &str) -> Vec<String> {
    listing::RESERVED_KEYS
        .iter()
        .map(|k| format!("/{}/{}", bucket, k))
        .collect()
}

/// ListObjects (V1, or V2 with `v2`) of `bucket`: one page from each shard,
/// with the metadata, so a page costs one request per shard however many
/// keys the bucket has.
async fn list_objects(state: S3AppState, bucket: &str, params: S3Query, v2: bool) -> Response {
    if let Err(r) = require_bucket(&state, bucket).await {
        return r;
    }
    let bucket_prefix = format!("/{}/", bucket);
    let prefix = params.prefix.clone().unwrap_or_default();
    let max_keys = params.max_keys.unwrap_or(1000).clamp(0, 1000);
    let after = if v2 {
        params
            .continuation_token
            .clone()
            .or(params.start_after.clone())
    } else {
        params.marker.clone()
    }
    .unwrap_or_default();
    let page = match state
        .client
        .list_page(
            &format!("{}{}", bucket_prefix, prefix),
            params.delimiter.as_deref().unwrap_or(""),
            &format!("{}{}", bucket_prefix, after),
            max_keys as u32,
            &reserved_paths(bucket),
        )
        .await
    {
        Ok(page) => page,
        Err(e) => {
            tracing::error!("ListObjects of {} failed: {:#}", bucket, e);
            return empty_response(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };
    let key = |path: &str| path[bucket_prefix.len()..].to_string();
    let next = page
        .truncated
        .then(|| {
            std::cmp::max(
                page.files.last().map(|f| key(&f.path)),
                page.common_prefixes.last().map(|p| key(p)),
            )
        })
        .flatten();
    let contents: Vec<Object> = page
        .files
        .iter()
        .map(|info| Object {
            key: key(&info.path),
            last_modified: s3_time(info.created_at_ms),
            etag: format!("\"{}\"", info.etag_md5),
            size: objects::plain_size(info),
            storage_class: "STANDARD".into(),
            owner: Owner {
                id: "dfs".into(),
                display_name: "dfs".into(),
            },
            checksum_algorithm: crate::checksum::Stored::of(&info.attributes)
                .map(|c| c.algorithm.name().to_string()),
            checksum_type: crate::checksum::Stored::of(&info.attributes)
                .map(|c| c.kind.name().to_string()),
        })
        .collect();
    let common_prefixes: Vec<CommonPrefix> = page
        .common_prefixes
        .iter()
        .map(|p| CommonPrefix { prefix: key(p) })
        .collect();
    let xml = if v2 {
        to_string(&ListBucketResultV2 {
            name: bucket.into(),
            prefix,
            max_keys,
            is_truncated: next.is_some(),
            key_count: (contents.len() + common_prefixes.len()) as i32,
            contents,
            common_prefixes,
            continuation_token: params.continuation_token,
            next_continuation_token: next,
            start_after: params.start_after,
        })
    } else {
        to_string(&ListBucketResult {
            name: bucket.into(),
            prefix,
            marker: params.marker.unwrap_or_default(),
            next_marker: next.clone().filter(|_| params.delimiter.is_some()),
            max_keys,
            is_truncated: next.is_some(),
            contents,
            common_prefixes,
        })
    };
    match xml {
        Ok(xml) => xml_response(StatusCode::OK, xml),
        Err(_) => empty_response(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn test_read_body_refuses_a_body_over_the_limit() {
        let ok = super::read_body(axum::body::Body::from("0123456789"), 10, "b/k").await;
        assert_eq!(ok.unwrap().len(), 10);
        let refused = super::read_body(axum::body::Body::from("0123456789x"), 10, "b/k")
            .await
            .expect_err("an 11-byte body over a 10-byte limit");
        assert_eq!(refused.status(), axum::http::StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(refused.into_body(), 1 << 16)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("EntityTooLarge"));
    }

    #[test]
    fn test_only_object_and_part_puts_are_streamed() {
        use super::{upload, S3Query, Upload};
        use axum::http::{HeaderMap, Method};
        let query = |q: &str| -> S3Query { serde_urlencoded::from_str(q).unwrap() };
        let none = HeaderMap::new();
        let mut copy = HeaderMap::new();
        copy.insert("x-amz-copy-source", "/b/src".parse().unwrap());
        assert!(matches!(
            upload(&Method::PUT, "k", &query(""), &none),
            Some(Upload::Object)
        ));
        assert!(matches!(
            upload(&Method::PUT, "k", &query("uploadId=u&partNumber=3"), &none),
            Some(Upload::Part(id, 3)) if id == "u"
        ));
        assert!(upload(&Method::PUT, "k", &query(""), &copy).is_none());
        assert!(upload(&Method::PUT, "k", &query("uploadId=u&partNumber=3"), &copy).is_none());
        assert!(upload(&Method::PUT, "k", &query("tagging"), &none).is_none());
        assert!(upload(&Method::PUT, "", &query("policy"), &none).is_none());
        assert!(upload(&Method::POST, "k", &query("uploadId=u"), &none).is_none());
    }
}
