use crate::auth_middleware::{authorized, sees_bucket, Identity};
use crate::request::{copy_source, S3Request};
use crate::{listing, objects, s3_types::*, state::AppState as S3AppState, sts_handler};
use axum::{
    body::Body,
    extract::{Query, Request, State},
    handler::Handler,
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Extension,
};
use bytes::Bytes;
use dfs_common::auth::decide::Operation;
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

/// Every request, by what it is about and not by its path, in which the bucket may
/// be missing because the host names it.
pub async fn handle(
    State(state): State<S3AppState>,
    Extension(about): Extension<S3Request>,
    request: Request,
) -> Response {
    if about.bucket.is_empty() {
        handle_root.call(request, state).await
    } else {
        handle_request.call(request, state).await
    }
}

async fn handle_root(
    State(state): State<S3AppState>,
    Extension(about): Extension<S3Request>,
    connect_info: axum::extract::ConnectInfo<std::net::SocketAddr>,
    headers: axum::http::HeaderMap,
    method: Method,
    who: Option<Extension<Identity>>,
    full_query: Query<sts_handler::StsQueryParams>,
) -> Response {
    if about.sts {
        return sts_handler::handle_sts(State(state), connect_info, headers, full_query).await;
    }

    let res = match method {
        Method::GET => match who {
            Some(Extension(who)) => list_buckets(state, &who).await,
            None => empty_response(StatusCode::FORBIDDEN),
        },
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    let status = res.status().as_u16().to_string();
    crate::S3_REQUESTS
        .with_label_values(&[method.as_str(), &status])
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
async fn list_buckets(state: S3AppState, who: &Identity) -> Response {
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
            if !sees_bucket(&state, who, name) {
                continue;
            }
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

#[axum::debug_handler]
async fn handle_request(
    State(state): State<S3AppState>,
    Extension(about): Extension<S3Request>,
    Extension(who): Extension<Identity>,
    Query(params): Query<S3Query>,
    headers: HeaderMap,
    method: Method,
    body: Body,
) -> Response {
    let path = about.path();
    let request_id = headers
        .get(dfs_common::telemetry::REQUEST_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let span =
        tracing::info_span!("s3_request", method = %method, path = %path, request_id = %request_id);

    let method_metrics = method.clone();

    let response = async move {
        let (bucket, key) = (about.bucket.as_str(), about.key.as_str());
        let resource = format!("/{}", path);
        let not_allowed = || StatusCode::METHOD_NOT_ALLOWED.into_response();
        let op = about.operation;
        if op == Operation::NotAllowed {
            return not_allowed();
        }
        if listing::is_reserved(key) {
            return objects::reserved_key(&path);
        }
        // The others answer by themselves if there is no bucket.
        let needs_bucket = !matches!(
            op,
            Operation::CreateBucket
                | Operation::DeleteBucket
                | Operation::HeadBucket
                | Operation::ListObjects
        );
        if needs_bucket {
            if let Err(r) = require_bucket(&state, bucket).await {
                return if method == Method::HEAD {
                    empty_response(r.status())
                } else {
                    r
                };
            }
        }
        if matches!(op, Operation::PutObject | Operation::UploadPart) {
            let declared = headers
                .get(axum::http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok());
            if declared.is_some_and(|n| n > MAX_OBJECT_BYTES) {
                return crate::body::entity_too_large(&resource);
            }
            if let Err(r) = crate::acl::check_headers(&headers, &resource) {
                return r;
            }
            let (body, trailers) = crate::body::with_trailers(body);
            return match (op, params.upload_id, params.part_number) {
                (Operation::UploadPart, Some(id), Some(part)) => {
                    objects::upload_part(state, bucket, key, &id, part, body, trailers, headers)
                        .await
                }
                (Operation::PutObject, _, _) => {
                    objects::put_object(state, bucket, key, body, trailers, headers).await
                }
                _ => not_allowed(),
            };
        }
        let body_bytes = match read_body(body, MAX_SMALL_BODY_BYTES, &path).await {
            Ok(b) => b,
            Err(response) => return response,
        };
        let creates = matches!(
            op,
            Operation::CreateBucket
                | Operation::CopyObject
                | Operation::CreateUpload
                | Operation::CopyPart
                | Operation::CompleteUpload
        );
        if creates {
            if let Err(r) = crate::acl::check_headers(&headers, &resource) {
                return r;
            }
        }
        if matches!(op, Operation::GetObjectAcl | Operation::PutObjectAcl) {
            let object = objects::object_path(bucket, key);
            match state.client.get_file_info(&object).await {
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
        }
        // There if the operation is one that needs them.
        let upload_id = params.upload_id.clone().unwrap_or_default();
        let source = copy_source(&headers).unwrap_or_default();
        match op {
            Operation::NotAllowed
            | Operation::ListBuckets
            | Operation::PutObject
            | Operation::UploadPart => not_allowed(),
            Operation::ListObjects => {
                let v2 = params.list_type == Some(2);
                list_objects(state, bucket, params, v2).await
            }
            Operation::ListUploads => {
                crate::uploads::list_multipart_uploads(
                    state,
                    bucket,
                    params.prefix,
                    params.delimiter,
                    params.key_marker,
                    params.upload_id_marker,
                    params.max_uploads,
                )
                .await
            }
            Operation::HeadBucket => head_bucket(state, bucket).await,
            Operation::CreateBucket => create_bucket(state, bucket).await,
            Operation::DeleteBucket => delete_bucket(state, bucket).await,
            Operation::GetBucketPolicy => get_bucket_policy(state, bucket).await,
            Operation::PutBucketPolicy => put_bucket_policy(state, bucket, body_bytes).await,
            Operation::DeleteBucketPolicy => delete_bucket_policy(state, bucket).await,
            Operation::GetBucketAcl | Operation::GetObjectAcl => crate::acl::get_acl(),
            Operation::PutBucketAcl | Operation::PutObjectAcl => {
                crate::acl::put_acl(&headers, body_bytes, &resource)
            }
            Operation::GetBucketCors => crate::cors::get_bucket_cors(state, bucket).await,
            Operation::PutBucketCors => {
                crate::cors::put_bucket_cors(state, bucket, body_bytes).await
            }
            Operation::DeleteBucketCors => crate::cors::delete_bucket_cors(state, bucket).await,
            Operation::DeleteObjects => {
                delete_multiple_objects(state, &who, bucket, body_bytes).await
            }
            Operation::GetObject => objects::get_object(state, bucket, key, headers).await,
            Operation::HeadObject => objects::head_object(state, bucket, key, headers).await,
            Operation::CopyObject => {
                objects::copy_object(state, bucket, key, &source, headers).await
            }
            Operation::DeleteObject => objects::delete_object(state, bucket, key).await,
            Operation::GetObjectTagging => {
                crate::tagging::get_object_tagging(state, bucket, key).await
            }
            Operation::PutObjectTagging => {
                crate::tagging::set_object_tagging(state, bucket, key, Some(body_bytes)).await
            }
            Operation::DeleteObjectTagging => {
                crate::tagging::set_object_tagging(state, bucket, key, None).await
            }
            Operation::GetObjectAttributes => {
                crate::attributes::get_object_attributes(state, bucket, key, &headers).await
            }
            Operation::CreateUpload => {
                objects::initiate_multipart_upload(state, bucket, key, headers).await
            }
            Operation::CopyPart => {
                let part = params.part_number.unwrap_or_default();
                objects::upload_part_copy(state, bucket, key, &upload_id, part, &source, headers)
                    .await
            }
            Operation::CompleteUpload => {
                objects::complete_multipart_upload(
                    state, bucket, key, &upload_id, body_bytes, headers,
                )
                .await
            }
            Operation::AbortUpload => {
                objects::abort_multipart_upload(state, bucket, key, &upload_id).await
            }
            Operation::ListParts => {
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
        }
    }
    .instrument(span)
    .await;

    let status = response.status().as_u16().to_string();
    crate::S3_REQUESTS
        .with_label_values(&[method_metrics.as_str(), &status])
        .inc();

    response
}

async fn delete_multiple_objects(
    state: S3AppState,
    who: &Identity,
    bucket: &str,
    body: Bytes,
) -> Response {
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
        let one = S3Request {
            operation: Operation::DeleteObject,
            bucket: bucket.to_string(),
            key: obj.key.clone(),
            source: None,
            sts: false,
        };
        if !authorized(&state, who, &one).await {
            errors.push(DeleteError {
                key: obj.key,
                code: "AccessDenied".into(),
                message: "Access Denied".into(),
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
    let path = policy_path(bucket);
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
    let checked = serde_json::from_slice::<BucketPolicyDocument>(&body)
        .map_err(|_| "The policy is not valid JSON, or has something that is not supported".into())
        .and_then(|document| crate::policy_check::bucket_policy(&document, bucket));
    if let Err(message) = checked {
        return xml_response(
            StatusCode::BAD_REQUEST,
            format!(
                "<Error><Code>MalformedPolicy</Code><Message>{}</Message></Error>",
                quick_xml::escape::escape(&message)
            ),
        );
    }
    objects::put_setting(&state, bucket, &policy_path(bucket), body.to_vec()).await
}

async fn delete_bucket_policy(state: S3AppState, bucket: &str) -> Response {
    objects::delete_setting(&state, bucket, &policy_path(bucket)).await
}

pub fn policy_path(bucket: &str) -> String {
    format!("/{bucket}/.s3_bucket_policy")
}

pub(crate) fn bucket_policy_not_found(bucket: &str) -> Response {
    xml_response(
        StatusCode::NOT_FOUND,
        format!(
            "<Error><Code>NoSuchBucketPolicy</Code><Message>The bucket policy does not exist</Message><BucketName>{}</BucketName></Error>",
            quick_xml::escape::escape(bucket)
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

/// The names that S3 allows. They are also all right in a path and a host name.
pub(crate) fn is_bucket_name(name: &str) -> bool {
    let chars: Vec<char> = name.chars().collect();
    dfs_common::auth::unbounded::is_name(&chars) && name.parse::<std::net::Ipv4Addr>().is_err()
}

async fn create_bucket(state: S3AppState, bucket: &str) -> Response {
    if !is_bucket_name(bucket) {
        return objects::error(
            StatusCode::BAD_REQUEST,
            "InvalidBucketName",
            "The specified bucket is not valid.",
            &format!("/{bucket}"),
        );
    }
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
            size: crate::sealed::plain_size(info),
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
}
