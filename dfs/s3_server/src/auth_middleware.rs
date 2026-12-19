use crate::iam_metrics::*;
use crate::state::AppState;
use axum::{
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use dfs_common::auth::audit::AuditRecord;
use dfs_common::auth::bucket_policy::{BucketPolicyDocument, BucketPolicyEvaluator, PolicyResult};
use dfs_common::auth::chunked::{ChunkVerifier, ChunkedDecoder};
use dfs_common::auth::policy::EvaluationContext;
use dfs_common::auth::{parse_credentials, AuthError, SigningInput};
use std::collections::BTreeMap;
use std::time::Instant;
use uuid::Uuid;

pub async fn auth_middleware(
    State(state): State<AppState>,
    req: Request<Body>,
    next: Next,
) -> Response {
    // 1. Auth enabled check
    if !state.auth_enabled {
        return match payload(req, None) {
            Ok(req) => next.run(req).await,
            Err(e) => s3_error_response(&e),
        };
    }

    let start_time = Utc::now();
    let auth_timer = Instant::now();
    let request_id = Uuid::new_v4().to_string();
    let remote_ip = extract_remote_ip(&req);
    let user_agent = req
        .headers()
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    let method = req.method().clone();
    let path = req.uri().path().to_string();

    let mut audit_ctx = AuditContext {
        request_id,
        remote_ip,
        user_agent,
        method: method.clone(),
        path: path.clone(),
        start_time,
        user_id: "anonymous".to_string(),
        role_arn: None,
    };

    // 1.5 Skip auth for STS requests (they authenticate via OIDC JWT internally)
    if is_sts_request(&path, req.uri().query()) {
        return next.run(req).await;
    }

    // 2. TLS check
    if state.require_tls {
        let is_tls = req.uri().scheme_str() == Some("https")
            || req
                .headers()
                .get("X-Forwarded-Proto")
                .and_then(|v| v.to_str().ok())
                == Some("https");

        if !is_tls {
            let res = s3_error_response(&AuthError::InsecureTransport);
            IAM_AUTH_REQUESTS
                .with_label_values(&["failure", "insecure_transport"])
                .inc();
            IAM_AUTH_DURATION
                .with_label_values(&["failure"])
                .observe(auth_timer.elapsed().as_secs_f64());
            audit_ctx.log(
                &state,
                res.status().as_u16(),
                Some("AccessDenied".to_string()),
                &BTreeMap::new(),
            );
            return res;
        }
    }

    // 3. Extract Query parameters
    let query_string_raw = req.uri().query().unwrap_or("");
    let query_params: BTreeMap<String, String> =
        serde_urlencoded::from_str(query_string_raw).unwrap_or_default();

    let is_presigned =
        query_params.contains_key("X-Amz-Expires") && query_params.contains_key("X-Amz-Algorithm");

    let normalized_query_string = normalize_query_string(query_string_raw);

    // 4. Parse credentials
    let credentials = match parse_credentials(req.headers(), &query_params) {
        Ok(c) => {
            audit_ctx.user_id = c.access_key.clone();
            c
        }
        Err(e) => {
            return auth_failure(&e, &auth_timer, &audit_ctx, &state, &query_params);
        }
    };

    // For presigned requests, a missing/invalid X-Amz-Date is a hard error
    if is_presigned {
        let ts_ok = parse_amz_timestamp(&credentials.timestamp).is_some();
        if !ts_ok {
            let res = s3_error_response(&AuthError::MissingAuth);
            audit_ctx.log(
                &state,
                res.status().as_u16(),
                Some("InvalidArgument".to_string()),
                &query_params,
            );
            return res;
        }
    }

    // 5. Clock Skew / Expiry Validation
    if let Some(req_time) = parse_amz_timestamp(&credentials.timestamp) {
        let now = Utc::now();
        if is_presigned {
            let expires_secs: i64 = match query_params
                .get("X-Amz-Expires")
                .and_then(|v| v.parse::<i64>().ok())
            {
                Some(n) if n > 0 => n,
                _ => {
                    let res = s3_error_response(&AuthError::MissingAuth);
                    audit_ctx.log(
                        &state,
                        res.status().as_u16(),
                        Some("InvalidArgument".to_string()),
                        &query_params,
                    );
                    return res;
                }
            };
            if expires_secs > 604_800 {
                let res = s3_error_response(&AuthError::MissingAuth);
                audit_ctx.log(
                    &state,
                    res.status().as_u16(),
                    Some("AuthorizationQueryParametersError".to_string()),
                    &query_params,
                );
                return res;
            }
            if presigned_is_expired(&credentials.timestamp, expires_secs, now) {
                return auth_failure(
                    &AuthError::ExpiredToken,
                    &auth_timer,
                    &audit_ctx,
                    &state,
                    &query_params,
                );
            }
        } else {
            let skew = (now - req_time.with_timezone(&Utc)).num_minutes().abs();
            if skew > 15 {
                let err = AuthError::RequestTimeTooSkewed {
                    server_time: now.to_rfc3339(),
                    request_time: req_time.to_rfc3339(),
                };
                return auth_failure(&err, &auth_timer, &audit_ctx, &state, &query_params);
            }
        }
    } else {
        // Without a request time the skew cannot be checked.
        return auth_failure(
            &AuthError::MissingAuth,
            &auth_timer,
            &audit_ctx,
            &state,
            &query_params,
        );
    }

    // 6. Validate credential scope
    if credentials.region != state.server_region || credentials.service != "s3" {
        let err = AuthError::InvalidCredentialScope {
            expected: format!(
                "{}/{}/s3/aws4_request",
                credentials.date, state.server_region
            ),
            received: format!(
                "{}/{}/{}/{}",
                credentials.date, credentials.region, credentials.service, "aws4_request"
            ),
        };
        return auth_failure(&err, &auth_timer, &audit_ctx, &state, &query_params);
    }

    // 7. Retrieve secret key (STS token or credential provider)
    let sts_token = req
        .headers()
        .get("x-amz-security-token")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .or_else(|| query_params.get("X-Amz-Security-Token").cloned());

    let (secret_key, role_arn_from_token, evaluation_context) = match resolve_secret_key(
        &state,
        sts_token.as_deref(),
        &credentials,
        &query_params,
        &auth_timer,
        &mut audit_ctx,
    ) {
        Ok(result) => result,
        Err(response) => return response,
    };

    // Use cache for signing key
    let signing_key = if let Some(key) = state
        .signing_key_cache
        .get(&credentials.access_key, &credentials.date)
    {
        key
    } else {
        let key = dfs_common::auth::signing::derive_signing_key(
            &secret_key,
            &credentials.date,
            &credentials.region,
            &credentials.service,
        );
        state
            .signing_key_cache
            .insert(&credentials.access_key, &credentials.date, key.clone());
        key
    };

    // 8. Build SigningInput
    let input = build_signing_input(
        &req,
        &credentials,
        method.as_str(),
        &path,
        normalized_query_string,
    );

    let unsigned = matches!(
        input.payload_hash.as_str(),
        "UNSIGNED-PAYLOAD" | STREAMING_UNSIGNED_TRAILER
    );
    if unsigned && !state.allow_unsigned_payload && !is_presigned {
        audit_ctx.role_arn = role_arn_from_token;
        return auth_failure(
            &AuthError::MissingAuth,
            &auth_timer,
            &audit_ctx,
            &state,
            &query_params,
        );
    }

    // 9. Verify Signature
    match dfs_common::auth::signing::verify_signature_with_key(&input, &credentials, &signing_key) {
        Ok(_) => {
            // Record authentication success
            IAM_AUTH_REQUESTS
                .with_label_values(&["success", "none"])
                .inc();
            IAM_AUTH_DURATION
                .with_label_values(&["success"])
                .observe(auth_timer.elapsed().as_secs_f64());

            // 10, 11. Authorization: the request's own action, and reading
            // the source of a copy, each by the role policy of a session
            // token and by the bucket policy of its bucket.
            let mut checks = vec![resolve_s3_action_and_resource(&req)];
            if let Some(source) = copy_source_resource(req.headers()) {
                checks.push(("s3:GetObject".to_string(), source));
            }
            let is_policy_op = query_params.contains_key("policy");
            for (s3_action, s3_resource) in &checks {
                if !authorized(
                    &state,
                    role_arn_from_token.as_deref(),
                    evaluation_context.as_ref(),
                    s3_action,
                    s3_resource,
                    is_policy_op,
                )
                .await
                {
                    let res = s3_error_response(&AuthError::MissingAuth);
                    audit_ctx.role_arn = role_arn_from_token;
                    audit_ctx.log(
                        &state,
                        res.status().as_u16(),
                        Some("AccessDenied".to_string()),
                        &query_params,
                    );
                    return res;
                }
            }

            // 12. The body: what the signature covers is only its hash, or
            // the seed of its chunk signatures.
            let verifier = ChunkVerifier::new(
                signing_key,
                credentials.timestamp.clone(),
                format!(
                    "{}/{}/{}/aws4_request",
                    credentials.date, credentials.region, credentials.service
                ),
                credentials.signature.clone(),
            );
            let mut req = match payload(req, Some(verifier)) {
                Ok(req) => req,
                Err(e) => {
                    audit_ctx.role_arn = role_arn_from_token;
                    return auth_failure(&e, &auth_timer, &audit_ctx, &state, &query_params);
                }
            };
            if let Some(ctx) = evaluation_context {
                req.extensions_mut().insert(ctx);
            }
            let res = next.run(req).await;

            audit_ctx.role_arn = role_arn_from_token;
            audit_ctx.log(&state, res.status().as_u16(), None, &query_params);
            res
        }
        Err(e) => {
            if let AuthError::SignatureDoesNotMatch {
                canonical_request,
                string_to_sign,
            } = &e
            {
                tracing::warn!(
                    "Signature mismatch. CR: {}, S2S: {}",
                    canonical_request,
                    string_to_sign
                );
            }
            audit_ctx.role_arn = role_arn_from_token;
            auth_failure(&e, &auth_timer, &audit_ctx, &state, &query_params)
        }
    }
}

/// The resource `x-amz-copy-source` reads: `arn:dfs:s3:::<bucket>/<key>`.
fn copy_source_resource(headers: &axum::http::HeaderMap) -> Option<String> {
    let source = headers.get("x-amz-copy-source")?.to_str().ok()?;
    let source = percent_encoding::percent_decode_str(source).decode_utf8_lossy();
    let source = source.split('?').next().unwrap_or_default();
    Some(format!("arn:dfs:s3:::{}", source.trim_start_matches('/')))
}

/// Whether `action` on `resource` is allowed: by the role policy when the
/// request carries a session token (denied if the gateway has no role
/// policies), and not explicitly denied by the bucket policy of the
/// resource's bucket (not consulted for `?policy` requests themselves).
async fn authorized(
    state: &AppState,
    role_arn: Option<&str>,
    context: Option<&EvaluationContext>,
    action: &str,
    resource: &str,
    is_policy_op: bool,
) -> bool {
    if let Some(role_arn) = role_arn {
        let (Some(pe), Some(ctx)) = (&state.policy_evaluator, context) else {
            tracing::warn!("No role policy to evaluate {} on {}", action, resource);
            IAM_POLICY_EVALUATIONS
                .with_label_values(&["deny", action])
                .inc();
            return false;
        };
        let policy_timer = Instant::now();
        let allowed = pe.evaluate(action, resource, role_arn, ctx);
        IAM_POLICY_EVAL_DURATION
            .with_label_values(&[] as &[&str])
            .observe(policy_timer.elapsed().as_secs_f64());
        IAM_POLICY_EVALUATIONS
            .with_label_values(&[if allowed { "allow" } else { "deny" }, action])
            .inc();
        if !allowed {
            tracing::warn!("Policy evaluation failed for {} on {}", action, resource);
            return false;
        }
    }
    if is_policy_op {
        return true;
    }
    let Some(bucket) = resource
        .strip_prefix("arn:dfs:s3:::")
        .and_then(|r| r.split('/').next())
        .filter(|b| !b.is_empty() && *b != "*")
    else {
        return true;
    };
    let policy_path = format!("/{bucket}/.s3_bucket_policy");
    let Ok(data) = state.client.get_file_content(&policy_path).await else {
        return true;
    };
    let Ok(policy_doc) = serde_json::from_slice::<BucketPolicyDocument>(&data) else {
        return true;
    };
    match BucketPolicyEvaluator::new(policy_doc).evaluate(role_arn, action, resource) {
        PolicyResult::ExplicitDeny => {
            IAM_POLICY_EVALUATIONS
                .with_label_values(&["deny", action])
                .inc();
            false
        }
        PolicyResult::Allow => {
            IAM_POLICY_EVALUATIONS
                .with_label_values(&["allow", action])
                .inc();
            true
        }
        PolicyResult::NotApplicable => true,
    }
}

const STREAMING_SIGNED: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
const STREAMING_SIGNED_TRAILER: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";
const STREAMING_UNSIGNED_TRAILER: &str = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

/// The request with its body checked against `x-amz-content-sha256` as it
/// is read: a SHA-256 must be the body's, and an aws-chunked body is
/// replaced by its data (its chunk signatures checked) and its trailers
/// (their signature checked), as HTTP trailers. A check that fails fails
/// the body (see crate::body), not this call. Without a verifier (auth is
/// off) nothing is checked, but the chunk framing is still removed. The
/// chunks of STREAMING-UNSIGNED-PAYLOAD-TRAILER are never signed.
fn payload(
    req: Request<Body>,
    verifier: Option<ChunkVerifier>,
) -> Result<Request<Body>, AuthError> {
    let declared = req
        .headers()
        .get("x-amz-content-sha256")
        .map(|v| v.to_str().unwrap_or_default().to_string());
    let Some(declared) = declared else {
        return Ok(req);
    };
    let is_hash = declared.len() == 64 && declared.bytes().all(|b| b.is_ascii_hexdigit());
    if declared == "UNSIGNED-PAYLOAD" || (is_hash && verifier.is_none()) {
        return Ok(req);
    }
    let (mut parts, body) = req.into_parts();
    let data = crate::body::stream(body);
    if is_hash {
        let body = Body::from_stream(crate::body::hashed(data, declared));
        return Ok(Request::from_parts(parts, body));
    }
    let decoder = match declared.as_str() {
        STREAMING_SIGNED => ChunkedDecoder::new(verifier),
        STREAMING_SIGNED_TRAILER => ChunkedDecoder::with_trailers(verifier),
        STREAMING_UNSIGNED_TRAILER => ChunkedDecoder::with_trailers(None),
        _ => return Err(AuthError::UnsupportedPayload(declared)),
    };
    let decoded_length = parts
        .headers
        .get("x-amz-decoded-content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    // The body is plain from here on, of the declared length.
    match decoded_length {
        Some(n) => parts
            .headers
            .insert(axum::http::header::CONTENT_LENGTH, n.into()),
        None => parts.headers.remove(axum::http::header::CONTENT_LENGTH),
    };
    parts.headers.insert(
        "x-amz-content-sha256",
        axum::http::HeaderValue::from_static("UNSIGNED-PAYLOAD"),
    );
    // aws-chunked is the framing just removed, not the object's encoding.
    let encodings: Option<String> = parts
        .headers
        .get(axum::http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            v.split(',')
                .map(str::trim)
                .filter(|e| !e.is_empty() && !e.eq_ignore_ascii_case("aws-chunked"))
                .collect::<Vec<_>>()
                .join(",")
        });
    match encodings {
        Some(e) if !e.is_empty() => {
            if let Ok(v) = axum::http::HeaderValue::from_str(&e) {
                parts
                    .headers
                    .insert(axum::http::header::CONTENT_ENCODING, v);
            }
        }
        _ => {
            parts.headers.remove(axum::http::header::CONTENT_ENCODING);
        }
    }
    let body = Body::new(http_body_util::StreamBody::new(crate::body::dechunked(
        data,
        decoder,
        decoded_length,
    )));
    Ok(Request::from_parts(parts, body))
}

pub(crate) fn s3_error_response(err: &AuthError) -> Response {
    let (code, message) = err.to_s3_error();
    let status = match err {
        AuthError::MissingAuth => StatusCode::FORBIDDEN,
        AuthError::InvalidAccessKey { .. } => StatusCode::FORBIDDEN,
        AuthError::SignatureDoesNotMatch { .. } => StatusCode::FORBIDDEN,
        AuthError::RequestTimeTooSkewed { .. } => StatusCode::FORBIDDEN,
        AuthError::InvalidCredentialScope { .. } => StatusCode::BAD_REQUEST,
        AuthError::InsecureTransport => StatusCode::FORBIDDEN,
        AuthError::InvalidToken(_) => StatusCode::FORBIDDEN,
        AuthError::ExpiredToken => StatusCode::FORBIDDEN,
        AuthError::InternalError(_) => StatusCode::INTERNAL_SERVER_ERROR,
        AuthError::PayloadHashMismatch => StatusCode::BAD_REQUEST,
        AuthError::ChunkSignatureDoesNotMatch => StatusCode::FORBIDDEN,
        AuthError::MalformedChunkedBody => StatusCode::BAD_REQUEST,
        AuthError::MalformedTrailer => StatusCode::BAD_REQUEST,
        AuthError::UnsupportedPayload(_) => StatusCode::NOT_IMPLEMENTED,
    };

    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>{}</Code>
  <Message>{}</Message>
  <Resource>/</Resource>
</Error>"#,
        code, message
    );

    (status, [("Content-Type", "application/xml")], xml).into_response()
}

fn resolve_s3_action_and_resource(req: &Request<Body>) -> (String, String) {
    let query_params: BTreeMap<String, String> =
        serde_urlencoded::from_str(req.uri().query().unwrap_or("")).unwrap_or_default();
    resolve_s3_action_and_resource_from_parts(req.method(), req.uri().path(), &query_params)
}

fn resolve_s3_action_and_resource_from_parts(
    method: &axum::http::Method,
    path: &str,
    query_params: &BTreeMap<String, String>,
) -> (String, String) {
    // Path format: /bucket or /bucket/key
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();

    let (action, resource) = match (method, parts.as_slice()) {
        (&axum::http::Method::GET, []) => ("s3:ListAllMyBuckets", "arn:dfs:s3:::*".to_string()),
        (&axum::http::Method::GET, [_bucket]) => {
            let action = if query_params.contains_key("acl") {
                "s3:GetBucketAcl"
            } else if query_params.contains_key("tagging") {
                "s3:GetBucketTagging"
            } else if query_params.contains_key("policy") {
                "s3:GetBucketPolicy"
            } else if query_params.contains_key("cors") {
                "s3:GetBucketCORS"
            } else if query_params.contains_key("location") {
                "s3:GetBucketLocation"
            } else {
                "s3:ListBucket"
            };
            (action, format!("arn:dfs:s3:::{}", _bucket))
        }
        (&axum::http::Method::GET, [_bucket, ..]) => {
            let action = if query_params.contains_key("acl") {
                "s3:GetObjectAcl"
            } else if query_params.contains_key("tagging") {
                "s3:GetObjectTagging"
            } else if query_params.contains_key("attributes") {
                "s3:GetObjectAttributes"
            } else {
                "s3:GetObject"
            };
            (action, format!("arn:dfs:s3:::{}", parts.join("/")))
        }
        (&axum::http::Method::PUT, [_bucket]) => {
            let action = if query_params.contains_key("acl") {
                "s3:PutBucketAcl"
            } else if query_params.contains_key("tagging") {
                "s3:PutBucketTagging"
            } else if query_params.contains_key("policy") {
                "s3:PutBucketPolicy"
            } else if query_params.contains_key("cors") {
                "s3:PutBucketCORS"
            } else {
                "s3:CreateBucket"
            };
            (action, format!("arn:dfs:s3:::{}", _bucket))
        }
        (&axum::http::Method::PUT, [_bucket, ..]) => {
            let action = if query_params.contains_key("acl") {
                "s3:PutObjectAcl"
            } else if query_params.contains_key("tagging") {
                "s3:PutObjectTagging"
            } else {
                "s3:PutObject"
            };
            (action, format!("arn:dfs:s3:::{}", parts.join("/")))
        }
        (&axum::http::Method::DELETE, [_bucket]) => {
            let action = if query_params.contains_key("tagging") {
                "s3:DeleteBucketTagging"
            } else if query_params.contains_key("policy") {
                "s3:DeleteBucketPolicy"
            } else if query_params.contains_key("cors") {
                // S3 has no separate permission for deleting it.
                "s3:PutBucketCORS"
            } else {
                "s3:DeleteBucket"
            };
            (action, format!("arn:dfs:s3:::{}", _bucket))
        }
        (&axum::http::Method::DELETE, [_bucket, ..]) => {
            let action = if query_params.contains_key("tagging") {
                "s3:DeleteObjectTagging"
            } else {
                "s3:DeleteObject"
            };
            (action, format!("arn:dfs:s3:::{}", parts.join("/")))
        }
        (&axum::http::Method::HEAD, [_bucket]) => {
            ("s3:HeadBucket", format!("arn:dfs:s3:::{}", _bucket))
        }
        (&axum::http::Method::HEAD, [_bucket, ..]) => {
            ("s3:HeadObject", format!("arn:dfs:s3:::{}", parts.join("/")))
        }
        (&axum::http::Method::POST, [_bucket, ..]) => {
            let action =
                if query_params.contains_key("uploads") || query_params.contains_key("uploadId") {
                    "s3:PutObject" // Multipart upload actions
                } else {
                    "s3:Unknown"
                };
            (action, format!("arn:dfs:s3:::{}", parts.join("/")))
        }
        _ => ("s3:Unknown", "arn:dfs:s3:::*".to_string()),
    };

    (action.to_string(), resource.to_string())
}

struct AuditContext {
    request_id: String,
    remote_ip: String,
    user_agent: Option<String>,
    method: axum::http::Method,
    path: String,
    start_time: DateTime<Utc>,
    user_id: String,
    role_arn: Option<String>,
}

impl AuditContext {
    fn log(
        &self,
        state: &AppState,
        status_code: u16,
        error_code: Option<String>,
        query_params: &BTreeMap<String, String>,
    ) {
        if let Some(logger) = &state.audit_logger {
            let (action, resource) =
                resolve_s3_action_and_resource_from_parts(&self.method, &self.path, query_params);
            let now = Utc::now();
            let duration = now
                .signed_duration_since(self.start_time)
                .num_milliseconds() as u64;
            logger.log(AuditRecord {
                timestamp: now.to_rfc3339(),
                timestamp_ms: now.timestamp_millis() as u64,
                request_id: self.request_id.clone(),
                remote_ip: self.remote_ip.clone(),
                user_id: self.user_id.clone(),
                role_arn: self.role_arn.clone(),
                action,
                resource,
                status_code,
                error_code,
                user_agent: self.user_agent.clone(),
                duration_ms: Some(duration),
                previous_hash: None,
                record_hash: None,
            });
        }
    }
}

fn extract_remote_ip(req: &Request<Body>) -> String {
    req.extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|axum::extract::ConnectInfo(addr)| addr.ip().to_string())
        .or_else(|| {
            req.headers()
                .get("x-real-ip")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
        })
        .or_else(|| {
            req.headers()
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.split(',').next())
                .map(|s| s.trim().to_string())
        })
        .unwrap_or_else(|| "unknown".to_string())
}

fn normalize_query_string(query_string_raw: &str) -> String {
    let mut raw_query_pairs: Vec<(&str, &str)> = query_string_raw
        .split('&')
        .filter(|s| !s.is_empty())
        .filter(|s| !s.starts_with("X-Amz-Signature=") && *s != "X-Amz-Signature")
        .map(|pair| {
            let mut split = pair.splitn(2, '=');
            let k = split.next().unwrap_or("");
            let v = split.next().unwrap_or("");
            (k, v)
        })
        .collect();

    raw_query_pairs.sort_by(|(k1, v1), (k2, v2)| match k1.cmp(k2) {
        std::cmp::Ordering::Equal => v1.cmp(v2),
        other => other,
    });

    let mut normalized_query_parts = Vec::new();
    for (k, v) in raw_query_pairs {
        normalized_query_parts.push(format!("{}={}", k, v));
    }
    normalized_query_parts.join("&")
}

/// Record an authentication failure in metrics and return an error response with audit log.
fn auth_failure(
    err: &AuthError,
    auth_timer: &Instant,
    audit_ctx: &AuditContext,
    state: &AppState,
    query_params: &BTreeMap<String, String>,
) -> Response {
    let error_type = classify_auth_error(err);
    IAM_AUTH_REQUESTS
        .with_label_values(&["failure", &error_type])
        .inc();
    IAM_AUTH_DURATION
        .with_label_values(&["failure"])
        .observe(auth_timer.elapsed().as_secs_f64());
    let res = s3_error_response(err);
    let (err_code, _) = err.to_s3_error();
    audit_ctx.log(state, res.status().as_u16(), Some(err_code), query_params);
    res
}

/// Resolve the secret key for signature verification.
/// Returns (secret_key, optional_role_arn, optional_evaluation_context) on success,
/// or an auth error response on failure.
#[allow(clippy::result_large_err)]
fn resolve_secret_key(
    state: &AppState,
    sts_token: Option<&str>,
    credentials: &dfs_common::auth::ParsedCredentials,
    query_params: &BTreeMap<String, String>,
    auth_timer: &Instant,
    audit_ctx: &mut AuditContext,
) -> Result<(String, Option<String>, Option<EvaluationContext>), Response> {
    if let Some(token) = sts_token {
        let sts_mgr = match state.sts_token_manager.as_ref() {
            Some(m) => m,
            None => {
                return Err(s3_error_response(&AuthError::InternalError(
                    "STS is not enabled on this server".to_string(),
                )));
            }
        };

        let session_data = match sts_mgr.decrypt_token(token) {
            Ok(data) => data,
            Err(e) => {
                return Err(auth_failure(&e, auth_timer, audit_ctx, state, query_params));
            }
        };

        let now = Utc::now().timestamp() as u64;
        if session_data.expiration < now {
            audit_ctx.role_arn = Some(session_data.role_arn.clone());
            return Err(auth_failure(
                &AuthError::ExpiredToken,
                auth_timer,
                audit_ctx,
                state,
                query_params,
            ));
        }

        Ok((
            session_data.temp_secret_key,
            Some(session_data.role_arn),
            Some(session_data.claims.to_policy_context()),
        ))
    } else {
        match state
            .credential_provider
            .get_secret_key(&credentials.access_key)
        {
            Some(k) => Ok((k, None, None)),
            None => {
                let err = AuthError::InvalidAccessKey {
                    access_key: credentials.access_key.clone(),
                };
                Err(auth_failure(
                    &err,
                    auth_timer,
                    audit_ctx,
                    state,
                    query_params,
                ))
            }
        }
    }
}

/// Build the SigningInput from request headers and credentials.
fn build_signing_input(
    req: &Request<Body>,
    credentials: &dfs_common::auth::ParsedCredentials,
    method: &str,
    path: &str,
    normalized_query_string: String,
) -> SigningInput {
    let mut normalized_headers = BTreeMap::new();
    let mut signed_headers_vec = Vec::new();
    for name in &credentials.signed_headers {
        let name_lower = name.to_lowercase();
        let header_values = req.headers().get_all(&name_lower);
        let mut vals = Vec::new();
        for val in header_values {
            if let Ok(s) = val.to_str() {
                vals.push(s.split_whitespace().collect::<Vec<_>>().join(" "));
            }
        }
        let joined = vals.join(",");
        normalized_headers.insert(name_lower.clone(), vec![joined]);
        signed_headers_vec.push(name_lower);
    }
    signed_headers_vec.sort();
    let signed_headers_list = signed_headers_vec.join(";");

    let payload_hash = req
        .headers()
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| "UNSIGNED-PAYLOAD".to_string());

    SigningInput {
        method: method.to_string(),
        path: path.to_string(),
        query_string: normalized_query_string,
        headers: normalized_headers,
        signed_headers_list,
        payload_hash,
    }
}

fn presigned_is_expired(
    request_timestamp: &str,
    expires_secs: i64,
    now: chrono::DateTime<Utc>,
) -> bool {
    match parse_amz_timestamp(request_timestamp) {
        Some(req_time) => {
            let expiry = req_time + chrono::Duration::seconds(expires_secs);
            now > expiry
        }
        None => true, // treat unparseable timestamp as expired
    }
}

/// Parses an X-Amz-Date (`20130524T000000Z`, always UTC) or RFC 3339 timestamp.
/// The basic format has no offset, so it must be parsed as a naive UTC time:
/// `DateTime::parse_from_str` rejects it, which refused every presigned URL.
fn parse_amz_timestamp(timestamp: &str) -> Option<chrono::DateTime<Utc>> {
    DateTime::parse_from_rfc3339(timestamp)
        .map(|dt| dt.with_timezone(&Utc))
        .ok()
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(timestamp, "%Y%m%dT%H%M%SZ")
                .ok()
                .map(|naive| naive.and_utc())
        })
}

/// Map AuthError variants to metric-friendly error_type labels.
pub(crate) fn classify_auth_error(err: &AuthError) -> String {
    match err {
        AuthError::MissingAuth => "missing_auth",
        AuthError::InvalidAccessKey { .. } => "invalid_access_key",
        AuthError::SignatureDoesNotMatch { .. } => "signature_mismatch",
        AuthError::RequestTimeTooSkewed { .. } => "clock_skew",
        AuthError::InvalidCredentialScope { .. } => "invalid_credential_scope",
        AuthError::ExpiredToken => "expired_token",
        AuthError::InvalidToken(_) => "invalid_token",
        AuthError::InsecureTransport => "insecure_transport",
        AuthError::InternalError(_) => "internal_error",
        AuthError::PayloadHashMismatch => "payload_hash_mismatch",
        AuthError::ChunkSignatureDoesNotMatch => "chunk_signature_mismatch",
        AuthError::MalformedChunkedBody => "malformed_chunked_body",
        AuthError::MalformedTrailer => "malformed_trailer",
        AuthError::UnsupportedPayload(_) => "unsupported_payload",
    }
    .to_string()
}

/// Whether a request is an STS AssumeRoleWithWebIdentity call, which carries
/// its own credentials (an OIDC token) instead of a signature. Only requests
/// that `handle_root` dispatches to the STS handler qualify: the root path
/// with an `Action` parameter equal to the action. Any other path is an S3
/// request and must be authenticated, whatever its query string holds.
fn is_sts_request(path: &str, query: Option<&str>) -> bool {
    path == "/"
        && query.is_some_and(|q| {
            serde_urlencoded::from_str::<Vec<(String, String)>>(q)
                .unwrap_or_default()
                .iter()
                .any(|(k, v)| k == "Action" && v == "AssumeRoleWithWebIdentity")
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn test_only_root_sts_calls_skip_authentication() {
        let sts = Some("Action=AssumeRoleWithWebIdentity&WebIdentityToken=t");
        assert!(is_sts_request("/", sts));
        // GET and POST reach the same handler, so the method does not matter.
        assert!(is_sts_request(
            "/",
            Some("Action=AssumeRoleWithWebIdentity")
        ));
        // The action on a bucket or object path must not skip auth.
        assert!(!is_sts_request("/bucket", sts));
        assert!(!is_sts_request("/bucket/key", sts));
        assert!(!is_sts_request(
            "/",
            Some("XAction=AssumeRoleWithWebIdentity")
        ));
        assert!(!is_sts_request(
            "/",
            Some("Action=AssumeRoleWithWebIdentityX")
        ));
        assert!(!is_sts_request(
            "/",
            Some("prefix=Action=AssumeRoleWithWebIdentity")
        ));
        assert!(!is_sts_request("/", None));
    }

    #[test]
    fn parse_amz_timestamp_accepts_basic_and_rfc3339() {
        let basic = parse_amz_timestamp("20261215T064310Z").expect("basic format");
        assert_eq!(basic.to_rfc3339(), "2026-12-15T06:43:10+00:00");
        assert!(parse_amz_timestamp("2026-12-15T06:43:10Z").is_some());
        assert!(parse_amz_timestamp("not-a-date").is_none());
    }

    #[test]
    fn test_normalize_query_string_excludes_x_amz_signature() {
        let raw = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=abc123&X-Amz-Expires=3600";
        let normalized = normalize_query_string(raw);
        assert!(
            !normalized.contains("X-Amz-Signature"),
            "Got: {}",
            normalized
        );
        assert!(
            normalized.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"),
            "Got: {}",
            normalized
        );
        assert!(
            normalized.contains("X-Amz-Expires=3600"),
            "Got: {}",
            normalized
        );
    }

    #[test]
    fn test_normalize_query_string_sorts_params() {
        let raw = "Z-Param=z&A-Param=a";
        let normalized = normalize_query_string(raw);
        let a_idx = normalized.find("A-Param").unwrap();
        let z_idx = normalized.find("Z-Param").unwrap();
        assert!(a_idx < z_idx, "A should come before Z, got: {}", normalized);
    }

    #[test]
    fn test_normalize_query_string_without_signature_unchanged() {
        let raw = "list-type=2&prefix=foo";
        let normalized = normalize_query_string(raw);
        assert!(normalized.contains("list-type=2"), "Got: {}", normalized);
        assert!(normalized.contains("prefix=foo"), "Got: {}", normalized);
    }

    #[test]
    fn test_presigned_not_expired() {
        let now = Utc::now();
        let ts = (now - chrono::Duration::seconds(30))
            .format("%Y%m%dT%H%M%SZ")
            .to_string();
        assert!(
            !presigned_is_expired(&ts, 3600, now),
            "30-second-old URL with 1hr expiry should be valid"
        );
    }

    #[test]
    fn test_presigned_expired() {
        let now = Utc::now();
        let ts = (now - chrono::Duration::seconds(7200))
            .format("%Y%m%dT%H%M%SZ")
            .to_string();
        assert!(
            presigned_is_expired(&ts, 3600, now),
            "2-hour-old URL with 1hr expiry should be expired"
        );
    }

    fn put(sha: &str, body: &'static [u8]) -> Request<Body> {
        Request::builder()
            .method("PUT")
            .uri("/b/k")
            .header("x-amz-content-sha256", sha)
            .body(Body::from(body))
            .unwrap()
    }

    fn verifier() -> ChunkVerifier {
        ChunkVerifier::new(vec![1; 32], "t".into(), "s".into(), "seed".into())
    }

    /// The body of a request, or the error it failed with.
    async fn body_of(req: Request<Body>) -> Result<Vec<u8>, crate::body::BodyError> {
        crate::body::read_all(req.into_body(), 1 << 20)
            .await
            .map(|b| b.to_vec())
    }

    #[tokio::test]
    async fn test_payload_checks_the_signed_hash() {
        use crate::body::BodyError;
        let hash = hex::encode(Sha256::digest(b"data"));
        let req = payload(put(&hash, b"data"), Some(verifier())).unwrap();
        assert_eq!(body_of(req).await.unwrap(), b"data");
        let req = payload(put(&hash, b"dat4"), Some(verifier())).unwrap();
        assert!(matches!(
            body_of(req).await,
            Err(BodyError::Auth(AuthError::PayloadHashMismatch))
        ));
        let req = payload(put(&hash, b"dat4"), None).unwrap();
        assert!(
            body_of(req).await.is_ok(),
            "with auth off nothing is checked"
        );
        let req = payload(put("UNSIGNED-PAYLOAD", b"x"), Some(verifier())).unwrap();
        assert!(body_of(req).await.is_ok());
        assert!(matches!(
            payload(put("STREAMING-SOMETHING-ELSE", b"x"), None),
            Err(AuthError::UnsupportedPayload(_))
        ));
    }

    #[tokio::test]
    async fn test_payload_removes_the_chunk_framing() {
        use crate::body::BodyError;
        let framed: &[u8] = b"4;chunk-signature=aa\r\ndata\r\n0;chunk-signature=bb\r\n\r\n";
        let mut req = put(STREAMING_SIGNED, framed);
        req.headers_mut()
            .insert("x-amz-decoded-content-length", 4.into());
        let req = payload(req, None).unwrap();
        assert_eq!(
            req.headers()["x-amz-content-sha256"],
            "UNSIGNED-PAYLOAD",
            "the handler gets a plain body"
        );
        assert_eq!(req.headers()["content-length"], "4");
        assert_eq!(body_of(req).await.unwrap(), b"data");
        let req = payload(put(STREAMING_SIGNED, framed), Some(verifier())).unwrap();
        assert!(matches!(
            body_of(req).await,
            Err(BodyError::Auth(AuthError::ChunkSignatureDoesNotMatch))
        ));
    }

    #[tokio::test]
    async fn test_payload_hands_the_trailers_on() {
        use crate::body::BodyError;
        let framed: &[u8] = b"4\r\ndata\r\n0\r\nx-amz-checksum-crc32:rfo+Tw==\r\n\r\n";
        let mut req = put(STREAMING_UNSIGNED_TRAILER, framed);
        req.headers_mut()
            .insert("x-amz-decoded-content-length", 4.into());
        req.headers_mut()
            .insert("content-encoding", "gzip, aws-chunked".parse().unwrap());
        // With auth on, the unsigned chunks are not checked against a verifier.
        let req = payload(req, Some(verifier())).unwrap();
        assert_eq!(req.headers()["content-encoding"], "gzip");
        let (data, trailers) = crate::body::with_trailers(req.into_body());
        let data: Vec<_> = futures_util::StreamExt::collect(data).await;
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].as_ref().unwrap().as_ref(), b"data");
        assert_eq!(trailers.get().unwrap()["x-amz-checksum-crc32"], "rfo+Tw==");

        let mut req = put(STREAMING_UNSIGNED_TRAILER, framed);
        req.headers_mut()
            .insert("content-encoding", "aws-chunked".parse().unwrap());
        let req = payload(req, None).unwrap();
        assert!(req.headers().get("content-encoding").is_none());

        // The signed variant needs the trailer signature.
        let req = payload(put(STREAMING_SIGNED_TRAILER, framed), Some(verifier())).unwrap();
        assert!(matches!(
            body_of(req).await,
            Err(BodyError::Auth(AuthError::ChunkSignatureDoesNotMatch))
        ));
    }

    #[test]
    fn test_cors_requests_map_to_cors_actions() {
        let q: BTreeMap<String, String> = [("cors".to_string(), String::new())].into();
        let action =
            |m: axum::http::Method| resolve_s3_action_and_resource_from_parts(&m, "/b", &q).0;
        assert_eq!(action(axum::http::Method::GET), "s3:GetBucketCORS");
        assert_eq!(action(axum::http::Method::PUT), "s3:PutBucketCORS");
        assert_eq!(action(axum::http::Method::DELETE), "s3:PutBucketCORS");
    }
}
