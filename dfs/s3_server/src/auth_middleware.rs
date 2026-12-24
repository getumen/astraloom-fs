use crate::iam_metrics::*;
use crate::request::{self, S3Request};
use crate::state::{AppState, PolicyEvaluator};
use axum::{
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use dfs_common::auth::audit::AuditRecord;
use dfs_common::auth::bucket_policy::{BucketPolicyDocument, BucketPolicyEvaluator};
use dfs_common::auth::chunked::{ChunkVerifier, ChunkedDecoder};
use dfs_common::auth::credentials::AccessKey;
use dfs_common::auth::decide::{self, Caller, Level, Operation};
use dfs_common::auth::pattern::Verdict;
use dfs_common::auth::policy::EvaluationContext;
use dfs_common::auth::{parse_credentials, AuthError, SigningInput};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

/// Whom a request is from. An extension of the request, for the handlers that
/// authorize more than the request as a whole.
#[derive(Debug, Clone)]
pub enum Identity {
    /// Authentication is off: everything is allowed.
    Anyone,
    Key(Arc<AccessKey>),
    Session {
        role_arn: String,
        context: EvaluationContext,
    },
}

impl Identity {
    fn role_arn(&self) -> Option<&str> {
        match self {
            Identity::Session { role_arn, .. } => Some(role_arn),
            _ => None,
        }
    }
}

pub async fn auth_middleware(
    State(state): State<AppState>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    let Some(about) = S3Request::of(&req) else {
        return malformed();
    };
    req.extensions_mut().insert(about.clone());

    // 1. Auth enabled check
    if !state.auth_enabled {
        req.extensions_mut().insert(Identity::Anyone);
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
        start_time,
        user_id: "anonymous".to_string(),
        role_arn: None,
        action: request::action(about.operation),
        resource: about.resource(),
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
            return auth_failure(&e, &auth_timer, &audit_ctx, &state);
        }
    };

    // 5. Whether the signature still counts (`decide::in_time`)
    let refuse = |err: AuthError| auth_failure(&err, &auth_timer, &audit_ctx, &state);
    let Some(signed_at) = parse_amz_timestamp(&credentials.timestamp) else {
        return refuse(AuthError::MissingAuth);
    };
    // The key is derived from the date, so it has to be that of the time.
    if credentials.date != signed_at.format("%Y%m%d").to_string() {
        return refuse(AuthError::MissingAuth);
    }
    let expires = if is_presigned {
        let expires = query_params.get("X-Amz-Expires");
        match expires.and_then(|v| v.parse::<i64>().ok()) {
            Some(n) if 0 < n && n <= decide::MAX_EXPIRES_SECS => Some(n),
            _ => return refuse(AuthError::MissingAuth),
        }
    } else {
        None
    };
    let now = Utc::now();
    if !decide::in_time(signed_at.timestamp(), now.timestamp(), expires) {
        return refuse(if is_presigned && signed_at < now {
            AuthError::ExpiredToken
        } else {
            AuthError::RequestTimeTooSkewed {
                server_time: now.to_rfc3339(),
                request_time: signed_at.to_rfc3339(),
            }
        });
    }
    if let Some(header) = uncovered(req.headers(), &credentials.signed_headers) {
        tracing::warn!("The header {header} is not signed");
        return refuse(AuthError::HeadersNotSigned(header));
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
        return auth_failure(&err, &auth_timer, &audit_ctx, &state);
    }

    // 7. Retrieve secret key (STS token or credential provider)
    let sts_token = req
        .headers()
        .get("x-amz-security-token")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .or_else(|| query_params.get("X-Amz-Security-Token").cloned());

    let (secret_key, identity) = match resolve_secret_key(
        &state,
        sts_token.as_deref(),
        &credentials,
        &auth_timer,
        &mut audit_ctx,
    ) {
        Ok(result) => result,
        Err(response) => return response,
    };

    let role_arn_from_token = identity.role_arn().map(str::to_string);

    // Use cache for signing key
    let signing_key = if let Some(key) = state.signing_key_cache.get(&secret_key, &credentials.date)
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
            .insert(&secret_key, &credentials.date, key.clone());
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
        return auth_failure(&AuthError::MissingAuth, &auth_timer, &audit_ctx, &state);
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

            // 10, 11. Authorization
            if !authorized(&state, &identity, &about).await {
                let res = s3_error_response(&AuthError::MissingAuth);
                audit_ctx.role_arn = role_arn_from_token;
                audit_ctx.log(
                    &state,
                    res.status().as_u16(),
                    Some("AccessDenied".to_string()),
                );
                return res;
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
                    return auth_failure(&e, &auth_timer, &audit_ctx, &state);
                }
            };
            req.extensions_mut().insert(identity);
            let res = next.run(req).await;

            audit_ctx.role_arn = role_arn_from_token;
            audit_ctx.log(&state, res.status().as_u16(), None);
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
            auth_failure(&e, &auth_timer, &audit_ctx, &state)
        }
    }
}

fn malformed() -> Response {
    crate::objects::error(
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "The path or a parameter of the request is malformed.",
        "/",
    )
}

/// A header that the signature has to cover and does not (`decide::is_covered`).
fn uncovered(headers: &axum::http::HeaderMap, signed: &[String]) -> Option<String> {
    let names = headers.keys().map(|name| name.as_str());
    let is_signed = |name: &str| signed.iter().any(|s| s.eq_ignore_ascii_case(name));
    names
        .into_iter()
        .find(|name| !decide::is_covered(name, is_signed(name)))
        .map(str::to_string)
}

/// Whether the caller may do what the request is about (`decide::permits`).
pub async fn authorized(state: &AppState, who: &Identity, about: &S3Request) -> bool {
    let op = about.operation;
    let action = request::action(op);
    let resource = about.resource();
    let source = about.source.as_ref();
    let source_resource = source.map(|(bucket, key)| request::resource(&format!("{bucket}/{key}")));
    let read = request::action(Operation::GetObject);
    let caller = match who {
        Identity::Anyone => return true,
        Identity::Key(key) => Caller::Key {
            bucket: key.level(&about.bucket),
            source: source.map_or(Level::None, |(bucket, _)| key.level(bucket)),
        },
        Identity::Session { role_arn, context } => {
            let evaluator = state.policy_evaluator.as_deref();
            let allows = |action: &str, resource: &str| {
                role_allows(evaluator, role_arn, context, action, resource)
            };
            Caller::Role {
                // Of these every object is authorized by itself.
                target: op == Operation::DeleteObjects || allows(action, &resource),
                source: source_resource.as_ref().is_some_and(|r| allows(read, r)),
            }
        }
    };
    let refused = || {
        tracing::warn!("{who:?} may not do {action} on {resource}");
        IAM_POLICY_EVALUATIONS
            .with_label_values(&["deny", action])
            .inc();
        false
    };
    // Whatever the policies of the buckets say, which are read from the cluster.
    if !decide::permits(op, caller, false, false) {
        return refused();
    }
    let role_arn = who.role_arn();
    let denied = !about.bucket.is_empty()
        && !decide::on_policy(op)
        && denied_by_policy(
            load_policy(state, &about.bucket).await,
            role_arn,
            action,
            &resource,
        );
    let source_denied = match (source, source_resource) {
        (Some((bucket, _)), Some(resource)) => {
            denied_by_policy(load_policy(state, bucket).await, role_arn, read, &resource)
        }
        _ => false,
    };
    if !decide::permits(op, caller, denied, source_denied) {
        return refused();
    }
    IAM_POLICY_EVALUATIONS
        .with_label_values(&["allow", action])
        .inc();
    true
}

/// Whether a list of buckets shows this one.
pub fn sees_bucket(state: &AppState, who: &Identity, bucket: &str) -> bool {
    match who {
        Identity::Anyone => true,
        Identity::Key(key) => key.level(bucket) >= Level::Read,
        Identity::Session { role_arn, context } => {
            let evaluator = state.policy_evaluator.as_deref();
            let list = request::action(Operation::ListObjects);
            role_allows(
                evaluator,
                role_arn,
                context,
                list,
                &request::resource(bucket),
            )
        }
    }
}

/// Without policies of roles a session may do nothing.
fn role_allows(
    evaluator: Option<&PolicyEvaluator>,
    role_arn: &str,
    context: &EvaluationContext,
    action: &str,
    resource: &str,
) -> bool {
    let Some(evaluator) = evaluator else {
        tracing::warn!("No role policy to evaluate {} on {}", action, resource);
        return false;
    };
    let policy_timer = Instant::now();
    let allowed = evaluator.evaluate(action, resource, role_arn, context);
    IAM_POLICY_EVAL_DURATION
        .with_label_values(&[] as &[&str])
        .observe(policy_timer.elapsed().as_secs_f64());
    allowed
}

/// The policy of a bucket, if it has one.
async fn load_policy(state: &AppState, bucket: &str) -> anyhow::Result<Option<Vec<u8>>> {
    let path = crate::handlers::policy_path(bucket);
    if state.client.get_file_info(&path).await?.is_none() {
        return Ok(None);
    }
    state.client.get_file_content(&path).await.map(Some)
}

/// Whether the policy of a bucket denies the action. So does one that cannot be
/// read: it may.
fn denied_by_policy(
    policy: anyhow::Result<Option<Vec<u8>>>,
    role_arn: Option<&str>,
    action: &str,
    resource: &str,
) -> bool {
    let document = match policy {
        Ok(None) => return false,
        Ok(Some(data)) => serde_json::from_slice::<BucketPolicyDocument>(&data).map_err(Into::into),
        Err(e) => Err(e),
    };
    match document {
        Ok(document) => {
            BucketPolicyEvaluator::new(document).evaluate(role_arn, action, resource)
                == Verdict::Denied
        }
        Err(e) => {
            tracing::error!("The policy for {resource} cannot be read: {e:#}");
            true
        }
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
        AuthError::MissingAuth | AuthError::HeadersNotSigned(_) => StatusCode::FORBIDDEN,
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

struct AuditContext {
    request_id: String,
    remote_ip: String,
    user_agent: Option<String>,
    start_time: DateTime<Utc>,
    user_id: String,
    role_arn: Option<String>,
    action: &'static str,
    resource: String,
}

impl AuditContext {
    fn log(&self, state: &AppState, status_code: u16, error_code: Option<String>) {
        if let Some(logger) = &state.audit_logger {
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
                action: self.action.to_string(),
                resource: self.resource.clone(),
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
    audit_ctx.log(state, res.status().as_u16(), Some(err_code));
    res
}

/// Resolve the secret key for signature verification.
/// Returns the secret and whom it is of, or an error response.
#[allow(clippy::result_large_err)]
fn resolve_secret_key(
    state: &AppState,
    sts_token: Option<&str>,
    credentials: &dfs_common::auth::ParsedCredentials,
    auth_timer: &Instant,
    audit_ctx: &mut AuditContext,
) -> Result<(String, Identity), Response> {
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
                return Err(auth_failure(&e, auth_timer, audit_ctx, state));
            }
        };

        // The id is that of the session, or the log would have whatever the
        // caller says.
        if session_data.access_key != credentials.access_key {
            let err = AuthError::InvalidToken("it is of another access key".to_string());
            return Err(auth_failure(&err, auth_timer, audit_ctx, state));
        }

        let now = Utc::now().timestamp() as u64;
        if session_data.expiration < now {
            audit_ctx.role_arn = Some(session_data.role_arn.clone());
            return Err(auth_failure(
                &AuthError::ExpiredToken,
                auth_timer,
                audit_ctx,
                state,
            ));
        }

        Ok((
            session_data.temp_secret_key,
            Identity::Session {
                role_arn: session_data.role_arn,
                context: session_data.claims.to_policy_context(),
            },
        ))
    } else {
        match state.access_keys.get(&credentials.access_key) {
            Some(key) => Ok((key.secret().to_string(), Identity::Key(key))),
            None => {
                let err = AuthError::InvalidAccessKey {
                    access_key: credentials.access_key.clone(),
                };
                Err(auth_failure(&err, auth_timer, audit_ctx, state))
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
        AuthError::HeadersNotSigned(_) => "headers_not_signed",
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
    fn without_role_policies_a_session_may_do_nothing() {
        let context = EvaluationContext::default();
        assert!(!role_allows(
            None,
            "r",
            &context,
            "s3:GetObject",
            "arn:dfs:s3:::b/k"
        ));
    }

    #[test]
    fn a_policy_that_cannot_be_read_denies() {
        let denied = |policy| denied_by_policy(policy, None, "s3:GetObject", "arn:dfs:s3:::b/k");
        let policy = |effect: &str| {
            format!(
                r#"{{"Version": "2012-10-17", "Statement": [{{"Effect": "{effect}", "Principal": "*",
                    "Action": "s3:GetObject", "Resource": "arn:dfs:s3:::b/*"}}]}}"#
            )
        };
        assert!(!denied(Ok(None)));
        assert!(!denied(Ok(Some(policy("Allow").into_bytes()))));
        assert!(denied(Ok(Some(policy("Deny").into_bytes()))));
        assert!(denied(Ok(Some(b"{".to_vec()))));
        assert!(denied(Err(anyhow::anyhow!("no Master"))));
    }

    #[test]
    fn a_header_that_matters_has_to_be_signed() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("host", "h".parse().unwrap());
        headers.insert("accept", "*/*".parse().unwrap());
        headers.insert("x-amz-date", "d".parse().unwrap());
        let host = ["host".to_string()];
        assert_eq!(uncovered(&headers, &host), None);
        assert_eq!(uncovered(&headers, &[]), Some("host".to_string()));
        headers.insert("x-amz-copy-source", "/b/k".parse().unwrap());
        let name = Some("x-amz-copy-source".to_string());
        assert_eq!(uncovered(&headers, &host), name);
    }
}
