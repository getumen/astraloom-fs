//! Bucket CORS: PutBucketCors, GetBucketCors and DeleteBucketCors store a
//! bucket's CORSConfiguration at `/<bucket>/.s3_bucket_cors` (a reserved
//! key). A preflight (OPTIONS with `Origin` and
//! `Access-Control-Request-Method`) needs no signature and is answered from
//! the first matching rule, or refused with 403. A request with `Origin`
//! gets `Access-Control-*` headers when a rule matches its origin and
//! method, as in S3.

use crate::objects::error;
use crate::s3_types::{CorsConfiguration, CorsRule};
use crate::state::AppState;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;

const MAX_RULES: usize = 100;
const METHODS: [&str; 5] = ["GET", "PUT", "POST", "DELETE", "HEAD"];

pub fn config_path(bucket: &str) -> String {
    format!("/{}/.s3_bucket_cors", bucket)
}

/// `pattern` with at most one `*`, matched against `value`.
fn wildcard(pattern: &str, value: &str, ignore_case: bool) -> bool {
    let (p, v) = if ignore_case {
        (pattern.to_ascii_lowercase(), value.to_ascii_lowercase())
    } else {
        (pattern.to_string(), value.to_string())
    };
    match p.split_once('*') {
        None => p == v,
        Some((head, tail)) => {
            v.len() >= head.len() + tail.len() && v.starts_with(head) && v.ends_with(tail)
        }
    }
}

/// The configuration, if it is one S3 accepts.
pub fn parse(body: &[u8]) -> Result<CorsConfiguration, String> {
    let config: CorsConfiguration = std::str::from_utf8(body)
        .ok()
        .and_then(|b| quick_xml::de::from_str(b).ok())
        .ok_or("The XML you provided was not well-formed")?;
    if config.rules.is_empty() || config.rules.len() > MAX_RULES {
        return Err(format!("A CORS configuration has 1 to {} rules", MAX_RULES));
    }
    for rule in &config.rules {
        if rule.allowed_origins.is_empty() || rule.allowed_methods.is_empty() {
            return Err("A CORS rule needs an AllowedOrigin and an AllowedMethod".into());
        }
        if let Some(m) = rule
            .allowed_methods
            .iter()
            .find(|m| !METHODS.contains(&m.as_str()))
        {
            return Err(format!(
                "Found unsupported HTTP method in CORS config: {}",
                m
            ));
        }
        let stars = |v: &Vec<String>| v.iter().any(|s| s.matches('*').count() > 1);
        if stars(&rule.allowed_origins) || stars(&rule.allowed_headers) {
            return Err("An AllowedOrigin or AllowedHeader has at most one wildcard".into());
        }
    }
    Ok(config)
}

/// The first rule allowing `origin`, `method` and every requested header.
pub fn matching_rule<'a>(
    config: &'a CorsConfiguration,
    origin: &str,
    method: &str,
    request_headers: &[String],
) -> Option<&'a CorsRule> {
    config.rules.iter().find(|r| {
        r.allowed_origins.iter().any(|o| wildcard(o, origin, false))
            && r.allowed_methods.iter().any(|m| m == method)
            && request_headers
                .iter()
                .all(|h| r.allowed_headers.iter().any(|a| wildcard(a, h, true)))
    })
}

async fn load(state: &AppState, bucket: &str) -> Option<CorsConfiguration> {
    let data = state
        .client
        .get_file_content(&config_path(bucket))
        .await
        .ok()?;
    parse(&data).ok()
}

fn bucket_of(uri_path: &str) -> Option<&str> {
    uri_path
        .trim_start_matches('/')
        .split('/')
        .next()
        .filter(|b| !b.is_empty())
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn put(headers: &mut HeaderMap, name: &'static str, value: &str) {
    if let Ok(v) = HeaderValue::from_str(value) {
        headers.insert(name, v);
    }
}

/// The headers a matching rule adds to a response to `origin`.
fn allow(headers: &mut HeaderMap, rule: &CorsRule, origin: &str) {
    let any_origin = rule.allowed_origins.iter().any(|o| o == "*");
    put(
        headers,
        "access-control-allow-origin",
        if any_origin { "*" } else { origin },
    );
    if !any_origin {
        put(headers, "access-control-allow-credentials", "true");
    }
    put(
        headers,
        "vary",
        "Origin, Access-Control-Request-Headers, Access-Control-Request-Method",
    );
    if !rule.expose_headers.is_empty() {
        put(
            headers,
            "access-control-expose-headers",
            &rule.expose_headers.join(", "),
        );
    }
}

/// Runs outside authentication: answers preflights, and adds CORS headers
/// to the responses of requests that carry `Origin`.
pub async fn layer(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let origin = header(req.headers(), "origin").map(str::to_string);
    let bucket = bucket_of(req.uri().path()).map(str::to_string);
    let (Some(origin), Some(bucket)) = (origin, bucket) else {
        return next.run(req).await;
    };
    if req.method() == Method::OPTIONS {
        return preflight(&state, &bucket, &origin, req.headers()).await;
    }
    let method = req.method().as_str().to_string();
    let mut response = next.run(req).await;
    if let Some(config) = load(&state, &bucket).await {
        if let Some(rule) = matching_rule(&config, &origin, &method, &[]) {
            allow(response.headers_mut(), rule, &origin);
        }
    }
    response
}

async fn preflight(state: &AppState, bucket: &str, origin: &str, headers: &HeaderMap) -> Response {
    let resource = format!("/{}", bucket);
    let Some(method) = header(headers, "access-control-request-method") else {
        return error(
            StatusCode::BAD_REQUEST,
            "BadRequest",
            "Insufficient information. Origin request header needed.",
            &resource,
        );
    };
    let requested: Vec<String> = header(headers, "access-control-request-headers")
        .map(|h| {
            h.split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let refused = || {
        error(
            StatusCode::FORBIDDEN,
            "AccessForbidden",
            "CORSResponse: This CORS request is not allowed.",
            &resource,
        )
    };
    let Some(config) = load(state, bucket).await else {
        return refused();
    };
    let Some(rule) = matching_rule(&config, origin, method, &requested) else {
        return refused();
    };
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .body(Body::empty())
        .unwrap();
    let h = response.headers_mut();
    allow(h, rule, origin);
    put(
        h,
        "access-control-allow-methods",
        &rule.allowed_methods.join(", "),
    );
    if !requested.is_empty() {
        put(h, "access-control-allow-headers", &requested.join(", "));
    }
    if let Some(age) = rule.max_age_seconds {
        put(h, "access-control-max-age", &age.to_string());
    }
    response
}

pub async fn get_bucket_cors(state: AppState, bucket: &str) -> Response {
    match state.client.get_file_content(&config_path(bucket)).await {
        Ok(data) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/xml")
            .body(Body::from(data))
            .unwrap(),
        Err(_) => error(
            StatusCode::NOT_FOUND,
            "NoSuchCORSConfiguration",
            "The CORS configuration does not exist",
            &format!("/{}", bucket),
        ),
    }
}

pub async fn put_bucket_cors(state: AppState, bucket: &str, body: Bytes) -> Response {
    let resource = format!("/{}", bucket);
    let config = match parse(&body) {
        Ok(c) => c,
        Err(message) => return error(StatusCode::BAD_REQUEST, "MalformedXML", &message, &resource),
    };
    let xml = match quick_xml::se::to_string(&config) {
        Ok(x) => x,
        Err(_) => return crate::objects::empty(StatusCode::INTERNAL_SERVER_ERROR),
    };
    match state
        .client
        .create_file_from_buffer(xml.into_bytes(), &config_path(bucket))
        .await
    {
        Ok(_) => crate::objects::empty(StatusCode::OK),
        Err(e) => crate::objects::failure(&e, &resource),
    }
}

pub async fn delete_bucket_cors(state: AppState, bucket: &str) -> Response {
    let _ = state.client.delete_file(&config_path(bucket)).await;
    crate::objects::empty(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = "<CORSConfiguration>\
        <CORSRule><AllowedOrigin>https://*.example.com</AllowedOrigin>\
        <AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod>\
        <AllowedHeader>x-amz-*</AllowedHeader><AllowedHeader>Content-Type</AllowedHeader>\
        <ExposeHeader>ETag</ExposeHeader><MaxAgeSeconds>300</MaxAgeSeconds></CORSRule>\
        <CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>HEAD</AllowedMethod></CORSRule>\
        </CORSConfiguration>";

    #[test]
    fn test_rules_match_origin_method_and_headers() {
        let c = parse(CONFIG.as_bytes()).unwrap();
        let h = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(matching_rule(
            &c,
            "https://app.example.com",
            "PUT",
            &h(&["x-amz-date", "content-type"])
        )
        .is_some());
        assert!(matching_rule(&c, "https://app.example.com", "DELETE", &[]).is_none());
        assert!(matching_rule(&c, "http://app.example.com", "GET", &[]).is_none());
        assert!(
            matching_rule(&c, "https://app.example.com", "GET", &h(&["authorization"])).is_none()
        );
        assert_eq!(
            matching_rule(&c, "https://other.org", "HEAD", &[])
                .map(|r| r.allowed_origins[0].as_str()),
            Some("*")
        );
        assert_eq!(c.rules[0].max_age_seconds, Some(300));
    }

    #[test]
    fn test_parse_refuses_what_s3_refuses() {
        assert!(parse(b"<CORSConfiguration></CORSConfiguration>").is_err());
        assert!(parse(b"<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>PATCH</AllowedMethod></CORSRule></CORSConfiguration>").is_err());
        assert!(parse(b"<CORSConfiguration><CORSRule><AllowedOrigin>*.*.x</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>").is_err());
        assert!(parse(b"not xml").is_err());
    }
}
