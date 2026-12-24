mod acl;
mod attributes;
mod audit;
mod auth_middleware;
mod body;
mod checksum;
mod cors;
#[cfg(test)]
mod handler_tests;
mod handlers;
mod iam_metrics;
mod listing;
mod objects;
mod request;
mod s3_types;
mod sealed;
mod settings;
mod state;
mod sts_handler;
mod tagging;
mod unread_body;
mod uploads;

use crate::state::{
    AppState as S3AppState, OidcValidator, PolicyEvaluator, SseManager, StsTokenManager,
};
use axum::{
    body::Body,
    http::{header, HeaderValue, Request, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{any, get},
    Router,
};
use dfs_client::Client;
use dfs_common::auth::cache::SigningKeyCache;
use prometheus::{Encoder, IntCounterVec, Registry, TextEncoder};
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock};
use tower_http::classify::{ServerErrorsAsFailures, SharedClassifier};
use tower_http::set_header::SetResponseHeaderLayer;
use tower_http::trace::TraceLayer;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

// Prometheus metrics for S3 server
pub static S3_REQUESTS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        prometheus::opts!("s3_requests_total", "Total number of S3 requests"),
        &["method", "path", "status"],
    )
    .unwrap()
});

// Custom error type for Axum
struct InternalError;

impl IntoResponse for InternalError {
    fn into_response(self) -> Response {
        (StatusCode::INTERNAL_SERVER_ERROR, "Internal server error").into_response()
    }
}

fn parse_sse_master_key(hex_str: &str) -> anyhow::Result<[u8; 32]> {
    let bytes = hex::decode(hex_str.trim())?;
    bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("SSE_MASTER_KEY must be 32 bytes (64 hex chars)"))
}

/// The gateway encrypts every object (SSE-S3), so it cannot run without its
/// master key: there is no unencrypted mode.
fn sse_manager(master_key: Option<&str>) -> anyhow::Result<Arc<SseManager>> {
    let hex_str = master_key.filter(|k| !k.trim().is_empty()).ok_or_else(|| {
        anyhow::anyhow!(
            "SSE_MASTER_KEY is not set: the S3 gateway encrypts every object (SSE-S3) and \
             cannot start without a master key. Set it to 64 hex characters (32 bytes), \
             e.g. the output of `openssl rand -hex 32`."
        )
    })?;
    Ok(Arc::new(SseManager::new(parse_sse_master_key(hex_str)?)))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dfs_common::security::install_crypto_provider();
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "s3_server=debug,tower_http=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    // Addresses of some Masters of the cluster; the others are found from them.
    let masters = std::env::var("MASTERS").unwrap_or_else(|_| "127.0.0.1:50051".to_string());
    let masters: Vec<String> = masters.split(',').map(|m| m.trim().to_string()).collect();
    tracing::info!("Looking for the Masters at {masters:?}");

    // The gateway's identity in the cluster (role client), from DFS_CA_CERT,
    // DFS_TLS_CERT and DFS_TLS_KEY.
    let cluster_tls =
        dfs_common::security::ClusterTls::load(&dfs_common::security::TlsArgs::from_env()?)?;
    cluster_tls.spawn_reloader();

    let block_size = std::env::var("S3_BLOCK_SIZE_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(dfs_client::DEFAULT_BLOCK_SIZE);
    let client = Client::new(masters, cluster_tls).with_block_size(block_size);

    // Initialize Auth state
    let env = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let settings::Auth {
        enabled: auth_enabled,
        access_keys,
        policies,
        sts_key,
        transport,
        allow_unsigned_payload,
    } = settings::auth(env, |path| std::fs::read_to_string(path)).map_err(anyhow::Error::msg)?;
    let server_region = std::env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".to_string());

    let signing_key_cache = Arc::new(SigningKeyCache::default());

    let oidc_validator = if let (Some(issuer), Some(client_id)) =
        (env("OIDC_ISSUER_URL"), env("OIDC_CLIENT_ID"))
    {
        let validator = Arc::new(OidcValidator::new(issuer, client_id, env("OIDC_JWKS_URL"))?);
        // Fetch JWKS in the background periodically with metrics
        let v_clone = validator.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(3600));
            loop {
                interval.tick().await;
                let start = std::time::Instant::now();
                match v_clone.fetch_jwks().await {
                    Ok(_) => {
                        iam_metrics::IAM_OIDC_JWKS_FETCHES
                            .with_label_values(&["success"])
                            .inc();
                        iam_metrics::IAM_OIDC_JWKS_FETCH_DURATION
                            .with_label_values(&[] as &[&str])
                            .observe(start.elapsed().as_secs_f64());
                        iam_metrics::IAM_OIDC_JWKS_LAST_FETCH.set(chrono::Utc::now().timestamp());
                    }
                    Err(e) => {
                        iam_metrics::IAM_OIDC_JWKS_FETCHES
                            .with_label_values(&["failure"])
                            .inc();
                        iam_metrics::IAM_OIDC_JWKS_FETCH_DURATION
                            .with_label_values(&[] as &[&str])
                            .observe(start.elapsed().as_secs_f64());
                        tracing::error!("Failed to fetch JWKS: {}", e);
                    }
                }
            }
        });
        Some(validator)
    } else {
        None
    };

    let sts_token_manager = sts_key.map(|key| {
        let keys = std::collections::HashMap::from([(1, key)]);
        Arc::new(StsTokenManager::new(keys, 1))
    });
    let policy_evaluator = policies.map(|config| Arc::new(PolicyEvaluator::new(config)));

    let audit_logger = match settings::audit(env).map_err(anyhow::Error::msg)? {
        Some(audit) => Some(Arc::new(audit::AuditLogger::new(
            audit.dir,
            audit.retention_days,
            audit.batch_size,
            audit.secret,
        )?)),
        None => None,
    };

    let sse_manager = sse_manager(std::env::var("SSE_MASTER_KEY").ok().as_deref())?;
    tracing::info!("SSE-S3 enabled for every object");

    let read_buffer = settings::read_buffer(env).map_err(anyhow::Error::msg)?;
    let reader = sealed::Reader::new(sse_manager.clone(), read_buffer);

    let state = S3AppState {
        client,
        auth_enabled,
        access_keys,
        signing_key_cache,
        server_region,
        transport,
        allow_unsigned_payload,
        oidc_validator,
        sts_token_manager,
        policy_evaluator,
        audit_logger: audit_logger.clone(),
        sse_manager,
        reader,
    };

    let authed_routes = Router::new()
        .route("/", any(handlers::handle_root))
        .route("/{*path}", any(handlers::handle_request))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware::auth_middleware,
        ))
        // Outside authentication: a preflight carries no signature.
        .layer(middleware::from_fn_with_state(state.clone(), cors::layer));

    let app = Router::new()
        .route("/health", get(handle_health))
        .route("/metrics", get(handle_metrics))
        .merge(authed_routes)
        .with_state(state)
        .layer(middleware::from_fn(unread_body::layer))
        .layer(SetResponseHeaderLayer::if_not_present(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ))
        .layer(trace_layer());

    let port = std::env::var("PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(9000);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let (tls_cert, tls_key) = (env("TLS_CERT"), env("TLS_KEY"));

    tracing::info!("S3 Server listening on {}", addr);

    let drain = dfs_common::shutdown::drain_from_env();
    if let (Some(cert), Some(key)) = (tls_cert, tls_key) {
        let config = dfs_common::security::get_axum_tls_config(&cert, &key).await?;
        dfs_common::shutdown::run_until_shutdown(drain, |stop| async move {
            let handle = axum_server::Handle::new();
            let graceful = handle.clone();
            tokio::spawn(async move {
                stop.await;
                graceful.graceful_shutdown(Some(drain));
            });
            axum_server::bind_rustls(addr, config)
                .handle(handle)
                .serve(app.into_make_service_with_connect_info::<SocketAddr>())
                .await
        })
        .await?;
    } else {
        let listener = tokio::net::TcpListener::bind(&addr).await?;
        dfs_common::shutdown::run_until_shutdown(drain, |stop| async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(stop)
            .await
        })
        .await?;
    }
    if let Some(log) = audit_logger {
        log.close().await;
    }

    Ok(())
}

type MakeSpan = fn(&Request<Body>) -> tracing::Span;

/// Logs requests without their query: in a presigned URL it is what lets
/// anybody make the request.
fn trace_layer() -> TraceLayer<SharedClassifier<ServerErrorsAsFailures>, MakeSpan> {
    TraceLayer::new_for_http().make_span_with(|req: &Request<Body>| {
        tracing::debug_span!("request", method = %req.method(), path = %req.uri().path())
    })
}

async fn handle_health() -> impl IntoResponse {
    (StatusCode::OK, "OK")
}

async fn handle_metrics() -> Result<String, InternalError> {
    let registry = Registry::new();
    registry
        .register(Box::new(S3_REQUESTS.clone()))
        .map_err(|e| {
            tracing::error!("Failed to register S3 metrics: {}", e);
            InternalError
        })?;

    // Register Audit Logger metrics
    registry
        .register(Box::new(crate::audit::AUDIT_LOG_TOTAL.clone()))
        .map_err(|e| {
            tracing::error!("Failed to register audit_log_total: {}", e);
            InternalError
        })?;
    registry
        .register(Box::new(crate::audit::AUDIT_LOG_DROPPED.clone()))
        .map_err(|e| {
            tracing::error!("Failed to register audit_log_dropped: {}", e);
            InternalError
        })?;
    registry
        .register(Box::new(crate::audit::AUDIT_LOG_FLUSH_ERRORS.clone()))
        .map_err(|e| {
            tracing::error!("Failed to register audit_log_flush_errors: {}", e);
            InternalError
        })?;

    // Register IAM metrics
    crate::iam_metrics::register_iam_metrics(&registry).map_err(|e| {
        tracing::error!("Failed to register IAM metrics: {}", e);
        InternalError
    })?;

    let mut buffer = vec![];
    let encoder = TextEncoder::new();
    encoder
        .encode(&registry.gather(), &mut buffer)
        .map_err(|e| {
            tracing::error!("Failed to encode S3 metrics: {}", e);
            InternalError
        })?;

    String::from_utf8(buffer).map_err(|e| {
        tracing::error!("Failed to convert metrics buffer to string: {}", e);
        InternalError
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_sse_master_key_valid() {
        let hex = "0".repeat(64);
        let kek = parse_sse_master_key(&hex).unwrap();
        assert_eq!(kek, [0u8; 32]);
    }

    #[test]
    fn test_startup_fails_without_a_master_key() {
        for missing in [None, Some(""), Some("  ")] {
            let err = sse_manager(missing)
                .err()
                .expect("must not start")
                .to_string();
            assert!(err.contains("SSE_MASTER_KEY is not set"), "{err}");
        }
        assert!(sse_manager(Some("deadbeef")).is_err());
        assert!(sse_manager(Some(&"00".repeat(32))).is_ok());
    }

    #[test]
    fn test_parse_sse_master_key_too_short() {
        assert!(parse_sse_master_key("deadbeef").is_err());
    }

    #[test]
    fn the_query_of_a_request_is_not_logged() {
        use std::sync::Mutex;
        use tower::ServiceExt;
        #[derive(Clone, Default)]
        struct Log(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let log = Log::default();
        let to = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || to.clone())
            .finish();
        let app = Router::new()
            .route("/b/k", get(|| async {}))
            .layer(trace_layer());
        let request = Request::get("/b/k?X-Amz-Signature=placeholder")
            .body(Body::empty())
            .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        tracing::subscriber::with_default(subscriber, || {
            runtime.block_on(app.oneshot(request)).unwrap();
        });
        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert!(log.contains("/b/k"), "{log}");
        assert!(!log.contains("placeholder"), "{log}");
        assert!(!log.contains("X-Amz"), "{log}");
    }
}
