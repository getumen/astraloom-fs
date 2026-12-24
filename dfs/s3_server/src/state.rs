use dfs_client::Client;
pub use dfs_common::auth::{
    cache::SigningKeyCache, credentials::AccessKeys, oidc::OidcValidator, policy::PolicyEvaluator,
    sse::SseManager, sts::StsTokenManager,
};
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub client: Client,
    pub auth_enabled: bool,
    pub access_keys: AccessKeys,
    pub signing_key_cache: Arc<SigningKeyCache>,
    pub server_region: String,
    pub transport: crate::settings::Transport,
    pub allow_unsigned_payload: bool,
    pub oidc_validator: Option<Arc<OidcValidator>>,
    pub sts_token_manager: Option<Arc<StsTokenManager>>,
    pub policy_evaluator: Option<Arc<PolicyEvaluator>>,
    pub audit_logger: Option<Arc<crate::audit::AuditLogger>>,
    pub sse_manager: Arc<SseManager>,
    pub reader: crate::sealed::Reader,
}
