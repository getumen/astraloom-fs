//! How requests are authenticated, by the environment.

use dfs_common::auth::credentials::AccessKeys;
use dfs_common::auth::policy::IamConfig;
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub struct Auth {
    pub enabled: bool,
    pub access_keys: AccessKeys,
    /// The roles of sessions, and the key of their tokens.
    pub policies: Option<IamConfig>,
    pub sts_key: Option<[u8; 32]>,
}

/// A setting that is wrong stops the gateway: with less than was meant it would
/// refuse or allow what it should not. `env` has only variables that are not
/// empty.
pub fn auth(
    env: impl Fn(&str) -> Option<String>,
    read: impl Fn(&str) -> std::io::Result<String>,
) -> Result<Auth, String> {
    let enabled = match env("S3_AUTH_ENABLED").as_deref() {
        None | Some("true") => true,
        Some("false") => false,
        Some(other) => {
            return Err(format!(
                "S3_AUTH_ENABLED is {other:?}: it has to be true or false"
            ))
        }
    };
    let file = |name: &str| {
        let path = env(name);
        let content = path.map(|path| read(&path).map_err(|e| format!("{name}: {path}: {e}")));
        content.transpose()
    };
    let root = match (env("S3_ACCESS_KEY"), env("S3_SECRET_KEY")) {
        (Some(id), Some(secret)) => Some((id, secret)),
        (None, None) => None,
        _ => return Err("S3_ACCESS_KEY and S3_SECRET_KEY belong together".to_string()),
    };
    let access_keys = AccessKeys::new(root, file("S3_KEYS_FILE")?.as_deref())
        .map_err(|e| format!("S3_KEYS_FILE: {e}"))?;
    let policies = file("IAM_CONFIG_PATH")?;
    let policies = policies.map(|content| IamConfig::parse(&content));
    let policies = policies
        .transpose()
        .map_err(|e| format!("IAM_CONFIG_PATH: {e}"))?;
    let sts_key = env("STS_SIGNING_KEY").map(|key| {
        // Whoever guesses it makes sessions of any role.
        if key.len() < 32 {
            return Err("STS_SIGNING_KEY is shorter than 32 characters".to_string());
        }
        Ok(<[u8; 32]>::from(Sha256::digest(key)))
    });
    let sts_key = sts_key.transpose()?;
    let oidc = env("OIDC_ISSUER_URL").is_some() && env("OIDC_CLIENT_ID").is_some();
    if enabled && access_keys.is_empty() && !(oidc && sts_key.is_some()) {
        return Err(
            "Nobody could use the gateway: set S3_ACCESS_KEY and S3_SECRET_KEY, \
             or S3_KEYS_FILE (S3_COMPATIBILITY.md). To serve everybody who can reach it, without \
             any check, set S3_AUTH_ENABLED=false."
                .to_string(),
        );
    }
    if !enabled {
        tracing::warn!(
            "S3_AUTH_ENABLED=false: everybody who can reach the gateway may do everything"
        );
    }
    Ok(Auth {
        enabled,
        access_keys,
        policies,
        sts_key,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(vars: &[(&str, &str)]) -> Result<Auth, String> {
        let env = |name: &str| {
            let found = vars.iter().find(|(n, _)| *n == name);
            found.map(|(_, v)| v.to_string())
        };
        auth(env, |path| match path {
            "/keys" => Ok(r#"{"keys": [{"name": "a", "access_key": "a",
                "secret_key": "0123456789abcdef", "buckets": {"b": "read"}}]}"#
                .to_string()),
            "/wrong" => Ok("{".to_string()),
            _ => Err(std::io::ErrorKind::NotFound.into()),
        })
    }

    const ROOT: [(&str, &str); 2] = [("S3_ACCESS_KEY", "k"), ("S3_SECRET_KEY", "s")];

    #[test]
    fn authentication_is_on_and_needs_a_key() {
        assert!(with(&[]).unwrap_err().contains("S3_AUTH_ENABLED=false"));
        assert!(with(&ROOT).unwrap().enabled);
        assert!(with(&[("S3_KEYS_FILE", "/keys")]).unwrap().enabled);
        assert!(!with(&[("S3_AUTH_ENABLED", "false")]).unwrap().enabled);
        assert!(with(&[("S3_AUTH_ENABLED", "true")]).is_err());
        for other in ["False", "0", "no", "off"] {
            assert!(with(&[ROOT[0], ROOT[1], ("S3_AUTH_ENABLED", other)]).is_err());
        }
    }

    #[test]
    fn a_wrong_setting_stops_the_gateway() {
        let also = |name, value| with(&[ROOT[0], ROOT[1], (name, value)]);
        assert!(with(&ROOT[..1]).unwrap_err().contains("belong together"));
        for name in ["S3_KEYS_FILE", "IAM_CONFIG_PATH"] {
            assert!(also(name, "/none").unwrap_err().contains(name));
            assert!(also(name, "/wrong").unwrap_err().contains(name));
        }
        assert!(also("STS_SIGNING_KEY", "short").is_err());
        // All of it counts.
        let key = |end| {
            let key = "k".repeat(32) + end;
            let vars = [ROOT[0], ROOT[1], ("STS_SIGNING_KEY", key.as_str())];
            with(&vars).unwrap().sts_key
        };
        assert_ne!(key("a").unwrap(), key("b").unwrap());
    }
}
