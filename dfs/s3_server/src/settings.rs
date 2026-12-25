//! How requests are authenticated, by the environment.

use crate::serve::Limits;
use dfs_common::auth::credentials::AccessKeys;
use dfs_common::auth::policy::IamConfig;
use ipnet::IpNet;
use sha2::{Digest, Sha256};
use std::net::IpAddr;
use std::time::Duration;

#[derive(Debug)]
pub struct Auth {
    pub enabled: bool,
    pub access_keys: AccessKeys,
    /// The roles of sessions, and the key of their tokens.
    pub policies: Option<IamConfig>,
    pub sts_key: Option<[u8; 32]>,
    pub transport: Transport,
    pub allow_unsigned_payload: bool,
}

/// Whether requests have to come over TLS.
#[derive(Debug, Clone, Default)]
pub struct Transport {
    pub tls_required: bool,
    /// The gateway itself serves TLS.
    pub serves_tls: bool,
    /// Whose `X-Forwarded-Proto` counts. Anybody else can write it, too.
    pub trusted_proxies: Vec<IpNet>,
}

impl Transport {
    pub fn is_secure(&self, peer: Option<IpAddr>, forwarded_proto: Option<&str>) -> bool {
        let trusted = |ip: IpAddr| self.trusted_proxies.iter().any(|net| net.contains(&ip));
        self.serves_tls || (forwarded_proto == Some("https") && peer.is_some_and(trusted))
    }
}

/// The audit log.
#[derive(Debug)]
pub struct Audit {
    pub dir: String,
    pub retention_days: u32,
    pub batch_size: usize,
    pub secret: String,
}

/// `None` if it is turned off.
pub fn audit(env: impl Fn(&str) -> Option<String>) -> Result<Option<Audit>, String> {
    if !flag(&env, "AUDIT_LOG_ENABLED", true)? {
        return Ok(None);
    }
    let secret = env("AUDIT_HMAC_SECRET").ok_or(
        "AUDIT_HMAC_SECRET is not set: it is the key that shows changes of the audit log. Set it \
         to the output of `openssl rand -hex 32`, or turn the log off with \
         AUDIT_LOG_ENABLED=false.",
    )?;
    if secret.len() < 32 {
        return Err("AUDIT_HMAC_SECRET is shorter than 32 characters".to_string());
    }
    let number = |name: &str, default: u32| match env(name).map(|v| v.parse::<u32>()) {
        None => Ok(default),
        Some(Ok(n)) if n > 0 => Ok(n),
        Some(_) => Err(format!("{name} has to be a number above 0")),
    };
    Ok(Some(Audit {
        dir: env("AUDIT_LOG_DIR").unwrap_or_else(|| "/tmp/s3_audit_log".to_string()),
        retention_days: number("AUDIT_LOG_RETENTION_DAYS", 30)?,
        batch_size: number("AUDIT_LOG_BATCH_SIZE", 100)? as usize,
        secret,
    }))
}

fn flag(env: &impl Fn(&str) -> Option<String>, name: &str, default: bool) -> Result<bool, String> {
    match env(name).as_deref() {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some(other) => Err(format!("{name} is {other:?}: it has to be true or false")),
    }
}

/// `S3_TRUSTED_PROXIES`: addresses and networks, with commas between them.
fn proxies(list: &str) -> Result<Vec<IpNet>, String> {
    let parse = |entry: &str| {
        let ip = entry.parse::<IpAddr>().map(IpNet::from);
        ip.or_else(|_| entry.parse::<IpNet>())
            .map_err(|_| format!("S3_TRUSTED_PROXIES: {entry:?} is no address or network"))
    };
    let entries = list.split(',').map(str::trim).filter(|e| !e.is_empty());
    entries.map(parse).collect()
}

/// A setting that is wrong stops the gateway: with less than was meant it would
/// refuse or allow what it should not. `env` has only variables that are not
/// empty.
pub fn auth(
    env: impl Fn(&str) -> Option<String>,
    read: impl Fn(&str) -> std::io::Result<String>,
) -> Result<Auth, String> {
    let enabled = flag(&env, "S3_AUTH_ENABLED", true)?;
    let transport = Transport {
        tls_required: flag(&env, "S3_REQUIRE_TLS", false)?,
        serves_tls: env("TLS_CERT").is_some() && env("TLS_KEY").is_some(),
        trusted_proxies: proxies(&env("S3_TRUSTED_PROXIES").unwrap_or_default())?,
    };
    if transport.tls_required && !transport.serves_tls && transport.trusted_proxies.is_empty() {
        return Err(
            "S3_REQUIRE_TLS=true would refuse every request: set TLS_CERT and TLS_KEY, or name \
             the proxy that ends TLS in S3_TRUSTED_PROXIES."
                .to_string(),
        );
    }
    let allow_unsigned_payload = flag(&env, "S3_ALLOW_UNSIGNED_PAYLOAD", true)?;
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
        .map(|parsed| parsed.and_then(|c| crate::policy_check::roles(&c).map(|()| c)))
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
        transport,
        allow_unsigned_payload,
    })
}

/// What somebody who has not signed anything can hold (see `crate::serve`).
pub fn limits(env: impl Fn(&str) -> Option<String>) -> Result<Limits, String> {
    let number = |name: &str, default: u32| match env(name).map(|v| v.parse::<u32>()) {
        None => Ok(default),
        Some(Ok(n)) if n > 0 => Ok(n),
        Some(_) => Err(format!("{name} has to be a number above 0")),
    };
    Ok(Limits {
        connections: number("S3_MAX_CONNECTIONS", 1024)? as usize,
        idle: Duration::from_secs(number("S3_IDLE_TIMEOUT_SECS", 30)?.into()),
    })
}

/// The bytes that all reads of objects together may hold.
pub fn read_buffer(env: impl Fn(&str) -> Option<String>) -> Result<usize, String> {
    const NAME: &str = "S3_READ_BUFFER_BYTES";
    let least = crate::sealed::MIN_BUDGET;
    let Some(value) = env(NAME) else {
        return Ok(64 * 1024 * 1024);
    };
    match value.parse() {
        Ok(bytes) if bytes >= least => Ok(bytes),
        _ => Err(format!(
            "{NAME} is {value:?}: it has to be a number of bytes, at least {least}"
        )),
    }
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
    fn the_read_buffer_has_room_for_a_read() {
        let with = |value: &str| read_buffer(|_| Some(value.to_string()));
        assert_eq!(read_buffer(|_| None), Ok(67108864));
        assert_eq!(with("1048576"), Ok(1048576));
        for wrong in ["1048575", "0", "64M", "-1"] {
            assert!(with(wrong).unwrap_err().contains("S3_READ_BUFFER_BYTES"));
        }
    }

    #[test]
    fn connections_are_limited_unless_said_otherwise() {
        let with = |value: Option<&str>| limits(|_| value.map(str::to_string));
        let unset = with(None).unwrap();
        assert_eq!((unset.connections, unset.idle.as_secs()), (1024, 30));
        assert_eq!(with(Some("5")).unwrap().connections, 5);
        for wrong in ["0", "-1", "many"] {
            assert!(
                with(Some(wrong)).unwrap_err().contains("above 0"),
                "{wrong}"
            );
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
        for name in ["S3_REQUIRE_TLS", "S3_ALLOW_UNSIGNED_PAYLOAD"] {
            assert!(also(name, "1").unwrap_err().contains(name));
        }
        for wrong in ["proxy", "10.0.0.0/33", "10.0.0.1 10.0.0.2"] {
            assert!(also("S3_TRUSTED_PROXIES", wrong).is_err());
        }
        // Nobody could use the gateway.
        assert!(also("S3_REQUIRE_TLS", "true").is_err());
        // All of it counts.
        let key = |end| {
            let key = "k".repeat(32) + end;
            let vars = [ROOT[0], ROOT[1], ("STS_SIGNING_KEY", key.as_str())];
            with(&vars).unwrap().sts_key
        };
        assert_ne!(key("a").unwrap(), key("b").unwrap());
    }

    #[test]
    fn only_a_trusted_proxy_says_that_a_request_came_over_tls() {
        let with = |vars: &[(&str, &str)]| {
            let vars = [&ROOT[..], &[("S3_REQUIRE_TLS", "true")], vars].concat();
            super::tests::with(&vars).unwrap().transport
        };
        let ip = |ip: &str| Some(ip.parse().unwrap());
        let proxied = with(&[("S3_TRUSTED_PROXIES", "10.1.0.0/16, 192.168.0.7")]);
        for trusted in ["10.1.2.3", "192.168.0.7"] {
            assert!(proxied.is_secure(ip(trusted), Some("https")));
            assert!(!proxied.is_secure(ip(trusted), Some("http")));
            assert!(!proxied.is_secure(ip(trusted), None));
        }
        for other in [ip("10.2.0.1"), ip("192.168.0.8"), None] {
            assert!(!proxied.is_secure(other, Some("https")));
        }
        let own = with(&[("TLS_CERT", "/c"), ("TLS_KEY", "/k")]);
        assert!(own.is_secure(ip("10.2.0.1"), None));
    }

    #[test]
    fn the_audit_log_needs_a_key_or_is_turned_off() {
        let audit = |vars: &[(&str, &str)]| {
            super::audit(|name: &str| {
                let found = vars.iter().find(|(n, _)| *n == name);
                found.map(|(_, v)| v.to_string())
            })
        };
        let key = ("AUDIT_HMAC_SECRET", "0123456789abcdef0123456789abcdef");
        assert!(audit(&[]).unwrap_err().contains("AUDIT_LOG_ENABLED=false"));
        assert!(audit(&[(key.0, &key.1[1..])]).is_err());
        assert_eq!(audit(&[key]).unwrap().unwrap().batch_size, 100);
        assert!(audit(&[("AUDIT_LOG_ENABLED", "false")]).unwrap().is_none());
        assert!(audit(&[key, ("AUDIT_LOG_ENABLED", "no")]).is_err());
        for name in ["AUDIT_LOG_BATCH_SIZE", "AUDIT_LOG_RETENTION_DAYS"] {
            for wrong in ["0", "-1", "many"] {
                assert!(audit(&[key, (name, wrong)]).unwrap_err().contains(name));
            }
        }
    }
}
