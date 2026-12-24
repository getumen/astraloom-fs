//! The access keys that the gateway knows, and what each may do.

use super::decide::{self, Level};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// An access key: who has it, its secret, and its levels by bucket.
#[derive(Clone, PartialEq)]
pub struct AccessKey {
    pub name: String,
    secret: String,
    buckets: BTreeMap<String, Level>,
}

impl std::fmt::Debug for AccessKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AccessKey({:?}, {:?})", self.name, self.buckets)
    }
}

/// The name that stands for all buckets.
const ALL: &str = "*";

impl AccessKey {
    pub fn secret(&self) -> &str {
        &self.secret
    }

    pub fn level(&self, bucket: &str) -> Level {
        let has = |name: &str| self.buckets.get(name).copied();
        decide::level(has(bucket), has(ALL))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeysFile {
    keys: Vec<KeyEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyEntry {
    name: String,
    access_key: String,
    secret_key: String,
    buckets: BTreeMap<String, Granted>,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum Granted {
    Read,
    Write,
    Admin,
}

/// Shorter secrets can be guessed.
const MIN_SECRET: usize = 16;

#[derive(Debug, Default, Clone)]
pub struct AccessKeys(HashMap<String, Arc<AccessKey>>);

impl AccessKeys {
    /// The key `root` (id and secret), which may do everything, and those of
    /// `file`, the content of a keys file (S3_COMPATIBILITY.md).
    pub fn new(root: Option<(String, String)>, file: Option<&str>) -> Result<Self, String> {
        let mut keys = Self::default();
        if let Some((access_key, secret)) = root {
            let buckets = BTreeMap::from([(ALL.to_string(), Level::Admin)]);
            keys.add(access_key, "root".to_string(), secret, buckets)?;
        }
        let Some(file) = file else {
            return Ok(keys);
        };
        let file: KeysFile = serde_json::from_str(file).map_err(|e| {
            // This message would have the value, which can be a secret.
            let what = e.to_string();
            let what = what.split_once(':').filter(|_| what.starts_with("invalid"));
            let what = what.map_or(e.to_string(), |(kind, _)| kind.to_string());
            format!("the keys file is wrong at line {}: {what}", e.line())
        })?;
        for key in file.keys {
            if key.secret_key.len() < MIN_SECRET {
                return Err(format!(
                    "the secret of the key {:?} is shorter than {MIN_SECRET} characters",
                    key.name
                ));
            }
            if key.buckets.is_empty() {
                return Err(format!("the key {:?} has no buckets", key.name));
            }
            let levels = key.buckets.into_iter().map(|(bucket, granted)| {
                let level = match granted {
                    Granted::Read => Level::Read,
                    Granted::Write => Level::Write,
                    Granted::Admin => Level::Admin,
                };
                (bucket, level)
            });
            keys.add(key.access_key, key.name, key.secret_key, levels.collect())?;
        }
        Ok(keys)
    }

    fn add(
        &mut self,
        access_key: String,
        name: String,
        secret: String,
        buckets: BTreeMap<String, Level>,
    ) -> Result<(), String> {
        // A slash separates the parts of a credential.
        if access_key.is_empty() || access_key.contains(['/', ',', ' ']) || secret.is_empty() {
            return Err(format!("the key {name:?} has a wrong id or no secret"));
        }
        let key = AccessKey {
            name,
            secret,
            buckets,
        };
        match self.0.insert(access_key, Arc::new(key)) {
            None => Ok(()),
            Some(other) => Err(format!("two keys have the id of {:?}", other.name)),
        }
    }

    pub fn get(&self, access_key: &str) -> Option<Arc<AccessKey>> {
        self.0.get(access_key).cloned()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "0123456789abcdef";

    fn file(buckets: &str) -> String {
        format!(
            r#"{{"keys": [{{"name": "app", "access_key": "app", "secret_key": "{SECRET}",
                "buckets": {buckets}}}]}}"#
        )
    }

    #[test]
    fn each_key_has_its_own_buckets() {
        let root = Some(("root".to_string(), "secret".to_string()));
        let content = file(r#"{"photos": "write", "*": "read"}"#);
        let keys = AccessKeys::new(root, Some(&content)).unwrap();
        let app = keys.get("app").unwrap();
        assert_eq!((app.name.as_str(), app.secret()), ("app", SECRET));
        assert_eq!(app.level("photos"), Level::Write);
        assert_eq!(app.level("other"), Level::Read);
        assert_eq!(keys.get("root").unwrap().level("photos"), Level::Admin);
        assert!(keys.get("nobody").is_none() && keys.get("").is_none());

        let keys = AccessKeys::new(None, Some(&file(r#"{"photos": "read"}"#))).unwrap();
        let app = keys.get("app").unwrap();
        assert_eq!(app.level("photos"), Level::Read);
        for other in ["photo", "photos2", "Photos", "*", ""] {
            assert_eq!(app.level(other), Level::None, "{other:?}");
        }
    }

    #[test]
    fn a_wrong_file_is_refused() {
        let wrong = |content: &str| AccessKeys::new(None, Some(content)).unwrap_err();
        assert!(wrong("{").contains("line 1"));
        assert!(wrong(&file("{}")).contains("no buckets"));
        assert!(wrong(&file(r#"{"photos": "everything"}"#)).contains("wrong"));
        assert!(wrong(&file(r#"{"p": "read"}"#).replace("buckets", "bukets")).contains("wrong"));
        let number = file(r#"{"p": "read"}"#).replace(&format!("\"{SECRET}\""), "1234567890123456");
        assert!(wrong(&number).contains("wrong") && !wrong(&number).contains("12345"));
        let short = file(r#"{"p": "read"}"#).replace(SECRET, "short");
        assert!(wrong(&short).contains("shorter") && !wrong(&short).contains("\"short\""));
        assert!(wrong(
            &file(r#"{"p": "read"}"#).replace(r#""access_key": "app""#, r#""access_key": "a/b""#)
        )
        .contains("wrong id"));
        let root = Some(("app".to_string(), "secret".to_string()));
        let twice = AccessKeys::new(root, Some(&file(r#"{"p": "read"}"#)));
        assert!(twice.unwrap_err().contains("two keys"));
    }

    #[test]
    fn a_key_does_not_show_its_secret() {
        let keys = AccessKeys::new(None, Some(&file(r#"{"p": "read"}"#))).unwrap();
        assert!(!format!("{keys:?}").contains(SECRET));
    }
}
