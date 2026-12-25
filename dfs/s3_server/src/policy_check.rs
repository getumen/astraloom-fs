//! A statement that names something the gateway never asks about never applies.
//! One that denies would then allow without a word, so a policy with such a
//! `Deny` is refused when it is put or loaded. An `Allow` that never applies
//! allows nothing, and may name what only other servers of S3 have.

use crate::request::ACTIONS;
use dfs_common::auth::bucket_policy::{
    AwsPrincipal, BucketPolicyDocument, PrincipalValue, StringOrVec,
};
use dfs_common::auth::pattern::{glob, Effect};
use dfs_common::auth::policy::{ActionValue, IamConfig, ResourceValue};

const RESOURCES: &str = "arn:dfs:s3:::";

fn actions(value: &ActionValue) -> Result<(), String> {
    let all = match value {
        ActionValue::Single(one) => std::slice::from_ref(one),
        ActionValue::Multiple(many) => many,
    };
    match all.iter().find(|p| !ACTIONS.iter().any(|a| glob(p, a))) {
        Some(p) => Err(format!("Action {p:?} is no action of this gateway")),
        None => Ok(()),
    }
}

/// Whether the pattern can match the bucket or a key in it; without a bucket,
/// whether it can match any.
fn can_match(pattern: &str, bucket: Option<&str>) -> bool {
    let wildcard = pattern.find(['*', '?']);
    let literal = &pattern[..wildcard.unwrap_or(pattern.len())];
    let (base, exact) = match bucket {
        Some(bucket) => (
            format!("{RESOURCES}{bucket}/"),
            format!("{RESOURCES}{bucket}"),
        ),
        None => (RESOURCES.to_string(), String::new()),
    };
    match wildcard {
        Some(_) => base.starts_with(literal) || literal.starts_with(&base),
        None => pattern == exact || pattern.starts_with(&base),
    }
}

fn resources(value: Option<&ResourceValue>, bucket: Option<&str>) -> Result<(), String> {
    let all = match value {
        None => return Ok(()),
        Some(ResourceValue::Single(one)) => std::slice::from_ref(one),
        Some(ResourceValue::Multiple(many)) => many,
    };
    match all.iter().find(|p| !can_match(p, bucket)) {
        Some(p) => Err(format!(
            "Resource {p:?} names nothing {}: resources are {RESOURCES}<bucket>[/<key>]",
            bucket.map_or_else(|| "here".to_string(), |b| format!("of the bucket {b}"))
        )),
        None => Ok(()),
    }
}

fn principals(value: &PrincipalValue) -> Result<(), String> {
    let all = match value {
        PrincipalValue::Wildcard => return Ok(()),
        PrincipalValue::Aws(AwsPrincipal::Single(one))
        | PrincipalValue::Aws(AwsPrincipal::Map {
            aws: StringOrVec::Single(one),
        }) => std::slice::from_ref(one),
        PrincipalValue::Aws(AwsPrincipal::Map {
            aws: StringOrVec::Multiple(many),
        }) => many,
    };
    match all.iter().find(|p| *p != "*" && !p.starts_with("arn:dfs:")) {
        Some(p) => Err(format!(
            "Principal {p:?} is nobody here: it is \"*\" or the ARN of a role (arn:dfs:...)"
        )),
        None => Ok(()),
    }
}

pub fn bucket_policy(document: &BucketPolicyDocument, bucket: &str) -> Result<(), String> {
    let denies = document
        .statements
        .iter()
        .filter(|s| s.effect == Effect::Deny);
    for statement in denies {
        principals(&statement.principal)?;
        actions(&statement.actions)?;
        resources(statement.resources.as_ref(), Some(bucket))?;
    }
    Ok(())
}

/// The permissions of the roles; their trust policies are about the token.
pub fn roles(config: &IamConfig) -> Result<(), String> {
    for role in &config.roles {
        let documents = role.policies.iter().map(|p| &p.policy_document);
        let statements = documents.flat_map(|d| &d.statements);
        for statement in statements.filter(|s| s.effect == Effect::Deny) {
            actions(&statement.actions)
                .and_then(|()| resources(statement.resources.as_ref(), None))
                .map_err(|e| format!("role {:?}: {e}", role.role_name))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(principal: &str, action: &str, resource: &str) -> Result<(), String> {
        statement("Deny", principal, action, resource)
    }

    fn statement(
        effect: &str,
        principal: &str,
        action: &str,
        resource: &str,
    ) -> Result<(), String> {
        let json = format!(
            r#"{{"Version": "2012-10-17", "Statement": [{{"Effect": "{effect}",
                "Principal": "{principal}", "Action": "{action}", "Resource": "{resource}"}}]}}"#
        );
        bucket_policy(&serde_json::from_str(&json).unwrap(), "photos")
    }

    #[test]
    fn a_statement_has_to_be_able_to_apply() {
        for resource in [
            "*",
            "arn:dfs:s3:::photos",
            "arn:dfs:s3:::photos/*",
            "arn:dfs:s3:::photos/a/b",
            "arn:dfs:s3:::ph*",
            "arn:dfs:s3:::*.jpg",
        ] {
            assert_eq!(policy("*", "s3:*", resource), Ok(()), "{resource}");
        }
        for resource in [
            "arn:aws:s3:::photos/*",
            "photos/*",
            "arn:dfs:s3:::music/*",
            "arn:dfs:s3:::photos2",
        ] {
            assert!(policy("*", "s3:*", resource).is_err(), "{resource}");
        }
        for action in ["*", "s3:Get*", "s3:GetObject"] {
            assert_eq!(policy("*", action, "*"), Ok(()), "{action}");
        }
        for action in ["s3:HeadObject", "s3:getobject", "GetObject"] {
            assert!(policy("*", action, "*").is_err(), "{action}");
        }
        let role = "arn:dfs:iam:::role/reader";
        assert_eq!(policy(role, "s3:*", "*"), Ok(()));
        assert!(policy("arn:aws:iam::1:role/reader", "s3:*", "*").is_err());
        let other = "arn:aws:s3:::photos/*";
        assert_eq!(
            statement("Allow", "*", "s3:GetBucketLocation", other),
            Ok(())
        );
    }
}
