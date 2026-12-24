use super::pattern::{glob, verdict, Effect, Verdict};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct EvaluationContext {
    pub principal_id: String,
    pub groups: Vec<String>,
    pub claims: BTreeMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IamConfig {
    #[serde(rename = "Roles")]
    pub roles: Vec<Role>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Role {
    #[serde(rename = "RoleName")]
    pub role_name: String,
    #[serde(rename = "Arn")]
    pub arn: String,
    #[serde(rename = "AssumeRolePolicyDocument")]
    pub assume_role_policy: PolicyDocument,
    #[serde(rename = "Policies")]
    pub policies: Vec<ManagedPolicy>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ManagedPolicy {
    #[serde(rename = "PolicyName")]
    pub policy_name: String,
    #[serde(rename = "PolicyDocument")]
    pub policy_document: PolicyDocument,
}

// What a policy says and this gateway does not know has to be refused, not
// ignored: without it the statement would mean something else.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyDocument {
    #[serde(rename = "Version", skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(rename = "Statement")]
    pub statements: Vec<Statement>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Statement {
    #[serde(rename = "Sid", skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    #[serde(rename = "Effect")]
    pub effect: Effect,
    /// Of a trust policy. There is only one provider, so it is not looked at.
    #[serde(rename = "Principal", skip_serializing_if = "Option::is_none")]
    pub principal: Option<serde_json::Value>,
    #[serde(rename = "Action")]
    pub actions: ActionValue,
    #[serde(rename = "Resource", skip_serializing_if = "Option::is_none")]
    pub resources: Option<ResourceValue>,
    #[serde(rename = "Condition", skip_serializing_if = "Option::is_none")]
    pub condition: Option<BTreeMap<Operator, BTreeMap<Claim, Vec<String>>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Operator {
    #[serde(rename = "StringEquals")]
    StringEquals,
    #[serde(rename = "ForAnyValue:StringEquals")]
    AnyStringEquals,
}

/// What of the token of the OIDC provider a condition is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Claim {
    #[serde(rename = "OIDC_ISSUER:groups")]
    Groups,
    #[serde(rename = "OIDC_ISSUER:sub")]
    Sub,
    #[serde(rename = "OIDC_ISSUER:iss")]
    Iss,
}

impl IamConfig {
    pub fn parse(json: &str) -> Result<Self, String> {
        let config: Self = serde_json::from_str(json).map_err(|e| e.to_string())?;
        for role in &config.roles {
            let documents = role.policies.iter().map(|p| &p.policy_document);
            if documents
                .flat_map(|d| &d.statements)
                .any(|s| s.resources.is_none())
            {
                // It would be about everything.
                return Err(format!(
                    "a statement of the policies of the role {:?} has no Resource",
                    role.role_name
                ));
            }
        }
        Ok(config)
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum ActionValue {
    Single(String),
    Multiple(Vec<String>),
}

impl ActionValue {
    pub fn contains(&self, action: &str) -> bool {
        match self {
            ActionValue::Single(s) => glob(s, action),
            ActionValue::Multiple(v) => v.iter().any(|s| glob(s, action)),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum ResourceValue {
    Single(String),
    Multiple(Vec<String>),
}

impl ResourceValue {
    pub fn contains(&self, resource: &str) -> bool {
        match self {
            ResourceValue::Single(s) => glob(s, resource),
            ResourceValue::Multiple(v) => v.iter().any(|s| glob(s, resource)),
        }
    }
}

pub struct PolicyEvaluator {
    config: IamConfig,
}

impl PolicyEvaluator {
    pub fn new(config: IamConfig) -> Self {
        Self { config }
    }

    pub fn can_assume_role(&self, role_arn: &str, context: &EvaluationContext) -> bool {
        let role = match self.config.roles.iter().find(|r| r.arn == role_arn) {
            Some(r) => r,
            None => return false,
        };

        // Evaluate Trust Policy (AssumeRolePolicyDocument)
        // For simplicity in this CLI-based Hadoop context, we primarily look at Conditions (groups/claims)
        self.evaluate_statements(
            &role.assume_role_policy.statements,
            "sts:AssumeRoleWithWebIdentity",
            "*",
            context,
        )
    }

    pub fn evaluate(
        &self,
        action: &str,
        resource: &str,
        role_arn: &str,
        context: &EvaluationContext,
    ) -> bool {
        let role = match self.config.roles.iter().find(|r| r.arn == role_arn) {
            Some(r) => r,
            None => return false,
        };

        // Combine all policies attached to the role
        let all_statements: Vec<&Statement> = role
            .policies
            .iter()
            .flat_map(|p| &p.policy_document.statements)
            .collect();

        self.evaluate_statements(&all_statements, action, resource, context)
    }

    fn evaluate_statements(
        &self,
        statements: &[impl std::borrow::Borrow<Statement>],
        action: &str,
        resource: &str,
        context: &EvaluationContext,
    ) -> bool {
        let applying = statements.iter().map(|s| s.borrow()).filter(|s| {
            let resources = s.resources.as_ref();
            let condition = s.condition.as_ref();
            s.actions.contains(action)
                && resources.is_none_or(|r| r.contains(resource))
                && condition.is_none_or(|c| holds(c, context))
        });
        verdict(applying.map(|s| s.effect)) == Verdict::Allowed
    }
}

fn holds(
    condition: &BTreeMap<Operator, BTreeMap<Claim, Vec<String>>>,
    context: &EvaluationContext,
) -> bool {
    let mut each = condition.iter().flat_map(|(op, claims)| {
        claims
            .iter()
            .map(move |(claim, wanted)| (op, claim, wanted))
    });
    each.all(|(op, claim, wanted)| {
        let one = |name: &str| context.claims.get(name).map(std::slice::from_ref);
        let actual = match claim {
            Claim::Groups => context.groups.as_slice(),
            Claim::Sub => one("sub").unwrap_or_default(),
            Claim::Iss => one("iss").unwrap_or_default(),
        };
        match op {
            Operator::StringEquals => actual.first().is_some_and(|v| wanted.contains(v)),
            Operator::AnyStringEquals => actual.iter().any(|v| wanted.contains(v)),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_policy_evaluation_basic() {
        let json = serde_json::json!({
            "Roles": [
                {
                    "RoleName": "test-role",
                    "Arn": "arn:dfs:iam:::role/test-role",
                    "AssumeRolePolicyDocument": { "Statement": [] },
                    "Policies": [
                        {
                            "PolicyName": "p1",
                            "PolicyDocument": {
                                "Statement": [
                                    {
                                        "Effect": "Allow",
                                        "Action": ["s3:GetObject"],
                                        "Resource": ["arn:dfs:s3:::bucket1/*"]
                                    },
                                    {
                                        "Effect": "Deny",
                                        "Action": ["s3:GetObject"],
                                        "Resource": ["arn:dfs:s3:::bucket1/secret"]
                                    }
                                ]
                            }
                        }
                    ]
                }
            ]
        });
        let config: IamConfig = serde_json::from_value(json).unwrap();
        let eval = PolicyEvaluator::new(config);
        let ctx = EvaluationContext::default();

        assert!(eval.evaluate(
            "s3:GetObject",
            "arn:dfs:s3:::bucket1/file",
            "arn:dfs:iam:::role/test-role",
            &ctx
        ));
        assert!(!eval.evaluate(
            "s3:GetObject",
            "arn:dfs:s3:::bucket1/secret",
            "arn:dfs:iam:::role/test-role",
            &ctx
        ));
        assert!(!eval.evaluate(
            "s3:PutObject",
            "arn:dfs:s3:::bucket1/file",
            "arn:dfs:iam:::role/test-role",
            &ctx
        ));
    }

    #[test]
    fn test_trust_policy_condition() {
        let json = serde_json::json!({
            "Roles": [
                {
                    "RoleName": "role1",
                    "Arn": "arn:dfs:iam:::role/role1",
                    "AssumeRolePolicyDocument": {
                        "Statement": [
                            {
                                "Effect": "Allow",
                                "Action": "sts:AssumeRoleWithWebIdentity",
                                "Condition": {
                                    "ForAnyValue:StringEquals": {
                                        "OIDC_ISSUER:groups": ["admin"]
                                    }
                                }
                            }
                        ]
                    },
                    "Policies": []
                }
            ]
        });
        let config: IamConfig = serde_json::from_value(json).unwrap();
        let eval = PolicyEvaluator::new(config);

        let ctx_admin = EvaluationContext {
            groups: vec!["admin".into(), "user".into()],
            ..Default::default()
        };
        let ctx_user = EvaluationContext {
            groups: vec!["user".into()],
            ..Default::default()
        };

        assert!(eval.can_assume_role("arn:dfs:iam:::role/role1", &ctx_admin));
        assert!(!eval.can_assume_role("arn:dfs:iam:::role/role1", &ctx_user));
    }

    /// Where it was ignored, such a statement allowed more, or denied less, than
    /// it says.
    #[test]
    fn a_policy_that_is_not_understood_is_refused() {
        let parse = |statement: serde_json::Value| {
            let role = serde_json::json!({"Roles": [{
                "RoleName": "r", "Arn": "r", "AssumeRolePolicyDocument": {"Statement": []},
                "Policies": [{"PolicyName": "p", "PolicyDocument": {"Statement": [statement]}}],
            }]});
            IamConfig::parse(&role.to_string())
        };
        let with = |name: &str, value: serde_json::Value| {
            let mut s = serde_json::json!({"Effect": "Deny", "Action": "s3:*", "Resource": "*"});
            s[name] = value;
            parse(s)
        };
        assert!(with("Sid", "x".into()).is_ok());
        assert!(with("Effect", "deny".into()).is_err());
        assert!(with("NotResource", "arn:dfs:s3:::b/*".into()).is_err());
        assert!(with("NotAction", "s3:GetObject".into()).is_err());
        let condition =
            |op: &str, claim: &str| with("Condition", serde_json::json!({op: {claim: ["x"]}}));
        assert!(condition("StringEquals", "OIDC_ISSUER:sub").is_ok());
        assert!(condition("StringNotEquals", "OIDC_ISSUER:sub").is_err());
        assert!(condition("StringEquals", "aws:SourceIp").is_err());
        let all = serde_json::json!({"Effect": "Allow", "Action": "s3:*"});
        assert!(parse(all).unwrap_err().contains("no Resource"));
    }

    #[test]
    fn a_pattern_has_no_special_characters_but_two() {
        let pattern = ResourceValue::Single("arn:dfs:s3:::a|b/c+".to_string());
        assert!(pattern.contains("arn:dfs:s3:::a|b/c+"));
        assert!(!pattern.contains("arn:dfs:s3:::a") && !pattern.contains("arn:dfs:s3:::a/x"));
        let all = ResourceValue::Single("arn:dfs:s3:::b/*".to_string());
        assert!(all.contains("arn:dfs:s3:::b/a\nb"));
    }
}
