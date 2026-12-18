//! Access control lists, as S3 does with ACLs disabled (Object Ownership
//! `BucketOwnerEnforced`, the default for new buckets): the bucket owner
//! owns every object and access is decided by IAM and bucket policies
//! only. GetBucketAcl and GetObjectAcl return the owner's FULL_CONTROL
//! grant; requests that would set any other ACL (`x-amz-acl` other than
//! `private` or `bucket-owner-full-control`, `x-amz-grant-*` headers, or a
//! PutObjectAcl/PutBucketAcl body granting anything else) are refused with
//! `400 AccessControlListNotSupported`.

use crate::objects::error;
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::Deserialize;

/// The owner of every bucket and object.
pub const OWNER_ID: &str = "dfs";

/// Canned ACLs that grant only the owner FULL_CONTROL.
const OWNER_ONLY: [&str; 2] = ["private", "bucket-owner-full-control"];

fn not_supported(resource: &str) -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "AccessControlListNotSupported",
        "The bucket does not allow ACLs",
        resource,
    )
}

/// Refuses a request whose ACL headers grant anything but the owner's
/// FULL_CONTROL.
pub fn check_headers(headers: &HeaderMap, resource: &str) -> Result<(), Response> {
    let canned_ok = headers
        .get("x-amz-acl")
        .is_none_or(|v| v.to_str().is_ok_and(|v| OWNER_ONLY.contains(&v)));
    let grants = headers
        .keys()
        .any(|k| k.as_str().starts_with("x-amz-grant-"));
    if canned_ok && !grants {
        Ok(())
    } else {
        Err(not_supported(resource))
    }
}

#[derive(Deserialize)]
struct Policy {
    #[serde(rename = "AccessControlList", default)]
    list: Option<GrantList>,
}

#[derive(Deserialize)]
struct GrantList {
    #[serde(rename = "Grant", default)]
    grants: Vec<Grant>,
}

#[derive(Deserialize)]
struct Grant {
    #[serde(rename = "Grantee")]
    grantee: Grantee,
    #[serde(rename = "Permission")]
    permission: String,
}

#[derive(Deserialize)]
struct Grantee {
    #[serde(rename = "ID")]
    id: Option<String>,
    #[serde(rename = "URI")]
    uri: Option<String>,
    #[serde(rename = "EmailAddress")]
    email: Option<String>,
}

/// Whether a PutObjectAcl/PutBucketAcl body grants only the owner's
/// FULL_CONTROL; an empty body leaves the headers to decide.
pub fn body_is_owner_only(body: &[u8]) -> bool {
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return true;
    }
    let Some(policy) = std::str::from_utf8(body)
        .ok()
        .and_then(|b| quick_xml::de::from_str::<Policy>(b).ok())
    else {
        return false;
    };
    policy.list.is_some_and(|l| {
        l.grants.iter().all(|g| {
            g.permission == "FULL_CONTROL"
                && g.grantee.id.as_deref() == Some(OWNER_ID)
                && g.grantee.uri.is_none()
                && g.grantee.email.is_none()
        })
    })
}

/// PutBucketAcl and PutObjectAcl (the resource exists).
pub fn put_acl(headers: &HeaderMap, body: Bytes, resource: &str) -> Response {
    if let Err(r) = check_headers(headers, resource) {
        return r;
    }
    if !body_is_owner_only(&body) {
        return not_supported(resource);
    }
    crate::objects::empty(StatusCode::OK)
}

/// GetBucketAcl and GetObjectAcl (the resource exists).
pub fn get_acl() -> Response {
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>{id}</ID><DisplayName>{id}</DisplayName></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>{id}</ID><DisplayName>{id}</DisplayName></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>"#,
        id = OWNER_ID
    );
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(Body::from(xml))
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_owner_full_control_is_accepted() {
        let mut h = HeaderMap::new();
        assert!(check_headers(&h, "/b").is_ok());
        h.insert("x-amz-acl", "bucket-owner-full-control".parse().unwrap());
        assert!(check_headers(&h, "/b").is_ok());
        h.insert("x-amz-acl", "public-read".parse().unwrap());
        assert!(check_headers(&h, "/b").is_err());
        let mut g = HeaderMap::new();
        g.insert("x-amz-grant-read", "uri=x".parse().unwrap());
        assert!(check_headers(&g, "/b").is_err());

        let grant = |grantee: &str, perm: &str| {
            format!(
                "<AccessControlPolicy><Owner><ID>dfs</ID></Owner><AccessControlList><Grant>\
                 <Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"CanonicalUser\">{grantee}</Grantee>\
                 <Permission>{perm}</Permission></Grant></AccessControlList></AccessControlPolicy>"
            )
        };
        assert!(body_is_owner_only(b""));
        assert!(body_is_owner_only(
            grant("<ID>dfs</ID>", "FULL_CONTROL").as_bytes()
        ));
        assert!(!body_is_owner_only(
            grant("<ID>dfs</ID>", "READ").as_bytes()
        ));
        assert!(!body_is_owner_only(
            grant("<ID>other</ID>", "FULL_CONTROL").as_bytes()
        ));
        assert!(!body_is_owner_only(
            grant(
                "<URI>http://acs.amazonaws.com/groups/global/AllUsers</URI>",
                "READ"
            )
            .as_bytes()
        ));
        assert!(!body_is_owner_only(b"not xml"));
    }
}
