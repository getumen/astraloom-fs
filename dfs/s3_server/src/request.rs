//! What a request is about: read once, before it is authorized, and what the
//! handlers go by.

use crate::handlers::S3Query;
use axum::body::Body;
use axum::http::{HeaderMap, Request, Uri};
use dfs_common::auth::decide::{self, Method, Operation, Place, Shape, Target};

#[derive(Debug, Clone, PartialEq)]
pub struct S3Request {
    pub operation: Operation,
    /// Empty for the root.
    pub bucket: String,
    /// Empty for the root and for a bucket.
    pub key: String,
    /// The bucket and the key of `x-amz-copy-source`, if the operation copies.
    pub source: Option<(String, String)>,
    /// A request for a session (`AssumeRoleWithWebIdentity`), at the root. It has a
    /// token of the OIDC provider and no signature.
    pub sts: bool,
}

pub fn copy_source(headers: &HeaderMap) -> Option<String> {
    let source = headers.get("x-amz-copy-source")?;
    source.to_str().ok().map(str::to_string)
}

/// The path that `x-amz-copy-source` names, without the slash in front.
pub fn source_path(source: &str) -> String {
    let source = percent_encoding::percent_decode_str(source).decode_utf8_lossy();
    let source = source.split('?').next().unwrap_or_default();
    source.trim_start_matches('/').to_string()
}

fn split(path: &str) -> (String, String) {
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    (bucket.to_string(), key.to_string())
}

impl S3Request {
    /// `place` is what the host of the request means (`Hosts::place`). None if the
    /// request is malformed: its path is no UTF-8 or has no bucket, or a parameter
    /// comes twice or has a value of another type.
    pub fn of(req: &Request<Body>, place: &Place) -> Option<Self> {
        Self::from_parts(req.method(), req.uri(), req.headers(), place)
    }

    fn from_parts(
        method: &axum::http::Method,
        uri: &Uri,
        headers: &HeaderMap,
        place: &Place,
    ) -> Option<Self> {
        let path = percent_encoding::percent_decode_str(uri.path())
            .decode_utf8()
            .ok()?;
        let (bucket, key) = decide::names(place, &path)?;
        let target = decide::target(&bucket, &key);
        let query: S3Query = serde_urlencoded::from_str(uri.query().unwrap_or("")).ok()?;
        let source = copy_source(headers);
        let operation = decide::operation(&Shape {
            method: match *method {
                axum::http::Method::GET => Method::Get,
                axum::http::Method::PUT => Method::Put,
                axum::http::Method::POST => Method::Post,
                axum::http::Method::DELETE => Method::Delete,
                axum::http::Method::HEAD => Method::Head,
                _ => Method::Other,
            },
            target,
            policy: query.policy.is_some(),
            acl: query.acl.is_some(),
            cors: query.cors.is_some(),
            delete: query.delete.is_some(),
            uploads: query.uploads.is_some(),
            tagging: query.tagging.is_some(),
            attributes: query.attributes.is_some(),
            upload_id: query.upload_id.is_some(),
            part_number: query.part_number.is_some(),
            copy_source: headers.contains_key("x-amz-copy-source"),
        });
        let source = if decide::copies(operation) {
            Some(split(&source_path(&source?)))
        } else {
            None
        };
        Some(Self {
            operation,
            bucket,
            key,
            source,
            sts: target == Target::Root
                && query.action.as_deref() == Some("AssumeRoleWithWebIdentity"),
        })
    }

    /// The path of the bucket or object, without the slash in front.
    pub fn path(&self) -> String {
        if self.key.is_empty() {
            self.bucket.clone()
        } else {
            format!("{}/{}", self.bucket, self.key)
        }
    }

    pub fn resource(&self) -> String {
        match self.operation {
            Operation::ListBuckets => resource("*"),
            _ => resource(&self.path()),
        }
    }
}

pub fn resource(path: &str) -> String {
    format!("arn:dfs:s3:::{path}")
}

/// The action that the policies of roles and buckets have for an operation.
pub fn action(op: Operation) -> &'static str {
    use Operation::*;
    match op {
        NotAllowed => "s3:Unknown",
        ListBuckets => "s3:ListAllMyBuckets",
        ListObjects => "s3:ListBucket",
        ListUploads => "s3:ListBucketMultipartUploads",
        HeadBucket => "s3:HeadBucket",
        CreateBucket => "s3:CreateBucket",
        DeleteBucket => "s3:DeleteBucket",
        GetBucketPolicy => "s3:GetBucketPolicy",
        PutBucketPolicy => "s3:PutBucketPolicy",
        DeleteBucketPolicy => "s3:DeleteBucketPolicy",
        GetBucketAcl => "s3:GetBucketAcl",
        PutBucketAcl => "s3:PutBucketAcl",
        GetBucketCors => "s3:GetBucketCORS",
        // S3 has no separate permission for deleting it.
        PutBucketCors | DeleteBucketCors => "s3:PutBucketCORS",
        // As in S3, reading the metadata is reading the object.
        GetObject | HeadObject | ListParts => "s3:GetObject",
        PutObject | CopyObject | CreateUpload | UploadPart | CopyPart | CompleteUpload => {
            "s3:PutObject"
        }
        DeleteObject | DeleteObjects | AbortUpload => "s3:DeleteObject",
        GetObjectAcl => "s3:GetObjectAcl",
        PutObjectAcl => "s3:PutObjectAcl",
        GetObjectTagging => "s3:GetObjectTagging",
        PutObjectTagging => "s3:PutObjectTagging",
        DeleteObjectTagging => "s3:DeleteObjectTagging",
        GetObjectAttributes => "s3:GetObjectAttributes",
    }
}

/// What the policies have to allow, and may not deny, for an operation. S3
/// gives an object's attributes only to who may also read it.
pub fn actions(op: Operation) -> &'static [&'static str] {
    match op {
        Operation::GetObjectAttributes => &["s3:GetObjectAttributes", "s3:GetObject"],
        _ => match ACTIONS.iter().position(|a| *a == action(op)) {
            Some(at) => &ACTIONS[at..=at],
            None => &[],
        },
    }
}

/// Every action that `action` names for an operation that is allowed at all.
pub const ACTIONS: [&str; 22] = [
    "s3:ListAllMyBuckets",
    "s3:ListBucket",
    "s3:ListBucketMultipartUploads",
    "s3:HeadBucket",
    "s3:CreateBucket",
    "s3:DeleteBucket",
    "s3:GetBucketPolicy",
    "s3:PutBucketPolicy",
    "s3:DeleteBucketPolicy",
    "s3:GetBucketAcl",
    "s3:PutBucketAcl",
    "s3:GetBucketCORS",
    "s3:PutBucketCORS",
    "s3:GetObject",
    "s3:PutObject",
    "s3:DeleteObject",
    "s3:GetObjectAcl",
    "s3:PutObjectAcl",
    "s3:GetObjectTagging",
    "s3:PutObjectTagging",
    "s3:DeleteObjectTagging",
    "s3:GetObjectAttributes",
];

#[cfg(test)]
mod tests {
    use super::*;

    fn read(method: &str, uri: &str, source: Option<&str>) -> Option<S3Request> {
        read_at(&Place::Path, method, uri, source)
    }

    fn read_at(place: &Place, method: &str, uri: &str, source: Option<&str>) -> Option<S3Request> {
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(source) = source {
            req = req.header("x-amz-copy-source", source);
        }
        S3Request::of(&req.body(Body::empty()).unwrap(), place)
    }

    /// What is authorized is what the handler does, however the request is
    /// written.
    #[test]
    fn a_request_is_read_as_the_handlers_do() {
        let is = |method, uri: &str| {
            let r = read(method, uri, None).unwrap();
            (r.operation, r.bucket, r.key)
        };
        let of = |op, bucket: &str, key: &str| (op, bucket.to_string(), key.to_string());
        // An encoded slash does not make an object look like a bucket.
        assert_eq!(is("GET", "/b%2Fk"), of(Operation::GetObject, "b", "k"));
        assert_eq!(
            is("GET", "/b/a%2F..%2Fk"),
            of(Operation::GetObject, "b", "a/../k")
        );
        assert_eq!(is("GET", "/b//k"), of(Operation::GetObject, "b", "/k"));
        assert_eq!(is("GET", "/b/"), of(Operation::ListObjects, "b", ""));
        // Which parameter counts.
        assert_eq!(
            is("PUT", "/b?acl&policy"),
            of(Operation::PutBucketPolicy, "b", "")
        );
        assert_eq!(is("PUT", "/b?tagging"), of(Operation::NotAllowed, "b", ""));
        assert_eq!(
            is("POST", "/b?delete"),
            of(Operation::DeleteObjects, "b", "")
        );
        for malformed in ["//k", "/b/%ff", "/b?acl&acl", "/b/k?partNumber=x"] {
            assert_eq!(read("GET", malformed, None), None, "{malformed}");
        }
    }

    /// With the bucket in the host the whole path is the key.
    #[test]
    fn a_bucket_in_the_host_is_the_same_as_one_in_the_path() {
        let host = Place::Bucket("photos".to_string());
        for path in [
            "/",
            "/k",
            "/a/b",
            "//k",
            "/photos/k",
            "/a%2Fb",
            "/?acl",
            "/k?tagging",
        ] {
            for method in ["GET", "PUT", "POST", "DELETE", "HEAD"] {
                let by_host = read_at(&host, method, path, None);
                assert!(by_host.is_some());
                assert_eq!(by_host, read(method, &format!("/photos{path}"), None));
            }
        }
        // A copy names its source with the bucket.
        let copy = read_at(&host, "PUT", "/k", Some("/other/x")).unwrap();
        assert_eq!(copy.source, Some(("other".to_string(), "x".to_string())));
        assert_eq!(read_at(&host, "GET", "/%ff", None), None);
        assert_eq!(read_at(&Place::Unknown, "GET", "/b/k", None), None);
    }

    /// These are not authenticated by a signature, so nothing else may be one.
    #[test]
    fn only_a_request_at_the_root_is_one_for_a_session() {
        let action = "Action=AssumeRoleWithWebIdentity";
        let sts = |place: &Place, uri: &str| read_at(place, "POST", uri, None).unwrap().sts;
        assert!(sts(&Place::Path, &format!("/?{action}&WebIdentityToken=t")));
        for uri in [
            format!("/bucket?{action}"),
            format!("/bucket/key?{action}"),
            format!("/?X{action}"),
            format!("/?{action}X"),
            format!("/?prefix={action}"),
            "/".to_string(),
        ] {
            assert!(!sts(&Place::Path, &uri), "{uri}");
        }
        let host = Place::Bucket("photos".to_string());
        assert!(!sts(&host, &format!("/?{action}")));
    }

    /// Every operation has its actions, and every action is some operation's.
    #[test]
    fn the_actions_are_those_of_the_operations() {
        let mut named = std::collections::BTreeSet::new();
        for method in ["GET", "PUT", "POST", "DELETE", "HEAD"] {
            for path in ["/", "/b", "/b/k"] {
                for query in [
                    "",
                    "policy",
                    "acl",
                    "cors",
                    "delete",
                    "uploads",
                    "tagging",
                    "attributes",
                    "uploadId=u",
                    "uploadId=u&partNumber=1",
                ] {
                    let uri = format!("{path}?{query}");
                    for source in [None, Some("/s/k")] {
                        let op = read(method, &uri, source).unwrap().operation;
                        if op != Operation::NotAllowed {
                            assert!(!actions(op).is_empty(), "{op:?}");
                            named.extend(actions(op));
                        }
                    }
                }
            }
        }
        assert_eq!(named, ACTIONS.iter().collect());
    }

    #[test]
    fn a_copy_names_its_source() {
        let r = read("PUT", "/b/k", Some("/other/a%20b?versionId=1")).unwrap();
        assert_eq!(r.operation, Operation::CopyObject);
        assert_eq!(r.source, Some(("other".to_string(), "a b".to_string())));
        assert_eq!(read("GET", "/b/k", Some("/other/x")).unwrap().source, None);
    }
}
