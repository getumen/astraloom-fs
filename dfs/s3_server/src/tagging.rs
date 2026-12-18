//! Object tagging. Tags are attributes of the object's current version
//! named `x-amz-tag:<key>`. PutObjectTagging and DeleteObjectTagging
//! replace them in one Raft step without making a new version (the
//! generation, ETag and data stay), as in S3.

use crate::objects::{empty, error, failure, object_path};
use crate::s3_types::{Tag, TagSet, Tagging};
use crate::state::AppState as S3AppState;
use axum::body::{Body, Bytes};
use axum::http::{header::CONTENT_TYPE, HeaderMap, StatusCode};
use axum::response::Response;
use dfs_client::dfs::FileMetadata;
use std::collections::HashMap;

pub const TAG_PREFIX: &str = "x-amz-tag:";
const MAX_TAGS: usize = 10;

/// The tags as attributes, if they are a valid S3 tag set.
pub fn tag_attributes(tags: Vec<(String, String)>) -> Result<HashMap<String, String>, String> {
    if tags.len() > MAX_TAGS {
        return Err(format!("Object tags cannot be greater than {}", MAX_TAGS));
    }
    let mut attributes = HashMap::new();
    for (key, value) in tags {
        if key.is_empty() || key.chars().count() > 128 {
            return Err("The TagKey you have provided is invalid".into());
        }
        if value.chars().count() > 256 {
            return Err("The TagValue you have provided is invalid".into());
        }
        if attributes
            .insert(format!("{}{}", TAG_PREFIX, key), value)
            .is_some()
        {
            return Err("Cannot provide multiple Tags with the same key".into());
        }
    }
    Ok(attributes)
}

/// The tags given with a write in `x-amz-tagging` (URL query encoding).
pub fn header_tags(headers: &HeaderMap) -> Result<HashMap<String, String>, String> {
    let Some(value) = headers.get("x-amz-tagging") else {
        return Ok(HashMap::new());
    };
    let value = value.to_str().map_err(|_| "Invalid x-amz-tagging")?;
    let tags: Vec<(String, String)> =
        serde_urlencoded::from_str(value).map_err(|_| "Invalid x-amz-tagging")?;
    tag_attributes(tags)
}

pub fn invalid_tag(message: &str, resource: &str) -> Response {
    error(StatusCode::BAD_REQUEST, "InvalidTag", message, resource)
}

/// The tags of a version, sorted by key.
pub fn tags_of(meta: &FileMetadata) -> Vec<(String, String)> {
    let mut tags: Vec<(String, String)> = meta
        .attributes
        .iter()
        .filter_map(|(k, v)| Some((k.strip_prefix(TAG_PREFIX)?.to_string(), v.clone())))
        .collect();
    tags.sort();
    tags
}

pub async fn get_object_tagging(state: S3AppState, bucket: &str, key: &str) -> Response {
    let path = object_path(bucket, key);
    let meta = match state.client.get_file_info(&path).await {
        Ok(Some(meta)) => meta,
        Ok(None) => {
            return error(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "The specified key does not exist.",
                &path,
            )
        }
        Err(e) => return failure(&e, &path),
    };
    let tagging = Tagging {
        tag_set: TagSet {
            tags: tags_of(&meta)
                .into_iter()
                .map(|(key, value)| Tag { key, value })
                .collect(),
        },
    };
    match quick_xml::se::to_string(&tagging) {
        Ok(xml) => Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml")
            .header("x-amz-version-id", meta.generation.to_string())
            .body(Body::from(xml))
            .unwrap(),
        Err(_) => empty(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// PutObjectTagging (a tag set) and DeleteObjectTagging (`body` None).
pub async fn set_object_tagging(
    state: S3AppState,
    bucket: &str,
    key: &str,
    body: Option<Bytes>,
) -> Response {
    let path = object_path(bucket, key);
    let tags = match body {
        None => Vec::new(),
        Some(body) => match std::str::from_utf8(&body)
            .ok()
            .and_then(|b| quick_xml::de::from_str::<Tagging>(b).ok())
        {
            Some(t) => t
                .tag_set
                .tags
                .into_iter()
                .map(|t| (t.key, t.value))
                .collect(),
            None => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "MalformedXML",
                    "Cannot parse the request body",
                    &path,
                )
            }
        },
    };
    let attributes = match tag_attributes(tags) {
        Ok(a) => a,
        Err(message) => return invalid_tag(&message, &path),
    };
    let deleting = attributes.is_empty();
    match state
        .client
        .update_attributes(&path, TAG_PREFIX, attributes, 0)
        .await
    {
        Ok(()) if deleting => empty(StatusCode::NO_CONTENT),
        Ok(()) => empty(StatusCode::OK),
        Err(e) if format!("{:#}", e).contains("File not found") => error(
            StatusCode::NOT_FOUND,
            "NoSuchKey",
            "The specified key does not exist.",
            &path,
        ),
        Err(e) => failure(&e, &path),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tags(n: usize) -> Vec<(String, String)> {
        (0..n).map(|i| (format!("k{i}"), "v".into())).collect()
    }

    #[test]
    fn test_tag_attributes_enforces_s3_limits() {
        assert_eq!(tag_attributes(tags(10)).unwrap().len(), 10);
        assert!(tag_attributes(tags(11)).is_err());
        assert!(tag_attributes(vec![("".into(), "v".into())]).is_err());
        assert!(tag_attributes(vec![("k".repeat(129), "v".into())]).is_err());
        assert!(tag_attributes(vec![("k".into(), "v".repeat(257))]).is_err());
        assert!(tag_attributes(vec![("k".into(), "a".into()), ("k".into(), "b".into())]).is_err());
        assert_eq!(
            tag_attributes(vec![("k".into(), "".into())]).unwrap()["x-amz-tag:k"],
            ""
        );
    }

    #[test]
    fn test_header_tags_are_url_encoded() {
        let mut h = HeaderMap::new();
        h.insert("x-amz-tagging", "a=1&b=x%20y".parse().unwrap());
        let got = header_tags(&h).unwrap();
        assert_eq!(got["x-amz-tag:a"], "1");
        assert_eq!(got["x-amz-tag:b"], "x y");
    }

    #[test]
    fn test_tagging_xml_round_trips() {
        let xml = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag>\
                   <Tag><Key>b</Key><Value></Value></Tag></TagSet></Tagging>";
        let t: Tagging = quick_xml::de::from_str(xml).unwrap();
        assert_eq!(t.tag_set.tags.len(), 2);
        let empty: Tagging =
            quick_xml::de::from_str("<Tagging><TagSet></TagSet></Tagging>").unwrap();
        assert!(empty.tag_set.tags.is_empty());
        assert!(quick_xml::se::to_string(&t)
            .unwrap()
            .contains("<Key>a</Key>"));
    }
}
