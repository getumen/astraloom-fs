//! GetObjectAttributes (`GET /<bucket>/<key>?attributes`): the ETag,
//! checksum, parts, storage class and size of the current version, those
//! named in `x-amz-object-attributes`.

use crate::checksum::{ChecksumFields, Stored, PARTS_ATTR};
use crate::objects::{error, failure, object_path};
use crate::s3_types::{GetObjectAttributesResponse, ObjectPart, ObjectParts};
use crate::sealed::plain_size;
use crate::state::AppState as S3AppState;
use axum::body::Body;
use axum::http::header::{CONTENT_TYPE, LAST_MODIFIED};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use dfs_client::dfs::FileMetadata;

const ATTRIBUTES: [&str; 5] = [
    "ETag",
    "Checksum",
    "ObjectParts",
    "StorageClass",
    "ObjectSize",
];
const DEFAULT_MAX_PARTS: usize = 1000;

fn invalid_argument(message: &str, resource: &str) -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        message,
        resource,
    )
}

/// The parts of a multipart object (number, size, checksum), from the list
/// CompleteMultipartUpload concatenated; None for an object of one PUT.
fn parts_of(meta: &FileMetadata) -> Option<Vec<(i32, u64, String)>> {
    meta.attributes
        .get(PARTS_ATTR)
        .and_then(|v| serde_json::from_str(v).ok())
}

/// The ObjectParts element: one page of the parts after `marker`.
fn object_parts(meta: &FileMetadata, max: usize, marker: i32) -> Option<ObjectParts> {
    let all = parts_of(meta)?;
    let algorithm = Stored::of(&meta.attributes).map(|c| c.algorithm);
    let total = all.len();
    let mut page: Vec<ObjectPart> = all
        .into_iter()
        .filter(|(n, _, _)| *n > marker)
        .map(|(part_number, size, value)| {
            let mut checksum = ChecksumFields::default();
            if let Some(a) = algorithm {
                checksum.set(a, value);
            }
            ObjectPart {
                part_number,
                size,
                ..Default::default()
            }
            .with_checksums(checksum)
        })
        .collect();
    let is_truncated = page.len() > max;
    page.truncate(max);
    Some(ObjectParts {
        total_parts_count: total,
        part_number_marker: marker,
        next_part_number_marker: page.last().map_or(marker, |p| p.part_number),
        max_parts: max,
        is_truncated,
        parts: page,
    })
}

/// The response to GetObjectAttributes of `meta` for the attributes named.
fn attributes_of(
    meta: &FileMetadata,
    wanted: &[&str],
    max_parts: usize,
    marker: i32,
) -> GetObjectAttributesResponse {
    let has = |a: &str| wanted.contains(&a);
    GetObjectAttributesResponse {
        // Unquoted, as S3 returns it here.
        etag: has("ETag").then(|| meta.etag_md5.clone()),
        checksum: has("Checksum")
            .then(|| Stored::of(&meta.attributes).map(|c| c.fields()))
            .flatten(),
        object_parts: has("ObjectParts")
            .then(|| object_parts(meta, max_parts, marker))
            .flatten(),
        storage_class: has("StorageClass").then(|| "STANDARD".to_string()),
        object_size: has("ObjectSize").then(|| plain_size(meta)),
    }
}

pub async fn get_object_attributes(
    state: S3AppState,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
) -> Response {
    let path = object_path(bucket, key);
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let mut wanted = Vec::new();
    for name in header("x-amz-object-attributes")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|n| !n.is_empty())
    {
        match ATTRIBUTES.iter().find(|a| a.eq_ignore_ascii_case(name)) {
            Some(a) => wanted.push(*a),
            None => return invalid_argument("Invalid attribute name specified.", &path),
        }
    }
    if wanted.is_empty() {
        return invalid_argument(
            "The x-amz-object-attributes header specifying the attributes to be retrieved is either missing or empty",
            &path,
        );
    }
    let max_parts = match header("x-amz-max-parts").map(|v| v.trim().parse::<usize>()) {
        None => DEFAULT_MAX_PARTS,
        Some(Ok(n)) => n.min(DEFAULT_MAX_PARTS),
        Some(Err(_)) => return invalid_argument("x-amz-max-parts must be a number", &path),
    };
    let marker = match header("x-amz-part-number-marker").map(|v| v.trim().parse::<i32>()) {
        None => 0,
        Some(Ok(n)) => n,
        Some(Err(_)) => {
            return invalid_argument("x-amz-part-number-marker must be a number", &path)
        }
    };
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
    let result = attributes_of(&meta, &wanted, max_parts, marker);
    match quick_xml::se::to_string(&result) {
        Ok(xml) => Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml")
            .header(
                LAST_MODIFIED,
                chrono::DateTime::from_timestamp_millis(meta.created_at_ms as i64)
                    .unwrap_or_default()
                    .format("%a, %d %b %Y %H:%M:%S GMT")
                    .to_string(),
            )
            .header("x-amz-version-id", meta.generation.to_string())
            .body(Body::from(xml))
            .unwrap(),
        Err(_) => crate::objects::empty(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checksum::{Algorithm, ChecksumType};
    use std::collections::HashMap;

    fn multipart() -> FileMetadata {
        let stored = Stored {
            algorithm: Algorithm::Crc32,
            kind: ChecksumType::Composite,
            value: Some("abc=-3".into()),
        };
        FileMetadata {
            etag_md5: "e-3".into(),
            attributes: HashMap::from([
                (crate::checksum::ATTR.to_string(), stored.to_attribute()),
                (
                    PARTS_ATTR.to_string(),
                    r#"[[1,5,"AAAAAQ=="],[2,5,"AAAAAg=="],[3,1,"AAAAAw=="]]"#.to_string(),
                ),
            ]),
            ..Default::default()
        }
    }

    #[test]
    fn test_attributes_are_those_asked_for() {
        let xml =
            quick_xml::se::to_string(&attributes_of(&multipart(), &ATTRIBUTES, 2, 0)).unwrap();
        assert!(xml.starts_with("<GetObjectAttributesResponse>"), "{xml}");
        assert!(xml.contains("<ETag>e-3</ETag>"), "{xml}");
        assert!(
            xml.contains(
                "<Checksum><ChecksumCRC32>abc=-3</ChecksumCRC32><ChecksumType>COMPOSITE</ChecksumType></Checksum>"
            ),
            "{xml}"
        );
        assert!(xml.contains("<PartsCount>3</PartsCount>"), "{xml}");
        assert!(xml.contains("<IsTruncated>true</IsTruncated>"), "{xml}");
        assert!(
            xml.contains(
                "<Part><PartNumber>2</PartNumber><Size>5</Size><ChecksumCRC32>AAAAAg==</ChecksumCRC32></Part>"
            ),
            "{xml}"
        );
        assert!(!xml.contains("<PartNumber>3</PartNumber>"), "{xml}");

        let next = attributes_of(&multipart(), &["ObjectParts"], 2, 2);
        let parts = next.object_parts.unwrap();
        assert_eq!(parts.parts.len(), 1);
        assert!(!parts.is_truncated);
        assert!(next.etag.is_none() && next.checksum.is_none());

        let single = FileMetadata::default();
        assert!(attributes_of(&single, &["ObjectParts"], 10, 0)
            .object_parts
            .is_none());
    }
}
