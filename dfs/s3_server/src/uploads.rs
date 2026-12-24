//! ListParts and ListMultipartUploads. An upload is a sealed staged write
//! of the object's path (its record, `mpu:<id>:init`); each part is a
//! sealed staged write `mpu:<id>:<number>:<uuid>` (see objects.rs). The
//! Master lists them after a linearizable read, so a listing shows every
//! part whose upload returned and no aborted or completed upload.

use crate::checksum::{Algorithm, ChecksumFields, ChecksumType, Stored, PART_ATTR};
use crate::objects::{self, failure, object_path, upload_prefix, upload_record};
use crate::s3_types::{ListMultipartUploadsResult, ListPartsResult, PartEntry, UploadEntry};
use crate::sealed::plain_size;
use crate::state::AppState as S3AppState;
use axum::body::Body;
use axum::http::{header::CONTENT_TYPE, StatusCode};
use axum::response::Response;
use dfs_client::dfs::StagedWrite;
use quick_xml::se::to_string;
use std::collections::BTreeMap;

const DEFAULT_MAX: usize = 1000;
/// Writer ids of multipart staged writes start with this (upload_prefix).
const MULTIPART: &str = "mpu:";
const INIT: &str = "init";

fn iso8601(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn xml<T: serde::Serialize>(result: &T) -> Response {
    match to_string(result) {
        Ok(xml) => Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml")
            .body(Body::from(xml))
            .unwrap(),
        Err(_) => Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(Body::empty())
            .unwrap(),
    }
}

/// The checksum an upload gives its object (its record's, or the default),
/// from its staged writes.
fn upload_checksum(upload_id: &str, writes: &[StagedWrite]) -> Stored {
    let requested = writes
        .iter()
        .find(|w| w.writer_id == upload_record(upload_id))
        .and_then(|w| w.metadata.as_ref())
        .and_then(|m| Stored::of(&m.attributes));
    requested.unwrap_or(Stored {
        algorithm: Algorithm::Crc64nvme,
        kind: ChecksumType::FullObject,
        value: None,
    })
}

/// The current part of each number among the staged writes of an upload:
/// the one sealed last (by seal time, then writer id), as CompleteMultipart
/// Upload with that part's ETag would pick it, with its checksum of
/// `algorithm`. Sorted by number.
pub(crate) fn current_parts(
    upload_id: &str,
    writes: &[StagedWrite],
    algorithm: Algorithm,
) -> Vec<PartEntry> {
    let prefix = upload_prefix(upload_id);
    let mut latest: BTreeMap<i32, (u64, &str, &StagedWrite)> = BTreeMap::new();
    for w in writes {
        let Some(rest) = w.writer_id.strip_prefix(&prefix) else {
            continue;
        };
        let Some(number) = rest
            .split_once(':')
            .and_then(|(n, _)| n.parse::<i32>().ok())
        else {
            continue;
        };
        let Some(meta) = w.metadata.as_ref().filter(|m| m.sealed) else {
            continue;
        };
        let key = (meta.created_at_ms, w.writer_id.as_str(), w);
        match latest.get(&number) {
            Some((t, id, _)) if (*t, *id) >= (key.0, key.1) => {}
            _ => {
                latest.insert(number, key);
            }
        }
    }
    latest
        .into_iter()
        .map(|(number, (_, _, w))| {
            let meta = w.metadata.as_ref().expect("filtered above");
            let mut checksum = ChecksumFields::default();
            let stored: BTreeMap<String, String> = meta
                .attributes
                .get(PART_ATTR)
                .and_then(|v| serde_json::from_str(v).ok())
                .unwrap_or_default();
            if let Some(v) = stored.get(algorithm.name()) {
                checksum.set(algorithm, v.clone());
            }
            PartEntry {
                part_number: number,
                last_modified: iso8601(meta.created_at_ms),
                etag: format!("\"{}\"", meta.etag_md5),
                size: plain_size(meta),
                ..Default::default()
            }
            .with_checksums(checksum)
        })
        .collect()
}

pub async fn list_parts(
    state: S3AppState,
    bucket: &str,
    key: &str,
    upload_id: &str,
    max_parts: Option<usize>,
    part_number_marker: Option<i32>,
) -> Response {
    let path = object_path(bucket, key);
    let writes = match state
        .client
        .list_staged_writes(&path, &upload_prefix(upload_id))
        .await
    {
        Ok(w) => w,
        Err(e) => return failure(&e, &path),
    };
    let writes: Vec<StagedWrite> = writes
        .into_iter()
        .filter(|w| w.metadata.as_ref().is_some_and(|m| m.path == path))
        .collect();
    if !writes
        .iter()
        .any(|w| w.writer_id == upload_record(upload_id))
    {
        return objects::error(
            StatusCode::NOT_FOUND,
            "NoSuchUpload",
            "The specified multipart upload does not exist.",
            &path,
        );
    }
    let marker = part_number_marker.unwrap_or(0);
    let max = max_parts.unwrap_or(DEFAULT_MAX).min(DEFAULT_MAX);
    let checksum = upload_checksum(upload_id, &writes);
    let mut parts: Vec<PartEntry> = current_parts(upload_id, &writes, checksum.algorithm)
        .into_iter()
        .filter(|p| p.part_number > marker)
        .collect();
    let is_truncated = parts.len() > max;
    parts.truncate(max);
    xml(&ListPartsResult {
        bucket: bucket.into(),
        key: key.into(),
        upload_id: upload_id.into(),
        storage_class: "STANDARD".into(),
        part_number_marker: marker,
        next_part_number_marker: parts.last().map_or(marker, |p| p.part_number),
        max_parts: max,
        is_truncated,
        checksum_algorithm: checksum.algorithm.name().into(),
        checksum_type: checksum.kind.name().into(),
        parts,
    })
}

/// The uploads in progress among staged writes, sorted by key, then
/// initiation time, then upload id.
pub(crate) fn uploads_in_progress(bucket: &str, writes: &[StagedWrite]) -> Vec<(UploadEntry, u64)> {
    let bucket_prefix = format!("/{}/", bucket);
    let mut uploads: Vec<(UploadEntry, u64)> = writes
        .iter()
        .filter_map(|w| {
            let id = w
                .writer_id
                .strip_prefix(MULTIPART)?
                .strip_suffix(INIT)?
                .strip_suffix(':')?;
            let meta = w.metadata.as_ref()?;
            let key = meta.path.strip_prefix(&bucket_prefix)?;
            Some((
                UploadEntry {
                    key: key.into(),
                    upload_id: id.into(),
                    storage_class: "STANDARD".into(),
                    initiated: iso8601(meta.created_at_ms),
                },
                meta.created_at_ms,
            ))
        })
        .collect();
    uploads.sort_by(|(a, ta), (b, tb)| (&a.key, ta, &a.upload_id).cmp(&(&b.key, tb, &b.upload_id)));
    uploads
}

/// One page of uploads, in key and then upload order.
#[derive(Debug, Default)]
pub(crate) struct UploadPage {
    pub uploads: Vec<UploadEntry>,
    pub prefixes: Vec<String>,
    pub truncated: bool,
    pub next_key_marker: String,
    pub next_upload_id_marker: String,
}

/// The page S3 lists of `all` (sorted by key, then upload) for `prefix`,
/// `delimiter` (keys with it after the prefix roll up into one common
/// prefix, counted once) and entries after the markers (past `key_marker`,
/// or past that upload of it).
pub(crate) fn page_uploads(
    all: Vec<UploadEntry>,
    prefix: &str,
    delimiter: Option<&str>,
    key_marker: &str,
    upload_id_marker: &str,
    max: usize,
) -> UploadPage {
    let start = if key_marker.is_empty() {
        0
    } else {
        all.iter()
            .position(|u| u.key == key_marker && u.upload_id == upload_id_marker)
            .map(|i| i + 1)
            .unwrap_or_else(|| all.partition_point(|u| u.key.as_str() <= key_marker))
    };
    let delimiter = delimiter.filter(|d| !d.is_empty());
    let mut page = UploadPage::default();
    let mut count = 0;
    for u in all.into_iter().skip(start) {
        let common = delimiter.and_then(|d| {
            u.key
                .get(prefix.len()..)
                .and_then(|rest| rest.find(d))
                .map(|i| u.key[..prefix.len() + i + d.len()].to_string())
        });
        if let Some(p) = &common {
            // A page that ended at this prefix covered all its uploads.
            if key_marker.starts_with(p.as_str()) || page.prefixes.last() == Some(p) {
                continue;
            }
        }
        if count == max {
            page.truncated = true;
            break;
        }
        count += 1;
        match common {
            Some(p) => {
                page.next_key_marker = p.clone();
                page.next_upload_id_marker = String::new();
                page.prefixes.push(p);
            }
            None => {
                page.next_key_marker = u.key.clone();
                page.next_upload_id_marker = u.upload_id.clone();
                page.uploads.push(u);
            }
        }
    }
    page
}

#[allow(clippy::too_many_arguments)]
pub async fn list_multipart_uploads(
    state: S3AppState,
    bucket: &str,
    prefix: Option<String>,
    delimiter: Option<String>,
    key_marker: Option<String>,
    upload_id_marker: Option<String>,
    max_uploads: Option<usize>,
) -> Response {
    let prefix = prefix.unwrap_or_default();
    let key_marker = key_marker.unwrap_or_default();
    let upload_id_marker = upload_id_marker.unwrap_or_default();
    let resource = format!("/{}", bucket);
    let writes = match state
        .client
        .list_staged_writes(&format!("/{}/{}", bucket, prefix), MULTIPART)
        .await
    {
        Ok(w) => w,
        Err(e) => return failure(&e, &resource),
    };
    let all = uploads_in_progress(bucket, &writes)
        .into_iter()
        .map(|(u, _)| u)
        .collect();
    let max = max_uploads.unwrap_or(DEFAULT_MAX).min(DEFAULT_MAX);
    let page = page_uploads(
        all,
        &prefix,
        delimiter.as_deref(),
        &key_marker,
        &upload_id_marker,
        max,
    );
    xml(&ListMultipartUploadsResult {
        bucket: bucket.into(),
        key_marker,
        upload_id_marker,
        next_key_marker: page.next_key_marker,
        next_upload_id_marker: page.next_upload_id_marker,
        prefix,
        delimiter,
        max_uploads: max,
        is_truncated: page.truncated,
        uploads: page.uploads,
        common_prefixes: page
            .prefixes
            .into_iter()
            .map(|prefix| crate::s3_types::CommonPrefix { prefix })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dfs_client::dfs::FileMetadata;

    fn write(id: &str, path: &str, sealed: bool, at: u64, etag: &str) -> StagedWrite {
        StagedWrite {
            writer_id: id.into(),
            metadata: Some(FileMetadata {
                path: path.into(),
                sealed,
                created_at_ms: at,
                etag_md5: etag.into(),
                size: 5,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn test_current_parts_keeps_the_last_upload_of_each_number() {
        let writes = [
            write("mpu:u:init", "/b/k", true, 1, ""),
            write("mpu:u:00002:a", "/b/k", true, 5, "two-old"),
            write("mpu:u:00002:b", "/b/k", true, 9, "two-new"),
            write("mpu:u:00001:z", "/b/k", true, 3, "one"),
            write("mpu:u:00003:x", "/b/k", false, 4, "unsealed"),
            write("mpu:other:00001:y", "/b/k", true, 4, "other upload"),
        ];
        let parts = current_parts("u", &writes, Algorithm::Crc32);
        let got: Vec<(i32, &str)> = parts
            .iter()
            .map(|p| (p.part_number, p.etag.as_str()))
            .collect();
        assert_eq!(got, [(1, "\"one\""), (2, "\"two-new\"")]);
    }

    #[test]
    fn test_uploads_in_progress_are_the_records_of_the_bucket() {
        let writes = [
            write("mpu:u2:init", "/b/a", true, 7, ""),
            write("mpu:u1:init", "/b/a", true, 3, ""),
            write("mpu:u1:00001:x", "/b/a", true, 4, "part"),
            write("mpu:u3:init", "/b/c", true, 1, ""),
            write("mpu:u4:init", "/bx/a", true, 1, "another bucket"),
            write("single", "/b/z", false, 1, "not an upload"),
        ];
        let got: Vec<(String, String)> = uploads_in_progress("b", &writes)
            .into_iter()
            .map(|(u, _)| (u.key, u.upload_id))
            .collect();
        assert_eq!(
            got,
            [
                ("a".into(), "u1".into()),
                ("a".into(), "u2".into()),
                ("c".into(), "u3".into())
            ]
        );
    }

    fn entry(key: &str, id: &str) -> UploadEntry {
        UploadEntry {
            key: key.into(),
            upload_id: id.into(),
            storage_class: "STANDARD".into(),
            initiated: String::new(),
        }
    }

    #[test]
    fn upload_pages_roll_up_common_prefixes_and_cover_each_entry_once() {
        let all = || {
            vec![
                entry("a/1", "u1"),
                entry("a/2", "u2"),
                entry("b", "u3"),
                entry("b", "u4"),
                entry("c/x", "u5"),
            ]
        };
        let p = page_uploads(all(), "", Some("/"), "", "", 10);
        assert_eq!(p.prefixes, ["a/", "c/"]);
        assert_eq!(
            p.uploads
                .iter()
                .map(|u| u.upload_id.as_str())
                .collect::<Vec<_>>(),
            ["u3", "u4"]
        );
        assert!(!p.truncated);
        let (mut key, mut id, mut seen) = (String::new(), String::new(), Vec::new());
        loop {
            let p = page_uploads(all(), "", Some("/"), &key, &id, 1);
            seen.extend(p.prefixes.iter().cloned());
            seen.extend(p.uploads.iter().map(|u| u.upload_id.clone()));
            if !p.truncated {
                break;
            }
            (key, id) = (p.next_key_marker, p.next_upload_id_marker);
        }
        assert_eq!(seen, ["a/", "u3", "u4", "c/"]);
    }
}
