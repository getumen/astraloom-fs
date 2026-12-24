use crate::s3_types::*;
use quick_xml::de::from_str;
use quick_xml::se::to_string;

#[test]
fn test_parse_delete_objects_request() {
    let xml = r#"<Delete>
        <Object>
            <Key>file1</Key>
        </Object>
        <Object>
            <Key>file2</Key>
            <VersionId>123</VersionId>
        </Object>
        <Quiet>true</Quiet>
    </Delete>"#;

    let req: DeleteObjectsRequest = from_str(xml).expect("Should parse");
    assert_eq!(req.objects.len(), 2);
    assert_eq!(req.objects[0].key, "file1");
    assert_eq!(req.objects[1].key, "file2");
    assert_eq!(req.objects[1].version_id, Some("123".to_string()));
    assert!(req.quiet);
}

#[test]
fn test_serialize_delete_objects_result() {
    let result = DeleteObjectsResult {
        deleted: vec![DeletedObject {
            key: "file1".into(),
        }],
        errors: vec![DeleteError {
            key: "file2".into(),
            code: "AccessDenied".into(),
            message: "Access Denied".into(),
        }],
    };

    let xml = to_string(&result).expect("Should serialize");
    assert!(xml.contains("<DeleteResult>"));
    assert!(xml.contains("<Deleted>"));
    assert!(xml.contains("<Key>file1</Key>"));
    assert!(xml.contains("<Error>"));
    assert!(xml.contains("<Code>AccessDenied</Code>"));
}

#[test]
fn test_serialize_copy_object_result() {
    let result = CopyObjectResult {
        last_modified: "2025-01-01T00:00:00Z".into(),
        etag: "\"abc\"".into(),
        ..Default::default()
    }
    .with_checksums(
        crate::checksum::Stored {
            algorithm: crate::checksum::Algorithm::Crc32c,
            kind: crate::checksum::ChecksumType::FullObject,
            value: Some("crUfeA==".into()),
        }
        .fields(),
    );

    let xml = to_string(&result).expect("Should serialize");
    println!("Serialized XML: {}", xml);
    assert!(xml.contains("<CopyObjectResult>"));
    assert!(xml.contains("<LastModified>2025-01-01T00:00:00Z</LastModified>"));
    assert!(xml.contains("<ETag>\"abc\"</ETag>"));
    assert!(
        xml.contains(
            "<ChecksumCRC32C>crUfeA==</ChecksumCRC32C><ChecksumType>FULL_OBJECT</ChecksumType>"
        ),
        "{xml}"
    );
    assert!(!xml.contains("ChecksumSHA1"), "{xml}");
}

#[test]
fn test_complete_request_parts_carry_their_checksums() {
    let body = r#"<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Part><ETag>"e1"</ETag><ChecksumCRC32>i9aeUg==</ChecksumCRC32><PartNumber>1</PartNumber></Part>
        <Part><PartNumber>2</PartNumber><ETag>"e2"</ETag></Part>
    </CompleteMultipartUpload>"#;
    let req: CompleteMultipartUpload = quick_xml::de::from_str(body).unwrap();
    assert_eq!(req.parts.len(), 2);
    assert_eq!(req.parts[0].part_number, 1);
    assert_eq!(
        req.parts[0].checksums().given(),
        [(crate::checksum::Algorithm::Crc32, "i9aeUg==".to_string())]
    );
    assert!(req.parts[1].checksums().given().is_empty());
}

#[test]
fn test_names_of_buckets() {
    use crate::handlers::is_bucket_name;
    let longest = "a".repeat(63);
    for name in ["abc", "my-bucket.2024", "1-2", "1.2.3", longest.as_str()] {
        assert!(is_bucket_name(name), "{name}");
    }
    let too_long = "a".repeat(64);
    for name in [
        "",
        "ab",
        "..",
        "...",
        ".s3_mpu",
        "-ab",
        "ab-",
        "a..b",
        "My-bucket",
        "a_b",
        "a/b",
        "192.168.0.1",
        "bücket",
        "a b",
        too_long.as_str(),
    ] {
        assert!(!is_bucket_name(name), "{name}");
    }
}

#[tokio::test]
async fn test_what_the_request_said_is_escaped_in_errors() {
    use axum::http::StatusCode;
    let text = "<Code>&\"";
    for response in [
        crate::handlers::bucket_policy_not_found(text),
        crate::sts_handler::sts_error(StatusCode::BAD_REQUEST, "Code", text),
    ] {
        let body = axum::body::to_bytes(response.into_body(), 1 << 16);
        let body = String::from_utf8(body.await.unwrap().to_vec()).unwrap();
        assert!(body.contains("&lt;Code&gt;&amp;"), "{body}");
        assert!(!body.contains(text), "{body}");
    }
}
