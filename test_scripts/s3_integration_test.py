import boto3
import botocore
import hashlib
import hmac
import io
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone

import uuid

# Configuration
ENDPOINT_URL = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
AWS_ACCESS_KEY_ID = os.environ.get("AWS_ACCESS_KEY_ID", "dummy")
AWS_SECRET_ACCESS_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "dummy")
REGION_NAME = "us-east-1"
BUCKET_NAME = f"test-bucket-{uuid.uuid4()}"

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT_URL,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=REGION_NAME,
    )

def test_bucket_operations(s3):
    print("--- Testing Bucket Operations ---")
    # Create Bucket
    print(f"Creating bucket: {BUCKET_NAME}")
    try:
        s3.create_bucket(Bucket=BUCKET_NAME)
        print("Bucket created successfully.")
    except Exception as e:
        print(f"Failed to create bucket: {e}")
        # Continue if it already exists (409) or fail?

    # List Buckets
    print("Listing buckets:")
    response = s3.list_buckets()
    buckets = [b['Name'] for b in response.get('Buckets', [])]
    print(f"Buckets found: {buckets}")
    assert BUCKET_NAME in buckets, f"Bucket {BUCKET_NAME} not found in list."

def test_object_operations(s3):
    print("\n--- Testing Object Operations ---")
    key = "test-object.txt"
    content = b"Hello S3 Server!"
    metadata = {"user-type": "integration-test", "version": "1.0"}

    # Put Object with Metadata
    print(f"Putting object '{key}' with metadata.")
    s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=content, Metadata=metadata)

    # Get Object
    print(f"Getting object '{key}'.")
    response = s3.get_object(Bucket=BUCKET_NAME, Key=key)
    read_content = response['Body'].read()
    print(f"Content: {read_content}")
    assert read_content == content, "Content mismatch"

    # Verify Metadata
    print(f"Metadata: {response.get('Metadata')}")
    assert response.get('Metadata', {}).get('user-type') == 'integration-test', "Metadata mismatch"

def test_range_request(s3):
    print("\n--- Testing Range Requests ---")
    key = "range-object.txt"
    content = b"0123456789"
    s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=content)

    # Get Range bytes=0-4 (first 5 bytes)
    print("Requesting range bytes=0-4")
    response = s3.get_object(Bucket=BUCKET_NAME, Key=key, Range="bytes=0-4")
    read_content = response['Body'].read()
    print(f"Partial Content: {read_content}")
    assert read_content == b"01234", "Range content mismatch"
    assert response['ResponseMetadata']['HTTPStatusCode'] == 206, "HTTP 206 expected"

def test_multipart_upload(s3):
    print("\n--- Testing Multipart Upload ---")
    key = "multipart-file.dat"
    # Create distinct parts
    part1_data = b"Part1" * 1024 * 1024 # 5MB
    part2_data = b"Part2" * 1024 * 1024 # 5MB
    part3_data = b"Part3" * 1024

    # Initiate
    print("Initiating Multipart Upload")
    mpu = s3.create_multipart_upload(Bucket=BUCKET_NAME, Key=key)
    upload_id = mpu['UploadId']
    print(f"Upload ID: {upload_id}")

    try:
        parts = []
        # Upload Part 1
        print("Uploading Part 1")
        resp1 = s3.upload_part(Bucket=BUCKET_NAME, Key=key, PartNumber=1, UploadId=upload_id, Body=part1_data)
        parts.append({'PartNumber': 1, 'ETag': resp1['ETag']})

        # Upload Part 2
        print("Uploading Part 2")
        resp2 = s3.upload_part(Bucket=BUCKET_NAME, Key=key, PartNumber=2, UploadId=upload_id, Body=part2_data)
        parts.append({'PartNumber': 2, 'ETag': resp2['ETag']})

        # Upload Part 3
        print("Uploading Part 3")
        resp3 = s3.upload_part(Bucket=BUCKET_NAME, Key=key, PartNumber=3, UploadId=upload_id, Body=part3_data)
        parts.append({'PartNumber': 3, 'ETag': resp3['ETag']})

        # Complete
        print("Completing Multipart Upload")
        s3.complete_multipart_upload(
            Bucket=BUCKET_NAME,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={'Parts': parts}
        )
        print("Multipart Upload Completed")

        # Verify Content Size
        resp = s3.head_object(Bucket=BUCKET_NAME, Key=key)
        # Note: s3_server might not calculate exact size in head_object if not implemented fully (it returns 0 currently in handlers.rs for MPU objects unless handled?)
        # Let's check GetObject content length implicitly
        # (Though we might want to skip verifying size if we know our server returns 0 size placeholder in List/Head)
        # But GetObject should return full stream.

        print("Verifying content via GetObject")
        get_resp = s3.get_object(Bucket=BUCKET_NAME, Key=key)
        full_content = get_resp['Body'].read()
        expected_len = len(part1_data) + len(part2_data) + len(part3_data)
        print(f"Read {len(full_content)} bytes. Expected {expected_len} bytes.")
        assert len(full_content) == expected_len, "Content length mismatch"
        assert full_content == part1_data + part2_data + part3_data, "Content mismatch"

    except Exception as e:
        print(f"Multipart Upload failed: {e}")
        # Abort
        s3.abort_multipart_upload(Bucket=BUCKET_NAME, Key=key, UploadId=upload_id)
        raise e

def test_list_objects_v2(s3):
    print("\n--- Testing ListObjectsV2 ---")
    prefix = "list-test/"
    for i in range(15):
        s3.put_object(Bucket=BUCKET_NAME, Key=f"{prefix}file-{i:02d}.txt", Body=b"data")

    # List with max-keys 10
    print("Listing with MaxKeys=10")
    # Note: boto3 list_objects_v2 signature needs proper params
    # Our server expects 'list-type=2' query param if using REST, boto3 does this automatically for list_objects_v2?
    # Actually boto3 calls ListObjectsV2 API which usually uses GET /bucket?list-type=2

    resp = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=prefix, MaxKeys=10)
    keys = [o['Key'] for o in resp.get('Contents', [])]
    print(f"Keys returned: {len(keys)}")
    assert len(keys) <= 10, "Returned more than MaxKeys"
    assert resp.get('IsTruncated'), "Should be truncated"

    assert resp.get('NextContinuationToken'), "Truncated listing must return NextContinuationToken"
    print(f"Next Token: {resp['NextContinuationToken']}")
    # Pagination: the two pages together must return all 15 keys exactly once
    resp2 = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=prefix, MaxKeys=10, ContinuationToken=resp['NextContinuationToken'])
    keys2 = [o['Key'] for o in resp2.get('Contents', [])]
    print(f"Page 2 Keys: {len(keys2)}")
    expected = {f"{prefix}file-{i:02d}.txt" for i in range(15)}
    assert len(keys) + len(keys2) == 15 and set(keys) | set(keys2) == expected, "Pagination lost or duplicated keys"

def _hmac(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def signed_put(path, query, signed_body, sent_body=None, chunk_size=None, tamper=None,
               drop_final=False, decoded_length=None):
    """PUT with a SigV4 header signature over `signed_body`: sent as
    `sent_body` (default: the signed body), or aws-chunked with chunk
    signatures when chunk_size is given; tamper(i, chunk) may change chunk i
    after signing. `query` is a dict of query parameters. (status, code)."""
    now = datetime.now(timezone.utc)
    date_stamp, amz_date = now.strftime("%Y%m%d"), now.strftime("%Y%m%dT%H%M%SZ")
    host = ENDPOINT_URL.split("://", 1)[1]
    scope = f"{date_stamp}/{REGION_NAME}/s3/aws4_request"
    streaming = chunk_size is not None
    payload_hash = ("STREAMING-AWS4-HMAC-SHA256-PAYLOAD" if streaming
                    else hashlib.sha256(signed_body).hexdigest())
    headers = {"host": host, "x-amz-date": amz_date, "x-amz-content-sha256": payload_hash}
    if streaming:
        headers["x-amz-decoded-content-length"] = str(
            len(signed_body) if decoded_length is None else decoded_length)
        headers["content-encoding"] = "aws-chunked"
    names = sorted(headers)
    query_string = "&".join(f"{k}={query[k]}" for k in sorted(query))
    canonical = (f"PUT\n{path}\n{query_string}\n"
                 + "".join(f"{k}:{headers[k]}\n" for k in names)
                 + f"\n{';'.join(names)}\n{payload_hash}")
    string_to_sign = (f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
                      f"{hashlib.sha256(canonical.encode()).hexdigest()}")
    key = _hmac(("AWS4" + AWS_SECRET_ACCESS_KEY).encode(), date_stamp)
    for part in (REGION_NAME, "s3", "aws4_request"):
        key = _hmac(key, part)
    signature = hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()
    body = signed_body if sent_body is None else sent_body
    if streaming:
        chunks = [signed_body[i:i + chunk_size] for i in range(0, len(signed_body), chunk_size)]
        if not drop_final:
            chunks.append(b"")
        body, prev = b"", signature
        for i, chunk in enumerate(chunks):
            to_sign = (f"AWS4-HMAC-SHA256-PAYLOAD\n{amz_date}\n{scope}\n{prev}\n"
                       f"{hashlib.sha256(b'').hexdigest()}\n{hashlib.sha256(chunk).hexdigest()}")
            prev = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
            if tamper:
                chunk = tamper(i, chunk)
            body += f"{len(chunk):x};chunk-signature={prev}\r\n".encode() + chunk + b"\r\n"
    url = f"{ENDPOINT_URL}{path}" + (f"?{query_string}" if query_string else "")
    req = urllib.request.Request(url, data=body, method="PUT")
    req.add_header("Authorization", f"AWS4-HMAC-SHA256 Credential={AWS_ACCESS_KEY_ID}/{scope}, "
                                    f"SignedHeaders={';'.join(names)}, Signature={signature}")
    for k, v in headers.items():
        if k != "host":
            req.add_header(k, v)
    try:
        return urllib.request.urlopen(req).status, ""
    except urllib.error.HTTPError as e:
        text = e.read().decode("utf-8", errors="replace")
        return e.code, text.split("<Code>")[1].split("</Code>")[0] if "<Code>" in text else ""


def test_body_checks_abort_the_write(s3):
    """PutObject and UploadPart bodies are written as they arrive; one that
    fails its signed hash or a chunk signature is never stored."""
    print("\n--- Testing body checks of streamed uploads ---")
    key = "checked.bin"
    path = f"/{BUCKET_NAME}/{key}"
    old = b"old object " * 100
    s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=old)
    new = bytes(range(256)) * 800  # 200 KiB: several chunks
    cases = [
        ("a body that is not the signed one",
         dict(sent_body=new[:-1] + b"X"), (400, "XAmzContentSHA256Mismatch")),
        ("a changed chunk of an aws-chunked body",
         dict(chunk_size=65536, tamper=lambda i, c: c[:-1] + b"X" if i == 2 else c),
         (403, "SignatureDoesNotMatch")),
        ("an aws-chunked body without its final chunk",
         dict(chunk_size=65536, drop_final=True), (400, "IncompleteBody")),
        ("an aws-chunked body longer than x-amz-decoded-content-length",
         dict(chunk_size=65536, decoded_length=len(new) - 1), (400, "IncompleteBody")),
    ]
    for name, kwargs, expected in cases:
        got = signed_put(path, {}, new, **kwargs)
        assert got == expected, f"{name}: {got}, expected {expected}"
        stored = s3.get_object(Bucket=BUCKET_NAME, Key=key)["Body"].read()
        assert stored == old, f"{name}: the object changed"
        print(f"ok: {name} is refused {got} and the object is unchanged")

    up = s3.create_multipart_upload(Bucket=BUCKET_NAME, Key=key)
    query = {"partNumber": "1", "uploadId": up["UploadId"]}
    got = signed_put(path, query, new, chunk_size=65536,
                     tamper=lambda i, c: c[:-1] + b"X" if i == 1 else c)
    assert got == (403, "SignatureDoesNotMatch"), f"a part with a changed chunk: {got}"
    parts = s3.list_parts(Bucket=BUCKET_NAME, Key=key, UploadId=up["UploadId"])
    assert not parts.get("Parts"), f"the refused part was staged: {parts.get('Parts')}"
    s3.abort_multipart_upload(Bucket=BUCKET_NAME, Key=key, UploadId=up["UploadId"])
    print("ok: a part with a changed chunk is refused and not staged")

    got = signed_put(path, {}, new, chunk_size=65536)
    assert got[0] == 200, f"a signed aws-chunked body: {got}"
    assert s3.get_object(Bucket=BUCKET_NAME, Key=key)["Body"].read() == new
    print("ok: a signed aws-chunked body is stored")


def test_cleanup(s3):
    print("\n--- Cleanup ---")
    # Delete all objects
    # Note: Naive delete. Boto3 resource is easier but we use client.
    objs = s3.list_objects_v2(Bucket=BUCKET_NAME)
    if 'Contents' in objs:
        for o in objs['Contents']:
            print(f"Deleting {o['Key']}")
            s3.delete_object(Bucket=BUCKET_NAME, Key=o['Key'])

    # Delete Bucket
    print(f"Deleting Bucket {BUCKET_NAME}")
    s3.delete_bucket(Bucket=BUCKET_NAME)
    print("Cleanup Done.")

def main():
    s3 = get_s3_client()
    try:
        test_bucket_operations(s3)
        test_object_operations(s3)
        test_range_request(s3)
        test_multipart_upload(s3)
        test_body_checks_abort_the_write(s3)

        test_list_objects_v2(s3)

        print("\n\nSUCCESS! All integration tests passed.")
    except Exception as e:
        print(f"\n\nFAILURE! Test failed with error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        # Always clean up so MPU artifacts don't pollute subsequent tests
        # (list_files currently returns all files; stale MPU markers cause false is_mpu detection)
        try:
            test_cleanup(s3)
        except Exception as cleanup_err:
            print(f"Cleanup warning (non-fatal): {cleanup_err}")

if __name__ == "__main__":
    main()
