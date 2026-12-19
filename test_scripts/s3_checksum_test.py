"""S3 additional checksums (flexible checksums) through boto3 and the AWS CLI.

Runs over HTTPS, where botocore sends PutObject and UploadPart checksums as
trailers of an aws-chunked body (STREAMING-UNSIGNED-PAYLOAD-TRAILER), as
the AWS SDKs and the CLI do by default; explicit checksum values go in
headers. Covers every algorithm, a wrong checksum refused with BadDigest,
GET/HEAD with checksum mode, the default CRC64NVME, multipart COMPOSITE and
FULL_OBJECT checksums, ListParts, GetObjectAttributes and CopyObject.
"""

import base64
import hashlib
import http.client
import json
import os
import ssl
import subprocess
import sys
import tempfile
import uuid
import zlib
from urllib.parse import urlparse

import boto3
import botocore
from awscrt import checksums as crt
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.exceptions import ClientError

ENDPOINT = os.environ.get("S3_ENDPOINT", "https://localhost:9000")
CA_BUNDLE = os.environ.get("S3_CA_BUNDLE")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "testaccesskey")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "testsecretkey0123456789")
REGION = "us-east-1"
BUCKET = f"checksums-{uuid.uuid4().hex[:8]}"


def client(**config):
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name=REGION,
        verify=CA_BUNDLE,
        config=Config(s3={"addressing_style": "path"}, **config),
    )


def b64(raw):
    return base64.b64encode(raw).decode()


def digest(alg, data):
    if alg == "CRC32":
        return zlib.crc32(data).to_bytes(4, "big")
    if alg == "CRC32C":
        return crt.crc32c(data).to_bytes(4, "big")
    if alg == "CRC64NVME":
        return crt.crc64nvme(data).to_bytes(8, "big")
    if alg == "SHA1":
        return hashlib.sha1(data).digest()
    if alg == "SHA256":
        return hashlib.sha256(data).digest()
    raise ValueError(alg)


def checksum(alg, data):
    return b64(digest(alg, data))


def composite(alg, parts):
    return f"{b64(digest(alg, b''.join(digest(alg, p) for p in parts)))}-{len(parts)}"


def expect_error(code, fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except ClientError as e:
        got = e.response["Error"]["Code"]
        assert got == code, f"expected {code}, got {got}: {e}"
        return
    raise AssertionError(f"expected {code}, the request succeeded")


ALGORITHMS = ["CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"]


def test_put_each_algorithm(s3):
    print("--- PutObject with each algorithm (trailer and header) ---")
    data = os.urandom(300_000)
    for alg in ALGORITHMS:
        key = f"put-{alg}"
        # Trailer: botocore computes it while sending the body.
        resp = s3.put_object(Bucket=BUCKET, Key=key, Body=data, ChecksumAlgorithm=alg)
        assert resp[f"Checksum{alg}"] == checksum(alg, data), resp
        assert resp["ChecksumType"] == "FULL_OBJECT", resp
        head = s3.head_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")
        assert head[f"Checksum{alg}"] == checksum(alg, data), head
        assert head["ChecksumType"] == "FULL_OBJECT"
        plain = s3.head_object(Bucket=BUCKET, Key=key)
        assert f"Checksum{alg}" not in plain, "only with checksum mode"
        # botocore validates the body against the checksum it is given.
        got = s3.get_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")
        assert got[f"Checksum{alg}"] == checksum(alg, data)
        assert got["Body"].read() == data
        ranged = s3.get_object(Bucket=BUCKET, Key=key, Range="bytes=0-9", ChecksumMode="ENABLED")
        assert f"Checksum{alg}" not in ranged, "no checksum for a range"
        assert ranged["Body"].read() == data[:10]
        # Header: the value given by the caller.
        key = f"put-header-{alg}"
        s3.put_object(Bucket=BUCKET, Key=key, Body=data, **{f"Checksum{alg}": checksum(alg, data)})
        head = s3.head_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")
        assert head[f"Checksum{alg}"] == checksum(alg, data)
        print(f"  {alg}: ok")


def test_wrong_checksum_is_refused(s3):
    print("--- A wrong checksum is refused with BadDigest ---")
    data = b"the right data"
    s3.put_object(Bucket=BUCKET, Key="guarded", Body=b"old")
    for alg in ALGORITHMS:
        wrong = checksum(alg, b"other data")
        expect_error("BadDigest", s3.put_object, Bucket=BUCKET, Key="guarded", Body=data,
                     **{f"Checksum{alg}": wrong})
    assert s3.get_object(Bucket=BUCKET, Key="guarded")["Body"].read() == b"old"
    expect_error("InvalidRequest", s3.put_object, Bucket=BUCKET, Key="guarded", Body=data,
                 ChecksumCRC32="AAAA")
    # A wrong trailer of an aws-chunked body.
    for trailer_value, code in [(checksum("CRC32", b"x"), 400), (checksum("CRC32", data), 200)]:
        status, body = put_with_trailer("guarded", data, "x-amz-checksum-crc32", trailer_value)
        assert status == code, (status, body)
        if code == 400:
            assert b"<Code>BadDigest</Code>" in body, body
            assert s3.get_object(Bucket=BUCKET, Key="guarded")["Body"].read() == b"old"
    assert s3.get_object(Bucket=BUCKET, Key="guarded")["Body"].read() == data
    print("  ok")


def put_with_trailer(key, data, trailer, value):
    """A SigV4-signed PUT with an aws-chunked body and a checksum trailer."""
    body = b"%x\r\n%s\r\n0\r\n%s:%s\r\n\r\n" % (len(data), data, trailer.encode(), value.encode())
    url = f"{ENDPOINT}/{BUCKET}/{key}"
    headers = {
        "X-Amz-Content-SHA256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
        "Content-Encoding": "aws-chunked",
        "X-Amz-Trailer": trailer,
        "X-Amz-Decoded-Content-Length": str(len(data)),
        "Content-Length": str(len(body)),
    }
    req = AWSRequest(method="PUT", url=url, data=body, headers=headers)
    SigV4Auth(botocore.credentials.Credentials(ACCESS_KEY, SECRET_KEY), "s3", REGION).add_auth(req)
    u = urlparse(url)
    ctx = ssl.create_default_context(cafile=CA_BUNDLE)
    conn = http.client.HTTPSConnection(u.hostname, u.port, context=ctx)
    conn.request("PUT", u.path, body=body, headers=dict(req.headers.items()))
    resp = conn.getresponse()
    return resp.status, resp.read()


def test_default_crc64nvme(s3):
    print("--- Without a checksum, the gateway stores CRC64NVME ---")
    plain = client(request_checksum_calculation="when_required")
    data = os.urandom(12345)
    plain.put_object(Bucket=BUCKET, Key="default", Body=data)
    head = s3.head_object(Bucket=BUCKET, Key="default", ChecksumMode="ENABLED")
    assert head["ChecksumCRC64NVME"] == checksum("CRC64NVME", data), head
    assert head["ChecksumType"] == "FULL_OBJECT"
    listed = s3.list_objects_v2(Bucket=BUCKET, Prefix="default")["Contents"][0]
    assert listed["ChecksumAlgorithm"] == ["CRC64NVME"], listed
    print("  ok")


def upload(s3, key, parts, create_args, part_args=lambda i, p: {}, complete_parts=None):
    mpu = s3.create_multipart_upload(Bucket=BUCKET, Key=key, **create_args)
    uid = mpu["UploadId"]
    done = []
    for i, p in enumerate(parts, 1):
        r = s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid, PartNumber=i, Body=p,
                           **part_args(i, p))
        done.append({"PartNumber": i, "ETag": r["ETag"], **{
            k: v for k, v in r.items() if k.startswith("Checksum") and k != "ChecksumType"}})
    return mpu, uid, done


def test_multipart_composite(s3):
    print("--- Multipart COMPOSITE checksum ---")
    parts = [os.urandom(100_000), os.urandom(200_000), os.urandom(50_000)]
    for alg in ["CRC32", "CRC32C", "SHA1", "SHA256"]:
        key = f"mpu-composite-{alg}"
        mpu, uid, done = upload(s3, key, parts, {"ChecksumAlgorithm": alg},
                                lambda i, p, alg=alg: {"ChecksumAlgorithm": alg})
        assert mpu["ChecksumAlgorithm"] == alg and mpu["ChecksumType"] == "COMPOSITE", mpu
        for d, p in zip(done, parts):
            assert d[f"Checksum{alg}"] == checksum(alg, p), d
        listed = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=uid)
        assert listed["ChecksumAlgorithm"] == alg and listed["ChecksumType"] == "COMPOSITE"
        assert [p[f"Checksum{alg}"] for p in listed["Parts"]] == [checksum(alg, p) for p in parts]
        # S3 needs the part checksums of a COMPOSITE upload, and they must be right.
        bare = [{"PartNumber": d["PartNumber"], "ETag": d["ETag"]} for d in done]
        expect_error("InvalidRequest", s3.complete_multipart_upload, Bucket=BUCKET, Key=key,
                     UploadId=uid, MultipartUpload={"Parts": bare})
        wrong = [dict(d) for d in done]
        wrong[1][f"Checksum{alg}"] = checksum(alg, b"not the part")
        expect_error("InvalidPart", s3.complete_multipart_upload, Bucket=BUCKET, Key=key,
                     UploadId=uid, MultipartUpload={"Parts": wrong})
        resp = s3.complete_multipart_upload(Bucket=BUCKET, Key=key, UploadId=uid,
                                            MultipartUpload={"Parts": done})
        expected = composite(alg, parts)
        assert resp[f"Checksum{alg}"] == expected, (resp, expected)
        assert resp["ChecksumType"] == "COMPOSITE"
        head = s3.head_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")
        assert head[f"Checksum{alg}"] == expected and head["ChecksumType"] == "COMPOSITE"
        got = s3.get_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")
        assert got["Body"].read() == b"".join(parts)
        attrs = s3.get_object_attributes(Bucket=BUCKET, Key=key,
                                         ObjectAttributes=["ETag", "Checksum", "ObjectParts",
                                                           "ObjectSize", "StorageClass"])
        assert attrs["Checksum"][f"Checksum{alg}"] == expected, attrs
        assert attrs["Checksum"]["ChecksumType"] == "COMPOSITE"
        assert attrs["ObjectParts"]["TotalPartsCount"] == 3, attrs
        assert [p[f"Checksum{alg}"] for p in attrs["ObjectParts"]["Parts"]] == \
            [checksum(alg, p) for p in parts]
        assert attrs["ObjectSize"] == sum(map(len, parts))
        assert attrs["ETag"] == head["ETag"].strip('"')
        print(f"  {alg}: ok")
    # A part of another algorithm than the upload's is refused.
    mpu = s3.create_multipart_upload(Bucket=BUCKET, Key="mismatch", ChecksumAlgorithm="CRC32")
    expect_error("InvalidRequest", s3.upload_part, Bucket=BUCKET, Key="mismatch",
                 UploadId=mpu["UploadId"], PartNumber=1, Body=b"x", ChecksumAlgorithm="SHA256")
    expect_error("InvalidRequest", s3.create_multipart_upload, Bucket=BUCKET, Key="bad",
                 ChecksumAlgorithm="SHA256", ChecksumType="FULL_OBJECT")
    expect_error("InvalidRequest", s3.create_multipart_upload, Bucket=BUCKET, Key="bad",
                 ChecksumAlgorithm="CRC64NVME", ChecksumType="COMPOSITE")


def test_multipart_full_object(s3):
    print("--- Multipart FULL_OBJECT checksum ---")
    parts = [os.urandom(100_000), os.urandom(200_000), os.urandom(1)]
    whole = b"".join(parts)
    for alg in ["CRC64NVME", "CRC32", "CRC32C"]:
        key = f"mpu-full-{alg}"
        mpu, uid, done = upload(s3, key, parts,
                                {"ChecksumAlgorithm": alg, "ChecksumType": "FULL_OBJECT"},
                                lambda i, p, alg=alg: {"ChecksumAlgorithm": alg})
        assert mpu["ChecksumType"] == "FULL_OBJECT", mpu
        expect_error("BadDigest", s3.complete_multipart_upload, Bucket=BUCKET, Key=key,
                     UploadId=uid, MultipartUpload={"Parts": done}, ChecksumType="FULL_OBJECT",
                     **{f"Checksum{alg}": checksum(alg, b"another object")})
        resp = s3.complete_multipart_upload(Bucket=BUCKET, Key=key, UploadId=uid,
                                            MultipartUpload={"Parts": done},
                                            ChecksumType="FULL_OBJECT",
                                            **{f"Checksum{alg}": checksum(alg, whole)})
        assert resp[f"Checksum{alg}"] == checksum(alg, whole), resp
        assert resp["ChecksumType"] == "FULL_OBJECT"
        # A full-object CRC is validated by botocore on GET.
        got = s3.get_object(Bucket=BUCKET, Key=key, ChecksumMode="ENABLED")
        assert got[f"Checksum{alg}"] == checksum(alg, whole)
        assert got["Body"].read() == whole
        print(f"  {alg}: ok")
    # An upload without an algorithm: parts with any checksum, CRC64NVME object.
    key = "mpu-default"
    mpu, uid, done = upload(s3, key, parts, {},
                            lambda i, p: {"ChecksumAlgorithm": ["CRC32", "SHA1", "CRC32C"][i - 1]})
    resp = s3.complete_multipart_upload(Bucket=BUCKET, Key=key, UploadId=uid,
                                        MultipartUpload={"Parts": done})
    assert resp["ChecksumCRC64NVME"] == checksum("CRC64NVME", whole), resp
    assert resp["ChecksumType"] == "FULL_OBJECT"
    print("  default: ok")


def test_copy(s3):
    print("--- CopyObject keeps or recomputes the checksum ---")
    data = os.urandom(5000)
    s3.put_object(Bucket=BUCKET, Key="copy-src", Body=data, ChecksumAlgorithm="SHA256")
    r = s3.copy_object(Bucket=BUCKET, Key="copy-same", CopySource=f"{BUCKET}/copy-src")
    assert r["CopyObjectResult"]["ChecksumSHA256"] == checksum("SHA256", data), r
    r = s3.copy_object(Bucket=BUCKET, Key="copy-crc", CopySource=f"{BUCKET}/copy-src",
                       ChecksumAlgorithm="CRC32C")
    assert r["CopyObjectResult"]["ChecksumCRC32C"] == checksum("CRC32C", data), r
    head = s3.head_object(Bucket=BUCKET, Key="copy-crc", ChecksumMode="ENABLED")
    assert head["ChecksumCRC32C"] == checksum("CRC32C", data)
    # A copy of a COMPOSITE multipart object is one object: a full checksum.
    r = s3.copy_object(Bucket=BUCKET, Key="copy-mpu", CopySource=f"{BUCKET}/mpu-composite-CRC32")
    whole = s3.get_object(Bucket=BUCKET, Key="mpu-composite-CRC32")["Body"].read()
    assert r["CopyObjectResult"]["ChecksumCRC32"] == checksum("CRC32", whole), r
    assert r["CopyObjectResult"]["ChecksumType"] == "FULL_OBJECT"
    print("  ok")


def test_transfer_manager(s3):
    print("--- upload_file (s3transfer multipart, default checksums) ---")
    data = os.urandom(12 * 1024 * 1024)
    with tempfile.NamedTemporaryFile() as f:
        f.write(data)
        f.flush()
        cfg = boto3.s3.transfer.TransferConfig(multipart_threshold=5 * 1024 * 1024,
                                               multipart_chunksize=5 * 1024 * 1024)
        s3.upload_file(f.name, BUCKET, "transfer", Config=cfg)
    got = s3.get_object(Bucket=BUCKET, Key="transfer", ChecksumMode="ENABLED")
    assert got["Body"].read() == data
    print(f"  stored {[k for k in got if k.startswith('Checksum')]}: ok")


def aws(*args, check=True):
    cmd = ["aws", "--endpoint-url", ENDPOINT, "--region", REGION]
    if CA_BUNDLE:
        cmd += ["--ca-bundle", CA_BUNDLE]
    r = subprocess.run(cmd + list(args), capture_output=True, text=True)
    if check and r.returncode != 0:
        raise AssertionError(f"aws {' '.join(args)} failed: {r.stderr}")
    return r


def test_cli():
    print("--- AWS CLI ---")
    data = os.urandom(9 * 1024 * 1024)
    with tempfile.TemporaryDirectory() as d:
        src = os.path.join(d, "src")
        with open(src, "wb") as f:
            f.write(data)
        # s3 cp: multipart (above the 8 MiB threshold) with the CLI's defaults.
        aws("s3", "cp", src, f"s3://{BUCKET}/cli/cp")
        dst = os.path.join(d, "dst")
        aws("s3", "cp", f"s3://{BUCKET}/cli/cp", dst)
        assert open(dst, "rb").read() == data
        for alg in ALGORITHMS:
            out = aws("s3api", "put-object", "--bucket", BUCKET, "--key", f"cli/{alg}",
                      "--body", src, "--checksum-algorithm", alg)
            assert json.loads(out.stdout)[f"Checksum{alg}"] == checksum(alg, data), out.stdout
            head = json.loads(aws("s3api", "head-object", "--bucket", BUCKET, "--key",
                                  f"cli/{alg}", "--checksum-mode", "ENABLED").stdout)
            assert head[f"Checksum{alg}"] == checksum(alg, data), head
        bad = aws("s3api", "put-object", "--bucket", BUCKET, "--key", "cli/bad", "--body", src,
                  "--checksum-crc32", checksum("CRC32", b"x"), check=False)
        assert bad.returncode != 0 and "BadDigest" in bad.stderr, bad.stderr
    print("  ok")


def cleanup(s3):
    try:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
            for o in page.get("Contents", []):
                s3.delete_object(Bucket=BUCKET, Key=o["Key"])
        for u in s3.list_multipart_uploads(Bucket=BUCKET).get("Uploads", []):
            s3.abort_multipart_upload(Bucket=BUCKET, Key=u["Key"], UploadId=u["UploadId"])
        s3.delete_bucket(Bucket=BUCKET)
    except Exception as e:  # noqa: BLE001
        print(f"cleanup: {e}")


def main():
    s3 = client()
    s3.create_bucket(Bucket=BUCKET)
    try:
        test_put_each_algorithm(s3)
        test_wrong_checksum_is_refused(s3)
        test_default_crc64nvme(s3)
        test_multipart_composite(s3)
        test_multipart_full_object(s3)
        test_copy(s3)
        test_transfer_manager(s3)
        test_cli()
    finally:
        cleanup(s3)
    print("ALL CHECKSUM TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        import traceback

        traceback.print_exc()
        sys.exit(1)
