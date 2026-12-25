"""S3 object semantics the gateway must keep (see formal/tla/ObjectPut.tla).

- An overwrite replaces the object in one step: concurrent readers never get
  404 and never see the data of one version with the metadata of another.
- Conditional PUTs (If-None-Match: *, If-Match) are decided at commit: of
  concurrent creates of a missing key exactly one succeeds.
- x-goog-if-generation-match compares versions, not contents: it tells
  apart two versions with the same ETag.
- A multipart upload is invisible until CompleteMultipartUpload, which
  publishes exactly the listed parts, in one step.
- Metadata is stored with the object; any key name is an ordinary key.
"""
import concurrent.futures
import hashlib
import json
import os
import sys
import threading
import uuid

import boto3
import botocore

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
BUCKET = f"semantics-{uuid.uuid4().hex[:8]}"


def client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name="us-east-1",
        config=botocore.config.Config(signature_version="s3v4", retries={"max_attempts": 0}),
    )


def status(e):
    return e.response["ResponseMetadata"]["HTTPStatusCode"]


def with_headers(s3, op, headers):
    """Adds raw headers to every `op` request of `s3`."""
    def add(request, **_):
        for k, v in headers.items():
            request.headers[k] = v
    s3.meta.events.register(f"before-sign.s3.{op}", add)
    return s3


def check(cond, msg):
    if not cond:
        print(f"FAIL: {msg}")
        sys.exit(1)
    print(f"ok: {msg}")


def test_overwrite_is_atomic():
    s3 = client()
    key = "hot.txt"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"v0" * 1000, Metadata={"v": "v0"})
    stop = threading.Event()
    problems = []
    reads = [0]

    def reader():
        r = client()
        while not stop.is_set():
            try:
                o = r.get_object(Bucket=BUCKET, Key=key)
                body = o["Body"].read()
                reads[0] += 1
                v = o["Metadata"].get("v")
                if body != v.encode() * 1000:
                    problems.append(f"data {body[:4]!r} with metadata {v}")
            except botocore.exceptions.ClientError as e:
                problems.append(f"GET returned {status(e)}")

    threads = [threading.Thread(target=reader) for _ in range(4)]
    for t in threads:
        t.start()
    for i in range(1, 31):
        v = f"v{i % 10}"
        s3.put_object(Bucket=BUCKET, Key=key, Body=v.encode() * 1000, Metadata={"v": v})
    stop.set()
    for t in threads:
        t.join()
    print(f"{reads[0]} reads during 30 overwrites")
    check(reads[0] > 0, "readers ran during the overwrites")
    check(not problems, f"no reader saw a missing or mixed object {problems[:3]}")


def test_conditional_put():
    s3 = client()
    key = "cond.txt"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"first")
    try:
        with_headers(client(), "PutObject", {"If-None-Match": "*"}).put_object(
            Bucket=BUCKET, Key=key, Body=b"second")
        check(False, "If-None-Match: * on an existing key fails")
    except botocore.exceptions.ClientError as e:
        check(status(e) == 412, f"If-None-Match: * on an existing key returns 412 (got {status(e)})")
    check(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == b"first",
          "the failed conditional PUT changed nothing")

    etag = s3.head_object(Bucket=BUCKET, Key=key)["ETag"]
    try:
        with_headers(client(), "PutObject", {"If-Match": '"0123"'}).put_object(
            Bucket=BUCKET, Key=key, Body=b"x")
        check(False, "If-Match with a stale ETag fails")
    except botocore.exceptions.ClientError as e:
        check(status(e) == 412, f"If-Match with a stale ETag returns 412 (got {status(e)})")
    with_headers(client(), "PutObject", {"If-Match": etag}).put_object(
        Bucket=BUCKET, Key=key, Body=b"third")
    check(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == b"third",
          "If-Match with the current ETag replaces the object")

    new_key = "race.txt"

    def create(i):
        try:
            with_headers(client(), "PutObject", {"If-None-Match": "*"}).put_object(
                Bucket=BUCKET, Key=new_key, Body=f"writer-{i}".encode())
            return i
        except botocore.exceptions.ClientError as e:
            if status(e) != 412:
                raise
            return None

    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        winners = [w for w in pool.map(create, range(8)) if w is not None]
    check(len(winners) == 1, f"exactly one of 8 concurrent creates succeeds (winners {winners})")
    body = s3.get_object(Bucket=BUCKET, Key=new_key)["Body"].read()
    check(body == f"writer-{winners[0]}".encode(), "the object is the winner's")

    got = with_headers(client(), "GetObject", {"If-None-Match": s3.head_object(
        Bucket=BUCKET, Key=new_key)["ETag"]})
    try:
        got.get_object(Bucket=BUCKET, Key=new_key)
        check(False, "GET If-None-Match with the current ETag is not modified")
    except botocore.exceptions.ClientError as e:
        check(status(e) == 304, f"GET If-None-Match with the current ETag returns 304 (got {status(e)})")


def test_generation_match():
    s3 = client()
    key = "generation.txt"
    gen = "x-goog-if-generation-match"
    first = s3.put_object(Bucket=BUCKET, Key=key, Body=b"same")["VersionId"]
    second = s3.put_object(Bucket=BUCKET, Key=key, Body=b"same")
    check(second["VersionId"] != first, "an overwrite has a new generation")
    check(s3.head_object(Bucket=BUCKET, Key=key)["ETag"] == second["ETag"],
          "two versions of the same content share an ETag")
    expect_error(lambda: with_headers(client(), "PutObject", {gen: first}).put_object(
        Bucket=BUCKET, Key=key, Body=b"lost update"), "PreconditionFailed", 412,
        "a PUT over a replaced generation is refused, although the ETag matches")
    with_headers(client(), "PutObject", {gen: second["VersionId"]}).put_object(
        Bucket=BUCKET, Key=key, Body=b"next")
    check(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == b"next",
          "a PUT over the current generation replaces the object")

    new_key = "generation-new.txt"
    with_headers(client(), "PutObject", {gen: "0"}).put_object(
        Bucket=BUCKET, Key=new_key, Body=b"created")
    expect_error(lambda: with_headers(client(), "PutObject", {gen: "0"}).put_object(
        Bucket=BUCKET, Key=new_key, Body=b"again"), "PreconditionFailed", 412,
        "generation 0 creates only a missing object")
    current = s3.head_object(Bucket=BUCKET, Key=new_key)["VersionId"]
    got = with_headers(client(), "GetObject", {gen: current}).get_object(
        Bucket=BUCKET, Key=new_key)["Body"].read()
    check(got == b"created", "a GET of the current generation succeeds")
    try:
        with_headers(client(), "GetObject", {gen: first}).get_object(Bucket=BUCKET, Key=new_key)
        check(False, "a GET of another generation fails")
    except botocore.exceptions.ClientError as e:
        check(status(e) == 412, f"a GET of another generation returns 412 (got {status(e)})")


def test_multipart_upload():
    s3 = client()
    key = "mpu.bin"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"old")
    mpu = s3.create_multipart_upload(Bucket=BUCKET, Key=key, Metadata={"kind": "mpu"})
    uid = mpu["UploadId"]
    p1, p2, p2b, p3 = b"a" * 300_000, b"b" * 300_000, b"B" * 200_000, b"c" * 100_000
    e1 = s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid, PartNumber=1, Body=p1)["ETag"]
    s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid, PartNumber=2, Body=p2)
    e2b = s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid, PartNumber=2, Body=p2b)["ETag"]
    e3 = s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid, PartNumber=3, Body=p3)["ETag"]
    check(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == b"old",
          "uploaded parts are invisible before completion")
    parts = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=uid)
    got = [(p["PartNumber"], p["ETag"], p["Size"]) for p in parts["Parts"]]
    check(got == [(1, e1, len(p1)), (2, e2b, len(p2b)), (3, e3, len(p3))],
          f"ListParts shows the last upload of each part ({got})")
    page = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=uid, MaxParts=2)
    check([p["PartNumber"] for p in page["Parts"]] == [1, 2] and page["IsTruncated"]
          and page["NextPartNumberMarker"] == 2, "ListParts pages by MaxParts")
    rest = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=uid, PartNumberMarker=2)
    check([p["PartNumber"] for p in rest["Parts"]] == [3] and not rest["IsTruncated"],
          "ListParts continues after PartNumberMarker")
    other = s3.create_multipart_upload(Bucket=BUCKET, Key="mpu-other.bin")["UploadId"]
    listed = [(u["Key"], u["UploadId"]) for u in
              s3.list_multipart_uploads(Bucket=BUCKET).get("Uploads", [])]
    check((key, uid) in listed and ("mpu-other.bin", other) in listed,
          f"ListMultipartUploads shows the uploads in progress ({listed})")
    only = s3.list_multipart_uploads(Bucket=BUCKET, Prefix="mpu-o").get("Uploads", [])
    check([u["UploadId"] for u in only] == [other], "ListMultipartUploads filters by prefix")
    s3.abort_multipart_upload(Bucket=BUCKET, Key="mpu-other.bin", UploadId=other)
    try:
        s3.complete_multipart_upload(Bucket=BUCKET, Key=key, UploadId=uid,
                                     MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": e3}]})
        check(False, "completing with a wrong part ETag fails")
    except botocore.exceptions.ClientError as e:
        check(status(e) == 400 and e.response["Error"]["Code"] == "InvalidPart",
              f"completing with a wrong part ETag returns InvalidPart (got {status(e)})")
    s3.complete_multipart_upload(Bucket=BUCKET, Key=key, UploadId=uid, MultipartUpload={"Parts": [
        {"PartNumber": 1, "ETag": e1}, {"PartNumber": 2, "ETag": e2b}]})
    o = s3.get_object(Bucket=BUCKET, Key=key)
    check(o["Body"].read() == p1 + p2b, "the object is exactly the listed parts, in order")
    md5s = b"".join(hashlib.md5(p).digest() for p in (p1, p2b))
    check(o["ETag"] == f'"{hashlib.md5(md5s).hexdigest()}-2"', f"multipart ETag ({o['ETag']})")
    head = s3.head_object(Bucket=BUCKET, Key=key)
    check(head["ContentLength"] == len(p1) + len(p2b), f"HEAD size ({head['ContentLength']})")
    listed = {c["Key"]: c["Size"] for c in s3.list_objects_v2(Bucket=BUCKET)["Contents"]}
    check(listed.get(key) == len(p1) + len(p2b), f"listed size ({listed.get(key)})")
    r = s3.get_object(Bucket=BUCKET, Key=key, Range=f"bytes={len(p1) - 2}-{len(p1) + 1}")
    check(r["Body"].read() == b"aaBB", "a range across the part boundary")
    check(o["Metadata"] == {"kind": "mpu"}, f"metadata given at initiation ({o['Metadata']})")
    s3.complete_multipart_upload(Bucket=BUCKET, Key=key, UploadId=uid,
                                 MultipartUpload={"Parts": [{"PartNumber": 3, "ETag": e3}]})
    check(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == p1 + p2b,
          "completing again changes nothing")

    uid2 = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    e = s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid2, PartNumber=1, Body=b"z" * 10)["ETag"]
    s3.abort_multipart_upload(Bucket=BUCKET, Key=key, UploadId=uid2)
    try:
        s3.complete_multipart_upload(Bucket=BUCKET, Key=key, UploadId=uid2,
                                     MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": e}]})
        check(False, "an aborted upload cannot complete")
    except botocore.exceptions.ClientError as err:
        check(status(err) == 404 and err.response["Error"]["Code"] == "NoSuchUpload",
              f"an aborted upload cannot complete (got {status(err)})")
    check(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == p1 + p2b,
          "the aborted upload left the object alone")
    left = [u["UploadId"] for u in s3.list_multipart_uploads(Bucket=BUCKET).get("Uploads", [])]
    check(uid not in left and uid2 not in left and other not in left,
          f"completed and aborted uploads are not listed ({left})")
    expect_error(lambda: s3.list_parts(Bucket=BUCKET, Key=key, UploadId=uid2), "NoSuchUpload", 404,
                 "ListParts of an aborted upload is NoSuchUpload")

    # UploadPartCopy: parts made of ranges of other objects.
    src = b"".join(bytes([i % 251]) for i in range(600_000))
    s3.put_object(Bucket=BUCKET, Key="copy-src.bin", Body=src)
    src_etag = s3.head_object(Bucket=BUCKET, Key="copy-src.bin")["ETag"]
    uid3 = s3.create_multipart_upload(Bucket=BUCKET, Key="copied.bin")["UploadId"]
    c1 = s3.upload_part_copy(Bucket=BUCKET, Key="copied.bin", UploadId=uid3, PartNumber=1,
                             CopySource={"Bucket": BUCKET, "Key": "copy-src.bin"},
                             CopySourceRange="bytes=100-299999")["CopyPartResult"]["ETag"]
    check(c1 == f'"{hashlib.md5(src[100:300_000]).hexdigest()}"',
          f"UploadPartCopy returns the ETag of the copied range ({c1})")
    c2 = s3.upload_part_copy(Bucket=BUCKET, Key="copied.bin", UploadId=uid3, PartNumber=2,
                             CopySource={"Bucket": BUCKET, "Key": "copy-src.bin"},
                             CopySourceIfMatch=src_etag)["CopyPartResult"]["ETag"]
    s3.complete_multipart_upload(Bucket=BUCKET, Key="copied.bin", UploadId=uid3,
                                 MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": c1},
                                                            {"PartNumber": 2, "ETag": c2}]})
    check(s3.get_object(Bucket=BUCKET, Key="copied.bin")["Body"].read() == src[100:300_000] + src,
          "an object made of copied parts holds the copied bytes")
    uid4 = s3.create_multipart_upload(Bucket=BUCKET, Key="copied.bin")["UploadId"]
    expect_error(lambda: s3.upload_part_copy(
        Bucket=BUCKET, Key="copied.bin", UploadId=uid4, PartNumber=1,
        CopySource={"Bucket": BUCKET, "Key": "copy-src.bin"},
        CopySourceRange=f"bytes=0-{len(src)}"), "InvalidArgument", 400,
        "a copy range past the source's end is refused")
    expect_error(lambda: s3.upload_part_copy(
        Bucket=BUCKET, Key="copied.bin", UploadId=uid4, PartNumber=1,
        CopySource={"Bucket": BUCKET, "Key": "copy-src.bin"},
        CopySourceIfMatch='"0123"'), "PreconditionFailed", 412,
        "UploadPartCopy checks x-amz-copy-source-if-match")
    s3.abort_multipart_upload(Bucket=BUCKET, Key="copied.bin", UploadId=uid4)
    expect_error(lambda: s3.upload_part_copy(
        Bucket=BUCKET, Key="copied.bin", UploadId=uid4, PartNumber=1,
        CopySource={"Bucket": BUCKET, "Key": "copy-src.bin"}), "NoSuchUpload", 404,
        "UploadPartCopy to an aborted upload is refused")

    # Delimiter rolls the uploads' keys up into common prefixes.
    ids = [s3.create_multipart_upload(Bucket=BUCKET, Key=k)["UploadId"]
           for k in ["dl/a/1", "dl/a/2", "dl/b", "dl/c/x"]]
    page = s3.list_multipart_uploads(Bucket=BUCKET, Prefix="dl/", Delimiter="/")
    check([u["Key"] for u in page.get("Uploads", [])] == ["dl/b"]
          and [p["Prefix"] for p in page.get("CommonPrefixes", [])] == ["dl/a/", "dl/c/"],
          f"ListMultipartUploads rolls keys up with Delimiter ({page.get('Uploads')}, {page.get('CommonPrefixes')})")
    seen, kw = [], {}
    while True:
        page = s3.list_multipart_uploads(Bucket=BUCKET, Prefix="dl/", Delimiter="/", MaxUploads=1, **kw)
        seen += [u["Key"] for u in page.get("Uploads", [])] + [p["Prefix"] for p in page.get("CommonPrefixes", [])]
        if not page["IsTruncated"]:
            break
        kw = {"KeyMarker": page["NextKeyMarker"], "UploadIdMarker": page.get("NextUploadIdMarker", "")}
    check(seen == ["dl/a/", "dl/b", "dl/c/"], f"pages of one entry list each once ({seen})")
    for k, i in zip(["dl/a/1", "dl/a/2", "dl/b", "dl/c/x"], ids):
        s3.abort_multipart_upload(Bucket=BUCKET, Key=k, UploadId=i)

    # UploadPart needs an upload in progress, as in S3.
    for uid_gone, what in [(uid2, "an aborted"), (uid, "a completed"), ("no-such-upload", "an unknown")]:
        try:
            s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid_gone, PartNumber=2, Body=b"y" * 10)
            check(False, f"UploadPart to {what} upload is refused")
        except botocore.exceptions.ClientError as err:
            check(status(err) == 404 and err.response["Error"]["Code"] == "NoSuchUpload",
                  f"UploadPart to {what} upload is refused with NoSuchUpload (got {status(err)})")


def test_tagging():
    s3 = client()
    key = "tagged.txt"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"tagged", Tagging="team=a&tier=hot%20one")
    got = {t["Key"]: t["Value"] for t in s3.get_object_tagging(Bucket=BUCKET, Key=key)["TagSet"]}
    check(got == {"team": "a", "tier": "hot one"}, f"PutObject stores x-amz-tagging ({got})")
    head = s3.head_object(Bucket=BUCKET, Key=key)
    check(head["ResponseMetadata"]["HTTPHeaders"].get("x-amz-tagging-count") == "2",
          "HEAD reports the tag count")
    version = head["VersionId"]
    s3.put_object_tagging(Bucket=BUCKET, Key=key,
                          Tagging={"TagSet": [{"Key": "team", "Value": "b"}]})
    got = {t["Key"]: t["Value"] for t in s3.get_object_tagging(Bucket=BUCKET, Key=key)["TagSet"]}
    check(got == {"team": "b"}, f"PutObjectTagging replaces the tag set ({got})")
    head = s3.head_object(Bucket=BUCKET, Key=key)
    check(head["VersionId"] == version and head["ETag"] == f'"{hashlib.md5(b"tagged").hexdigest()}"',
          "tagging makes no new version")
    s3.copy_object(Bucket=BUCKET, Key="tagged-copy.txt", CopySource={"Bucket": BUCKET, "Key": key})
    got = [t["Key"] for t in s3.get_object_tagging(Bucket=BUCKET, Key="tagged-copy.txt")["TagSet"]]
    check(got == ["team"], f"a copy keeps the source's tags ({got})")
    s3.copy_object(Bucket=BUCKET, Key="tagged-copy.txt", CopySource={"Bucket": BUCKET, "Key": key},
                   TaggingDirective="REPLACE", Tagging="other=1")
    got = [t["Key"] for t in s3.get_object_tagging(Bucket=BUCKET, Key="tagged-copy.txt")["TagSet"]]
    check(got == ["other"], f"a copy with REPLACE takes the given tags ({got})")
    s3.delete_object_tagging(Bucket=BUCKET, Key=key)
    check(s3.get_object_tagging(Bucket=BUCKET, Key=key)["TagSet"] == [],
          "DeleteObjectTagging removes the tags")
    check(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == b"tagged",
          "the data is unchanged")
    expect_error(lambda: s3.put_object_tagging(
        Bucket=BUCKET, Key=key,
        Tagging={"TagSet": [{"Key": f"k{i}", "Value": "v"} for i in range(11)]}),
        "InvalidTag", 400, "more than 10 tags are refused")
    expect_error(lambda: s3.put_object_tagging(
        Bucket=BUCKET, Key="no-such-key", Tagging={"TagSet": []}),
        "NoSuchKey", 404, "tagging a missing key is NoSuchKey")
    uid = s3.create_multipart_upload(Bucket=BUCKET, Key="tagged-mpu.bin", Tagging="m=1")["UploadId"]
    e = s3.upload_part(Bucket=BUCKET, Key="tagged-mpu.bin", UploadId=uid, PartNumber=1,
                       Body=b"x" * 10)["ETag"]
    s3.complete_multipart_upload(Bucket=BUCKET, Key="tagged-mpu.bin", UploadId=uid,
                                 MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": e}]})
    got = [t["Key"] for t in s3.get_object_tagging(Bucket=BUCKET, Key="tagged-mpu.bin")["TagSet"]]
    check(got == ["m"], f"tags given at CreateMultipartUpload are kept ({got})")


def test_reserved_keys():
    """The bucket marker and policy are not objects: the object API cannot touch them."""
    s3 = client()
    bucket = "reserved-keys"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key="a.txt", Body=b"a")
    s3.put_bucket_policy(Bucket=bucket, Policy=json.dumps({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": "*", "Action": "s3:GetObject",
                       "Resource": f"arn:aws:s3:::{bucket}/*"}]}))
    for key in [".s3keep", ".s3_bucket_policy"]:
        expect_error(lambda: s3.put_object(Bucket=bucket, Key=key, Body=b"{}"),
                     "InvalidArgument", 400, f"PutObject {key} is refused")
        expect_error(lambda: s3.delete_object(Bucket=bucket, Key=key),
                     "InvalidArgument", 400, f"DeleteObject {key} is refused")
        expect_error(lambda: s3.get_object(Bucket=bucket, Key=key),
                     "InvalidArgument", 400, f"GetObject {key} is refused")
        expect_error(lambda: s3.copy_object(Bucket=bucket, Key="copy.txt",
                                            CopySource={"Bucket": bucket, "Key": key}),
                     "InvalidArgument", 400, f"copying {key} is refused")
    errors = s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": ".s3keep"}]})
    check([e["Key"] for e in errors.get("Errors", [])] == [".s3keep"],
          "DeleteObjects refuses the bucket marker")
    s3.head_bucket(Bucket=bucket)
    check("Statement" in json.loads(s3.get_bucket_policy(Bucket=bucket)["Policy"]),
          "the bucket and its policy are intact")
    s3.delete_bucket_policy(Bucket=bucket)
    s3.delete_object(Bucket=bucket, Key="a.txt")
    s3.delete_bucket(Bucket=bucket)


def test_policy_reach():
    """A Deny that could never apply is refused, and reading the metadata is reading."""
    s3 = client()
    bucket = "policy-reach"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key="a.txt", Body=b"a")

    def policy(action, resource):
        return json.dumps({"Version": "2012-10-17", "Statement": [
            {"Effect": "Deny", "Principal": "*", "Action": action, "Resource": resource}]})

    for action, resource in [("s3:GetObject", f"arn:aws:s3:::{bucket}/*"),
                             ("s3:HeadObject", f"arn:dfs:s3:::{bucket}/*")]:
        expect_error(lambda: s3.put_bucket_policy(Bucket=bucket, Policy=policy(action, resource)),
                     "MalformedPolicy", 400, f"a Deny of {action} on {resource} is refused")
    s3.put_bucket_policy(Bucket=bucket,
                         Policy=policy("s3:GetObject", f"arn:dfs:s3:::{bucket}/*"))
    expect_error(lambda: s3.head_object(Bucket=bucket, Key="a.txt"),
                 None, 403, "HeadObject is refused where GetObject is")
    expect_error(lambda: s3.get_object_attributes(Bucket=bucket, Key="a.txt",
                                                  ObjectAttributes=["ObjectSize"]),
                 "AccessDenied", 403, "GetObjectAttributes is refused where GetObject is")
    s3.delete_bucket_policy(Bucket=bucket)
    s3.head_object(Bucket=bucket, Key="a.txt")
    s3.delete_object(Bucket=bucket, Key="a.txt")
    s3.delete_bucket(Bucket=bucket)


def cors_request(method, key, headers):
    """What a browser sends: a preflight has no signature, a GET has a presigned URL."""
    import urllib.request
    import urllib.error
    url = f"{ENDPOINT}/{BUCKET}/{key}"
    if method == "GET":
        url = client().generate_presigned_url("get_object", Params={"Bucket": BUCKET, "Key": key})
    req = urllib.request.Request(url, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, {k.lower(): v for k, v in r.headers.items()}
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}


def test_cors():
    s3 = client()
    s3.put_object(Bucket=BUCKET, Key="cors.txt", Body=b"cors")
    origin = "https://app.example.com"
    preflight = {"Origin": origin, "Access-Control-Request-Method": "PUT",
                 "Access-Control-Request-Headers": "content-type, x-amz-date"}
    st, _ = cors_request("OPTIONS", "cors.txt", preflight)
    check(st == 403, f"without a CORS configuration a preflight is refused (got {st})")
    s3.put_bucket_cors(Bucket=BUCKET, CORSConfiguration={"CORSRules": [{
        "AllowedOrigins": ["https://*.example.com"], "AllowedMethods": ["GET", "PUT"],
        "AllowedHeaders": ["content-type", "x-amz-*"], "ExposeHeaders": ["ETag"],
        "MaxAgeSeconds": 600}]})
    rules = s3.get_bucket_cors(Bucket=BUCKET)["CORSRules"]
    check(rules[0]["AllowedOrigins"] == ["https://*.example.com"], "GetBucketCors returns the rules")
    st, h = cors_request("OPTIONS", "cors.txt", preflight)
    check(st == 200 and h.get("access-control-allow-origin") == origin
          and "PUT" in h.get("access-control-allow-methods", "")
          and h.get("access-control-max-age") == "600",
          f"a matching preflight is allowed ({st} {h})")
    st, _ = cors_request("OPTIONS", "cors.txt", {**preflight, "Origin": "https://evil.org"})
    check(st == 403, f"a preflight from another origin is refused (got {st})")
    st, _ = cors_request("OPTIONS", "cors.txt",
                         {**preflight, "Access-Control-Request-Method": "DELETE"})
    check(st == 403, f"a preflight for another method is refused (got {st})")
    st, h = cors_request("GET", "cors.txt", {"Origin": origin})
    check(st == 200 and h.get("access-control-allow-origin") == origin
          and h.get("access-control-expose-headers") == "ETag",
          f"a GET from an allowed origin gets CORS headers ({h})")
    st, h = cors_request("GET", "cors.txt", {"Origin": "https://evil.org"})
    check("access-control-allow-origin" not in h, "a GET from another origin gets none")
    expect_error(lambda: s3.get_object(Bucket=BUCKET, Key=".s3_bucket_cors"),
                 "InvalidArgument", 400, "the CORS configuration is not an object")
    expect_error(lambda: s3.put_bucket_cors(Bucket=BUCKET, CORSConfiguration={"CORSRules": [{
        "AllowedOrigins": ["*"], "AllowedMethods": ["PATCH"]}]}),
        "MalformedXML", 400, "an unsupported method is refused")
    s3.delete_bucket_cors(Bucket=BUCKET)
    st, _ = cors_request("OPTIONS", "cors.txt", preflight)
    check(st == 403, f"after DeleteBucketCors a preflight is refused (got {st})")
def test_listing():
    """Pages of a listing, with their metadata, and the bucket list."""
    import datetime
    s3 = client()
    buckets = ["aa-listing", "zz-listing"]
    for b in buckets:
        s3.create_bucket(Bucket=b)
    b = buckets[0]
    etags = {}
    for key in ["a/1", "a/2", "b", "c/x/y", "d", ".hidden"]:
        etags[key] = s3.put_object(Bucket=b, Key=key, Body=key.encode())["ETag"]
    seen, token = [], None
    while True:
        kw = {"ContinuationToken": token} if token else {}
        page = s3.list_objects_v2(Bucket=b, Delimiter="/", MaxKeys=1, **kw)
        seen += [o["Key"] for o in page.get("Contents", [])]
        seen += [p["Prefix"] for p in page.get("CommonPrefixes", [])]
        if not page["IsTruncated"]:
            break
        token = page["NextContinuationToken"]
    check(seen == [".hidden", "a/", "b", "c/", "d"], f"V2 pages of one entry list each entry once ({seen})")
    seen, marker = [], ""
    while True:
        page = s3.list_objects(Bucket=b, Delimiter="/", MaxKeys=2, Marker=marker)
        seen += [o["Key"] for o in page.get("Contents", [])]
        seen += [p["Prefix"] for p in page.get("CommonPrefixes", [])]
        if not page["IsTruncated"]:
            break
        marker = page["NextMarker"]
    check(sorted(seen) == [".hidden", "a/", "b", "c/", "d"], f"V1 pages list each entry once ({seen})")
    objs = s3.list_objects_v2(Bucket=b, Prefix="a/")["Contents"]
    check([(o["Key"], o["ETag"], o["Size"]) for o in objs]
          == [("a/1", etags["a/1"], 3), ("a/2", etags["a/2"], 3)],
          "a listing reports each object's ETag and size")
    listed = {x["Name"]: x["CreationDate"] for x in s3.list_buckets()["Buckets"]}
    now = datetime.datetime.now(datetime.timezone.utc)
    check(all(bk in listed and abs((now - listed[bk]).total_seconds()) < 600 for bk in buckets),
          f"ListBuckets lists the buckets with their creation time ({listed})")
    for key in etags:
        s3.delete_object(Bucket=b, Key=key)
    for bk in buckets:
        s3.delete_bucket(Bucket=bk)


def test_acl():
    """ACLs are disabled, as on a new S3 bucket: only the owner's FULL_CONTROL."""
    s3 = client()
    s3.put_object(Bucket=BUCKET, Key="acl.txt", Body=b"keep me")
    acl = s3.get_object_acl(Bucket=BUCKET, Key="acl.txt")
    check([g["Permission"] for g in acl["Grants"]] == ["FULL_CONTROL"], f"GetObjectAcl: owner FULL_CONTROL ({acl['Grants']})")
    check([g["Permission"] for g in s3.get_bucket_acl(Bucket=BUCKET)["Grants"]] == ["FULL_CONTROL"],
          "GetBucketAcl: owner FULL_CONTROL")
    expect_error(lambda: s3.put_object_acl(Bucket=BUCKET, Key="acl.txt", ACL="public-read"),
                 "AccessControlListNotSupported", 400, "PutObjectAcl public-read is refused")
    check(s3.get_object(Bucket=BUCKET, Key="acl.txt")["Body"].read() == b"keep me",
          "PutObjectAcl does not touch the object's data")
    s3.put_object_acl(Bucket=BUCKET, Key="acl.txt", ACL="bucket-owner-full-control")
    check(s3.get_object(Bucket=BUCKET, Key="acl.txt")["Body"].read() == b"keep me",
          "an owner-only PutObjectAcl is accepted and changes nothing")
    expect_error(lambda: s3.put_object(Bucket=BUCKET, Key="acl2.txt", Body=b"x", ACL="public-read"),
                 "AccessControlListNotSupported", 400, "PutObject with a public ACL is refused")
    expect_error(lambda: s3.head_object(Bucket=BUCKET, Key="acl2.txt"), "404", 404,
                 "the refused PutObject stored nothing")
    s3.put_object(Bucket=BUCKET, Key="acl2.txt", Body=b"x", ACL="private")
    expect_error(lambda: s3.put_bucket_acl(Bucket=BUCKET, ACL="public-read"),
                 "AccessControlListNotSupported", 400, "PutBucketAcl public-read is refused")
    expect_error(lambda: s3.get_object_acl(Bucket=BUCKET, Key="no-such-key"),
                 "NoSuchKey", 404, "GetObjectAcl of a missing key is NoSuchKey")
    for k in ["acl.txt", "acl2.txt"]:
        s3.delete_object(Bucket=BUCKET, Key=k)


def test_metadata_and_names():
    s3 = client()
    s3.put_object(Bucket=BUCKET, Key="notes.meta", Body=b"user data",
                  ContentType="text/plain", Metadata={"owner": "me"})
    keys = [c["Key"] for c in s3.list_objects_v2(Bucket=BUCKET)["Contents"]]
    check("notes.meta" in keys, "a key ending in .meta is listed")
    head = s3.head_object(Bucket=BUCKET, Key="notes.meta")
    check(head["ContentType"] == "text/plain", f"Content-Type kept ({head['ContentType']})")
    check(head["Metadata"] == {"owner": "me"}, f"user metadata kept ({head['Metadata']})")
    s3.copy_object(Bucket=BUCKET, Key="copy.meta", CopySource={"Bucket": BUCKET, "Key": "notes.meta"})
    c = s3.get_object(Bucket=BUCKET, Key="copy.meta")
    check(c["Body"].read() == b"user data" and c["Metadata"] == {"owner": "me"},
          "a copy has the source's data and metadata")
    for i in range(5):
        s3.put_object(Bucket=BUCKET, Key=f"page/{i}", Body=b"x")
    seen, token = [], None
    while True:
        kw = {"ContinuationToken": token} if token else {}
        r = s3.list_objects_v2(Bucket=BUCKET, Prefix="page/", MaxKeys=2, **kw)
        seen += [c["Key"] for c in r.get("Contents", [])]
        if not r["IsTruncated"]:
            break
        token = r["NextContinuationToken"]
    check(seen == [f"page/{i}" for i in range(5)], f"paginated listing covers every key once ({seen})")


def expect_error(fn, code, http, msg):
    try:
        fn()
        check(False, msg)
    except botocore.exceptions.ClientError as err:
        got = err.response["Error"].get("Code")
        check(status(err) == http and (code is None or got == code),
              f"{msg} ({status(err)} {got})")


def test_buckets():
    s3 = client()
    missing = f"missing-{uuid.uuid4().hex[:8]}"
    # HEAD has no body, so only the status is checked.
    expect_error(lambda: s3.head_bucket(Bucket=missing), None, 404,
                 "HeadBucket of a missing bucket is 404")
    expect_error(lambda: s3.put_object(Bucket=missing, Key="k", Body=b"x"), "NoSuchBucket", 404,
                 "PutObject into a missing bucket is NoSuchBucket")
    expect_error(lambda: s3.get_object(Bucket=missing, Key="k"), "NoSuchBucket", 404,
                 "GetObject from a missing bucket is NoSuchBucket")
    expect_error(lambda: s3.list_objects_v2(Bucket=missing), "NoSuchBucket", 404,
                 "ListObjects of a missing bucket is NoSuchBucket")
    expect_error(lambda: s3.create_multipart_upload(Bucket=missing, Key="k"), "NoSuchBucket", 404,
                 "CreateMultipartUpload in a missing bucket is NoSuchBucket")
    expect_error(lambda: s3.delete_bucket(Bucket=missing), "NoSuchBucket", 404,
                 "DeleteBucket of a missing bucket is NoSuchBucket")
    expect_error(lambda: s3.put_bucket_policy(
        Bucket=missing, Policy='{"Version":"2012-10-17","Statement":[]}'), "NoSuchBucket", 404,
                 "PutBucketPolicy on a missing bucket is NoSuchBucket")

    # A bucket whose name extends another's does not make it non-empty.
    a = f"pfx-{uuid.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=a)
    s3.create_bucket(Bucket=a)  # again: succeeds, as in us-east-1
    s3.create_bucket(Bucket=a + "x")
    s3.put_object(Bucket=a + "x", Key="k", Body=b"x")
    check(s3.head_bucket(Bucket=a)["ResponseMetadata"]["HTTPStatusCode"] == 200,
          "HeadBucket of an existing bucket is 200")
    s3.put_object(Bucket=a, Key="k", Body=b"x")
    expect_error(lambda: s3.delete_bucket(Bucket=a), "BucketNotEmpty", 409,
                 "DeleteBucket of a bucket with an object is BucketNotEmpty")
    s3.delete_object(Bucket=a, Key="k")
    s3.put_bucket_policy(Bucket=a, Policy='{"Version":"2012-10-17","Statement":[]}')
    s3.delete_bucket(Bucket=a)
    check(True, "DeleteBucket of an empty bucket succeeds despite a bucket named after it")
    expect_error(lambda: s3.head_bucket(Bucket=a), None, 404, "a deleted bucket is gone")
    s3.create_bucket(Bucket=a)
    expect_error(lambda: s3.get_bucket_policy(Bucket=a), "NoSuchBucketPolicy", 404,
                 "a bucket created again does not inherit the old policy")

    # A write staged before the bucket is deleted is not published after it
    # (formal/tla/BucketDelete.tla). A multipart upload is such a write.
    b = f"race-{uuid.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=b)
    upload = s3.create_multipart_upload(Bucket=b, Key="late")["UploadId"]
    part = s3.upload_part(Bucket=b, Key="late", UploadId=upload, PartNumber=1, Body=b"late")
    s3.delete_bucket(Bucket=b)
    check(True, "DeleteBucket of a bucket with only an incomplete upload succeeds")
    # The bucket's lookup would refuse the completion now: create the
    # bucket again, so only the Master can tell the upload belongs to the
    # deleted one.
    s3.create_bucket(Bucket=b)
    expect_error(lambda: s3.complete_multipart_upload(
        Bucket=b, Key="late", UploadId=upload,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part["ETag"]}]}),
        "NoSuchUpload", 404, "the upload of a deleted bucket cannot be completed")
    keys = s3.list_objects_v2(Bucket=b).get("Contents", [])
    check(keys == [], f"no object of the deleted bucket appears ({keys})")


def main():
    s3 = client()
    s3.create_bucket(Bucket=BUCKET)
    test_overwrite_is_atomic()
    test_conditional_put()
    test_generation_match()
    test_multipart_upload()
    test_metadata_and_names()
    test_tagging()
    test_reserved_keys()
    test_policy_reach()
    test_cors()
    test_listing()
    test_acl()
    test_buckets()
    print("=== S3 OBJECT SEMANTICS TEST PASSED ===")


if __name__ == "__main__":
    main()
