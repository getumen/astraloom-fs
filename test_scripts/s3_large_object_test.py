"""Objects and parts larger than one block (the gateway runs with 1 MiB
blocks): PUT, GET, ranged GETs across block boundaries, multipart parts of
several blocks, and a single PUT larger than a gRPC message (100 MiB).
A PUT is written as its body arrives: the gateway's memory stays far below
the size of a large PUT, and a body that fails after some blocks were
written leaves the object as it was. A GET is read as the client takes it: the
memory stays as far below the size when several clients read at once and
others ask and take nothing.
"""
import base64
import concurrent.futures
import hashlib
import http.client
import os
import socket
import subprocess
import sys
import urllib.parse
import uuid

import boto3
import botocore

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
BUCKET = f"large-{uuid.uuid4().hex[:8]}"
MIB = 1024 * 1024


def client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name="us-east-1",
        config=botocore.config.Config(
            signature_version="s3v4", retries={"max_attempts": 0}, read_timeout=300,
            connect_timeout=10,
        ),
    )


def check(cond, msg):
    if not cond:
        print(f"FAIL: {msg}")
        sys.exit(1)
    print(f"ok: {msg}")


def data(n, seed):
    """n bytes in which every 4-byte word differs by position."""
    word = n // 4 + 1
    raw = b"".join((i * 2654435761 + seed).to_bytes(8, "little")[:4] for i in range(word))
    return raw[:n]


def blocks_of(key):
    out = subprocess.run(
        ["docker", "exec", "dfs-master1", "/app/dfs_cli",
         "inspect", f"/{BUCKET}/{key}"],
        capture_output=True, text=True, check=True,
    ).stdout
    for line in out.splitlines():
        if line.strip().startswith("Blocks:"):
            return int(line.split(":")[1])
    raise AssertionError(out)


def test_put_get_and_ranges():
    s3 = client()
    body = data(5 * MIB + 123_457, 1)
    s3.put_object(Bucket=BUCKET, Key="big.bin", Body=body)
    check(blocks_of("big.bin") == 6, "a 5.1 MiB PUT is stored as 6 blocks")
    got = s3.get_object(Bucket=BUCKET, Key="big.bin")
    check(got["Body"].read() == body, "GET returns the whole object")
    check(got["ContentLength"] == len(body), "Content-Length is the object size")
    check(got["ETag"].strip('"') == hashlib.md5(body).hexdigest(), "ETag is the MD5 of the object")
    for start, end in [(MIB - 7, MIB + 8), (MIB, MIB), (2 * MIB - 1, 4 * MIB + 2),
                       (0, len(body) - 1), (5 * MIB, len(body) - 1)]:
        r = s3.get_object(Bucket=BUCKET, Key="big.bin", Range=f"bytes={start}-{end}")
        check(r["Body"].read() == body[start:end + 1], f"range {start}-{end}")
    r = s3.get_object(Bucket=BUCKET, Key="big.bin", Range=f"bytes=-{MIB + 5}")
    check(r["Body"].read() == body[-(MIB + 5):], "suffix range across a block boundary")


def test_multipart_parts_of_several_blocks():
    s3 = client()
    parts = [data(5 * MIB + 77, 2), data(3 * MIB + 1, 3), data(1234, 4)]
    up = s3.create_multipart_upload(Bucket=BUCKET, Key="mpu.bin")
    etags = []
    for n, part in enumerate(parts, 1):
        r = s3.upload_part(Bucket=BUCKET, Key="mpu.bin", UploadId=up["UploadId"],
                           PartNumber=n, Body=part)
        etags.append({"PartNumber": n, "ETag": r["ETag"]})
    s3.complete_multipart_upload(Bucket=BUCKET, Key="mpu.bin", UploadId=up["UploadId"],
                                 MultipartUpload={"Parts": etags})
    whole = b"".join(parts)
    check(blocks_of("mpu.bin") == 6 + 4 + 1, "parts keep their blocks in order")
    check(s3.get_object(Bucket=BUCKET, Key="mpu.bin")["Body"].read() == whole,
          "multipart object reads back")
    start, end = 5 * MIB + 70, 8 * MIB + 90
    r = s3.get_object(Bucket=BUCKET, Key="mpu.bin", Range=f"bytes={start}-{end}")
    check(r["Body"].read() == whole[start:end + 1], "range across parts and blocks")


def test_put_larger_than_a_grpc_message():
    s3 = client()
    body = os.urandom(110 * MIB)
    s3.put_object(Bucket=BUCKET, Key="huge.bin", Body=body)
    got = s3.get_object(Bucket=BUCKET, Key="huge.bin")["Body"].read()
    check(hashlib.sha256(got).digest() == hashlib.sha256(body).digest(),
          "a 110 MiB PUT reads back")


def s3_server_state():
    return subprocess.run(
        ["docker", "inspect", "-f", "OOMKilled={{.State.OOMKilled}} status={{.State.Status}}",
         "dfs-s3-server"],
        capture_output=True, text=True,
    ).stdout.strip()


def s3_server_memory_peak():
    """The highest memory use of the gateway's container since it started."""
    out = subprocess.run(
        # Of cgroup v2, or else of v1.
        ["docker", "exec", "dfs-s3-server", "sh", "-c",
         "cd /sys/fs/cgroup && { cat memory.peak 2>/dev/null || cat memory/memory.max_usage_in_bytes; }"],
        capture_output=True, text=True,
    )
    check(out.returncode == 0, f"the gateway is running to report its memory ({s3_server_state()})")
    return int(out.stdout)


def raw_put(key, pieces, length):
    """PUT the byte strings `pieces` (a generator, never held whole) as the
    body of /BUCKET/key with Content-Length `length`; (status, body). Nothing
    more is sent after the pieces, even if they are short."""
    url = urllib.parse.urlsplit(client().generate_presigned_url(
        "put_object", Params={"Bucket": BUCKET, "Key": key}))
    conn = http.client.HTTPConnection(url.netloc, timeout=600)
    try:
        conn.putrequest("PUT", f"{url.path}?{url.query}")
        conn.putheader("Content-Length", str(length))
        conn.endheaders()
        for piece in pieces:
            conn.send(piece)
            length -= len(piece)
        if length:
            conn.sock.shutdown(socket.SHUT_WR)
        resp = conn.getresponse()
        return resp.status, resp.read()
    except (ConnectionError, http.client.HTTPException, OSError) as e:
        return None, repr(e)
    finally:
        conn.close()


def raw_get(key):
    """A GET of /BUCKET/key whose body is not read yet: (connection, response)."""
    url = urllib.parse.urlsplit(client().generate_presigned_url(
        "get_object", Params={"Bucket": BUCKET, "Key": key}))
    conn = http.client.HTTPConnection(url.netloc, timeout=600)
    conn.request("GET", f"{url.path}?{url.query}")
    return conn, conn.getresponse()


def read_md5(key):
    """The MD5 of an object that is read in pieces, or what went wrong."""
    try:
        conn, resp = raw_get(key)
        md5 = hashlib.md5()
        while piece := resp.read(MIB):
            md5.update(piece)
        conn.close()
        return md5.hexdigest() if resp.status == 200 else f"status {resp.status}"
    except (OSError, http.client.HTTPException) as e:
        return repr(e)


def check_get_memory(key, md5):
    """Clients that take nothing, and others that read the object meanwhile."""
    idle = [raw_get(key) for _ in range(4)]
    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        got = list(pool.map(read_md5, [key] * 3))
    peak = s3_server_memory_peak()
    print(f"info: s3-server memory.peak {peak / MIB:.1f} MiB after the GETs; {s3_server_state()}")
    check(got == [md5] * 3, f"three GETs at once return the whole object ({got}, {md5})")
    check(peak < 128 * MIB, f"the gateway's memory peak ({peak / MIB:.1f} MiB) stays "
                            "below 128 MiB for the GETs")
    for conn, _ in idle:
        conn.close()


def test_memory_is_bounded():
    """Runs first: memory.peak covers the container's whole life."""
    size = 400 * MIB
    before = s3_server_memory_peak()
    md5 = hashlib.md5()

    def pieces():
        for _ in range(size // MIB):
            piece = os.urandom(MIB)
            md5.update(piece)
            yield piece

    status, body = raw_put("streamed.bin", pieces(), size)
    print(f"info: PUT of {size // MIB} MiB: status {status}; gateway {s3_server_state()}")
    peak = s3_server_memory_peak()
    print(f"info: s3-server memory.peak {before / MIB:.1f} MiB before, "
          f"{peak / MIB:.1f} MiB after the PUT")
    check(status == 200, f"a {size // MIB} MiB PUT succeeds (status {status}, {body!r:.200})")
    check(peak < 128 * MIB, f"the gateway's memory peak ({peak / MIB:.1f} MiB) stays "
                            f"below 128 MiB for a {size // MIB} MiB object")
    head = client().head_object(Bucket=BUCKET, Key="streamed.bin")
    check(head["ContentLength"] == size, "the streamed object has the whole size")
    check(head["ETag"].strip('"') == md5.hexdigest(), "its ETag is the MD5 of the body")
    check_get_memory("streamed.bin", md5.hexdigest())
    client().copy_object(Bucket=BUCKET, Key="copy.bin",
                         CopySource={"Bucket": BUCKET, "Key": "streamed.bin"})
    peak = s3_server_memory_peak()
    check(peak < 128 * MIB, f"nor does a copy need more ({peak / MIB:.1f} MiB)")
    check(read_md5("copy.bin") == md5.hexdigest(), "the copy is the same")
    for key in ("streamed.bin", "copy.bin"):
        client().delete_object(Bucket=BUCKET, Key=key)


def test_failed_bodies_leave_the_object():
    """Bodies that fail after several blocks were written publish nothing."""
    s3 = client()
    old = data(3 * MIB + 5, 5)
    s3.put_object(Bucket=BUCKET, Key="kept.bin", Body=old)
    new = data(3 * MIB + 5, 6)
    wrong_md5 = base64.b64encode(hashlib.md5(old).digest()).decode()
    try:
        s3.put_object(Bucket=BUCKET, Key="kept.bin", Body=new, ContentMD5=wrong_md5)
        code = None
    except botocore.exceptions.ClientError as e:
        code = e.response["Error"]["Code"]
    check(code == "BadDigest", f"a Content-MD5 that does not match is refused ({code})")
    check(s3.get_object(Bucket=BUCKET, Key="kept.bin")["Body"].read() == old,
          "after BadDigest the object is the old one")

    # The client stops after 2 of the 3 MiB it announced.
    status, _ = raw_put("kept.bin", (new[i:i + MIB] for i in range(0, 2 * MIB, MIB)), len(new))
    check(status not in (200, 403), f"a body that ends early is not stored (status {status})")
    check(s3.get_object(Bucket=BUCKET, Key="kept.bin")["Body"].read() == old,
          "after a body that ended early the object is the old one")

    up = s3.create_multipart_upload(Bucket=BUCKET, Key="kept.bin")
    try:
        s3.upload_part(Bucket=BUCKET, Key="kept.bin", UploadId=up["UploadId"], PartNumber=1,
                       Body=new, ContentMD5=wrong_md5)
        code = None
    except botocore.exceptions.ClientError as e:
        code = e.response["Error"]["Code"]
    check(code == "BadDigest", f"a part whose Content-MD5 does not match is refused ({code})")
    parts = s3.list_parts(Bucket=BUCKET, Key="kept.bin", UploadId=up["UploadId"])
    check(not parts.get("Parts"), "the refused part is not staged")
    s3.abort_multipart_upload(Bucket=BUCKET, Key="kept.bin", UploadId=up["UploadId"])


def main():
    s3 = client()
    s3.create_bucket(Bucket=BUCKET)
    test_memory_is_bounded()
    test_failed_bodies_leave_the_object()
    test_put_get_and_ranges()
    test_multipart_parts_of_several_blocks()
    test_put_larger_than_a_grpc_message()
    print("All large object tests passed")


if __name__ == "__main__":
    main()
