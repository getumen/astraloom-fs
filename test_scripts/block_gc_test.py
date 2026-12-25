"""Deleting the blocks of discarded versions (formal/tla/BlockGc.tla).

The Masters run with a 5 s grace period. Checks that:
  1. the blocks of an overwritten object, a deleted object and an aborted
     multipart upload leave every ChunkServer, and the current version of
     the overwritten object still reads back;
  2. the blocks of a file renamed are kept, and it reads
     back after the grace period;
  3. a write whose client died is aborted after STAGED_WRITE_TTL_SECS, and
     its blocks are deleted;
  4. a multipart upload that gets no parts for UPLOAD_TTL_SECS is aborted,
     and its blocks are deleted, while one that gets a part now and then stays
     and can be completed.
"""
import os
import subprocess
import sys
import time
import uuid

import boto3
import botocore

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
BUCKET = f"gc-{uuid.uuid4().hex[:8]}"
MASTER = "dfs-master1"
# The container's environment gives dfs_cli the admin certificate (mutual
# TLS) and the addresses of the Masters.
CLI = ["docker", "exec", MASTER, "/app/dfs_cli"]


def client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name="us-east-1",
        config=botocore.config.Config(retries={"max_attempts": 0}),
    )


def check(cond, msg):
    if not cond:
        print(f"FAIL: {msg}")
        sys.exit(1)
    print(f"ok: {msg}")


def chunkservers():
    out = subprocess.run(["docker", "ps", "--format", "{{.Names}}"],
                         capture_output=True, text=True, check=True).stdout
    return [n for n in out.split() if "chunkserver" in n]


def stored_blocks():
    """The block files on every ChunkServer, by name."""
    blocks = set()
    for cs in chunkservers():
        out = subprocess.run(["docker", "exec", cs, "find", "/data", "-type", "f"],
                             capture_output=True, text=True, check=True).stdout
        blocks |= {os.path.basename(p) for p in out.split()}
    return blocks


def blocks_of(path):
    """The block ids the Master lists for `path`."""
    out = subprocess.run(CLI + ["inspect", path], capture_output=True, text=True,
                         check=True).stdout
    ids = [w[3:].rstrip(",") for w in out.split() if w.startswith("ID=")]
    assert ids, out
    return set(ids)


def raw(path):
    """The bytes the DFS stores for `path`."""
    subprocess.run(CLI + ["get", path, "/gc_raw"], check=True, capture_output=True)
    return subprocess.run(["docker", "exec", MASTER, "cat", "/gc_raw"],
                          capture_output=True, check=True).stdout


def new_blocks(before):
    """Files written since `before`, ignoring names that are not block ids."""
    return {b for b in stored_blocks() - before if "." not in b}


def wait_until_gone(blocks, what, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        left = blocks & stored_blocks()
        if not left:
            break
        time.sleep(2)
    left = blocks & stored_blocks()
    check(not left, f"{what}: blocks deleted (left: {sorted(left)})")


def abandoned_upload(s3):
    def begin(key):
        return dict(Bucket=BUCKET, Key=key,
                    UploadId=s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"])

    def in_progress():
        found = s3.list_multipart_uploads(Bucket=BUCKET).get("Uploads", [])
        return {u["Key"] for u in found}

    used, left, body = begin("used"), begin("left"), b"p" * (5 << 20)
    parts, seen_both = [], False
    before = stored_blocks()
    s3.upload_part(**left, PartNumber=1, Body=body)
    blocks = new_blocks(before)
    check(blocks, "the part of the upload that is left is stored")
    # Longer than UPLOAD_TTL_SECS (20), with a part every few seconds.
    started = time.time()
    while time.time() - started < 45:
        number = len(parts) + 1
        etag = s3.upload_part(**used, PartNumber=number, Body=body)["ETag"]
        parts.append({"PartNumber": number, "ETag": etag})
        if time.time() - started > 10:  # past STAGED_WRITE_TTL_SECS (5)
            seen_both = seen_both or in_progress() == {"used", "left"}
        time.sleep(5)
    check(seen_both, "both uploads outlive the limit on single writes")
    check(in_progress() == {"used"}, "only the upload that gets no parts is aborted")
    try:
        s3.upload_part(**left, PartNumber=2, Body=b"late")
        check(False, "a part of an aborted upload is refused")
    except botocore.exceptions.ClientError as e:
        check(e.response["Error"]["Code"] == "NoSuchUpload",
              "a part of an aborted upload is refused")
    wait_until_gone(blocks, "abandoned upload")
    s3.complete_multipart_upload(**used, MultipartUpload={"Parts": parts})
    size = len(s3.get_object(Bucket=BUCKET, Key="used")["Body"].read())
    check(size == len(parts) * len(body), "the other upload completes with all its parts")


def main():
    s3 = client()
    s3.create_bucket(Bucket=BUCKET)

    # An overwrite, a deletion and an aborted upload.
    s3.put_object(Bucket=BUCKET, Key="overwritten", Body=b"version one")
    old = blocks_of(f"/{BUCKET}/overwritten")
    s3.put_object(Bucket=BUCKET, Key="overwritten", Body=b"version two")
    current = blocks_of(f"/{BUCKET}/overwritten")
    check(not (old & current), "the overwrite has new blocks")

    s3.put_object(Bucket=BUCKET, Key="deleted", Body=b"deleted")
    deleted = blocks_of(f"/{BUCKET}/deleted")
    s3.delete_object(Bucket=BUCKET, Key="deleted")

    before = stored_blocks()
    upload = s3.create_multipart_upload(Bucket=BUCKET, Key="aborted")["UploadId"]
    s3.upload_part(Bucket=BUCKET, Key="aborted", UploadId=upload, PartNumber=1,
                   Body=b"part" * 1000)
    part = new_blocks(before)
    check(part, f"the upload's blocks (record and part) are stored ({sorted(part)})")
    s3.abort_multipart_upload(Bucket=BUCKET, Key="aborted", UploadId=upload)

    # A rename.
    s3.put_object(Bucket=BUCKET, Key="renamed", Body=b"renamed")
    renamed = blocks_of(f"/{BUCKET}/renamed")
    # The gateway encrypts objects: compare the stored bytes.
    stored_bytes = raw(f"/{BUCKET}/renamed")
    dest = f"/z-{BUCKET}/renamed"
    subprocess.run(CLI + ["rename", f"/{BUCKET}/renamed", dest], check=True,
                   capture_output=True)
    check(blocks_of(dest) == renamed, "the rename kept the blocks")

    stored = stored_blocks()
    check((old | deleted | current | renamed) <= stored, "every block is stored after the writes")

    wait_until_gone(old, "overwritten version")
    wait_until_gone(deleted, "deleted object")
    wait_until_gone(part, "aborted upload")

    check(current <= stored_blocks(), "the current version's blocks are kept")
    body = s3.get_object(Bucket=BUCKET, Key="overwritten")["Body"].read()
    check(body == b"version two", "the current version reads back")

    time.sleep(10)  # past the grace period and several GC rounds
    check(renamed <= stored_blocks(), "the renamed file's blocks are kept")
    check(raw(dest) == stored_bytes, "the renamed file reads back as it was stored")

    # A write whose client died after its first block.
    subprocess.run(["docker", "exec", MASTER, "sh", "-c",
                    "head -c 100M /dev/urandom > /gc_big"], check=True)
    before = stored_blocks()
    writer = subprocess.Popen(["docker", "exec", MASTER, "sh", "-c",
                               "echo $$ > /gc_pid; exec " + " ".join(CLI[3:])
                               + " put --block-size 262144 /gc_big /gc/abandoned"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    deadline = time.time() + 60
    abandoned = set()
    while time.time() < deadline and not abandoned and writer.poll() is None:
        abandoned = new_blocks(before)
        time.sleep(0.2)
    subprocess.run(["docker", "exec", MASTER, "sh", "-c", "kill -9 $(cat /gc_pid)"])
    writer.wait()
    check(abandoned, f"the abandoned write stored blocks ({sorted(abandoned)})")
    listed = subprocess.run(CLI + ["inspect", "/gc/abandoned"], capture_output=True)
    check(listed.returncode != 0 or b"ID=" not in listed.stdout,
          "the abandoned write was not published")
    abandoned = new_blocks(before)
    wait_until_gone(abandoned, "abandoned write", timeout=90)
    abandoned_upload(s3)
    print("Block GC test passed")


if __name__ == "__main__":
    main()
