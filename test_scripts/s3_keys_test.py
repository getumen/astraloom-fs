"""What each access key may do, and that a request is authorized as what the
gateway then does. Part of iam_credential_test.py, against a real cluster."""

import hashlib
import hmac
import http.client
import json
import os
import re
import socket
import subprocess
import sys
import urllib.parse
from datetime import datetime, timedelta, timezone

PORT = 9000
REGION = "us-east-1"
ADMIN = (os.environ["S3_ACCESS_KEY"], os.environ["S3_SECRET_KEY"])
SECRET = os.environ["S3_SECRET_KEY"]


def _key(name, buckets):
    return {"name": name, "access_key": name, "secret_key": SECRET + name, "buckets": buckets}


# The gateway's S3_KEYS_FILE.
KEYS = {"keys": [
    _key("app", {"photos": "write", "music": "read"}),
    _key("backup", {"*": "read"}),
    _key("owner", {"photos": "admin"}),
]}
APP, BACKUP, OWNER = [(k["access_key"], k["secret_key"]) for k in KEYS["keys"]]


def _role(name, *allowed):
    trust = {"Effect": "Allow", "Action": "sts:AssumeRoleWithWebIdentity",
             "Condition": {"ForAnyValue:StringEquals": {"OIDC_ISSUER:groups": ["roles"]}}}
    allow = [{"Effect": "Allow", "Action": actions, "Resource": resources}
             for actions, resources in allowed]
    return {"RoleName": name, "Arn": f"arn:dfs:iam:::role/{name}",
            "AssumeRolePolicyDocument": {"Statement": [trust]},
            "Policies": [{"PolicyName": name, "PolicyDocument": {"Statement": allow}}]}


ROLES = [
    _role("lister", (["s3:ListBucket"], ["arn:dfs:s3:::photos*"]),
          (["s3:ListAllMyBuckets"], ["*"])),
    _role("acl", (["s3:PutBucketAcl", "s3:PutBucketTagging"], ["arn:dfs:s3:::*"])),
]


def _hmac(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def request(method, path, creds, query="", body=b"", signed=None, unsigned=None, token=None,
            at=None, scope_date=None, expires=None, sign_host=True, host=f"127.0.0.1:{PORT}",
            send_host=None):
    """Send a signed request; with `expires`, by a presigned URL. Returns (status, body).
    `send_host` is what is sent if not the host that is signed."""
    at = at or datetime.now(timezone.utc)
    amz_date = at.strftime("%Y%m%dT%H%M%SZ")
    date = scope_date or at.strftime("%Y%m%d")
    scope = f"{date}/{REGION}/s3/aws4_request"
    headers = dict(signed or {})
    if sign_host:
        headers["host"] = host
    payload = hashlib.sha256(body).hexdigest()
    params = [(k, v) for k, _, v in (p.partition("=") for p in query.split("&") if p)]
    if expires is None:
        headers.update({"x-amz-date": amz_date, "x-amz-content-sha256": payload})
        if token:
            headers["x-amz-security-token"] = token
    names = ";".join(sorted(headers))
    if expires is not None:
        payload = "UNSIGNED-PAYLOAD"
        quote = lambda v: urllib.parse.quote(v, safe="")
        params += [("X-Amz-Algorithm", "AWS4-HMAC-SHA256"), ("X-Amz-Date", amz_date),
                   ("X-Amz-Credential", quote(f"{creds[0]}/{scope}")),
                   ("X-Amz-Expires", str(expires)), ("X-Amz-SignedHeaders", quote(names))]
    canonical_query = "&".join(f"{k}={v}" for k, v in sorted(params))
    canonical = "\n".join([method, path, canonical_query,
                           "".join(f"{k}:{headers[k]}\n" for k in sorted(headers)), names, payload])
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope,
                         hashlib.sha256(canonical.encode()).hexdigest()])
    key = ("AWS4" + creds[1]).encode()
    for part in (date, REGION, "s3", "aws4_request"):
        key = _hmac(key, part)
    signature = _hmac(key, to_sign).hex()
    if expires is None:
        headers["authorization"] = (f"AWS4-HMAC-SHA256 Credential={creds[0]}/{scope}, "
                                    f"SignedHeaders={names}, Signature={signature}")
        url_query = query
    else:
        url_query = f"{canonical_query}&X-Amz-Signature={signature}"
    headers.update(unsigned or {})
    headers["host"] = send_host or host
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)
    conn.request(method, path + (f"?{url_query}" if url_query else ""), body=body, headers=headers)
    response = conn.getresponse()
    return response.status, response.read().decode("utf-8", "replace")


def _check(results, name, got, want):
    """`want`: the status, or a pair of it and a text in the body."""
    status, text = want if isinstance(want, tuple) else (want, "")
    if got[0] == status and text in got[1]:
        results.ok(name)
    else:
        results.fail(name, f"expected {want}, got {got[0]} {got[1][:200]}")


def _session(role):
    main = sys.modules["__main__"]  # iam_credential_test.py
    status, body = main.sts_assume_role(main.generate_jwt(groups=["roles"]),
                                        f"arn:dfs:iam:::role/{role}")
    assert status == 200, body
    c = main.extract_creds(body)
    return (c["AccessKeyId"], c["SecretAccessKey"]), c["SessionToken"]


def signing_keys(results):
    """Before any request of the administrator: a session has no part in the
    signing keys of others."""
    creds, token = _session("lister")
    _check(results, "a token with the id of another key is refused",
           request("GET", "/photos", (ADMIN[0], creds[1]), token=token), (403, "InvalidTokenId"))
    _check(results, "the secret of a session does not sign for another key",
           request("GET", "/", (ADMIN[0], creds[1])), (403, "SignatureDoesNotMatch"))


def keys(results):
    for bucket in ("photos", "music", "secret"):
        assert request("PUT", f"/{bucket}", ADMIN)[0] == 200
        for key in ("k", "keep"):
            assert request("PUT", f"/{bucket}/{key}", ADMIN, body=b"data")[0] == 200

    denied = (403, "AccessDenied")
    copy = lambda source: {"x-amz-copy-source": source}
    policy = json.dumps({"Version": "2012-10-17", "Statement": []}).encode()
    for who, creds, method, path, more, want in [
        ("write", APP, "GET", "/photos/k", {}, 200),
        ("write", APP, "PUT", "/photos/new", {"body": b"x"}, 200),
        ("write", APP, "DELETE", "/photos/new", {}, 204),
        ("write", APP, "PUT", "/photos/copied", {"signed": copy("/music/k")}, 200),
        ("write", APP, "PUT", "/photos/copied", {"signed": copy("/secret/k")}, denied),
        ("write", APP, "PUT", "/photos/copied", {"signed": copy("secret%2Fk")}, denied),
        ("write", APP, "PUT", "/photos", {"query": "policy", "body": policy}, denied),
        ("write", APP, "GET", "/photos", {"query": "policy"}, denied),
        ("write", APP, "DELETE", "/photos", {}, denied),
        ("write", APP, "PUT", "/another", {}, denied),
        ("read", APP, "GET", "/music/k", {}, 200),
        ("read", APP, "GET", "/music", {}, 200),
        ("read", APP, "HEAD", "/music/k", {}, 200),
        ("read", APP, "PUT", "/music/k", {"body": b"x"}, denied),
        ("read", APP, "DELETE", "/music/k", {}, denied),
        ("read", APP, "POST", "/music/k", {"query": "uploads"}, denied),
        ("read", APP, "PUT", "/music/k", {"query": "tagging"}, denied),
        ("no", APP, "GET", "/secret/k", {}, denied),
        ("no", APP, "GET", "/secret", {}, denied),
        ("no", APP, "PUT", "/secret/k", {"body": b"x"}, denied),
        ("read *", BACKUP, "GET", "/secret/k", {}, 200),
        ("read *", BACKUP, "PUT", "/secret/k", {"body": b"x"}, denied),
        ("admin", OWNER, "PUT", "/photos", {"query": "policy", "body": policy}, 204),
        ("admin", OWNER, "DELETE", "/photos", {"query": "policy"}, 204),
        ("admin", OWNER, "PUT", "/another", {}, denied),
        ("admin", OWNER, "GET", "/music/k", {}, denied),
    ]:
        name = f"a key with the level {who}: {method} {path} {more.get('query', '')}" \
               f"{more.get('signed', {}).get('x-amz-copy-source', '')}: {want}"
        _check(results, name, request(method, path, creds, **more), want)

    # A part of an upload that is a copy.
    upload = request("POST", "/photos/big", APP, query="uploads")[1]
    upload = re.search("<UploadId>(.*?)</UploadId>", upload)[1]
    for source, want in [("/music/k", 200), ("/secret/k", denied)]:
        _check(results, f"a part that is a copy of {source}: {want}",
               request("PUT", "/photos/big", APP, query=f"partNumber=1&uploadId={upload}",
                       signed=copy(source)), want)

    for name, creds, want in [("app", APP, {"photos", "music"}), ("owner", OWNER, {"photos"})]:
        shown = set(re.findall("<Name>(.*?)</Name>", request("GET", "/", creds)[1]))
        if shown == want:
            results.ok(f"the list of buckets of {name} has only its buckets")
        else:
            results.fail(f"the list of buckets of {name} has only its buckets", str(shown))

    _check(results, "a key that may only read deletes nothing in bulk",
           _delete("/music", APP, ["k"]), denied)
    _check(results, "and the object is there", request("GET", "/music/k", ADMIN), 200)
    _check(results, "a key that may write deletes in bulk",
           _delete("/photos", APP, ["copied"]), (200, "<Deleted>"))


def _delete(bucket, creds, names, **more):
    objects = "".join(f"<Object><Key>{n}</Key></Object>" for n in names)
    return request("POST", bucket, creds, query="delete",
                   body=f"<Delete>{objects}</Delete>".encode(), **more)


def requests(results):
    denied = (403, "AccessDenied")
    now = datetime.now(timezone.utc)

    # What is authorized is what is done.
    creds, token = _session("lister")
    _check(results, "a session that may list a bucket lists it",
           request("GET", "/photos", creds, token=token), 200)
    _check(results, "an encoded slash does not make an object a bucket",
           request("GET", "/photos%2Fk", creds, token=token), denied)
    shown = set(re.findall("<Name>(.*?)</Name>", request("GET", "/", creds, token=token)[1]))
    if shown == {"photos"}:
        results.ok("a session sees only the buckets it may list")
    else:
        results.fail("a session sees only the buckets it may list", str(shown))
    creds, token = _session("acl")
    _check(results, "with two flags, what is done is what is authorized",
           request("PUT", "/photos", creds, query="acl&policy", token=token,
                   body=b'{"Version": "2012-10-17", "Statement": []}'), denied)
    request("PUT", "/made", creds, query="tagging", token=token)
    _check(results, "a flag that buckets do not have makes no bucket",
           request("HEAD", "/made", ADMIN), 404)

    # Objects that are deleted in bulk are authorized one by one.
    policy = {"Version": "2012-10-17",
              "Statement": [{"Effect": "Deny", "Principal": "*", "Action": "s3:DeleteObject",
                             "Resource": "arn:dfs:s3:::photos/keep"}]}
    _check(results, "a policy that denies the deletion of one object",
           request("PUT", "/photos", ADMIN, query="policy", body=json.dumps(policy).encode()), 204)
    _check(results, "is asked in bulk, too", _delete("/photos", ADMIN, ["k", "keep"]),
           (200, "<Key>keep</Key><Code>AccessDenied</Code>"))
    _check(results, "so that the object stays", request("GET", "/photos/keep", ADMIN), 200)
    _check(results, "and the other goes", request("GET", "/photos/k", ADMIN), 404)

    _check(results, "a policy replaces the one before",
           request("PUT", "/photos", ADMIN, query="policy", body=json.dumps(
               {"Version": "2012-10-17", "Statement": []}).encode()), 204)
    _check(results, "at once", _delete("/photos", ADMIN, ["keep"]), (200, "<Deleted>"))
    policy["Statement"][0]["Condition"] = {}
    _check(results, "a policy that is not understood is refused",
           request("PUT", "/photos", ADMIN, query="policy", body=json.dumps(policy).encode()),
           (400, "MalformedPolicy"))

    # What the signature does not cover.
    _check(results, "a presigned upload", request("PUT", "/photos/up", ADMIN, body=b"x",
                                                  expires=60), 200)
    _check(results, "does not become a copy",
           request("PUT", "/photos/up", ADMIN, expires=60,
                   unsigned={"x-amz-copy-source": "/secret/k"}), denied)
    _check(results, "a signature without the host",
           request("GET", "/photos", ADMIN, sign_host=False), denied)

    # When it was made.
    _check(results, "a presigned URL of tomorrow",
           request("GET", "/photos/up", ADMIN, at=now + timedelta(days=1), expires=60),
           (403, "RequestTimeTooSkewed"))
    _check(results, "a presigned URL that has expired",
           request("GET", "/photos/up", ADMIN, at=now - timedelta(seconds=90), expires=60),
           (403, "ExpiredToken"))
    _check(results, "a signature of 15.5 minutes ago",
           request("GET", "/photos/up", ADMIN, at=now - timedelta(minutes=15, seconds=30)),
           (403, "RequestTimeTooSkewed"))
    _check(results, "a key of another day",
           request("GET", "/photos/up", ADMIN,
                   scope_date=(now - timedelta(days=2)).strftime("%Y%m%d")), denied)

    # A policy that cannot be read denies.
    subprocess.run(["docker", "exec", "dfs-master1", "sh", "-c",
                    "echo '{' > /tmp/p && /app/dfs_cli "
                    "put /tmp/p /music/.s3_bucket_policy"], check=True, capture_output=True)
    _check(results, "a bucket whose policy cannot be read is closed",
           request("GET", "/music/k", ADMIN), denied)
    _check(results, "until its policy is deleted",
           request("DELETE", "/music", ADMIN, query="policy"), 204)
    _check(results, "and is open then", request("GET", "/music/k", ADMIN), 200)

    main = sys.modules["__main__"]
    status, body = main.sts_assume_role(main.generate_jwt(groups=["roles"]),
                                        "arn:dfs:iam:::role/lister", duration=10 ** 9)
    _check(results, "a session of 31 years", (status, body), 400)


def hosts(results):
    """The bucket in the host (S3_DOMAINS=s3.test, in s3-iam.override.yml)."""
    denied = (403, "AccessDenied")
    at = lambda name: {"host": f"{name}.s3.test:{PORT}"}
    objects = lambda name: f"<Name>{name}</Name>"
    for name, creds, method, path, more, want in [
        ("a key that may write puts an object", APP, "PUT", "/by/host",
         {"body": b"by host", **at("photos")}, 200),
        ("which is there by the path", APP, "GET", "/photos/by/host", {}, (200, "by host")),
        ("and by the host", APP, "GET", "/by/host", at("photos"), (200, "by host")),
        ("the root is the bucket", APP, "GET", "/", at("photos"), (200, objects("photos"))),
        ("the domain itself has the bucket in the path", APP, "GET", "/photos",
         {"host": f"s3.test:{PORT}"}, (200, objects("photos"))),
        ("a key that may read does not write", APP, "PUT", "/k",
         {"body": b"x", **at("music")}, denied),
        ("nor does one without a level read", APP, "GET", "/k", at("secret"), denied),
        ("whatever bucket the path names", APP, "GET", "/photos/by/host", at("secret"), denied),
        ("a copy", APP, "PUT", "/copy",
         {"signed": {"x-amz-copy-source": "/music/k"}, **at("photos")}, 200),
        ("a copy of what the key may not read", APP, "PUT", "/copy",
         {"signed": {"x-amz-copy-source": "/secret/k"}, **at("photos")}, denied),
        ("an object with the name of a page of the gateway", APP, "PUT", "/health",
         {"body": b"mine", **at("photos")}, 200),
        ("is not hidden by it", APP, "GET", "/health", at("photos"), (200, "mine")),
        ("a presigned URL", APP, "GET", "/by/host", {"expires": 60, **at("photos")}, 200),
        ("is not for another bucket", ADMIN, "GET", "/k",
         {"expires": 60, "send_host": "secret.s3.test", **at("music")},
         (403, "SignatureDoesNotMatch")),
        ("a new bucket", ADMIN, "PUT", "/", at("by-host"), 200),
        ("is there", ADMIN, "HEAD", "/by-host", {}, 200),
        ("a host that is not known is refused", ADMIN, "PUT", "/misrouted",
         {"host": "photos.s3.other"}, (400, "S3_DOMAINS")),
        ("and its path makes no bucket", ADMIN, "HEAD", "/misrouted", {}, 404),
    ]:
        _check(results, f"by the host: {name}", request(method, path, creds, **more), want)

    def plain(method, path, name, headers=()):
        """Without a signature: (status, body, headers)."""
        conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)
        conn.request(method, path, headers={"host": f"{name}.s3.test", **dict(headers)})
        response = conn.getresponse()
        return response.status, response.read().decode("utf-8", "replace"), response.headers

    _check(results, "by the host: a request for a session is none in a bucket",
           plain("POST", "/?Action=AssumeRoleWithWebIdentity", "photos"), denied)
    cors = (b"<CORSConfiguration><CORSRule><AllowedOrigin>https://app.test</AllowedOrigin>"
            b"<AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>")
    _check(results, "by the host: the CORS rules of the bucket are set",
           request("PUT", "/", ADMIN, query="cors", body=cors, **at("photos")), 200)
    preflight = {"origin": "https://app.test", "access-control-request-method": "PUT"}
    _check(results, "by the host: and answer its preflight",
           plain("OPTIONS", "/k", "photos", preflight), 200)
    _check(results, "by the host: not that of another bucket",
           plain("OPTIONS", "/photos/k", "music", preflight), 403)
    _boto3_by_the_host(results)


def _boto3_by_the_host(results):
    """A client that puts the bucket into the host by itself."""
    import boto3
    from botocore.config import Config

    resolve = socket.getaddrinfo
    asked = set()

    def to_the_gateway(host, *args, **kwargs):
        asked.add(host)
        return resolve("127.0.0.1" if host.endswith("s3.test") else host, *args, **kwargs)

    socket.getaddrinfo = to_the_gateway
    try:
        s3 = boto3.client("s3", endpoint_url=f"http://s3.test:{PORT}", region_name=REGION,
                          aws_access_key_id=ADMIN[0], aws_secret_access_key=ADMIN[1],
                          config=Config(signature_version="s3v4",
                                        s3={"addressing_style": "virtual"}))
        s3.create_bucket(Bucket="boto")
        key, data = "a dir/ü+&.txt", os.urandom(6 << 20)
        s3.put_object(Bucket="boto", Key=key, Body=data)
        upload = s3.create_multipart_upload(Bucket="boto", Key="parts")["UploadId"]
        of = {"Bucket": "boto", "Key": "parts", "UploadId": upload}
        etag = s3.upload_part(PartNumber=1, Body=data, **of)["ETag"]
        s3.complete_multipart_upload(
            MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": etag}]}, **of)
        s3.copy_object(Bucket="boto", Key="copy", CopySource={"Bucket": "boto", "Key": key})
        for name in (key, "parts", "copy"):
            assert s3.get_object(Bucket="boto", Key=name)["Body"].read() == data, name
        listed = [o["Key"] for o in s3.list_objects_v2(Bucket="boto")["Contents"]]
        assert listed == sorted([key, "parts", "copy"]), listed
        url = urllib.parse.urlsplit(
            s3.generate_presigned_url("get_object", Params={"Bucket": "boto", "Key": key}))
        assert url.hostname == "boto.s3.test", url.hostname
        conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)
        conn.request("GET", f"{url.path}?{url.query}", headers={"host": url.netloc})
        assert conn.getresponse().read() == data
        gone = s3.delete_objects(Bucket="boto", Delete={"Objects": [{"Key": k} for k in listed]})
        assert len(gone["Deleted"]) == 3, gone
        s3.delete_bucket(Bucket="boto")
        assert "boto.s3.test" in asked, asked
        assert "boto" not in [b["Name"] for b in s3.list_buckets()["Buckets"]]
        results.ok("by the host: boto3 with the addressing style 'virtual'")
    except Exception as e:  # noqa: BLE001
        results.fail("by the host: boto3 with the addressing style 'virtual'", repr(e))
    finally:
        socket.getaddrinfo = resolve
