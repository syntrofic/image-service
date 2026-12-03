"""Copy the stored image objects of a pre-split image-service data directory into S3.

Run this while the old service is stopped and before starting the version that
no longer stores objects. Nothing is deleted: the SQLite database and the files
under objects/ stay untouched, so the export can be repeated or verified.

Public objects go to `--public-bucket` under `i/<object_id>.<ext>`, which keeps
`/i/...` URLs working when the reverse proxy forwards that path to the bucket.
Private objects go to `--private-bucket` under `<credential_id>/<object_id>.<ext>`.
A CSV manifest records where every object went.

Credentials come from S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY (or their
*_FILE variants) and are never printed.
"""

from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen
import argparse
import csv
import hashlib
import hmac
import json
import os
import sqlite3
import sys


def secret(name):
    path = os.environ.get(f"{name}_FILE")
    value = Path(path).read_text().strip() if path else os.environ.get(name, "")
    if not value:
        sys.exit(f"Set {name} or {name}_FILE")
    return value


class Bucket:
    def __init__(self, endpoint, region, access_key, secret_key):
        parts = urlsplit(endpoint)
        if parts.scheme not in {"http", "https"} or parts.path not in {"", "/"}:
            sys.exit("--endpoint must be scheme://host[:port]")
        self.endpoint = f"{parts.scheme}://{parts.netloc}"
        self.host = parts.netloc
        self.region = region
        self.access_key = access_key
        self.secret_key = secret_key

    def put(self, bucket, key, body, content_type):
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = f"/{bucket}/{quote(key, safe='/-_.~')}"
        payload = hashlib.sha256(body).hexdigest()
        signed = "content-type;host;x-amz-content-sha256;x-amz-date"
        canonical = "\n".join([
            "PUT", path, "", f"content-type:{content_type}", f"host:{self.host}",
            f"x-amz-content-sha256:{payload}", f"x-amz-date:{stamp}", "", signed, payload,
        ])
        scope = f"{stamp[:8]}/{self.region}/s3/aws4_request"
        to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
        key_bytes = ("AWS4" + self.secret_key).encode()
        for part in (stamp[:8], self.region, "s3", "aws4_request"):
            key_bytes = hmac.new(key_bytes, part.encode(), hashlib.sha256).digest()
        signature = hmac.new(key_bytes, to_sign.encode(), hashlib.sha256).hexdigest()
        headers = {
            "Content-Type": content_type, "x-amz-date": stamp, "x-amz-content-sha256": payload,
            "Authorization": f"AWS4-HMAC-SHA256 Credential={self.access_key}/{scope}, "
                             f"SignedHeaders={signed}, Signature={signature}",
        }
        request = Request(self.endpoint + path, method="PUT", data=body, headers=headers)
        with urlopen(request, timeout=60) as response:
            return response.headers.get("ETag", "").strip('"')


CONTENT_TYPES = {
    "jpeg": "image/jpeg", "png": "image/png", "webp": "image/webp", "avif": "image/avif",
    "heic": "image/heic", "tiff": "image/tiff", "bmp": "image/bmp", "ico": "image/vnd.microsoft.icon",
    "jp2": "image/jp2", "jxl": "image/jxl", "psd": "image/vnd.adobe.photoshop",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data", type=Path, help="The old IMAGE_DATA directory")
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--public-bucket", required=True)
    parser.add_argument("--private-bucket", required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    database = sqlite3.connect(f"file:{args.data / 'metadata.sqlite'}?mode=ro", uri=True)
    columns = {row[1] for row in database.execute("PRAGMA table_info(objects)")}
    account = "quota_account_id" if "quota_account_id" in columns else "NULL"
    rows = database.execute(
        f"SELECT id, owner, blob, visibility, display_name, created, {account} FROM objects "
        "WHERE deleted IS NULL AND removed=0 ORDER BY created, id"
    ).fetchall()
    bucket = None if args.dry_run else Bucket(
        args.endpoint, args.region, secret("S3_ACCESS_KEY_ID"), secret("S3_SECRET_ACCESS_KEY"))
    copied = 0
    with args.manifest.open("w", newline="") as handle:
        manifest = csv.writer(handle)
        manifest.writerow(["object_id", "credential_id", "visibility", "display_name", "created",
                           "bucket", "key", "bytes", "sha256", "quota_account_id"])
        for object_id, owner, blob, public, display_name, created, account in rows:
            blob = json.loads(blob)
            fmt = blob["image"]["format"]
            extension = Path(blob["relative"]).suffix.lstrip(".")
            body = (args.data / blob["relative"]).read_bytes()
            digest = hashlib.sha256(body).hexdigest()
            if digest != blob["digest"]:
                sys.exit(f"{object_id}: file content does not match the recorded digest")
            target, key = ((args.public_bucket, f"i/{object_id}.{extension}") if public
                           else (args.private_bucket, f"{owner}/{object_id}.{extension}"))
            if bucket:
                etag = bucket.put(target, key, body, CONTENT_TYPES[fmt])
                if etag != hashlib.md5(body).hexdigest():
                    sys.exit(f"{object_id}: the store returned an unexpected ETag")
                copied += 1
            manifest.writerow([object_id, owner, "public" if public else "private", display_name or "",
                               created, target, key, len(body), digest, account or ""])
    print(f"{len(rows)} live objects, {copied} copied, manifest at {args.manifest}")


if __name__ == "__main__":
    main()
