"""Remove everything the smoke test created. Safe to run when nothing exists.

Leaving s3://landing non-empty matters: the Phase 2 loader pattern skips seeding
when the landing bucket already has objects (reference §7.4).
"""
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

s3 = boto3.client("s3", config=Config(s3={"addressing_style": "path"}))


def delete_prefix(bucket, prefix):
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objs})
            n += len(objs)
    print(f"[smoke] cleanup: deleted {n} object(s) under s3://{bucket}/{prefix}")


catalog = load_catalog("glue")
for ident in ("staging.smoke_test", "raw.smoke_test"):
    try:
        loc = catalog.load_table(ident).location()
    except NoSuchTableError:
        print(f"[smoke] cleanup: {ident} not present")
        continue
    catalog.drop_table(ident)
    print(f"[smoke] cleanup: dropped {ident}")
    u = urlparse(loc)
    # Guard: only ever delete a prefix that is clearly the smoke table's own directory.
    if "smoke_test" in u.path:
        delete_prefix(u.netloc, u.path.lstrip("/").rstrip("/") + "/")

delete_prefix("landing", "_smoke/")
delete_prefix("athena-results", "smoke/")
