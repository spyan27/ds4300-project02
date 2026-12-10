"""Smoke checks 6-7: table files land under the Glue LocationUri; PyIceberg reads what Spark wrote."""
import sys
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from pyiceberg.catalog import load_catalog

BIG_ID = 1780000000000000001


def check(label, ok, detail=""):
    print(f"[smoke] {'PASS' if ok else 'FAIL'} {label} {detail}".rstrip(), flush=True)
    if not ok:
        sys.exit(1)


catalog = load_catalog("glue")  # /root/.pyiceberg.yaml
table = catalog.load_table("raw.smoke_test")

# --- 6. Data + metadata files exist under s3://warehouse/raw/ ---------------
loc = table.location()
u = urlparse(loc)
check("6a table location is under s3://warehouse/raw/",
      u.scheme in ("s3", "s3a") and u.netloc == "warehouse" and u.path.startswith("/raw/"),
      f"(location={loc})")

s3 = boto3.client("s3", config=Config(s3={"addressing_style": "path"}))
keys = []
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=u.netloc, Prefix=u.path.lstrip("/")):
    keys += [o["Key"] for o in page.get("Contents", [])]
n_meta = sum(1 for k in keys if "/metadata/" in k and k.endswith(".metadata.json"))
n_data = sum(1 for k in keys if "/data/" in k and k.endswith(".parquet"))
check("6b metadata.json + parquet data files present", n_meta >= 1 and n_data >= 1,
      f"(metadata.json={n_meta}, parquet={n_data})")

# --- 7. PyIceberg scan + metadata inspection --------------------------------
arrow = table.scan().to_arrow()
ids = arrow.column("id").to_pylist()  # int64 -> Python int: exact
check("7a PyIceberg scan raw.smoke_test", arrow.num_rows == 3 and max(ids) == BIG_ID,
      f"(rows={arrow.num_rows}, max_id={max(ids) if ids else None})")

snaps = table.inspect.snapshots()
check("7b PyIceberg inspect.snapshots()", snaps.num_rows >= 1, f"(snapshots={snaps.num_rows})")
