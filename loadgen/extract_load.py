"""Step 3: extract each dataset from its source system and load it, unchanged,
into the bronze layer at s3://landing/raw/<dataset>/<date_loaded>/.

| Dataset        | Extracted from                        | Landed as                                   |
|----------------|---------------------------------------|---------------------------------------------|
| listings       | RDS PostgreSQL `airbnb.public.listings` | listings.csv (Postgres COPY ... FORMAT csv) |
| neighbourhoods | DocumentDB `airbnb.neighbourhoods`    | neighbourhoods.ndjson (one document a line) |
| census         | s3://census-source/...xlsm            | the .xlsm, byte for byte                    |

No transformation: listings are written by Postgres's own CSV writer (NULL as an
unquoted empty field, empty string as ""), documents are serialized as stored,
and the workbook keeps its exact bytes (the SHA-256 is checked). Rows and
documents are written in key order so a rerun produces identical files.

Every dataset folder gets a _manifest.json: source system, extract times, file
names, sizes, checksums and counts. Counts are measured three ways: in the
source at extract time, in the landed files (read back from S3), and from the
Step 2 baseline (docs/source-baseline.json). The manifest is written only when
all three agree; any mismatch makes the job exit non-zero.

Safe to rerun. The folder for a date is replaced, never appended to:
  1. delete the old _manifest.json (the folder now reads as incomplete),
  2. delete every other object under the folder,
  3. write the data files (fixed names), verify them,
  4. write _manifest.json last, as the commit marker.
Two runs on the same day leave one copy of the data; downstream jobs should only
read folders that have a _manifest.json. A new date gets a new folder, so
earlier loads stay as history.

Environment:
  LOAD_DATE      folder date, YYYY-MM-DD (default: today in UTC)
  DATASETS       comma-separated subset (default: listings,neighbourhoods,census)
  BRONZE_BUCKET  target bucket (default: landing)
  BASELINE_PATH  Step 2 baseline (default: /out/source-baseline.json)
  MANIFEST_OUT   directory for a local copy of each manifest ("" to skip)
"""

import csv
import json
import os
import re
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg
import pymongo
from botocore.config import Config
from botocore.exceptions import ClientError
from bson import json_util

from load_sources import (
    CENSUS_BUCKET, CENSUS_KEY, DOCDB_CLUSTER, DOCDB_COLLECTION, DOCDB_DB, DOCDB_TLS,
    RDS_DB, RDS_INSTANCE, sha256_of, wait_until, workbook_counts,
)

ETL_USER = "etluser"          # read-only login on both databases (docs/source-systems.md)
ETL_PASSWORD = "etlpassword"

BUCKET = os.environ.get("BRONZE_BUCKET", "landing")
LOAD_DATE = os.environ.get("LOAD_DATE") or datetime.now(timezone.utc).strftime("%Y-%m-%d")
DATASETS = [d.strip() for d in os.environ.get("DATASETS", "listings,neighbourhoods,census").split(",") if d.strip()]
BASELINE_PATH = Path(os.environ.get("BASELINE_PATH", "/out/source-baseline.json"))
MANIFEST_OUT = os.environ.get("MANIFEST_OUT", "/out/bronze-manifests")
MANIFEST_NAME = "_manifest.json"

s3 = boto3.client("s3", config=Config(s3={"addressing_style": "path"}))


def log(message):
    print(f"[extract] {message}", flush=True)


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def prefix_for(dataset):
    return f"raw/{dataset}/{LOAD_DATE}/"


def list_keys(prefix):
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])]
    return keys


def read_manifest(prefix):
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=prefix + MANIFEST_NAME)["Body"].read())
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404", "NotFound"):
            return None
        raise


def clear_prefix(prefix):
    """Empty a dataset/date folder. The manifest goes first, so a run that dies
    halfway leaves a folder without a manifest (incomplete), never a manifest
    that describes files which are gone."""
    s3.delete_object(Bucket=BUCKET, Key=prefix + MANIFEST_NAME)
    keys = list_keys(prefix)
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]})
    return len(keys)


def upload(path, key, content_type, metadata=None):
    s3.upload_file(str(path), BUCKET, key, ExtraArgs={"ContentType": content_type, "Metadata": metadata or {}})
    head = s3.head_object(Bucket=BUCKET, Key=key)
    return {
        "name": key.rsplit("/", 1)[-1],
        "key": key,
        "uri": f"s3://{BUCKET}/{key}",
        "content_type": content_type,
        "bytes": head["ContentLength"],
        "sha256": sha256_of(path),
        "etag": head["ETag"].strip('"'),
    }


def download(key, dest):
    s3.download_file(BUCKET, key, str(dest))
    return dest


# ---------------------------------------------------------------- listings ← RDS PostgreSQL

LISTINGS_QUERY = "SELECT * FROM listings ORDER BY id"


def extract_listings(workdir):
    rds = boto3.client("rds")
    try:
        ep = rds.describe_db_instances(DBInstanceIdentifier=RDS_INSTANCE)["DBInstances"][0]["Endpoint"]
    except ClientError:
        sys.exit(f"[extract] RDS instance {RDS_INSTANCE} not found: run loadgen first (docs/source-systems.md)")
    conn = wait_until("Postgres connection", lambda: psycopg.connect(
        host=ep["Address"], port=ep["Port"], dbname=RDS_DB, user=ETL_USER, password=ETL_PASSWORD,
    ), timeout=120)
    # One read-only REPEATABLE READ transaction: the counts and the export see the
    # same snapshot, even if the source is being written to.
    conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    conn.read_only = True
    out = workdir / "listings.csv"
    started = now()
    with conn.cursor() as cur:
        cur.execute("SELECT count(*), count(DISTINCT id), max(id) FROM listings")
        rows, distinct_ids, max_id = cur.fetchone()
        with open(out, "wb") as f, cur.copy(
            f"COPY ({LISTINGS_QUERY}) TO STDOUT WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')"
        ) as copy:
            for chunk in copy:
                f.write(chunk)
    conn.rollback()  # read-only: nothing to commit
    conn.close()
    return {
        "source": {
            "system": "Amazon RDS for PostgreSQL",
            "location": f"rds:{RDS_INSTANCE}/{RDS_DB}/public.listings",
            "endpoint": f"{ep['Address']}:{ep['Port']}",
            "user": ETL_USER,
            "query": LISTINGS_QUERY,
            "method": "COPY ... TO STDOUT WITH (FORMAT csv, HEADER true) in a read-only REPEATABLE READ transaction",
        },
        "extract_started_at": started,
        "extract_finished_at": now(),
        "format": "csv",
        "files": [(out, "text/csv; charset=utf-8", {})],
        "source_counts": {"rows": rows, "distinct_ids": distinct_ids, "max_id": max_id},
    }


def count_listings(path):
    """Parse the landed CSV the way a consumer would (quoted newlines included)."""
    with open(path, newline="", encoding="utf-8") as f:
        ids = [int(r["id"]) for r in csv.DictReader(f)]
    return {"rows": len(ids), "distinct_ids": len(set(ids)), "max_id": max(ids) if ids else None}


# ---------------------------------------------------------------- neighbourhoods ← DocumentDB

def extract_neighbourhoods(workdir):
    docdb = boto3.client("docdb")
    try:
        cluster = docdb.describe_db_clusters(DBClusterIdentifier=DOCDB_CLUSTER)["DBClusters"][0]
    except ClientError:
        sys.exit(f"[extract] DocumentDB cluster {DOCDB_CLUSTER} not found: run loadgen first (docs/source-systems.md)")
    client = pymongo.MongoClient(
        host=cluster["Endpoint"], port=cluster["Port"], username=ETL_USER, password=ETL_PASSWORD,
        authSource="admin", tls=DOCDB_TLS, retryWrites=False, serverSelectionTimeoutMS=5000,
    )
    wait_until("DocumentDB connection", lambda: client.admin.command("ping"), timeout=120)
    collection = client[DOCDB_DB][DOCDB_COLLECTION]
    out = workdir / "neighbourhoods.ndjson"
    started = now()
    n = 0
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        # Relaxed Extended JSON: plain JSON for strings and numbers, so Spark and
        # DuckDB read it directly; any BSON-only type would still round-trip.
        for doc in collection.find({}).sort("_id", 1):
            f.write(json_util.dumps(doc, json_options=json_util.RELAXED_JSON_OPTIONS, ensure_ascii=False) + "\n")
            n += 1
    source_counts = {
        "documents": collection.count_documents({}),
        "distinct_names": len(collection.distinct("properties.neighbourhood")),
    }
    client.close()
    if n != source_counts["documents"]:
        log(f"warning: cursor returned {n} documents, count_documents says {source_counts['documents']}")
    return {
        "source": {
            "system": "Amazon DocumentDB",
            "location": f"docdb:{DOCDB_CLUSTER}/{DOCDB_DB}.{DOCDB_COLLECTION}",
            "endpoint": f"{cluster['Endpoint']}:{cluster['Port']}",
            "user": ETL_USER,
            "query": "find({}).sort({_id: 1})",
            "method": "pymongo cursor, one document per line as relaxed Extended JSON",
        },
        "extract_started_at": started,
        "extract_finished_at": now(),
        "format": "ndjson",
        "files": [(out, "application/x-ndjson", {})],
        "source_counts": source_counts,
    }


def count_neighbourhoods(path):
    names, docs = set(), 0
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                docs += 1
                names.add(json.loads(line)["properties"]["neighbourhood"])
    return {"documents": docs, "distinct_names": len(names)}


# ---------------------------------------------------------------- census ← S3

def extract_census(workdir):
    try:
        head = s3.head_object(Bucket=CENSUS_BUCKET, Key=CENSUS_KEY)
    except ClientError:
        sys.exit(f"[extract] s3://{CENSUS_BUCKET}/{CENSUS_KEY} not found: run loadgen first (docs/source-systems.md)")
    name = CENSUS_KEY.rsplit("/", 1)[-1]
    out = workdir / name
    started = now()
    s3.download_file(CENSUS_BUCKET, CENSUS_KEY, str(out))
    finished = now()
    objects = s3.list_objects_v2(Bucket=CENSUS_BUCKET).get("KeyCount", 0)
    source_counts = {"objects": objects, "bytes": out.stat().st_size, "sha256": sha256_of(out), **workbook_counts(out)}
    metadata = {
        "source-uri": f"s3://{CENSUS_BUCKET}/{CENSUS_KEY}",
        "source-etag": head["ETag"].strip('"'),
        **{k: v for k, v in head.get("Metadata", {}).items()},  # publisher, acs-vintage, sha256
    }
    return {
        "source": {
            "system": "Amazon S3",
            "location": f"s3://{CENSUS_BUCKET}/{CENSUS_KEY}",
            "etag": head["ETag"].strip('"'),
            "last_modified": head["LastModified"].isoformat(),
            "metadata": head.get("Metadata", {}),
            "method": "S3 GetObject, re-uploaded byte for byte",
        },
        "extract_started_at": started,
        "extract_finished_at": finished,
        "format": "xlsm",
        "files": [(out, head.get("ContentType") or "application/vnd.ms-excel.sheet.macroEnabled.12", metadata)],
        "source_counts": source_counts,
    }


def count_census(path, landed_objects):
    return {"objects": landed_objects, "bytes": path.stat().st_size, "sha256": sha256_of(path),
            **workbook_counts(path)}


# ---------------------------------------------------------------- orchestration

EXTRACTORS = {"listings": extract_listings, "neighbourhoods": extract_neighbourhoods, "census": extract_census}


def landed_counts(dataset, local_copy, landed_objects):
    if dataset == "listings":
        return count_listings(local_copy)
    if dataset == "neighbourhoods":
        return count_neighbourhoods(local_copy)
    return count_census(local_copy, landed_objects)


def compare(dataset, landed, source, baseline):
    """Every baseline key must match in both the source and the landed files."""
    failures = []
    for key in baseline:
        ok_src = source.get(key) == baseline[key]
        ok_land = landed.get(key) == baseline[key]
        log(f"  {dataset:15} {key:16} baseline={baseline[key]!s:<22} source={source.get(key)!s:<22} "
            f"landed={landed.get(key)!s:<22} {'ok' if ok_src and ok_land else 'MISMATCH'}")
        if not ok_src:
            failures.append(f"{dataset}.{key} (source)")
        if not ok_land:
            failures.append(f"{dataset}.{key} (landed)")
    return failures


def run_dataset(dataset, baseline, baseline_measured_at, run_id):
    prefix = prefix_for(dataset)
    log(f"{dataset}: extracting to s3://{BUCKET}/{prefix}")
    previous = read_manifest(prefix)
    with tempfile.TemporaryDirectory() as tmp:
        workdir = Path(tmp)
        extracted = EXTRACTORS[dataset](workdir)

        removed = clear_prefix(prefix)
        if previous or removed:
            log(f"{dataset}: replaced the existing {LOAD_DATE} load "
                f"({removed} object(s), run {previous.get('run_id') if previous else 'without manifest'})")

        files = [upload(path, prefix + path.name, ctype, meta) for path, ctype, meta in extracted["files"]]
        loaded_at = now()

        # Verify what is actually in S3, not the local files: list the folder and
        # read each object back.
        keys = sorted(k for k in list_keys(prefix) if not k.endswith(MANIFEST_NAME))
        expected = sorted(f["key"] for f in files)
        if keys != expected:
            sys.exit(f"[extract] {dataset}: unexpected objects under {prefix}: {keys} (expected {expected})")
        readback = download(files[0]["key"], workdir / ("readback-" + files[0]["name"]))
        if sha256_of(readback) != files[0]["sha256"]:
            sys.exit(f"[extract] {dataset}: object read back from S3 differs from the extracted file")
        landed = landed_counts(dataset, readback, len(keys))
        files[0]["record_count"] = landed.get("rows", landed.get("documents", landed.get("non_empty_cells")))

    failures = compare(dataset, landed, extracted["source_counts"], baseline)
    manifest = {
        "manifest_version": 1,
        "dataset": dataset,
        "layer": "bronze",
        "run_id": run_id,
        "load_date": LOAD_DATE,
        "location": f"s3://{BUCKET}/{prefix}",
        "source": extracted["source"],
        "extract_started_at": extracted["extract_started_at"],
        "extract_finished_at": extracted["extract_finished_at"],
        "loaded_at": loaded_at,
        "format": extracted["format"],
        "transformation": "none",
        "files": files,
        "counts": {
            "source_at_extract": extracted["source_counts"],
            "landed": landed,
            "baseline": baseline,
            "baseline_measured_at": baseline_measured_at,
        },
        "checks": {
            "landed_matches_source": all(landed.get(k) == extracted["source_counts"].get(k) for k in baseline),
            "landed_matches_baseline": all(landed.get(k) == v for k, v in baseline.items()),
        },
        "replaced_run": {"run_id": previous["run_id"], "loaded_at": previous["loaded_at"]} if previous else None,
    }
    if failures:
        log(f"{dataset}: counts do not match; no manifest written, folder left incomplete")
        return manifest, failures

    s3.put_object(Bucket=BUCKET, Key=prefix + MANIFEST_NAME, ContentType="application/json",
                  Body=(json.dumps(manifest, indent=2, default=str) + "\n").encode())
    log(f"{dataset}: wrote s3://{BUCKET}/{prefix}{MANIFEST_NAME}")
    if MANIFEST_OUT:
        out = Path(MANIFEST_OUT)
        out.mkdir(parents=True, exist_ok=True)
        (out / f"{dataset}.json").write_text(json.dumps(manifest, indent=2, default=str) + "\n")
    return manifest, []


def main():
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", LOAD_DATE):
        sys.exit(f"[extract] LOAD_DATE must be YYYY-MM-DD, got {LOAD_DATE!r}")
    unknown = [d for d in DATASETS if d not in EXTRACTORS]
    if unknown:
        sys.exit(f"[extract] unknown dataset(s) {unknown}; choose from {list(EXTRACTORS)}")
    if not BASELINE_PATH.exists():
        sys.exit(f"[extract] baseline {BASELINE_PATH} not found: run loadgen first (Step 2)")
    baseline = json.loads(BASELINE_PATH.read_text())
    baselines = {d["dataset"]: d["counts"] for d in baseline["datasets"]}

    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BUCKET)
        log(f"created s3://{BUCKET}")

    run_id = str(uuid.uuid4())
    log(f"run {run_id}: load date {LOAD_DATE}, datasets {', '.join(DATASETS)}")
    failed = []
    for dataset in DATASETS:
        _, failures = run_dataset(dataset, baselines[dataset], baseline["measured_at"], run_id)
        failed += failures
    if failed:
        sys.exit(f"[extract] FAILED: landed counts differ from Step 2: {', '.join(failed)}")
    log(f"done: {len(DATASETS)} dataset(s) landed under s3://{BUCKET}/raw/, all counts match Step 2")


if __name__ == "__main__":
    main()
