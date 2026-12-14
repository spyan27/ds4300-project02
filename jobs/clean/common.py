"""Shared helpers for the Step 4 cleaning jobs (bronze files -> staging Iceberg tables).

Everything here runs on the driver or as native Spark expressions: there are no
Python UDFs, so executors never need to import this module.
"""
import hashlib
import json
import os
import sys
import unicodedata
from dataclasses import dataclass, field
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

LANDING_BUCKET = os.environ.get("LANDING_BUCKET", "landing")
STAGING_DB = os.environ.get("STAGING_DB", "staging")
SEEDS_DIR = os.environ.get("SEEDS_DIR", "/home/iceberg/seeds")
OUT_DIR = os.environ.get("OUT_DIR", "/out")
BRONZE_DATE = os.environ.get("BRONZE_DATE", "")  # "" = latest complete folder
MANIFEST_NAME = "_manifest.json"


def log(message):
    print(f"[clean] {message}", flush=True)


def now_utc():
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------- bronze input

@dataclass
class Bronze:
    """One complete bronze folder: its manifest and the verified file bytes."""
    dataset: str
    load_date: str
    manifest: dict
    files: dict = field(default_factory=dict)  # file name -> bytes

    @property
    def run_id(self):
        return self.manifest["run_id"]

    def uri(self, name):
        """s3a:// URI for Spark."""
        return f"s3a://{LANDING_BUCKET}/raw/{self.dataset}/{self.load_date}/{name}"

    @property
    def landed(self):
        return self.manifest["counts"]["landed"]


def s3_client():
    return boto3.client("s3")  # endpoint from AWS_ENDPOINT_URL


def latest_bronze(s3, dataset):
    """Newest raw/<dataset>/<date>/ folder that has a _manifest.json (the Step 3
    commit marker), with each file's size and SHA-256 checked against the manifest.
    BRONZE_DATE pins a specific date."""
    resp = s3.list_objects_v2(Bucket=LANDING_BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    dates = sorted((p["Prefix"].rstrip("/").split("/")[-1] for p in resp.get("CommonPrefixes", [])),
                   reverse=True)
    if BRONZE_DATE:
        dates = [d for d in dates if d == BRONZE_DATE]
    for load_date in dates:
        prefix = f"raw/{dataset}/{load_date}/"
        try:
            body = s3.get_object(Bucket=LANDING_BUCKET, Key=prefix + MANIFEST_NAME)["Body"].read()
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                log(f"{dataset}: skipping {prefix} (no manifest, so the load is incomplete)")
                continue
            raise
        manifest = json.loads(body)
        bronze = Bronze(dataset, load_date, manifest)
        for f in manifest["files"]:
            data = s3.get_object(Bucket=LANDING_BUCKET, Key=f["key"])["Body"].read()
            sha = hashlib.sha256(data).hexdigest()
            if len(data) != f["bytes"] or sha != f["sha256"]:
                raise RuntimeError(f"{dataset}: {f['key']} does not match its manifest "
                                   f"(bytes {len(data)} vs {f['bytes']}, sha256 {sha[:12]} vs {f['sha256'][:12]})")
            bronze.files[f["name"]] = data
        log(f"{dataset}: reading bronze {prefix} (run {bronze.run_id[:8]}, "
            f"{len(bronze.files)} file(s), checksums match the manifest)")
        return bronze
    raise RuntimeError(f"{dataset}: no complete bronze folder under s3://{LANDING_BUCKET}/raw/{dataset}/"
                       + (f" for BRONZE_DATE={BRONZE_DATE}" if BRONZE_DATE else ""))


# ---------------------------------------------------------------- key normalization

def _fold_table():
    """from/to strings for F.translate: every Latin letter with diacritics -> its
    ASCII base letter (é -> e, Ñ -> N), plus a few letters that do not decompose
    and typographic look-alikes. Built once from unicodedata."""
    src, dst = [], []
    for cp in list(range(0x00C0, 0x0250)) + list(range(0x1E00, 0x1F00)):
        ch = chr(cp)
        base = "".join(c for c in unicodedata.normalize("NFKD", ch) if not unicodedata.combining(c))
        if len(base) == 1 and base.isascii() and base.isalpha() and base != ch:
            src.append(ch)
            dst.append(base)
    extra = {"Ø": "O", "ø": "o", "Ł": "L", "ł": "l", "Đ": "D", "đ": "d", "Ħ": "H", "ħ": "h",
             "\u00a0": " ", "\u2019": "'", "\u2018": "'", "\u2013": "-", "\u2014": "-"}
    for k, v in extra.items():
        if k not in src:
            src.append(k)
            dst.append(v)
    return "".join(src), "".join(dst)


FOLD_FROM, FOLD_TO = _fold_table()


def normalize_key(col) -> Column:
    """Join-key normalization used for every key in the silver layer:
    fold diacritics -> collapse whitespace -> trim -> drop a trailing ':' -> lower case.
    'Back Bay ' -> 'back bay', 'Total Housing Units:' -> 'total housing units'."""
    c = F.translate(col if isinstance(col, Column) else F.col(col), FOLD_FROM, FOLD_TO)
    c = F.trim(F.regexp_replace(c, r"\s+", " "))
    c = F.trim(F.regexp_replace(c, r":$", ""))
    return F.lower(c)


def normalize_key_py(value):
    """Python twin of normalize_key, for driver-side checks only."""
    if value is None:
        return None
    v = str(value).translate(str.maketrans(FOLD_FROM, FOLD_TO))
    v = " ".join(v.split()).strip()
    if v.endswith(":"):
        v = v[:-1].strip()
    return v.lower()


def blank_to_null(col) -> Column:
    """Trimmed value, or NULL when the string is empty or only whitespace."""
    c = F.trim(col if isinstance(col, Column) else F.col(col))
    return F.when(c == "", F.lit(None)).otherwise(c)


# ---------------------------------------------------------------- checks

class Checks:
    """Collects data-quality results. status: pass / fail / info.
    Any 'fail' stops the run before tables are written."""

    def __init__(self):
        self.rows = []

    def add(self, dataset, name, value, expected=None, ok=None, detail=""):
        status = "info" if ok is None else ("pass" if ok else "fail")
        self.rows.append({"dataset": dataset, "check_name": name, "status": status,
                          "value": None if value is None else str(value),
                          "expected": None if expected is None else str(expected),
                          "detail": detail or None})
        exp = f" (expected {expected})" if expected is not None else ""
        log(f"  {status.upper():4} {dataset}.{name} = {value}{exp}" + (f"  {detail}" if detail else ""))
        return ok

    def equal(self, dataset, name, value, expected, detail=""):
        return self.add(dataset, name, value, expected, value == expected, detail)

    def zero(self, dataset, name, value, detail=""):
        return self.add(dataset, name, value, 0, value == 0, detail)

    def info(self, dataset, name, value, detail=""):
        return self.add(dataset, name, value, None, None, detail)

    @property
    def failures(self):
        return [r for r in self.rows if r["status"] == "fail"]


def cast_failures(df: DataFrame, casts: dict) -> dict:
    """casts: {column: Column expression that casts df[column]}. Counts values that
    were non-NULL before the cast and NULL after it (i.e. could not be parsed)."""
    aggs = [F.sum(F.when(F.col(c).isNotNull() & expr.isNull(), 1).otherwise(0)).alias(c)
            for c, expr in casts.items()]
    row = df.agg(*aggs).first()
    return {c: int(row[c] or 0) for c in casts}


def null_counts(df: DataFrame, cols) -> dict:
    row = df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]).first()
    return {c: int(row[c] or 0) for c in cols}


# ---------------------------------------------------------------- lineage + write

@dataclass
class RunContext:
    run_id: str
    started_at: datetime


def with_lineage(df: DataFrame, bronze: Bronze, ctx: RunContext) -> DataFrame:
    """Lineage columns on every silver table: which bronze load it came from."""
    return (df.withColumn("_bronze_load_date", F.lit(bronze.load_date).cast("date"))
              .withColumn("_bronze_run_id", F.lit(bronze.run_id))
              .withColumn("_clean_run_id", F.lit(ctx.run_id))
              .withColumn("_cleaned_at", F.lit(ctx.started_at).cast("timestamp")))


def write_table(df: DataFrame, name: str, comment: str):
    """Create or replace staging.<name> as an Iceberg table. A rerun replaces the
    table's contents; the previous contents stay as an older Iceberg snapshot."""
    full = f"{STAGING_DB}.{name}"
    (df.coalesce(1)  # every silver table is small: one data file instead of one per partition
       .writeTo(full)
       .using("iceberg")
       .tableProperty("comment", comment)
       .tableProperty("format-version", "2")
       .createOrReplace())
    return full


def fail(message):
    log(f"FAILED: {message}")
    sys.exit(1)
