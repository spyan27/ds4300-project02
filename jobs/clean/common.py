"""Step 4 helpers: reading verified bronze folders and cleaning bronze values.

Run plumbing (logging, checks, table writes) and key normalization are shared with
the other jobs and live in jobs/lib/. Everything here runs on the driver or as
native Spark expressions: there are no Python UDFs, so executors never need to
import this module.
"""
import hashlib
import json
import os
from dataclasses import dataclass, field

import boto3
from botocore.exceptions import ClientError
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lib.pipeline import RunContext, log

LANDING_BUCKET = os.environ.get("LANDING_BUCKET", "landing")
STAGING_DB = os.environ.get("STAGING_DB", "staging")
SEEDS_DIR = os.environ.get("SEEDS_DIR", "/home/iceberg/seeds")
BRONZE_DATE = os.environ.get("BRONZE_DATE", "")  # "" = latest complete folder
MANIFEST_NAME = "_manifest.json"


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


# ---------------------------------------------------------------- value cleaning

def blank_to_null(col) -> Column:
    """Trimmed value, or NULL when the string is empty or only whitespace."""
    c = F.trim(col if isinstance(col, Column) else F.col(col))
    return F.when(c == "", F.lit(None)).otherwise(c)


def cast_failures(df: DataFrame, casts: dict) -> dict:
    """casts: {column: Column expression that casts df[column]}. Counts values that
    were non-NULL before the cast and NULL after it (i.e. could not be parsed)."""
    aggs = [F.sum(F.when(F.col(c).isNotNull() & expr.isNull(), 1).otherwise(0)).alias(c)
            for c, expr in casts.items()]
    row = df.agg(*aggs).first()
    return {c: int(row[c] or 0) for c in casts}


# ---------------------------------------------------------------- lineage

def with_lineage(df: DataFrame, bronze: Bronze, ctx: RunContext) -> DataFrame:
    """Lineage columns on every silver table: which bronze load it came from."""
    return (df.withColumn("_bronze_load_date", F.lit(bronze.load_date).cast("date"))
              .withColumn("_bronze_run_id", F.lit(bronze.run_id))
              .withColumn("_clean_run_id", F.lit(ctx.run_id))
              .withColumn("_cleaned_at", F.lit(ctx.started_at).cast("timestamp")))

