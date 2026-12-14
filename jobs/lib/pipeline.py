"""Run plumbing shared by the Spark pipeline jobs (Step 4 clean, Step 5 integrate).

Every job follows the same pattern: start a session and a run context, build all
tables in memory, collect data-quality results in `Checks`, write nothing if any
check failed, otherwise create or replace each Iceberg table and write a JSON run
summary to $OUT_DIR.

Importable as `lib.pipeline` because the Spark image sets PYTHONPATH=/home/iceberg/jobs.
"""
import json
import os
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

OUT_DIR = os.environ.get("OUT_DIR", "/out")

_job = "job"  # log prefix, set by start_run


def log(message):
    print(f"[{_job}] {message}", flush=True)


def now_utc():
    return datetime.now(timezone.utc)


def fail(message):
    log(f"FAILED: {message}")
    sys.exit(1)


@dataclass
class RunContext:
    run_id: str
    started_at: datetime


def start_run(job: str, app_name: str):
    """Set the log prefix, start a Spark session tuned for small tables, and
    return (spark, RunContext)."""
    global _job
    _job = job
    ctx = RunContext(run_id=str(uuid.uuid4()), started_at=now_utc())
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")  # small data; default 200 is mostly overhead
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    # spark/log4j2.properties keeps Iceberg at INFO for the notebooks; jobs log their own summary.
    jvm = spark.sparkContext._jvm
    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        "org.apache.iceberg", jvm.org.apache.logging.log4j.Level.WARN)
    log(f"run {ctx.run_id} started {ctx.started_at.isoformat()}")
    return spark, ctx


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

    @property
    def passed(self):
        return sum(1 for r in self.rows if r["status"] == "pass")

    def to_df(self, spark: SparkSession, ctx: RunContext, run_id_col: str) -> DataFrame:
        """The results as a table, tagged with the run that produced them."""
        cols = ["dataset", "check_name", "status", "value", "expected", "detail"]
        schema = ", ".join(f"{c} string" for c in cols)
        return (spark.createDataFrame([tuple(r[c] for c in cols) for r in self.rows], schema)
                .withColumn(run_id_col, F.lit(ctx.run_id))
                .withColumn("_checked_at", F.lit(ctx.started_at).cast("timestamp")))


def null_counts(df: DataFrame, cols) -> dict:
    row = df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]).first()
    return {c: int(row[c] or 0) for c in cols}


def write_table(df: DataFrame, database: str, name: str, comment: str) -> str:
    """Create or replace <database>.<name> as an Iceberg table. A rerun replaces the
    table's contents; the previous contents stay as an older Iceberg snapshot."""
    full = f"{database}.{name}"
    (df.coalesce(1)  # every table here is small: one data file instead of one per partition
       .writeTo(full)
       .using("iceberg")
       .tableProperty("comment", comment)
       .tableProperty("format-version", "2")
       .createOrReplace())
    return full


def write_summary(summary: dict, filename: str):
    """Write the run summary to $OUT_DIR/<filename> (skipped when OUT_DIR is empty)."""
    if not OUT_DIR:
        return
    path = Path(OUT_DIR) / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(summary, indent=2, default=str) + "\n")
    log(f"summary written to {path}")
