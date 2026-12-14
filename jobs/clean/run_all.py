"""Step 4: clean the bronze files into silver Iceberg tables in Glue database `staging`.

    spark-submit /home/iceberg/jobs/clean/run_all.py

Reads the latest complete bronze folder of each dataset from s3://landing/raw/
(checksums verified against its _manifest.json), sets explicit types, flattens and
explodes the GeoJSON, parses the census workbook, normalizes join keys and flags
duplicates. All checks run before anything is written: if any check fails, the
job exits 1 and the existing tables are left untouched. Otherwise every table is
created or replaced (a rerun never duplicates rows; old data stays as an Iceberg
snapshot) and the counts are read back from the catalog.

Writes a run summary to $OUT_DIR/silver-summary.json and the check results to
staging.dq_clean_checks. Env: BRONZE_DATE (pin a bronze date), OUT_DIR, SEEDS_DIR.
See docs/silver-layer.md.
"""
import census
import listings
import neighbourhoods
import seeds
from common import STAGING_DB, latest_bronze, s3_client
from lib.pipeline import Checks, fail, log, now_utc, start_run, write_summary, write_table

SUMMARY_FILE = "silver-summary.json"

COMMENTS = {
    "listings": "One row per Airbnb listing (Inside Airbnb Boston), typed and cleaned; duplicates flagged",
    "neighbourhoods": "One row per Inside Airbnb neighbourhood polygon, flattened, geometry repaired, area in km2",
    "neighbourhood_rings": "Child of neighbourhoods: one row per ring of each polygon",
    "neighbourhood_points": "Child of neighbourhood_rings: one row per vertex",
    "census_cells": "Every non-empty cell of the BPDA ACS 2015-2019 workbook (lossless), plus merged fills",
    "census_measures": "One row per (topic, geography, measure) from the in-scope census sheets",
    "neighbourhood_crosswalk": "Seed: Airbnb neighbourhood -> census neighborhood",
    "census_sheet_config": "Seed: where each in-scope census table sits in the workbook",
    "dq_clean_checks": "Step 4 data-quality check results for the latest cleaning run",
}


def main():
    spark, ctx = start_run("clean", "clean-silver")

    s3 = s3_client()
    bronze = {d: latest_bronze(s3, d) for d in ("listings", "neighbourhoods", "census")}
    checks = Checks()
    config = seeds.census_config()

    log("listings")
    tables = {"listings": listings.build(spark, bronze["listings"], checks, ctx)}
    log("neighbourhoods")
    tables.update(neighbourhoods.build(spark, bronze["neighbourhoods"], checks, ctx))
    log("census")
    tables.update(census.build(spark, bronze["census"], checks, ctx, config))
    log("seeds")
    tables.update(seeds.build(spark, checks, ctx, config))
    log("join-key coverage")
    seeds.coverage_checks(tables["listings"], tables["neighbourhoods"], tables["census_measures"],
                          tables["neighbourhood_crosswalk"], checks)

    built = {name: df.count() for name, df in tables.items()}
    summary = {
        "run_id": ctx.run_id, "layer": "silver", "database": STAGING_DB,
        "started_at": ctx.started_at.isoformat(),
        "bronze_inputs": {d: {"load_date": b.load_date, "run_id": b.run_id,
                              "files": [{"name": f["name"], "sha256": f["sha256"]} for f in b.manifest["files"]],
                              "landed_counts": b.landed}
                          for d, b in bronze.items()},
        "tables": {f"{STAGING_DB}.{k}": v for k, v in built.items()},
        "checks": checks.rows,
    }

    if checks.failures:
        summary.update(status="failed", finished_at=now_utc().isoformat())
        write_summary(summary, SUMMARY_FILE)
        for r in checks.failures:
            log(f"  FAIL {r['dataset']}.{r['check_name']} = {r['value']} (expected {r['expected']})")
        fail(f"{len(checks.failures)} check(s) failed; no tables were written")

    log("writing Iceberg tables")
    for name, df in tables.items():
        full = write_table(df, STAGING_DB, name, COMMENTS[name])
        back = spark.table(full).count()
        checks.equal("write", f"rows_read_back.{name}", back, built[name])
    write_table(checks.to_df(spark, ctx, "_clean_run_id"), STAGING_DB, "dq_clean_checks",
                COMMENTS["dq_clean_checks"])

    summary.update(checks=checks.rows, finished_at=now_utc().isoformat(),
                   status="failed" if checks.failures else "succeeded")
    write_summary(summary, SUMMARY_FILE)
    log("")
    log(f"{'table':<38} {'rows':>8}")
    for name, n in built.items():
        log(f"{STAGING_DB + '.' + name:<38} {n:>8,}")
    if checks.failures:
        fail("row counts read back from the catalog do not match what was built")
    log(f"done: {len(built)} silver table(s) written, {checks.passed} check(s) passed, 0 failed")
    spark.stop()


if __name__ == "__main__":
    main()
