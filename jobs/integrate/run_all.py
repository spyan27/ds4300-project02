"""Step 5: integrate the silver tables into curated Iceberg tables in Glue database `marts`.

    spark-submit /home/iceberg/jobs/integrate/run_all.py

Joins listings, neighbourhood polygons and census measures on their normalized
keys (listings -> polygons on neighbourhood_key; both -> census through the
crosswalk), audits every join from both sides (marts.join_audit), checks the
name join against point-in-polygon, and builds the curated tables for the two
business questions. As in Step 4, every check runs before anything is written: if
any check fails, the job exits 1 and the existing tables are left untouched.

Writes a run summary to $OUT_DIR/gold-summary.json and the check results to
marts.dq_integrate_checks. Env: STAGING_DB, MARTS_DB, OUT_DIR. See docs/gold-layer.md.
"""
import os

from pyspark.sql import functions as F

import curated
import joins
from lib.pipeline import Checks, fail, log, now_utc, start_run, write_summary, write_table

STAGING_DB = os.environ.get("STAGING_DB", "staging")
MARTS_DB = os.environ.get("MARTS_DB", "marts")
SUMMARY_FILE = "gold-summary.json"
INPUTS = ["listings", "neighbourhoods", "census_measures", "neighbourhood_crosswalk"]

COMMENTS = {
    "listing_popularity": (
        "One row per Airbnb listing (all listings in staging.listings): listing attributes, its Airbnb "
        "neighbourhood (polygon area, listing density), its census neighborhood (via the crosswalk) and that "
        "neighborhood's demographics, plus the Q1 popularity tier (top 25% of short-term listings by "
        "number_of_reviews_ltm). Census values are attached, never summed across listings."),
    "neighborhood_profile": (
        "One row per BPDA census neighborhood (22): the Airbnb neighbourhoods rolled up into it, total "
        "polygon area, listing counts (exact-duplicate copy excluded), listings per km2 / per 1,000 housing "
        "units / per 1,000 residents with ranks, and ACS 2015-2019 demographics (Q2)."),
    "popularity_comparison": (
        "One row per (variant, popularity tier): averages, medians and shares comparing the top 25% of "
        "short-term listings with the other 75% (Q1). Variants: primary, excl_possible_duplicates, "
        "reviews_per_month. Neighbourhood columns are listing-weighted averages."),
    "join_audit": (
        "One row per (join, side): rows on that side, rows that found a partner, rows that did not, "
        "the unmatched key values and the hypothesized reason."),
    "dq_integrate_checks": "Step 5 data-quality check results for the latest integration run",
}
KEYS = {  # table -> (unique key columns, columns that must be non-NULL)
    "listing_popularity": (["listing_id"],
                           ["listing_id", "neighbourhood_key", "census_neighborhood_key"]),
    "neighborhood_profile": (["census_neighborhood_key"], ["census_neighborhood_key"]),
    "popularity_comparison": (["variant", "popularity_tier"], ["variant", "popularity_tier"]),
    "join_audit": (["join_step", "side"], ["join_step", "side"]),
}


def with_lineage(df, clean_run_id, ctx):
    return (df.withColumn("_clean_run_id", F.lit(clean_run_id))
              .withColumn("_integrate_run_id", F.lit(ctx.run_id))
              .withColumn("_integrated_at", F.lit(ctx.started_at).cast("timestamp")))


def key_checks(name, df, checks):
    unique, not_null = KEYS[name]
    n = df.count()
    checks.zero(name, "duplicate_keys", n - df.select(*unique).distinct().count(), f"key = {unique}")
    for c in not_null:
        checks.zero(name, f"null_{c}", df.where(F.col(c).isNull()).count())
    return n


def main():
    spark, ctx = start_run("integrate", "integrate-gold")
    checks = Checks()

    # ---- inputs: all from the same (latest) cleaning run
    src = {t: spark.table(f"{STAGING_DB}.{t}").cache() for t in INPUTS}
    run_ids = {t: [r[0] for r in df.select("_clean_run_id").distinct().collect()] for t, df in src.items()}
    all_ids = {i for ids in run_ids.values() for i in ids}
    checks.equal("inputs", "single_clean_run_across_inputs", len(all_ids), 1,
                 ", ".join(f"{t}={ids[0][:8] if len(ids) == 1 else ids}" for t, ids in run_ids.items()))
    clean_run_id = next(iter(all_ids)) if len(all_ids) == 1 else None
    n_in = {t: df.count() for t, df in src.items()}
    for t, n in n_in.items():
        checks.info("inputs", f"rows.{STAGING_DB}.{t}", n)
    listings, nbh, measures, xw = (src[t] for t in INPUTS)

    # ---- census: long -> one row per geography
    log("census measures -> wide")
    census = curated.census_wide(measures, checks)

    # ---- join audit + point-in-polygon
    log("join audit")
    audit = joins.run_audit(spark, listings, nbh, xw, census.select("geo_key", "geo_level"), checks)
    log("point-in-polygon")
    pip = joins.point_in_polygon(spark, listings, nbh, checks)

    # ---- curated tables
    log("curated tables")
    base, cutoffs = curated.listing_base(listings, nbh, xw, pip, checks)
    boston = census.where("geo_level = 'city'").first()
    profile = curated.neighborhood_profile(base, nbh, xw, census, boston).cache()
    lp = curated.listing_popularity(base, profile).cache()
    comparison = curated.popularity_comparison(lp).cache()

    tables = {
        "listing_popularity": with_lineage(lp, clean_run_id, ctx),
        "neighborhood_profile": with_lineage(profile, clean_run_id, ctx),
        "popularity_comparison": with_lineage(comparison, clean_run_id, ctx),
        "join_audit": with_lineage(audit, clean_run_id, ctx),
    }

    # ---- checks on the curated tables (before anything is written)
    log("curated-table checks")
    built = {name: key_checks(name, df, checks) for name, df in tables.items()}
    supply = listings.where("NOT is_duplicate_copy").count()
    n_census_nbhd = census.where("geo_level = 'neighborhood'").count()
    checks.equal("listing_popularity", "rows_vs_staging_listings", built["listing_popularity"], n_in["listings"],
                 "no listing dropped; filters are flags")
    checks.equal("neighborhood_profile", "rows_vs_census_neighborhoods", built["neighborhood_profile"],
                 n_census_nbhd)
    p = profile.agg(F.sum("listings").alias("listings"), F.sum("area_km2").alias("area"),
                    F.sum("total_population").alias("pop"),
                    F.sum((F.col("listings") == 0).cast("int")).alias("empty")).first()
    checks.equal("neighborhood_profile", "sum_listings_vs_supply", p.listings, supply,
                 "all listings minus the exact-duplicate copy")
    mapped_area = (nbh.join(xw.where("census_neighborhood_key IS NOT NULL"),
                            nbh.neighbourhood_key == xw.airbnb_neighbourhood_key)
                   .agg(F.sum("area_km2")).first()[0])
    checks.add("neighborhood_profile", "sum_area_vs_mapped_polygons", round(p.area, 4), round(mapped_area, 4),
               abs(p.area - mapped_area) < 1e-6, "all polygons except Harbor Islands")
    checks.zero("neighborhood_profile", "neighborhoods_without_listings", p.empty)
    checks.info("neighborhood_profile", "sum_total_population", int(p.pop))

    prim = comparison.where("variant = 'primary'").agg(F.sum("listings")).first()[0]
    checks.equal("popularity_comparison", "primary_listings_vs_population", prim, cutoffs["population"])
    checks.equal("popularity_comparison", "rows", built["popularity_comparison"], 2 * len(curated.VARIANTS),
                 "variants x {top_25, rest}")
    unexplained = audit.where("NOT all_unmatched_explained").count()
    checks.zero("join_audit", "sides_with_unexplained_unmatched_rows", unexplained)

    summary = {
        "run_id": ctx.run_id, "layer": "gold", "database": MARTS_DB, "clean_run_id": clean_run_id,
        "started_at": ctx.started_at.isoformat(),
        "inputs": {f"{STAGING_DB}.{t}": n for t, n in n_in.items()},
        "q1_cutoffs": cutoffs,
        "join_audit": [r.asDict() for r in audit.orderBy("join_step", "side").collect()],
        "tables": {f"{MARTS_DB}.{k}": v for k, v in built.items()},
        "checks": checks.rows,
    }
    if checks.failures:
        summary.update(status="failed", finished_at=now_utc().isoformat())
        write_summary(summary, SUMMARY_FILE)
        for r in checks.failures:
            log(f"  FAIL {r['dataset']}.{r['check_name']} = {r['value']} (expected {r['expected']})")
        fail(f"{len(checks.failures)} check(s) failed; no tables were written")

    # ---- write
    log("writing Iceberg tables")  # database `marts` is created by the bootstrap
    for name, df in tables.items():
        full = write_table(df, MARTS_DB, name, COMMENTS[name])
        checks.equal("write", f"rows_read_back.{name}", spark.table(full).count(), built[name])
    write_table(checks.to_df(spark, ctx, "_integrate_run_id"), MARTS_DB, "dq_integrate_checks",
                COMMENTS["dq_integrate_checks"])

    summary.update(checks=checks.rows, finished_at=now_utc().isoformat(),
                   status="failed" if checks.failures else "succeeded")
    write_summary(summary, SUMMARY_FILE)
    log("")
    log(f"{'table':<34} {'rows':>8}")
    for name, n in built.items():
        log(f"{MARTS_DB + '.' + name:<34} {n:>8,}")
    log(f"Q1: {cutoffs['population']:,} short-term listings; top tier = number_of_reviews_ltm >= "
        f"{cutoffs['number_of_reviews_ltm_p75']:g} -> {cutoffs['top_quartile_listings']:,} listings "
        f"({cutoffs['top_quartile_share']:.1%})")
    if checks.failures:
        fail("row counts read back from the catalog do not match what was built")
    log(f"done: {len(built)} curated table(s) written, {checks.passed} check(s) passed, 0 failed")
    spark.stop()


if __name__ == "__main__":
    main()
