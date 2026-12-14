"""seeds/*.csv -> staging.neighbourhood_crosswalk + staging.census_sheet_config.

The seeds are hand-curated reference data from the Phase 0 profiling, kept in git.
They are loaded with explicit types and normalized keys so Step 5 can join on them.
"""
import csv
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from common import SEEDS_DIR, blank_to_null
from lib.keys import normalize_key
from lib.pipeline import Checks, RunContext

DS = "seeds"
MATCH_TYPES = ["exact", "renamed", "merged", "unmapped"]

CONFIG_INT_COLS = ["block", "header_row_top", "header_row_bottom", "first_data_row", "last_data_row",
                   "name_col", "first_value_col", "last_value_col"]


def _read(name):
    with open(os.path.join(SEEDS_DIR, name), newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def census_config():
    """census_sheet_config.csv as typed dicts (used by the census parser too)."""
    rows = []
    for r in _read("census_sheet_config.csv"):
        r = {k: (v.strip() if isinstance(v, str) else v) for k, v in r.items()}
        for c in CONFIG_INT_COLS:
            r[c] = int(r[c])
        rows.append({k: (v if v != "" else None) for k, v in r.items()})
    return rows


def build(spark: SparkSession, checks: Checks, ctx: RunContext, config: list):
    xw_schema = StructType([StructField(c, StringType()) for c in
                            ["airbnb_neighbourhood", "census_neighborhood", "match_type", "confidence", "note"]])
    xw_rows = [tuple(r[c] for c in xw_schema.names) for r in _read("neighbourhood_crosswalk.csv")]
    xw = spark.createDataFrame(xw_rows, xw_schema).select(
        blank_to_null("airbnb_neighbourhood").alias("airbnb_neighbourhood"),
        normalize_key("airbnb_neighbourhood").alias("airbnb_neighbourhood_key"),
        blank_to_null("census_neighborhood").alias("census_neighborhood"),
        F.when(blank_to_null("census_neighborhood").isNotNull(),
               normalize_key("census_neighborhood")).alias("census_neighborhood_key"),
        blank_to_null("match_type").alias("match_type"),
        blank_to_null("confidence").alias("confidence"),
        blank_to_null("note").alias("note"),
    )
    xw = (xw.withColumn("_clean_run_id", F.lit(ctx.run_id))
            .withColumn("_cleaned_at", F.lit(ctx.started_at).cast("timestamp"))).cache()

    cfg_fields = [StructField(c, IntegerType() if c in CONFIG_INT_COLS else StringType())
                  for c in config[0].keys()]
    cfg_schema = StructType(cfg_fields)
    cfg = spark.createDataFrame([tuple(r[f.name] for f in cfg_fields) for r in config], cfg_schema)
    cfg = (cfg.withColumn("_clean_run_id", F.lit(ctx.run_id))
              .withColumn("_cleaned_at", F.lit(ctx.started_at).cast("timestamp")))

    n = xw.count()
    checks.info(DS, "crosswalk.rows", n)
    checks.zero(DS, "crosswalk.duplicate_airbnb_keys",
                n - xw.select("airbnb_neighbourhood_key").distinct().count())
    checks.zero(DS, "crosswalk.unknown_match_type", xw.filter(~F.col("match_type").isin(MATCH_TYPES)).count())
    checks.zero(DS, "crosswalk.unmapped_with_target_or_mapped_without",
                xw.filter((F.col("match_type") == "unmapped") != F.col("census_neighborhood").isNull()).count())
    for r in xw.groupBy("match_type").count().orderBy("match_type").collect():
        checks.info(DS, f"crosswalk.match_type.{r['match_type']}", r["count"])
    checks.info(DS, "census_sheet_config.rows", len(config))
    return {"neighbourhood_crosswalk": xw, "census_sheet_config": cfg}


def coverage_checks(listings: DataFrame, neighbourhoods: DataFrame, measures: DataFrame,
                    crosswalk: DataFrame, checks: Checks):
    """Key coverage across datasets, after normalization. The joins themselves are Step 5."""
    xw_airbnb = {r[0] for r in crosswalk.select("airbnb_neighbourhood_key").collect()}
    xw_census = {r[0] for r in crosswalk.select("census_neighborhood_key").collect() if r[0]}
    lst = {r[0] for r in listings.select("neighbourhood_key").distinct().collect()}
    poly = {r[0] for r in neighbourhoods.select("neighbourhood_key").collect()}
    cen = {r[0] for r in measures.filter("geo_level = 'neighborhood'").select("geo_key").distinct().collect()}

    def show(s):
        return ", ".join(sorted(s)) if s else ""

    checks.zero("keys", "listing_neighbourhoods_missing_from_crosswalk", len(lst - xw_airbnb), show(lst - xw_airbnb))
    checks.zero("keys", "polygons_missing_from_crosswalk", len(poly - xw_airbnb), show(poly - xw_airbnb))
    checks.zero("keys", "listing_neighbourhoods_without_polygon", len(lst - poly), show(lst - poly))
    checks.info("keys", "polygons_without_listings", len(poly - lst), show(poly - lst))
    checks.zero("keys", "crosswalk_targets_missing_from_census", len(xw_census - cen), show(xw_census - cen))
    checks.zero("keys", "census_neighborhoods_not_in_crosswalk", len(cen - xw_census), show(cen - xw_census))
