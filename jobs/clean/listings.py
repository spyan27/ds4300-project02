"""listings.csv (bronze) -> staging.listings.

Rules come from docs/source-profile.md section 1. One row per Airbnb listing.
Duplicates are flagged, never removed (see docs/silver-layer.md).
"""
import csv
import io

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common import Bronze, blank_to_null, cast_failures, with_lineage
from lib.keys import normalize_key
from lib.pipeline import Checks, RunContext, null_counts

DS = "listings"
FILE = "listings.csv"

COLUMNS = ["id", "name", "host_id", "host_profile_id", "host_name", "neighbourhood_group",
           "neighbourhood", "latitude", "longitude", "room_type", "price", "minimum_nights",
           "number_of_reviews", "last_review", "reviews_per_month", "calculated_host_listings_count",
           "availability_365", "number_of_reviews_ltm", "license"]
OPTIONAL = {"host_profile_id"}  # newer column; older Inside Airbnb snapshots lack it

ROOM_TYPES = ["Entire home/apt", "Private room", "Hotel room", "Shared room"]
SHORT_TERM_MAX_NIGHTS = 30      # minimum_nights < 30 = short-term (project decision)
PRICE_OUTLIER = 2000            # flag, don't drop
BOSTON_BOUNDS = {"lat": (42.20, 42.45), "lon": (-71.20, -70.90)}  # generous box around the city


def read_raw(spark: SparkSession, bronze: Bronze, checks: Checks) -> DataFrame:
    """Read every column as a string with an explicit schema built from the header,
    so nothing is inferred (and the 19-digit IDs never pass through a double)."""
    first_line = bronze.files[FILE].decode("utf-8").split("\n", 1)[0]
    header = next(csv.reader(io.StringIO(first_line)))
    missing = [c for c in COLUMNS if c not in header and c not in OPTIONAL]
    if missing:
        checks.add(DS, "required_columns_present", f"missing {missing}", "all", False)
    extra = [c for c in header if c not in COLUMNS]
    checks.info(DS, "unexpected_columns_dropped", extra or "none")

    schema = StructType([StructField(c, StringType(), True) for c in header])
    raw = (spark.read.schema(schema)
           .option("header", True)
           .option("enforceSchema", False)   # header names must match the schema
           .option("multiLine", True)        # 7 names contain newlines
           .option("quote", '"').option("escape", '"')
           .option("mode", "FAILFAST")       # a malformed row fails the job
           .csv(bronze.uri(FILE)))
    for c in OPTIONAL - set(header):
        raw = raw.withColumn(c, F.lit(None).cast("string"))
    return raw.select(*COLUMNS)


def license_columns(lic):
    """lic: trimmed license text or NULL. Returns (status, normalized, exempt_reason)."""
    up = F.upper(lic)
    digits = F.regexp_extract(up, r"(\d+)$", 1)
    status = (F.when(lic.isNull(), "missing")
               .when(up.startswith("EXEMPT"), "exempt")
               .when(up.rlike(r"^STR-?\d+$"), "str")
               .otherwise("other"))
    normalized = (F.when(status == "str",
                         # upper case, insert the dash, restore leading zeros to 6 digits
                         F.concat(F.lit("STR-"),
                                  F.when(F.length(digits) < 6, F.lpad(digits, 6, "0")).otherwise(digits)))
                   .when(status == "exempt", F.lit("EXEMPT"))
                   .when(status == "other", up))
    low = F.lower(lic)
    exempt_reason = (F.when(status != "exempt", F.lit(None))
                      .when(low.contains("hotel or motel"), "hotel_motel")
                      .when(low.contains("institutional or business"), "furnished_institutional_business")
                      .when(low.contains("hospital"), "hospital_contract")
                      .otherwise("other"))
    return status, normalized, exempt_reason


def build(spark: SparkSession, bronze: Bronze, checks: Checks, ctx: RunContext) -> DataFrame:
    raw = read_raw(spark, bronze, checks).cache()
    n_raw = raw.count()
    checks.equal(DS, "raw_rows_vs_bronze_manifest", n_raw, bronze.landed["rows"])

    # 1. Blank / whitespace-only -> NULL, trim everything. Names: newlines -> one space.
    s = raw.select(*[blank_to_null(c).alias(c) for c in COLUMNS])
    s = s.withColumn("name", F.regexp_replace("name", r"\s+", " "))

    # 2. Explicit types. Strings are cast directly (never through a double).
    price_txt = F.regexp_replace("price", r"[$,]", "")
    casts = {
        "id": F.col("id").cast("bigint"),
        "host_id": F.col("host_id").cast("bigint"),
        "host_profile_id": F.col("host_profile_id").cast("bigint"),
        "latitude": F.col("latitude").cast("double"),
        "longitude": F.col("longitude").cast("double"),
        "price": price_txt.cast("decimal(10,2)"),
        "minimum_nights": F.col("minimum_nights").cast("int"),
        "number_of_reviews": F.col("number_of_reviews").cast("int"),
        "last_review": F.to_date("last_review", "yyyy-MM-dd"),
        "reviews_per_month": F.col("reviews_per_month").cast("double"),
        "calculated_host_listings_count": F.col("calculated_host_listings_count").cast("int"),
        "availability_365": F.col("availability_365").cast("int"),
        "number_of_reviews_ltm": F.col("number_of_reviews_ltm").cast("int"),
    }
    for col, n in cast_failures(s, casts).items():
        checks.zero(DS, f"cast_failures.{col}", n)

    group_nulls = s.filter(F.col("neighbourhood_group").isNotNull()).count()
    checks.info(DS, "neighbourhood_group_non_null", group_nulls,
                "column dropped" if group_nulls == 0 else "column dropped although some values exist")

    lic_status, lic_norm, exempt_reason = license_columns(F.col("license"))
    typed = s.select(
        casts["id"].alias("listing_id"),
        F.col("name").alias("listing_name"),
        casts["host_id"].alias("host_id"),
        casts["host_profile_id"].alias("host_profile_id"),
        F.col("host_name"),
        F.col("neighbourhood"),
        normalize_key("neighbourhood").alias("neighbourhood_key"),
        casts["latitude"].alias("latitude"),
        casts["longitude"].alias("longitude"),
        F.col("room_type"),
        casts["price"].alias("price"),
        casts["minimum_nights"].alias("minimum_nights"),
        casts["number_of_reviews"].alias("number_of_reviews"),
        casts["last_review"].alias("last_review"),
        casts["reviews_per_month"].alias("reviews_per_month"),
        casts["calculated_host_listings_count"].alias("calculated_host_listings_count"),
        casts["availability_365"].alias("availability_365"),
        casts["number_of_reviews_ltm"].alias("number_of_reviews_ltm"),
        F.col("license").alias("license_raw"),
        lic_status.alias("license_status"),
        lic_norm.alias("license_normalized"),
        exempt_reason.alias("license_exempt_reason"),
    )

    # 3. Derived flags (from the source profile's staging rules).
    lat_lo, lat_hi = BOSTON_BOUNDS["lat"]
    lon_lo, lon_hi = BOSTON_BOUNDS["lon"]
    typed = (typed
        .withColumn("is_short_term", F.col("minimum_nights") < SHORT_TERM_MAX_NIGHTS)
        .withColumn("is_inactive", F.col("availability_365") == 0)
        .withColumn("is_multi_listing_host", F.col("calculated_host_listings_count") > 1)
        .withColumn("has_price", F.col("price").isNotNull())
        .withColumn("is_price_outlier", F.col("price") > PRICE_OUTLIER)
        .withColumn("has_reviews", F.col("number_of_reviews") > 0)
        .withColumn("is_out_of_bounds", ~(F.col("latitude").between(lat_lo, lat_hi)
                                          & F.col("longitude").between(lon_lo, lon_hi))))

    # 4. Duplicates: flag, don't remove.
    #    exact    = every attribute equal except listing_id
    #    possible = same host, room type and name, location within ~100 m (3 decimals)
    exact_cols = [c for c in typed.columns if c != "listing_id"]
    w_exact = Window.partitionBy(*exact_cols)
    w_poss = Window.partitionBy("host_id", "room_type", F.lower("listing_name"),
                                F.round("latitude", 3), F.round("longitude", 3))
    typed = (typed
        .withColumn("exact_dup_group_size", F.count(F.lit(1)).over(w_exact))
        .withColumn("exact_dup_of_listing_id", F.min("listing_id").over(w_exact))
        .withColumn("possible_dup_group_size", F.count(F.lit(1)).over(w_poss).cast("int"))
        .withColumn("possible_dup_group_id", F.min("listing_id").over(w_poss)))
    typed = (typed
        .withColumn("is_exact_duplicate", F.col("exact_dup_group_size") > 1)
        .withColumn("is_possible_duplicate", F.col("possible_dup_group_size") > 1)
        # one row per exact-duplicate group is canonical (lowest id); the others are copies
        .withColumn("is_duplicate_copy", F.col("is_exact_duplicate")
                    & (F.col("listing_id") != F.col("exact_dup_of_listing_id")))
        .withColumn("exact_dup_of_listing_id",
                    F.when(F.col("is_exact_duplicate"), F.col("exact_dup_of_listing_id")))
        .withColumn("possible_dup_group_id",
                    F.when(F.col("is_possible_duplicate"), F.col("possible_dup_group_id")))
        .drop("exact_dup_group_size"))

    clean = with_lineage(typed, bronze, ctx).cache()
    _checks(clean, n_raw, checks)
    raw.unpersist()
    return clean


def _checks(df: DataFrame, n_raw: int, checks: Checks):
    n = df.count()
    checks.equal(DS, "clean_rows_vs_raw_rows", n, n_raw, "no listing is removed")
    agg = df.agg(
        F.countDistinct("listing_id").alias("distinct_ids"),
        F.sum(F.col("listing_id").isNull().cast("int")).alias("null_ids"),
        F.sum(F.col("neighbourhood_key").isNull().cast("int")).alias("null_keys"),
        F.sum((~F.col("room_type").isin(ROOM_TYPES)).cast("int")).alias("bad_room_type"),
        F.sum(F.col("is_out_of_bounds").cast("int")).alias("out_of_bounds"),
        F.sum((F.col("number_of_reviews_ltm") > F.col("number_of_reviews")).cast("int")).alias("ltm_gt_total"),
        F.sum((F.col("has_reviews") != F.col("last_review").isNotNull()).cast("int")).alias("review_date_mismatch"),
        F.sum(((F.col("availability_365") < 0) | (F.col("availability_365") > 365)).cast("int")).alias("bad_avail"),
        F.sum((F.col("price") <= 0).cast("int")).alias("bad_price"),
        F.sum(F.col("is_exact_duplicate").cast("int")).alias("exact_dup_rows"),
        F.sum(F.col("is_duplicate_copy").cast("int")).alias("exact_dup_copies"),
        F.countDistinct("exact_dup_of_listing_id").alias("exact_dup_groups"),
        F.sum(F.col("is_possible_duplicate").cast("int")).alias("possible_dup_rows"),
        F.countDistinct("possible_dup_group_id").alias("possible_dup_groups"),
        F.sum(F.col("is_short_term").cast("int")).alias("short_term"),
        F.sum(F.col("is_inactive").cast("int")).alias("inactive"),
        F.sum(F.col("is_multi_listing_host").cast("int")).alias("multi_host"),
        F.sum(F.col("is_price_outlier").cast("int")).alias("price_outlier"),
        F.countDistinct("neighbourhood_key").alias("neighbourhoods"),
    ).first()
    checks.zero(DS, "duplicate_listing_ids", n - agg.distinct_ids)
    checks.zero(DS, "null_listing_ids", agg.null_ids)
    checks.zero(DS, "null_neighbourhood_keys", agg.null_keys)
    checks.zero(DS, "unknown_room_type", agg.bad_room_type, f"allowed: {ROOM_TYPES}")
    checks.zero(DS, "invalid_availability_365", agg.bad_avail)
    checks.zero(DS, "non_positive_price", agg.bad_price)
    checks.info(DS, "out_of_bounds_coordinates", agg.out_of_bounds)
    checks.info(DS, "reviews_ltm_gt_total", agg.ltm_gt_total)
    checks.info(DS, "has_reviews_vs_last_review_mismatch", agg.review_date_mismatch)
    checks.info(DS, "distinct_neighbourhoods", agg.neighbourhoods)

    nulls = null_counts(df, ["price", "minimum_nights", "last_review", "reviews_per_month",
                             "license_raw", "host_profile_id"])
    for c, v in nulls.items():
        checks.info(DS, f"nulls.{c}", v)
    checks.info(DS, "flag.is_short_term", agg.short_term)
    checks.info(DS, "flag.is_inactive", agg.inactive)
    checks.info(DS, "flag.is_multi_listing_host", agg.multi_host)
    checks.info(DS, "flag.is_price_outlier", agg.price_outlier)

    for r in df.groupBy("license_status").count().orderBy("license_status").collect():
        checks.info(DS, f"license_status.{r['license_status']}", r["count"])
    for r in (df.filter("license_status = 'exempt'").groupBy("license_exempt_reason").count()
                .orderBy("license_exempt_reason").collect()):
        checks.info(DS, f"license_exempt_reason.{r['license_exempt_reason']}", r["count"])
    bad_str = df.filter("license_status = 'str' AND NOT license_normalized RLIKE '^STR-[0-9]{6}$'").count()
    checks.zero(DS, "str_license_not_in_STR-######_format", bad_str)
    changed = df.filter("license_status = 'str' AND license_raw != license_normalized").count()
    checks.info(DS, "str_licenses_reformatted", changed)

    checks.info(DS, "duplicates.exact_groups", agg.exact_dup_groups)
    checks.info(DS, "duplicates.exact_rows_flagged", agg.exact_dup_rows)
    checks.info(DS, "duplicates.exact_copies_flagged", agg.exact_dup_copies,
                "is_duplicate_copy = true; downstream may exclude these")
    checks.info(DS, "duplicates.possible_groups", agg.possible_dup_groups)
    checks.info(DS, "duplicates.possible_rows_flagged", agg.possible_dup_rows)
    checks.info(DS, "duplicates.removed", 0, "flag only, by design")
