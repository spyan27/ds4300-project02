"""Step 5 curated (gold) tables, built from the staging tables.

  marts.listing_popularity     one row per Airbnb listing (all 4,368), with its Airbnb
                               neighbourhood, census neighborhood and census features
                               attached, and its Q1 popularity tier
  marts.neighborhood_profile   one row per census neighborhood (22): listing supply and
                               concentration plus demographics (Q2)
  marts.popularity_comparison  one row per (variant, popularity tier): the Q1 comparison
                               of the top 25% of short-term listings with the rest

Census values are attached to listings (many-to-one through the crosswalk) and never
summed across listings. Shares are recomputed from counts, because some of the
workbook's % columns are rounded to 3 decimals.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from lib.pipeline import Checks

DS = "curated"
TOP_SHARE = 0.25           # Q1: "most popular" = top 25% ...
POPULARITY_METRIC = "number_of_reviews_ltm"   # ... of short-term listings by reviews in the last 12 months

# (output column, census topic, measure_key) -- measure keys as normalized by Step 4
CENSUS_MEASURES = [
    ("total_population", "age", "total population"),
    ("median_age", "age", "median age"),
    ("population_age_20_34", "age", "20-34 years"),
    ("mobility_universe", "geographic_mobility", "total"),
    ("same_house_1yr_ago", "geographic_mobility", "same house 1 year ago"),
    ("median_household_income", "household_income", "median income"),
    ("total_households", "household_income", "total households"),
    ("total_housing_units", "vacancy_rates", "total housing units"),
    ("vacant_units", "vacancy_rates", "vacant units"),
    ("seasonal_vacant_units", "vacancy_rates", "for seasonal, recreational, or occasional use"),
    ("other_vacant_units", "vacancy_rates", "other vacant"),
]
CENSUS_COLS = [c for c, _, _ in CENSUS_MEASURES]
# derived census shares, attached to listings and to the neighborhood profile
DEMOGRAPHICS = ["median_household_income", "median_age", "share_age_20_34", "share_moved_past_year"]


def _share(num, den):
    return F.when(F.col(den) > 0, F.col(num) / F.col(den))


def _avg_bool(cond):
    return F.avg(F.when(cond, 1.0).otherwise(0.0))


def _median(expr: str):
    return F.expr(f"percentile({expr}, 0.5)")


# ---------------------------------------------------------------- census, wide

def census_wide(measures: DataFrame, checks: Checks) -> DataFrame:
    """census_measures (long) -> one row per geography (22 neighborhoods + 3 summary
    rows) with the measures the questions need as columns."""
    spark = measures.sparkSession
    wanted = spark.createDataFrame(CENSUS_MEASURES, "field string, topic string, measure_key string")
    m = measures.join(F.broadcast(wanted), ["topic", "measure_key"])
    found = {r.field for r in m.select("field").distinct().collect()}
    missing = [c for c in CENSUS_COLS if c not in found]
    checks.zero(DS, "census.required_measures_missing", len(missing), ", ".join(missing))

    wide = (m.groupBy("geo_key", "geo_level")
             .pivot("field", CENSUS_COLS)
             .agg(F.first("value"))
             .withColumn("share_age_20_34", _share("population_age_20_34", "total_population"))
             .withColumn("share_moved_past_year",
                         F.when(F.col("mobility_universe") > 0,
                                1 - F.col("same_house_1yr_ago") / F.col("mobility_universe")))
             .withColumn("vacancy_rate", _share("vacant_units", "total_housing_units"))
             .withColumn("seasonal_vacant_share", _share("seasonal_vacant_units", "total_housing_units"))
             .withColumn("other_vacant_share", _share("other_vacant_units", "total_housing_units"))
             .cache())

    nbhd = wide.where("geo_level = 'neighborhood'")
    nulls = nbhd.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in CENSUS_COLS]).first()
    checks.zero(DS, "census.null_values_in_neighborhood_measures", sum(nulls[c] or 0 for c in CENSUS_COLS),
                ", ".join(c for c in CENSUS_COLS if nulls[c]))
    checks.equal(DS, "census.wide_rows", wide.count(), 25, "22 neighborhoods + Boston, Massachusetts, US")
    return wide


# ---------------------------------------------------------------- listings + Q1 tiers

def listing_base(listings: DataFrame, neighbourhoods: DataFrame, crosswalk: DataFrame,
                 pip: DataFrame, checks: Checks):
    """Every listing with its keys, Airbnb-neighbourhood density and Q1 tiers.
    Returns (DataFrame, cutoffs dict)."""
    supply = listings.where("NOT is_duplicate_copy")  # supply counts skip the 1 exact-duplicate copy
    nb_density = (neighbourhoods.select("neighbourhood_key", F.col("area_km2").alias("neighbourhood_area_km2"))
                  .join(supply.groupBy("neighbourhood_key").agg(F.count("*").alias("neighbourhood_listings")),
                        "neighbourhood_key", "left")
                  .fillna(0, ["neighbourhood_listings"])
                  .withColumn("neighbourhood_listings_per_km2",
                              F.col("neighbourhood_listings") / F.col("neighbourhood_area_km2")))
    xw = crosswalk.select(F.col("airbnb_neighbourhood_key").alias("neighbourhood_key"),
                          "census_neighborhood_key", "census_neighborhood",
                          F.col("match_type").alias("crosswalk_match_type"))

    in_pop = F.coalesce(F.col("is_short_term"), F.lit(False)) & ~F.col("is_duplicate_copy")
    base = (listings.join(xw, "neighbourhood_key", "left")
                    .join(nb_density, "neighbourhood_key", "left")
                    .join(pip, "listing_id", "left")
                    .withColumn("in_popularity_population", in_pop)
                    .withColumn("reviews_per_month_or_0", F.coalesce("reviews_per_month", F.lit(0.0))))

    pop = base.where("in_popularity_population")
    n_pop = pop.count()
    q = 1 - TOP_SHARE
    ltm_cut, rpm_cut = pop.agg(F.expr(f"percentile({POPULARITY_METRIC}, {q})"),
                               F.expr(f"percentile(reviews_per_month_or_0, {q})")).first()
    cutoffs = {"population": n_pop, "number_of_reviews_ltm_p75": ltm_cut, "reviews_per_month_p75": rpm_cut}

    w_rank = Window.partitionBy("in_popularity_population").orderBy(POPULARITY_METRIC)
    base = (base
        .withColumn("is_top_quartile", F.when(in_pop, F.col(POPULARITY_METRIC) >= ltm_cut))
        .withColumn("popularity_tier",
                    F.when(in_pop, F.when(F.col("is_top_quartile"), "top_25").otherwise("rest")))
        .withColumn("reviews_ltm_percent_rank", F.when(in_pop, F.percent_rank().over(w_rank)))
        .withColumn("is_top_quartile_rpm", F.when(in_pop, F.col("reviews_per_month_or_0") >= rpm_cut))
        .withColumn("popularity_tier_rpm",
                    F.when(in_pop, F.when(F.col("is_top_quartile_rpm"), "top_25").otherwise("rest")))
        .drop("reviews_per_month_or_0")
        .cache())

    t = base.where("in_popularity_population").agg(
        F.sum(F.col("is_top_quartile").cast("int")).alias("top"),
        F.min(F.when(F.col("is_top_quartile"), F.col(POPULARITY_METRIC))).alias("top_min"),
        F.sum(F.col("is_top_quartile_rpm").cast("int")).alias("top_rpm"),
        F.sum((F.col("is_top_quartile") & F.col("is_top_quartile_rpm")).cast("int")).alias("both"),
    ).first()
    cutoffs.update(top_quartile_listings=t.top, top_quartile_min_reviews_ltm=t.top_min,
                   top_quartile_share=t.top / n_pop if n_pop else None,
                   top_quartile_rpm_listings=t.top_rpm,
                   rpm_overlap_with_ltm=t.both / t.top if t.top else None)
    checks.info(DS, "q1.population_short_term_listings", n_pop, "is_short_term and not is_duplicate_copy")
    checks.info(DS, "q1.reviews_ltm_cutoff_p75", ltm_cut, f"top tier = {POPULARITY_METRIC} >= cutoff")
    checks.add(DS, "q1.top_quartile_share", f"{t.top} ({cutoffs['top_quartile_share']:.1%})", "20%-30%",
               0.20 <= (cutoffs["top_quartile_share"] or 0) <= 0.30, "above 25% only because of ties at the cutoff")
    checks.info(DS, "q1.reviews_per_month_cutoff_p75", round(rpm_cut, 3))
    checks.info(DS, "q1.rpm_top_quartile_overlap_with_ltm",
                f"{cutoffs['rpm_overlap_with_ltm']:.1%}" if t.top else None, "robustness check")
    return base, cutoffs


# ---------------------------------------------------------------- Q2: neighborhood profile

def neighborhood_profile(base: DataFrame, neighbourhoods: DataFrame, crosswalk: DataFrame,
                         census: DataFrame, boston) -> DataFrame:
    """One row per census neighborhood. Listing counts exclude the exact-duplicate copy."""
    xw = crosswalk.where("census_neighborhood_key IS NOT NULL")
    names = xw.groupBy("census_neighborhood_key").agg(
        F.first("census_neighborhood").alias("census_neighborhood"),
        F.concat_ws(", ", F.sort_array(F.collect_list("airbnb_neighbourhood"))).alias("airbnb_neighbourhoods"),
        F.count("*").alias("airbnb_neighbourhood_count"))
    area = (neighbourhoods.join(xw, neighbourhoods.neighbourhood_key == xw.airbnb_neighbourhood_key)
            .groupBy("census_neighborhood_key").agg(F.sum("area_km2").alias("area_km2")))

    supply = base.where("NOT is_duplicate_copy")
    stats = supply.groupBy("census_neighborhood_key").agg(
        F.count("*").alias("listings"),
        F.sum(F.col("is_short_term").cast("int")).alias("short_term_listings"),
        F.sum((F.col("room_type") == "Entire home/apt").cast("int")).alias("entire_home_listings"),
        F.sum(F.col("is_top_quartile").cast("int")).alias("top_quartile_listings"),
        F.countDistinct("host_id").alias("distinct_hosts"),
        _avg_bool(F.col("room_type") == "Entire home/apt").alias("share_entire_home"),
        _avg_bool(F.col("is_multi_listing_host")).alias("share_multi_listing_host"),
        _avg_bool(F.col("license_status") == "str").alias("share_license_str"),
        _avg_bool(F.col("license_status") == "missing").alias("share_license_missing"),
        _median("CAST(price AS DOUBLE)").alias("median_price"),
        _median("CASE WHEN is_short_term THEN CAST(price AS DOUBLE) END").alias("median_price_short_term"),
    )

    c = census.where("geo_level = 'neighborhood'").withColumnRenamed("geo_key", "census_neighborhood_key")
    p = (c.join(names, "census_neighborhood_key", "left")
          .join(area, "census_neighborhood_key", "left")
          .join(stats, "census_neighborhood_key", "left")
          .fillna(0, ["listings", "short_term_listings", "entire_home_listings", "top_quartile_listings",
                      "distinct_hosts"]))
    per_1000 = lambda num, den: F.when(F.col(den) > 0, F.col(num) * 1000.0 / F.col(den))
    p = (p.withColumn("listings_per_km2", F.col("listings") / F.col("area_km2"))
          .withColumn("short_term_listings_per_km2", F.col("short_term_listings") / F.col("area_km2"))
          .withColumn("listings_per_1000_housing_units", per_1000("listings", "total_housing_units"))
          .withColumn("short_term_listings_per_1000_housing_units",
                      per_1000("short_term_listings", "total_housing_units"))
          .withColumn("listings_per_1000_residents", per_1000("listings", "total_population"))
          .withColumn("share_short_term_top_quartile", _share("top_quartile_listings", "short_term_listings"))
          .withColumn("rank_listings_per_km2", F.rank().over(Window.orderBy(F.desc("listings_per_km2"))))
          .withColumn("rank_listings_per_1000_housing_units",
                      F.rank().over(Window.orderBy(F.desc("listings_per_1000_housing_units"))))
          .withColumn("rank_listings", F.rank().over(Window.orderBy(F.desc("listings"))))
          # demographics relative to the city (Boston row of the same census tables)
          .withColumn("median_household_income_vs_boston",
                      F.col("median_household_income") / F.lit(boston.median_household_income))
          .withColumn("share_age_20_34_vs_boston_pts",
                      (F.col("share_age_20_34") - F.lit(boston.share_age_20_34)) * 100)
          .withColumn("share_moved_past_year_vs_boston_pts",
                      (F.col("share_moved_past_year") - F.lit(boston.share_moved_past_year)) * 100))
    return p.select(
        "census_neighborhood_key", "census_neighborhood", "airbnb_neighbourhoods", "airbnb_neighbourhood_count",
        "area_km2",
        "listings", "short_term_listings", "entire_home_listings", "top_quartile_listings", "distinct_hosts",
        "listings_per_km2", "short_term_listings_per_km2",
        "listings_per_1000_housing_units", "short_term_listings_per_1000_housing_units",
        "listings_per_1000_residents",
        "rank_listings_per_km2", "rank_listings_per_1000_housing_units", "rank_listings",
        "share_entire_home", "share_multi_listing_host", "share_license_str", "share_license_missing",
        "share_short_term_top_quartile", "median_price", "median_price_short_term",
        "total_population", "total_households", "total_housing_units", "median_age",
        "median_household_income", "share_age_20_34", "share_moved_past_year",
        "vacant_units", "vacancy_rate", "seasonal_vacant_units", "seasonal_vacant_share",
        "other_vacant_units", "other_vacant_share",
        "median_household_income_vs_boston", "share_age_20_34_vs_boston_pts",
        "share_moved_past_year_vs_boston_pts",
    )


# ---------------------------------------------------------------- Q1: listing table

def listing_popularity(base: DataFrame, profile: DataFrame) -> DataFrame:
    """One row per listing: listing features + neighbourhood features + tier."""
    nbhd = profile.select("census_neighborhood_key",
                          *[F.col(c).alias(f"nbhd_{c}") for c in DEMOGRAPHICS],
                          F.col("listings_per_1000_housing_units").alias("nbhd_listings_per_1000_housing_units"))
    df = base.join(nbhd, "census_neighborhood_key", "left")
    return df.select(
        "listing_id", "listing_name", "host_id", "host_name", "room_type", "price", "has_price",
        "minimum_nights", "is_short_term", "availability_365", "is_inactive",
        "number_of_reviews", "number_of_reviews_ltm", "reviews_per_month", "last_review",
        "calculated_host_listings_count", "is_multi_listing_host",
        "license_status", "license_normalized", "license_exempt_reason",
        "is_price_outlier", "is_duplicate_copy", "is_possible_duplicate", "possible_dup_group_id",
        # geography
        "neighbourhood", "neighbourhood_key", "latitude", "longitude",
        "pip_neighbourhood_key", (F.col("pip_neighbourhood_key") == F.col("neighbourhood_key"))
        .alias("pip_matches_neighbourhood"),
        "census_neighborhood", "census_neighborhood_key", "crosswalk_match_type",
        "neighbourhood_area_km2", "neighbourhood_listings", "neighbourhood_listings_per_km2",
        *[f"nbhd_{c}" for c in DEMOGRAPHICS], "nbhd_listings_per_1000_housing_units",
        # Q1
        "in_popularity_population", "popularity_tier", "is_top_quartile", "reviews_ltm_percent_rank",
        "popularity_tier_rpm", "is_top_quartile_rpm",
    )


# ---------------------------------------------------------------- Q1: comparison

VARIANTS = [
    # (variant, filter on the population, tier column, description)
    ("primary", "TRUE", "popularity_tier",
     "top 25% of short-term listings by number_of_reviews_ltm vs the rest"),
    ("excl_possible_duplicates", "NOT is_possible_duplicate", "popularity_tier",
     "same tiers, possible-duplicate listings removed (sensitivity check)"),
    ("reviews_per_month", "TRUE", "popularity_tier_rpm",
     "tiers by reviews_per_month instead (robustness check)"),
]


def popularity_comparison(listings: DataFrame) -> DataFrame:
    """listings: marts.listing_popularity. One row per (variant, tier). Neighbourhood
    columns are averages over listings (listing-weighted), not over neighbourhoods."""
    pop = listings.where("in_popularity_population")
    parts = []
    for variant, cond, tier_col, desc in VARIANTS:
        v = pop.where(cond)
        g = v.groupBy(F.col(tier_col).alias("popularity_tier")).agg(
            F.count("*").alias("listings"),
            F.avg("number_of_reviews_ltm").alias("avg_reviews_ltm"),
            _median("number_of_reviews_ltm").alias("median_reviews_ltm"),
            F.min("number_of_reviews_ltm").alias("min_reviews_ltm"),
            F.avg("reviews_per_month").alias("avg_reviews_per_month"),
            _median("CAST(price AS DOUBLE)").alias("median_price"),
            F.avg(F.col("price").cast("double")).alias("avg_price"),
            _avg_bool(F.col("price").isNull()).alias("share_price_missing"),
            _avg_bool(F.col("room_type") == "Entire home/apt").alias("share_entire_home"),
            _avg_bool(F.col("room_type") == "Private room").alias("share_private_room"),
            _avg_bool(F.col("room_type") == "Hotel room").alias("share_hotel_room"),
            _avg_bool(F.col("room_type") == "Shared room").alias("share_shared_room"),
            _median("minimum_nights").alias("median_minimum_nights"),
            F.avg("minimum_nights").alias("avg_minimum_nights"),
            _avg_bool(F.col("is_multi_listing_host")).alias("share_multi_listing_host"),
            _median("calculated_host_listings_count").alias("median_host_listings_count"),
            _avg_bool(F.col("license_status") == "str").alias("share_license_str"),
            _avg_bool(F.col("license_status") == "exempt").alias("share_license_exempt"),
            _avg_bool(F.col("license_status") == "missing").alias("share_license_missing"),
            _avg_bool(F.col("is_inactive")).alias("share_inactive"),
            F.avg("availability_365").alias("avg_availability_365"),
            F.avg("neighbourhood_listings_per_km2").alias("avg_nbhd_listings_per_km2"),
            F.avg("nbhd_listings_per_1000_housing_units").alias("avg_nbhd_listings_per_1000_housing_units"),
            F.avg("nbhd_median_household_income").alias("avg_nbhd_median_household_income"),
            F.avg("nbhd_share_age_20_34").alias("avg_nbhd_share_age_20_34"),
            F.avg("nbhd_share_moved_past_year").alias("avg_nbhd_share_moved_past_year"),
        )
        total = F.sum("listings").over(Window.partitionBy(F.lit(1)))
        parts.append(g.withColumn("variant", F.lit(variant))
                      .withColumn("variant_description", F.lit(desc))
                      .withColumn("share_of_population", F.col("listings") / total))
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    first = ["variant", "popularity_tier", "listings", "share_of_population"]
    return out.select(*first, *[c for c in out.columns if c not in first + ["variant_description"]],
                      "variant_description")
