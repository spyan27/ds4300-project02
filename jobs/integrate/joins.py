"""Step 5 join audit: what fails to join on each side of every join, and why.

Every join the curated tables rely on is audited from both sides. A row "fails to
join" when no row on the other side has its key (NULL keys never match). Each
unmatched key must have a documented, hypothesized reason (ALLOWED below); an
unmatched key with no reason fails the run, because it means a snapshot changed in
a way nobody has explained yet.

Also checks the name join against geography: each listing's point should fall
inside the polygon of the neighbourhood it names (point-in-polygon, shapely on the
driver; 4,368 points x 26 polygons).
"""
from collections import defaultdict
from dataclasses import dataclass, field

import shapely
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, IntegerType, LongType, StringType, StructField,
                               StructType)
from shapely import wkt
from shapely.strtree import STRtree

from lib.pipeline import Checks

DS = "joins"
PIP_MIN_AGREEMENT = 0.99  # planned in docs/source-profile.md section 5

HARBOR_ISLANDS = ("Boston Harbor Islands are park land with no residential housing: Inside Airbnb draws a "
                  "polygon for them but no listing is located there, and BPDA's ACS tables have no Harbor "
                  "Islands neighborhood (crosswalk match_type = unmapped)")
SUMMARY_GEO = ("summary geography (city, state or country total), not a neighborhood: "
               "it has no Airbnb counterpart by design and is used only as a reference row")
ALLOWED = {
    "harbor islands": HARBOR_ISLANDS,
    "boston": SUMMARY_GEO,
    "massachusetts": SUMMARY_GEO,
    "united states": SUMMARY_GEO,
}

AUDIT_SCHEMA = StructType([
    StructField("join_step", IntegerType()),
    StructField("join_name", StringType()),
    StructField("join_condition", StringType()),
    StructField("side", StringType()),
    StructField("table_name", StringType()),
    StructField("rows_total", LongType()),
    StructField("rows_matched", LongType()),
    StructField("rows_unmatched", LongType()),
    StructField("unmatched_values", StringType()),
    StructField("reason", StringType()),
    StructField("all_unmatched_explained", BooleanType()),
])


@dataclass
class Side:
    table: str            # label for the audit, e.g. "staging.listings"
    df: DataFrame
    key: str              # join key column
    display: str = ""     # column shown for unmatched rows (default: the key)
    allowed: dict = field(default_factory=lambda: ALLOWED)


def audit_join(rows: list, checks: Checks, step: int, name: str, left: Side, right: Side):
    """Append one audit row per side to `rows` and record a check per side."""
    cond = f"{left.table}.{left.key} = {right.table}.{right.key}"
    for side_name, this, other in (("left", left, right), ("right", right, left)):
        other_keys = other.df.select(F.col(other.key).alias("_k")).where("_k IS NOT NULL").distinct()
        unmatched = this.df.join(other_keys, this.df[this.key] == other_keys["_k"], "left_anti")
        total = this.df.count()
        disp = this.display or this.key
        groups = {r[0]: r[1] for r in unmatched.groupBy(disp).count().collect()}
        n_unmatched = sum(groups.values())
        unexplained = sorted(str(k) for k in groups if k not in this.allowed)
        reasons = sorted({this.allowed[k] for k in groups if k in this.allowed})
        if unexplained:
            reasons.append(f"UNEXPECTED, no documented reason: {', '.join(unexplained)}")
        shown = ", ".join(f"{k} ({v})" for k, v in sorted(groups.items(), key=lambda kv: str(kv[0])))
        rows.append((step, name, cond, side_name, this.table, total, total - n_unmatched, n_unmatched,
                     shown or None, "; ".join(reasons) or None, not unexplained))
        label = f"{step}.{name}.{side_name}_unmatched"
        detail = f"{this.table}: {shown}" if shown else this.table
        if unexplained:
            checks.add(DS, label, n_unmatched, "0 unexplained", False, detail)
        else:
            checks.info(DS, label, n_unmatched, detail)


def run_audit(spark, listings: DataFrame, neighbourhoods: DataFrame, crosswalk: DataFrame,
              census_geos: DataFrame, checks: Checks) -> DataFrame:
    """census_geos: one row per census geography (geo_key, geo_level). Returns the
    audit as a DataFrame (one row per join side)."""
    rows = []
    lst = Side("staging.listings", listings, "neighbourhood_key")
    nbh = Side("staging.neighbourhoods", neighbourhoods, "neighbourhood_key")
    xw_air = Side("staging.neighbourhood_crosswalk", crosswalk, "airbnb_neighbourhood_key")
    xw_cen = Side("staging.neighbourhood_crosswalk", crosswalk, "census_neighborhood_key",
                  display="airbnb_neighbourhood_key")  # the unmapped row has a NULL target
    cen = Side("staging.census_measures (geographies)", census_geos, "geo_key")

    audit_join(rows, checks, 1, "listing_to_polygon", lst, nbh)
    audit_join(rows, checks, 2, "listing_to_crosswalk", lst, xw_air)
    audit_join(rows, checks, 3, "polygon_to_crosswalk", nbh, xw_air)
    audit_join(rows, checks, 4, "crosswalk_to_census", xw_cen, cen)

    # 5. End to end: every listing should reach a census neighborhood, and every
    #    census neighborhood should receive listings.
    lst_cen = (listings.join(crosswalk, listings.neighbourhood_key == crosswalk.airbnb_neighbourhood_key, "left")
               .select("listing_id", "neighbourhood_key", "census_neighborhood_key"))
    audit_join(rows, checks, 5, "listing_to_census_neighborhood",
               Side("staging.listings (via crosswalk)", lst_cen, "census_neighborhood_key",
                    display="neighbourhood_key"),
               Side("staging.census_measures (neighborhoods)", census_geos.where("geo_level = 'neighborhood'"),
                    "geo_key"))

    # Many-to-one roll-ups: Airbnb neighbourhoods merged into one census neighborhood.
    for r in (crosswalk.where("census_neighborhood_key IS NOT NULL")
              .groupBy("census_neighborhood_key")
              .agg(F.count("*").alias("n"),
                   F.concat_ws(", ", F.sort_array(F.collect_list("airbnb_neighbourhood"))).alias("names"))
              .where("n > 1").orderBy("census_neighborhood_key").collect()):
        checks.info(DS, f"rollup.{r.census_neighborhood_key}", r.n, r.names)
    return spark.createDataFrame(rows, AUDIT_SCHEMA)


def point_in_polygon(spark, listings: DataFrame, neighbourhoods: DataFrame, checks: Checks) -> DataFrame:
    """Which polygon each listing's coordinates fall in. Returns one row per listing:
    listing_id, pip_neighbourhood_key (the named neighbourhood if its polygon contains
    the point, else the first containing polygon, else NULL), pip_polygon_hits."""
    polys = [(r.neighbourhood_key, wkt.loads(r.geometry_wkt))
             for r in neighbourhoods.select("neighbourhood_key", "geometry_wkt").collect()]
    keys = [k for k, _ in polys]
    tree = STRtree([g for _, g in polys])
    pts = [r for r in listings.select("listing_id", "longitude", "latitude", "neighbourhood_key").collect()]
    located = [i for i, p in enumerate(pts) if p.longitude is not None and p.latitude is not None]
    hits = defaultdict(list)
    if located:
        geoms = shapely.points([(pts[i].longitude, pts[i].latitude) for i in located])
        # "intersects" so a point exactly on a shared boundary still counts for both polygons
        for gi, ti in zip(*tree.query(geoms, predicate="intersects")):
            hits[located[gi]].append(keys[ti])

    rows = []
    for i, p in enumerate(pts):
        found = sorted(hits.get(i, []))
        pip = p.neighbourhood_key if p.neighbourhood_key in found else (found[0] if found else None)
        rows.append((p.listing_id, pip, len(found)))
    pip = spark.createDataFrame(rows, "listing_id bigint, pip_neighbourhood_key string, pip_polygon_hits int")

    n = len(pts)
    agree = sum(1 for (_, k, _), p in zip(rows, pts) if k == p.neighbourhood_key)
    outside = sum(1 for _, k, _ in rows if k is None)
    checks.add(DS, "pip.agreement_with_neighbourhood_name", f"{agree}/{n} ({agree / n:.2%})",
               f">= {PIP_MIN_AGREEMENT:.0%}", n > 0 and agree / n >= PIP_MIN_AGREEMENT,
               "share of listings whose point lies in the polygon of the neighbourhood they name")
    checks.info(DS, "pip.point_outside_every_polygon", outside,
                "Inside Airbnb moves each point up to ~150 m for host privacy, so points near the "
                "shoreline or the city edge can land outside every polygon")
    checks.info(DS, "pip.point_in_a_different_polygon", n - agree - outside,
                "same location jitter, for points near a neighbourhood boundary")
    checks.info(DS, "pip.point_on_shared_boundary", sum(1 for _, _, h in rows if h > 1))
    return pip
