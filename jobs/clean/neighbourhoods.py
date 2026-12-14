"""neighbourhoods.ndjson (bronze) -> staging.neighbourhoods + two child tables.

The GeoJSON is nested three arrays deep (MultiPolygon -> polygons -> rings -> points):
  staging.neighbourhoods        one row per neighbourhood; nested structs flattened to columns
  staging.neighbourhood_rings   one row per ring of each polygon (array levels 1-2 exploded)
  staging.neighbourhood_points  one row per vertex of each ring (array level 3 exploded)

Geometry repair and area run on the driver with shapely/pyproj (26 rows):
4 polygons are invalid (self-intersections), see docs/source-profile.md section 2.
"""
import json

from pyproj import Transformer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, IntegerType, StringType,
                               StructField, StructType)
from shapely import to_wkt
from shapely.geometry import MultiPolygon, shape
from shapely.ops import transform, unary_union
from shapely.validation import explain_validity, make_valid

from common import Bronze, blank_to_null, with_lineage
from lib.keys import normalize_key
from lib.pipeline import Checks, RunContext

DS = "neighbourhoods"
FILE = "neighbourhoods.ndjson"
AREA_CRS = "EPSG:26986"  # NAD83 / Massachusetts Mainland, metres: accurate local areas

COORDS = ArrayType(ArrayType(ArrayType(ArrayType(DoubleType()))))
SCHEMA = StructType([
    StructField("_id", StringType()),
    StructField("type", StringType()),
    StructField("properties", StructType([
        StructField("neighbourhood", StringType()),
        StructField("neighbourhood_group", StringType()),
    ])),
    StructField("geometry", StructType([
        StructField("type", StringType()),
        StructField("coordinates", COORDS),
    ])),
])

GEOM_SCHEMA = StructType([
    StructField("neighbourhood_key", StringType()),
    StructField("geometry_was_valid", BooleanType()),
    StructField("geometry_invalid_reason", StringType()),
    StructField("geometry_wkt", StringType()),
    StructField("area_km2", DoubleType()),
    StructField("area_km2_before_repair", DoubleType()),
    StructField("centroid_latitude", DoubleType()),
    StructField("centroid_longitude", DoubleType()),
    StructField("repaired_polygon_count", IntegerType()),
])


def _geometry_rows(pairs):
    """pairs: [(neighbourhood_key, geometry GeoJSON string)] -> rows for GEOM_SCHEMA."""
    to_m = Transformer.from_crs("EPSG:4326", AREA_CRS, always_xy=True).transform
    to_ll = Transformer.from_crs(AREA_CRS, "EPSG:4326", always_xy=True).transform
    rows = []
    for key, gj in pairs:
        geom = shape(json.loads(gj))
        valid = geom.is_valid
        fixed = geom if valid else make_valid(geom)
        if fixed.geom_type == "GeometryCollection":  # keep only the polygonal parts
            fixed = unary_union([g for g in fixed.geoms if g.geom_type in ("Polygon", "MultiPolygon")])
        if fixed.geom_type == "Polygon":
            fixed = MultiPolygon([fixed])
        metres = transform(to_m, fixed)
        lon, lat = transform(to_ll, metres.centroid).coords[0]
        rows.append((key, valid, None if valid else explain_validity(geom),
                     to_wkt(fixed, rounding_precision=6),
                     metres.area / 1e6, transform(to_m, geom).area / 1e6,
                     lat, lon, len(fixed.geoms)))
    return rows


def build(spark: SparkSession, bronze: Bronze, checks: Checks, ctx: RunContext):
    raw = spark.read.schema(SCHEMA).option("mode", "FAILFAST").json(bronze.uri(FILE)).cache()
    n_raw = raw.count()
    checks.equal(DS, "raw_documents_vs_bronze_manifest", n_raw, bronze.landed["documents"])

    bad_type = raw.filter("type != 'Feature' OR geometry.type != 'MultiPolygon'").count()
    checks.zero(DS, "non_multipolygon_features", bad_type,
                "the schema expects Feature/MultiPolygon; extend it if a snapshot adds Polygon")
    groups = raw.filter(blank_to_null("properties.neighbourhood_group").isNotNull()).count()
    checks.info(DS, "neighbourhood_group_non_null", groups,
                "column dropped" if groups == 0 else "column dropped although some values exist")

    # ---- parent: flatten structs into columns
    flat = raw.select(
        blank_to_null("properties.neighbourhood").alias("neighbourhood"),
        normalize_key("properties.neighbourhood").alias("neighbourhood_key"),
        F.col("_id").alias("source_document_id"),
        F.col("geometry.type").alias("geometry_type"),
        F.size("geometry.coordinates").alias("polygon_count"),
        F.expr("aggregate(geometry.coordinates, 0, (acc, p) -> acc + size(p) - 1)").alias("hole_count"),
        F.expr("aggregate(flatten(geometry.coordinates), 0, (acc, r) -> acc + size(r))").alias("point_count"),
        F.to_json("geometry").alias("geometry_geojson"),
    )

    pairs = [(r.neighbourhood_key, r.geometry_geojson)
             for r in flat.select("neighbourhood_key", "geometry_geojson").collect()]
    geom = spark.createDataFrame(_geometry_rows(pairs), GEOM_SCHEMA)
    parent = flat.join(geom, "neighbourhood_key", "left")
    parent = with_lineage(parent.select(
        "neighbourhood", "neighbourhood_key", "source_document_id", "geometry_type",
        "polygon_count", "hole_count", "point_count", "area_km2", "area_km2_before_repair",
        "centroid_latitude", "centroid_longitude", "geometry_was_valid", "geometry_invalid_reason",
        "repaired_polygon_count", "geometry_wkt", "geometry_geojson"), bronze, ctx).cache()

    # ---- children: explode the coordinate arrays
    poly = raw.select(
        blank_to_null("properties.neighbourhood").alias("neighbourhood"),
        normalize_key("properties.neighbourhood").alias("neighbourhood_key"),
        F.posexplode("geometry.coordinates").alias("polygon_idx", "polygon"))
    ring = poly.select("neighbourhood", "neighbourhood_key", "polygon_idx",
                       F.posexplode("polygon").alias("ring_idx", "ring"))
    rings = with_lineage(ring.select(
        "neighbourhood_key", "neighbourhood", "polygon_idx", "ring_idx",
        (F.col("ring_idx") == 0).alias("is_exterior_ring"),
        F.size("ring").alias("point_count"),
        (F.col("ring")[0] == F.element_at("ring", -1)).alias("is_closed"),
    ), bronze, ctx).cache()
    points = with_lineage(ring.select(
        "neighbourhood_key", "polygon_idx", "ring_idx",
        F.posexplode("ring").alias("point_idx", "pt"),
    ).select(
        "neighbourhood_key", "polygon_idx", "ring_idx", "point_idx",
        F.col("pt")[0].alias("longitude"), F.col("pt")[1].alias("latitude"),
        F.size("pt").alias("_dims"),
    ), bronze, ctx).cache()

    _checks(raw, parent, rings, points, checks)
    raw.unpersist()
    return {"neighbourhoods": parent, "neighbourhood_rings": rings,
            "neighbourhood_points": points.drop("_dims")}


def _checks(raw, parent, rings, points, checks: Checks):
    n = parent.count()
    checks.equal(DS, "clean_rows_vs_raw_documents", n, raw.count())
    checks.zero(DS, "duplicate_neighbourhood_keys", n - parent.select("neighbourhood_key").distinct().count())
    checks.zero(DS, "null_neighbourhood_keys", parent.filter("neighbourhood_key IS NULL").count())

    src_polys = raw.agg(F.sum(F.size("geometry.coordinates"))).first()[0]
    src_rings = raw.agg(F.expr("sum(size(flatten(geometry.coordinates)))")).first()[0]
    src_points = parent.agg(F.sum("point_count")).first()[0]
    n_rings = rings.count()
    n_polys = rings.select("neighbourhood_key", "polygon_idx").distinct().count()
    n_points = points.count()
    checks.equal(DS, "child.polygons_vs_source_arrays", n_polys, src_polys)
    checks.equal(DS, "child.rings_vs_source_arrays", n_rings, src_rings)
    checks.equal(DS, "child.points_vs_source_arrays", n_points, src_points)
    checks.equal(DS, "child.ring_point_counts_sum_to_points",
                 rings.agg(F.sum("point_count")).first()[0], n_points)
    checks.zero(DS, "child.points_not_2d", points.filter("_dims != 2").count())
    checks.info(DS, "child.unclosed_rings", rings.filter("NOT is_closed").count())

    invalid = parent.filter("NOT geometry_was_valid").orderBy("neighbourhood").collect()
    checks.info(DS, "geometry.invalid_before_repair", len(invalid),
                ", ".join(r.neighbourhood for r in invalid))
    checks.zero(DS, "geometry.missing_after_repair",
                parent.filter("geometry_wkt IS NULL OR area_km2 IS NULL OR area_km2 <= 0").count())
    a = parent.agg(F.sum("area_km2").alias("after"), F.sum("area_km2_before_repair").alias("before")).first()
    checks.info(DS, "geometry.total_area_km2", round(a.after, 2),
                f"before repair {a.before:.2f}")
    for r in invalid:
        checks.info(DS, f"geometry.area_change_m2.{r.neighbourhood_key}",
                    round((r.area_km2 - r.area_km2_before_repair) * 1e6, 1), r.geometry_invalid_reason)
