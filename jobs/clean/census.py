"""Census workbook (.xlsm, bronze) -> staging.census_cells + staging.census_measures.

Spark cannot read Excel, so the workbook is parsed on the driver with openpyxl
(data_only=True: cached values; keep_vba=False: macros never loaded or run) and
handed to Spark with explicit schemas. Layout rules: docs/source-profile.md section 3.

  census_cells     every non-empty cell of all 23 sheets (lossless), plus merged-range fills
  census_measures  long format for the sheets in census_sheet_config:
                   one row per (topic, geography, measure)
"""
import io
from datetime import date, datetime

import openpyxl
from openpyxl.utils import get_column_letter
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, StringType, StructField,
                               StructType)

from common import Bronze, with_lineage
from lib.keys import normalize_key, normalize_key_py
from lib.pipeline import Checks, RunContext

DS = "census"
SUMMARY_GEOS = {"united states": "country", "massachusetts": "state", "boston": "city"}
RECONCILE = [  # (topic, measure_key): sum of 22 neighbourhoods vs the Boston row, within 0.5%
    ("age", "total population"),
    ("vacancy_rates", "total housing units"),
    ("vacancy_rates", "vacant units"),
    ("geographic_mobility", "total"),
]
RECONCILE_TOLERANCE = 0.005

CELL_SCHEMA = StructType([
    StructField("sheet_name", StringType()),
    StructField("sheet_index", IntegerType()),
    StructField("row_num", IntegerType()),
    StructField("col_num", IntegerType()),
    StructField("cell_ref", StringType()),
    StructField("value_type", StringType()),
    StructField("value_text", StringType()),
    StructField("value_number", DoubleType()),
    StructField("is_merged_fill", BooleanType()),
])

MEASURE_SCHEMA = StructType([
    StructField("topic", StringType()),
    StructField("sheet_name", StringType()),
    StructField("table_id", StringType()),
    StructField("acs_vintage", StringType()),
    StructField("universe", StringType()),
    StructField("geo_name", StringType()),
    StructField("measure_order", IntegerType()),
    StructField("measure", StringType()),
    StructField("measure_label_raw", StringType()),
    StructField("is_percent", BooleanType()),
    StructField("value", DoubleType()),
    StructField("source_cell", StringType()),
])


def _empty(v):
    return v is None or (isinstance(v, str) and v.strip() == "")


def _typed(v):
    """(value_type, value_text, value_number) for a cell value."""
    if isinstance(v, bool):
        return "boolean", str(v).lower(), None
    if isinstance(v, (int, float)):
        return "number", repr(v), float(v)
    if isinstance(v, (datetime, date)):
        return "date", v.isoformat(), None
    return "string", str(v), None


def _merged_fills(ws):
    """{(row, col): value} for every non-anchor cell inside a merged range."""
    fills = {}
    for rng in ws.merged_cells.ranges:
        top = ws.cell(rng.min_row, rng.min_col).value
        for r in range(rng.min_row, rng.max_row + 1):
            for c in range(rng.min_col, rng.max_col + 1):
                if (r, c) != (rng.min_row, rng.min_col):
                    fills[(r, c)] = top
    return fills


def _cell_rows(wb):
    rows = []
    for si, ws in enumerate(wb.worksheets, start=1):
        for row in ws.iter_rows():
            for cell in row:
                if not _empty(cell.value):
                    rows.append((ws.title, si, cell.row, cell.column, cell.coordinate,
                                 *_typed(cell.value), False))
        for (r, c), v in sorted(_merged_fills(ws).items()):
            if not _empty(v) and _empty(ws.cell(r, c).value):
                rows.append((ws.title, si, r, c, f"{get_column_letter(c)}{r}", *_typed(v), True))
    return rows


def _measure_rows(wb, config, checks: Checks):
    """Apply census_sheet_config + the header-label rule to the in-scope sheets."""
    rows = []
    for cfg in config:
        sheet = cfg["sheet"]
        if sheet not in wb.sheetnames:
            checks.add(DS, f"config_sheet_present.{sheet}", "missing", "present", False)
            continue
        ws = wb[sheet]
        fills = _merged_fills(ws)
        value_at = lambda r, c: ws.cell(r, c).value if not _empty(ws.cell(r, c).value) else fills.get((r, c))
        excluded = {int(x) for x in str(cfg["exclude_value_cols"] or "").split(";") if x.strip()}

        # Header label: join the header rows with ' | ' (2-row merged headers),
        # strip a trailing ':' from each part, and prefix a '%' column with the
        # previous count column's label ("20-34 years | %").
        labels, prev = [], None
        for c in range(cfg["first_value_col"], cfg["last_value_col"] + 1):
            if c in excluded:
                continue
            parts = []
            for r in range(cfg["header_row_top"], cfg["header_row_bottom"] + 1):
                v = value_at(r, c)
                if not _empty(v):
                    p = " ".join(str(v).split()).rstrip(":").strip()
                    if not parts or parts[-1] != p:
                        parts.append(p)
            raw_label = " | ".join(" ".join(str(value_at(r, c) or "").split())
                                   for r in range(cfg["header_row_top"], cfg["header_row_bottom"] + 1)
                                   if not _empty(value_at(r, c)))
            label = " | ".join(parts)
            is_pct = label.startswith("%")
            if is_pct and prev:
                label = f"{prev} | {label}"
            elif not is_pct:
                prev = label
            labels.append((c, label, raw_label, is_pct))
        empty_labels = sum(1 for _, lab, _, _ in labels if not lab)
        checks.zero(DS, f"empty_header_labels.{cfg['topic']}", empty_labels)

        non_numeric = 0
        for r in range(cfg["first_data_row"], cfg["last_data_row"] + 1):
            geo = value_at(r, cfg["name_col"])
            geo = None if _empty(geo) else " ".join(str(geo).split())
            for order, (c, label, raw_label, is_pct) in enumerate(labels, start=1):
                v = ws.cell(r, c).value
                if isinstance(v, str):
                    try:
                        v = float(v.replace(",", "").strip()) if v.strip() else None
                    except ValueError:
                        non_numeric += 1
                        v = None
                elif isinstance(v, bool) or not (v is None or isinstance(v, (int, float))):
                    non_numeric += 1
                    v = None
                rows.append((cfg["topic"], sheet, cfg["table_id"], cfg["acs_vintage"], cfg["universe"],
                             geo, order, label, raw_label, is_pct,
                             None if v is None else float(v), f"{get_column_letter(c)}{r}"))
        checks.zero(DS, f"non_numeric_values.{cfg['topic']}", non_numeric)
        checks.info(DS, f"measures_per_geo.{cfg['topic']}", len(labels))
    return rows


def build(spark: SparkSession, bronze: Bronze, checks: Checks, ctx: RunContext, config: list):
    name = bronze.manifest["files"][0]["name"]
    wb = openpyxl.load_workbook(io.BytesIO(bronze.files[name]), data_only=True, keep_vba=False)
    checks.equal(DS, "sheets_vs_bronze_manifest", len(wb.worksheets), bronze.landed["sheets"])

    # ---- census_cells (lossless)
    cells = spark.createDataFrame(_cell_rows(wb), CELL_SCHEMA)
    cells = with_lineage(cells.withColumn("value_text_trimmed", F.trim("value_text")), bronze, ctx).cache()
    original = cells.filter("NOT is_merged_fill").count()
    checks.equal(DS, "cells_vs_bronze_manifest", original, bronze.landed["non_empty_cells"],
                 "non-empty cells, excluding merged-range fills")
    checks.info(DS, "cells.merged_fills_added", cells.filter("is_merged_fill").count())
    checks.zero(DS, "cells.duplicate_positions",
                cells.count() - cells.select("sheet_name", "row_num", "col_num").distinct().count())

    # ---- census_measures (long)
    m = spark.createDataFrame(_measure_rows(wb, config, checks), MEASURE_SCHEMA)
    geo_key = normalize_key("geo_name")
    level = F.coalesce(*[F.when(geo_key == k, F.lit(v)) for k, v in SUMMARY_GEOS.items()],
                       F.lit("neighborhood"))
    m = m.select(
        "topic", "sheet_name", "table_id", "acs_vintage", "universe",
        "geo_name", geo_key.alias("geo_key"), level.alias("geo_level"),
        "measure_order", "measure", normalize_key("measure").alias("measure_key"),
        "measure_label_raw", "is_percent", "value", "source_cell")
    measures = with_lineage(m, bronze, ctx).cache()
    _checks(measures, config, checks)
    return {"census_cells": cells, "census_measures": measures}


def _checks(m: DataFrame, config, checks: Checks):
    n = m.count()
    per_topic = {r.topic: (r.geos, r.measures) for r in
                 m.groupBy("topic").agg(F.countDistinct("geo_key").alias("geos"),
                                        F.countDistinct("measure_key").alias("measures")).collect()}
    expected = sum(g * k for g, k in per_topic.values())
    checks.equal(DS, "measures.rows_vs_geos_x_measures", n, expected)
    checks.info(DS, "measures.rows", n, "profile simulation: 1,450")
    checks.equal(DS, "measures.topics", len(per_topic), len(config))
    checks.zero(DS, "measures.duplicate_keys",
                n - m.select("topic", "geo_key", "measure_key").distinct().count(),
                "key = (topic, geo_key, measure_key)")
    checks.zero(DS, "measures.null_geo_names", m.filter("geo_name IS NULL").count())
    checks.info(DS, "measures.null_values", m.filter("value IS NULL").count())

    geo_sets = {r.topic: set(r.geos) for r in
                m.groupBy("topic").agg(F.collect_set("geo_key").alias("geos")).collect()}
    first = next(iter(geo_sets.values()))
    checks.add(DS, "measures.same_geographies_on_every_sheet",
               all(s == first for s in geo_sets.values()), True,
               all(s == first for s in geo_sets.values()))
    levels = {r.geo_level: r.n for r in
              m.groupBy("geo_level").agg(F.countDistinct("geo_key").alias("n")).collect()}
    checks.equal(DS, "measures.neighborhood_geographies", levels.get("neighborhood"), 22)
    checks.equal(DS, "measures.summary_geographies",
                 sum(levels.get(v, 0) for v in SUMMARY_GEOS.values()), 3)
    pct_out = m.filter("is_percent AND (value < 0 OR value > 1)").count()
    checks.zero(DS, "measures.percent_outside_0_1", pct_out, "shares are fractions, not 0-100")

    for topic, mkey in RECONCILE:
        rows = (m.filter((F.col("topic") == topic) & (F.col("measure_key") == mkey))
                 .groupBy("geo_level").agg(F.sum("value").alias("v")).collect())
        got = {r.geo_level: r.v for r in rows}
        if "city" not in got or "neighborhood" not in got:
            checks.add(DS, f"reconcile.{topic}.{mkey}", "measure not found", "present", False)
            continue
        diff = (got["neighborhood"] - got["city"]) / got["city"]
        checks.add(DS, f"reconcile.{topic}.{normalize_key_py(mkey).replace(' ', '_')}",
                   f"{got['neighborhood']:,.0f} vs Boston {got['city']:,.0f} ({diff:+.2%})",
                   f"within ±{RECONCILE_TOLERANCE:.1%}", abs(diff) <= RECONCILE_TOLERANCE)
