# Silver layer (Step 4: cleaning)

The `transform` job reads the bronze files in `s3://landing/raw/`, cleans them, and writes
Iceberg tables to the Glue database `staging` (`s3://warehouse/staging/`).

```bash
docker compose run --rm --no-deps transform
# log ends with "done: 8 silver table(s) written, 72 check(s) passed, 0 failed"
```

- Code: [jobs/clean/](../jobs/clean/). `run_all.py` is the entry point, with one module per dataset.
  Run plumbing (checks, table writes, run summary) and key normalization are shared with later steps
  in [jobs/lib/](../jobs/lib/).
- Engine: PySpark, `spark-submit` in a one-shot container built from the Spark image.
- Output: the 8 tables below, plus `staging.dq_clean_checks` (every check result) and
  [silver-summary.json](silver-summary.json) (bronze inputs, table counts, checks).
- Options: `BRONZE_DATE=YYYY-MM-DD` pins a bronze folder. By default the job reads the newest folder that has a `_manifest.json`.
- Takes about 40 s on a warm container.

## Why PySpark, not dbt

The Floci reference ([floci-lakehouse-config-reference.md](floci-lakehouse-config-reference.md))
recommends dbt-spark for ELT but says "Spark SQL scripts also work" (§10), and its job convention is
`spark-submit /home/iceberg/jobs/<job>.py` (§8). PySpark was chosen because two of the three
datasets need Python anyway: Spark cannot read the `.xlsm`, and polygon repair and area need
shapely/pyproj. dbt would have covered only part of the work and added a dependency (Thrift server or
`session` adapter). The job follows the same one-shot pattern as `loadgen` and `extract`: it runs, checks, and exits.
The seeds (hand-curated CSVs in `seeds/`) are loaded by Spark.

## How a run works

1. **Pick the input.** For each dataset, find the newest `raw/<dataset>/<date>/` folder that has a
   `_manifest.json` (the Step 3 commit marker). Check each file's size and SHA-256 against the manifest.
2. **Build every table in memory** and run all checks (pass / fail / info).
3. **If any check fails**, write `silver-summary.json` with `status: failed`, exit 1, and **write no tables**.
   The previous tables stay as they are. (Tested: deleting a crosswalk row → 2 failures, exit 1,
   no new snapshot.)
4. **Otherwise**, create or replace each table (`writeTo(...).createOrReplace()`, one data file each),
   read each one back from the catalog, and check that the row count matches.

**Rerun safety:** each run replaces the table contents, so rows are never duplicated. The previous contents
remain as an older Iceberg snapshot. (Tested: 3 runs → 3 snapshots per table, current record count unchanged.)

## Tables

Every table except the seeds carries lineage columns: `_bronze_load_date`, `_bronze_run_id`,
`_clean_run_id`, `_cleaned_at`.

| Table | Grain (one row = …) | Rows | Key |
|---|---|---|---|
| `staging.listings` | one Airbnb listing | 4,368 | `listing_id` |
| `staging.neighbourhoods` | one Inside Airbnb neighbourhood polygon | 26 | `neighbourhood_key` |
| `staging.neighbourhood_rings` | one ring of one polygon of a neighbourhood (child) | 44 | `neighbourhood_key, polygon_idx, ring_idx` |
| `staging.neighbourhood_points` | one vertex of one ring (grandchild) | 32,295 | `… , point_idx` |
| `staging.census_cells` | one non-empty workbook cell (all 23 sheets), or one merged-range fill | 9,086 | `sheet_name, row_num, col_num` |
| `staging.census_measures` | one (topic, geography, measure) from the 4 in-scope sheets | 1,450 | `topic, geo_key, measure_key` |
| `staging.neighbourhood_crosswalk` | one Airbnb neighbourhood → census neighborhood (seed) | 26 | `airbnb_neighbourhood_key` |
| `staging.census_sheet_config` | one in-scope census sheet (seed) | 4 | `sheet` |

### `staging.listings`

Read as all-string CSV with an explicit schema taken from the header (`enforceSchema=false`,
`multiLine`, `FAILFAST`), then each column is cast explicitly. The cast check counts values that were
non-NULL before the cast and NULL after; it must be 0 for every column.

| Column(s) | Type | Rule |
|---|---|---|
| `listing_id`, `host_id`, `host_profile_id` | bigint | cast straight from string, never through a double (19-digit IDs) |
| `listing_name`, `host_name`, `neighbourhood`, `room_type` | string | trimmed; blank → NULL; whitespace runs in names (7 embedded newlines) → one space |
| `latitude`, `longitude`, `reviews_per_month` | double | |
| `price` | decimal(10,2) | strip `[$,]` first; blank → NULL (882) |
| `minimum_nights`, `number_of_reviews`, `calculated_host_listings_count`, `availability_365`, `number_of_reviews_ltm` | int | |
| `last_review` | date | `yyyy-MM-dd` |
| `neighbourhood_group` | dropped | always empty (checked) |
| `neighbourhood_key` | string | `normalize_key(neighbourhood)` |
| `license_raw` | string | source value, trimmed |
| `license_status` | string | `missing` / `exempt` / `str` / `other` |
| `license_normalized` | string | `str`: upper case, dash inserted, leading zeros restored → `STR-######`; `exempt` → `EXEMPT`; `other` → upper case |
| `license_exempt_reason` | string | `hotel_motel` / `furnished_institutional_business` / `hospital_contract` |
| `is_short_term` | boolean | `minimum_nights < 30` (NULL when `minimum_nights` is NULL) |
| `is_inactive`, `is_multi_listing_host`, `has_price`, `is_price_outlier`, `has_reviews`, `is_out_of_bounds` | boolean | `availability_365 = 0`; `calculated_host_listings_count > 1`; price present; `price > 2000`; `number_of_reviews > 0`; outside 42.20–42.45 N, 71.20–70.90 W |
| `is_exact_duplicate`, `exact_dup_of_listing_id`, `is_duplicate_copy` | boolean / bigint | see Duplicates |
| `is_possible_duplicate`, `possible_dup_group_id`, `possible_dup_group_size` | boolean / bigint / int | see Duplicates |

### `staging.neighbourhoods` and its child tables

The NDJSON is read with an explicit nested schema. The nested structs are flattened into columns
(`properties.neighbourhood` → `neighbourhood`, `geometry.type` → `geometry_type`), and the
three array levels of a MultiPolygon (polygons → rings → points) are exploded with `posexplode`
into `neighbourhood_rings` and `neighbourhood_points`, keeping each array position as an index column.

Geometry (driver-side, shapely + pyproj; 26 rows):

- `geometry_was_valid`, `geometry_invalid_reason`: 4 invalid polygons (Beacon Hill, Downtown, East Boston, Hyde Park).
  All four have single-point self-intersections.
- `geometry_wkt`: the repaired geometry (`make_valid`, polygonal parts only), 6 decimals.
- `area_km2`, computed in EPSG:26986 (NAD83 / Massachusetts Mainland, metres). Repair changed no area by more
  than a rounding error. Total 126.69 km².
- `centroid_latitude`, `centroid_longitude`; `polygon_count`, `hole_count`, `point_count`.
- `geometry_geojson`: the original geometry as a JSON string (lossless).

### `staging.census_cells` and `staging.census_measures`

The workbook is opened with `openpyxl.load_workbook(data_only=True, keep_vba=False)`, so cached values
are read and macros are never loaded or run.

- `census_cells` keeps every non-empty cell (`value_type`, `value_text`, `value_number`) plus, flagged
  `is_merged_fill = true`, a copy of each merged range's value in its other cells: 9,031 cells + 55 fills = 9,086.
- `census_measures` reads only the sheets in `census_sheet_config` (Age, Geographic Mobility,
  Household Income, Vacancy Rates). Header labels: the header rows are joined with ` | `, a trailing `:`
  is stripped from each part, and a `%` column is prefixed with the previous count column's label
  (`20-34 years | %`). `geo_key` = normalized geography name (fixes trailing spaces like `'Back Bay '`);
  `geo_level` = `country` / `state` / `city` / `neighborhood`. `value` is double; percentages stay fractions (0–1).

## Join-key normalization

One function, `normalize_key` in [jobs/lib/keys.py](../jobs/lib/keys.py), builds every key:
fold diacritics (é → e, via a Spark `translate` table built from `unicodedata`) → collapse whitespace
→ trim → drop a trailing `:` → lower case.

| Key | Built from | Fixes seen in this data |
|---|---|---|
| `listings.neighbourhood_key` | `neighbourhood` | none needed (checked) |
| `neighbourhoods.neighbourhood_key` | `properties.neighbourhood` | none needed |
| `census_measures.geo_key` | sheet column A | trailing spaces vary by sheet |
| `census_measures.measure_key` | header label | trailing `:` (`Total:`, `Total Housing Units:`) |
| `neighbourhood_crosswalk.airbnb_neighbourhood_key`, `census_neighborhood_key` | seed | none needed |

- **Diacritics:** none in this snapshot, but handled so a future snapshot with accented names joins.
- **Leading zeros:** not applicable to any join key, since there are no ZIP or FIPS codes. The one padded code,
  the STR license number, is restored to 6 digits.

**Coverage (all pass):** every listing neighbourhood is in the crosswalk and has a polygon; every
polygon is in the crosswalk; every crosswalk census target is a census neighborhood, and every
census neighborhood is a crosswalk target. Harbor Islands has a polygon but no listings (info).

## Duplicates: flagged, not removed

| Dataset | Rule | Groups | Rows flagged | Removed |
|---|---|---|---|---|
| listings | same `listing_id` | 0 | 0 | 0 |
| listings | **exact**: every attribute equal except `listing_id` | 1 | 2 (1 copy: `is_duplicate_copy`) | 0 |
| listings | **possible**: same host, room type and name, location equal to 3 decimals (~100 m) | 59 | 168 | 0 |
| neighbourhoods | same `neighbourhood_key` | 0 | 0 | 0 |
| census_measures | same (topic, geo_key, measure_key) | 0 | 0 | 0 |
| census_cells | same (sheet, row, col) | 0 | 0 | 0 |

Why flag rather than remove, given the business questions:

- Q1 ranks short-term listings by reviews. Only 38 of the 168 possible-duplicate rows (18 groups) are
  short-term, and none of the exact duplicates are.
- Most possible duplicates are operators with several identical units in one building (group sizes 2–8).
  Those are real, separately bookable units, so deleting them would undercount supply in Q2.
- The one exact pair is two inactive, long-term, never-reviewed "Blueground" listings, which Q1's short-term filter
  already excludes. Step 5 can drop `is_duplicate_copy` rows and report Q1 with and without possible duplicates.

## Checks

To check the output independently, run [notebooks/step4_checks.ipynb](../notebooks/step4_checks.ipynb)
in JupyterLab (Run All). It has 63 PASS/FAIL checks, one section per spec item, and raises an error if any fail.

All 124 results are in `staging.dq_clean_checks` and `silver-summary.json`. The run fails when:
row counts differ from the bronze manifest; any cast fails; an ID or key is NULL or duplicated; a room
type is unknown; availability is outside 0–365 or a price is ≤ 0; the GeoJSON child tables do not add back up to the source arrays;
a census label is empty, a value is non-numeric, or the 22 neighborhoods do not sum to the
Boston row within ±0.5% (population, housing units, vacant units, mobility universe); a join key is
not covered; or a table read back from the catalog has a different row count.
