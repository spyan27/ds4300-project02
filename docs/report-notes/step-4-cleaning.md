# Step 4: Data cleaning — report notes

Sources: [../silver-layer.md](../silver-layer.md), [../silver-summary.json](../silver-summary.json),
[../../jobs/clean/](../../jobs/clean/). Built and run 2026-12-13/14 (UTC), bronze load date 2026-12-14.

## What was built

- PySpark job `jobs/clean/` (`run_all.py` plus one module per dataset), run as the one-shot `transform`
  service (Spark image; runs in `docker compose up` after `extract`, or on its own with):
  ```bash
  docker compose run --rm --no-deps transform
  # log ends with "done: 8 silver table(s) written, 72 check(s) passed, 0 failed"
  ```
- Reads the latest complete bronze folder per dataset (SHA-256 checked against `_manifest.json`).
- Writes 8 Iceberg tables to Glue database `staging`, plus `staging.dq_clean_checks` and
  `docs/silver-summary.json`.
- Spark image gained `openpyxl`, `shapely`, `pyproj`. `jobs/` is also mounted in `spark-iceberg` for notebooks.

## Decisions and why

- **PySpark instead of dbt.** The Floci reference allows Spark scripts (§10) and its job convention is
  `spark-submit` (§8). Two of three datasets need Python anyway: Spark can't read `.xlsm`, and polygon repair
  and area need shapely. The job runs as a one-shot container, like `loadgen` and `extract`.
- **Check everything, then write.** If any check fails, the job writes no tables and exits 1, so a bad
  run never replaces good tables. The same commit-last idea as the bronze manifest.
- **`createOrReplace` for rerun safety.** No duplicate rows; old contents kept as Iceberg snapshots.
- **All-string read, then explicit casts with a failure count.** Nothing is inferred; the 19-digit IDs never pass
  through a double (Athena returns max id `1777541222885470638` exactly).
- **Flag duplicates, don't remove** (reasoning under Numbers).
- **Child tables for the GeoJSON arrays**: `neighbourhood_rings` (polygon and ring levels) and
  `neighbourhood_points` (vertex level), with array positions kept as index columns.
- **Census in long format** (`topic, geo, measure, value`): one shape for all four sheets. Step 5 pivots only the
  measures it needs. Every cell of all 23 sheets is kept in `census_cells` so nothing is lost.
- **No Python UDFs.** Diacritic folding is a native Spark `translate` table built from `unicodedata`, so it
  runs on executors without shipping code.
- **Small-data tuning**: `shuffle.partitions=8`, one data file per table. The first run had written 200 files
  for `listings` and took about 4 min; it now takes about 40 s.

## Numbers

**Row counts, bronze → silver**

| Dataset | Bronze (manifest) | Silver table | Rows | Note |
|---|---|---|---|---|
| listings | 4,368 rows | `staging.listings` | 4,368 | none removed |
| neighbourhoods | 26 docs | `staging.neighbourhoods` | 26 | |
| | | `staging.neighbourhood_rings` | 44 | 43 polygons, 1 hole (South Boston) |
| | | `staging.neighbourhood_points` | 32,295 | equals source array sizes |
| census | 9,031 non-empty cells, 23 sheets | `staging.census_cells` | 9,086 | + 55 merged-range fills |
| | | `staging.census_measures` | 1,450 | 25 geos × 58 measures (14 + 11 + 18 + 15) |
| seeds | — | `neighbourhood_crosswalk` / `census_sheet_config` | 26 / 4 | |

**Types:** 0 cast failures across 13 typed listing columns.

**Listings cleaning**

| Item | Count |
|---|---|
| price NULL (blank) | 882 |
| minimum_nights NULL | 39 |
| last_review / reviews_per_month NULL (never reviewed) | 789 / 789 |
| `is_short_term` (min nights < 30) | 3,416 |
| `is_inactive` (availability 0) | 483 |
| `is_multi_listing_host` | 3,472 |
| `is_price_outlier` (> $2,000) | 6 |
| License `str` / `exempt` / `missing` / `other` | 2,570 / 545 / 1,212 / 41 |
| STR licenses reformatted (e.g. `str-613765`, `STR443370` → `STR-######`) | 86 |
| Exempt: hotel/motel · institutional/business · hospital | 348 · 119 · 78 |
| `neighbourhood_group` dropped (always empty) | 4,368 / 4,368 |

**Duplicates: flagged, 0 removed**

| Rule | Groups | Rows flagged | Short-term rows |
|---|---|---|---|
| same `listing_id` | 0 | 0 | — |
| exact (all attributes except id) | 1 | 2 (1 marked `is_duplicate_copy`) | 0 |
| possible (same host + room type + name, ~100 m) | 59 | 168 | 38 (18 groups) |
| neighbourhoods / census measures / census cells key duplicates | 0 | 0 | — |

Why flag: Q1 compares short-term listings, and only 38 possible-duplicate rows fall in that population.
Most groups are multi-unit operators with several identical, separately bookable units (group sizes 2–8),
so deleting them would undercount supply for Q2. The exact pair is two inactive, long-term, unreviewed
Blueground listings, which Q1's filter already excludes.

**Geometry:** 4 invalid polygons (Beacon Hill, Downtown, East Boston, Hyde Park; single-point self-intersections),
repaired with `make_valid`; area change < 1 m² each. Total area 126.69 km² (EPSG:26986). Largest: Dorchester 18.87 km²;
smallest: Leather District 0.063 km².

**Census reconciliation (Σ 22 neighborhoods vs Boston row, tolerance ±0.5%)**

| Measure | Neighborhoods | Boston | Diff |
|---|---|---|---|
| Total population | 683,855 | 684,379 | −0.08% |
| Total housing units | 294,406 | 294,418 | −0.00% |
| Vacant units | 24,896 | 24,896 | 0 |
| Mobility universe (Total) | 676,246 | 676,770 | −0.08% |

**Key coverage:** 25/25 listing neighbourhoods in the crosswalk and with a polygon; 22/22 census neighborhoods are
crosswalk targets and vice versa; Harbor Islands has a polygon only.

**Run:** about 40 s warm (first run with cold caches about 4 min before tuning). 124 check results: 72 pass, 52 info, 0 fail.

## Evidence

- Log: `done: 8 silver table(s) written, 72 check(s) passed, 0 failed` (run `d3969ed2`).
- [notebooks/step4_checks.ipynb](../../notebooks/step4_checks.ipynb): 63 independent checks (one section per
  spec item, Spark SQL + PyIceberg + Athena), all PASS. Its tables (bronze → silver counts, child-table
  reconciliation, duplicate groups, census reconciliation, Iceberg snapshots) are ready for slides.
- `docs/silver-summary.json`: bronze inputs (load date, run id, SHA-256), table counts, every check.
- Athena: `SELECT count(*)` on `staging.listings` / `neighbourhoods` / `neighbourhood_points` /
  `census_measures` / `census_cells` → 4,368 / 26 / 32,295 / 1,450 / 9,086.
- Rerun safety: 3 runs → PyIceberg shows 3 snapshots per table, current `total-records` unchanged, 1 data file.
- Failure path: a crosswalk with Bay Village removed → 2 FAILs (`listing_neighbourhoods_missing_from_crosswalk`,
  `polygons_missing_from_crosswalk`), exit 1, "no tables were written", snapshot count unchanged.

## Spec checklist

- [x] Read the raw files in S3 with Spark (`s3a://landing/raw/...`; census bytes from S3, parsed with openpyxl,
      then a Spark DataFrame).
- [x] Explicit data types for all attributes (all-string read + explicit casts, explicit schemas everywhere; 0 cast failures).
- [x] Flatten nested JSON into columns; explode arrays into child tables (`neighbourhood_rings`, `neighbourhood_points`).
- [x] Normalize join keys: trim, case, diacritics (`normalize_key`); leading zeros not applicable to join keys
      (restored for STR license numbers).
- [x] Duplicates checked; flagged (not removed) based on the business questions; counts documented.
- [x] Each cleaned dataset written as an Iceberg table (`staging.*`).

## Slide ideas

- "Bronze → Silver" table: rows per dataset with the 9,031 → 9,086 census note.
- One cleaning rule per dataset with a before/after: `str-613765` → `STR-613765`; `'Back Bay '` → `back bay`;
  nested GeoJSON → 3 tables (parent / rings / points) diagram.
- Duplicates slide: the three tiers, counts, and "flag, don't drop", with the Blueground example.
- Data-quality gate: "124 checks, run fails closed: nothing is written if any check fails".
- Census reconciliation table (neighborhood sums vs Boston).

## Issues and open questions

- Resolved in Step 6: `transform` now runs as part of `docker compose up`, chained
  loadgen → extract → transform with `depends_on: service_completed_successfully` (see step-6-validation.md).
- Neighbourhood polygon areas (126.69 km² total) are taken as published by Inside Airbnb and may include
  some water. Fine for relative density in Q2, but mention it.
- The crosswalk merges (Chinatown/Leather District → Downtown, Bay Village → South End) are still unconfirmed
  against a BPDA document (carried over from Step 1).
- Step 5 decides whether Q1 excludes `is_duplicate_copy` and possible duplicates (recommend: exclude copies,
  report with and without possible duplicates as a sensitivity check).
