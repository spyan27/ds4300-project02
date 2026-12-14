# Source profile (Phase 0)

Profiled 2026-12-10 from the files in `data/`. This document records how each
source is laid out and which rules the loaders and cleaning jobs must follow.
It is the Phase 0 plan. For what was built, see [silver-layer.md](silver-layer.md)
(Step 4 cleaning, PySpark). dbt and Sedona were considered at this stage and not adopted.
Two seeds come out of this profiling:

- `seeds/census_sheet_config.csv`: where each census table sits in the workbook
- `seeds/neighbourhood_crosswalk.csv`: Airbnb neighbourhood → census neighborhood

| File | Source | Size | Snapshot / vintage |
|---|---|---|---|
| `data/listings.csv` | Inside Airbnb, Boston, *summary* listings | 4,368 listings, 19 cols | **snapshot date unconfirmed** (latest `last_review` is 2026-09-19, so likely late Sep 2026) |
| `data/neighbourhoods.geojson` | Inside Airbnb, Boston | 26 features | same snapshot |
| `data/2015-2019_neighborhood_tables_2021.12.21.xlsm` | BPDA / Analyze Boston "Neighborhood Demographics" | 23 sheets | ACS 2015-2019 5-year (one sheet is 2014-2018, see below) |

---

## 1. `listings.csv`

**Columns** (all present, in this order):
`id, name, host_id, host_profile_id, host_name, neighbourhood_group, neighbourhood,
latitude, longitude, room_type, price, minimum_nights, number_of_reviews, last_review,
reviews_per_month, calculated_host_listings_count, availability_365,
number_of_reviews_ltm, license`

Note: `host_profile_id` is newer than most published Inside Airbnb schemas. If an
older snapshot is loaded later, the raw schema must allow the column to be missing.

**Parsing**
- 7 `name` values contain embedded newlines, so read with
  `multiLine=true, escape='"'`.
- `id`, `host_id` and `host_profile_id` are 19-digit integers (max ≈ 1.78e18).
  They fit in `bigint`, but **must never pass through a float/double** (for example
  pandas with NaN, or JSON in JS), which corrupts the low digits. In raw, read them
  as `string` or `long`, never `double`.
- `latitude`/`longitude` have up to 15 decimals; use `double`.

**Data quality: values the staging models must handle**

| Column | Issue | Count | Staging rule |
|---|---|---|---|
| `neighbourhood_group` | always empty | 4,368 / 4,368 | drop |
| `price` | blank | 882 (20.2%) | `NULL`; keep the listing, exclude it from price metrics |
| `price` | already plain numeric (no `$`/`,` in this snapshot) | n/a | still strip `[$,]` defensively before the cast |
| `price` | range 30 – 4,815, median 253 | n/a | flag `> 2,000` as a possible outlier; don't drop |
| `minimum_nights` | blank | 39 | `NULL` |
| `minimum_nights` | ≥ 30 nights (mid/long-term) | 913 | `is_short_term = minimum_nights < 30` (threshold is a project decision) |
| `last_review`, `reviews_per_month` | blank (never reviewed) | 789 each | `NULL`; `reviews_per_month` is **not** 0-filled in raw |
| `license` | blank | 1,212 | `license_status = 'missing'` |
| `license` | inconsistent case/format: `STR-`, `str-`, `Str-`, `StR-`, `STR` with no dash | 2,484 + 86 | normalize to `upper`, then insert the dash → `STR-######` |
| `license` | `Exempt: …` (hotel/motel 348, institutional/business 119, hospital contracts 78) | 545 | `license_status = 'exempt'`, `exempt_reason` from text |
| `license` | `LB-######` (37), `Approved by government` (3), one `C##########` | 41 | `license_status = 'other'` |
| `availability_365` | `0` | 483 | likely inactive; flag `is_inactive` |
| `calculated_host_listings_count` | > 1 | 3,472 (79%) | `is_multi_listing_host` |

`room_type`: Entire home/apt 3,000 · Private room 1,278 · Hotel room 85 · Shared room 5.
No duplicate `id`s.

## 2. `neighbourhoods.geojson`

- 26 `MultiPolygon` features, with properties `neighbourhood` and `neighbourhood_group` (empty).
- The 25 listing neighbourhood values all match a polygon name exactly. **Harbor Islands**
  has a polygon but no listings.
- **4 geometries are invalid** (self-intersections): East Boston, Beacon Hill,
  Downtown, Hyde Park. Repair them with shapely `make_valid`
  before any spatial predicate.
- **Point-in-polygon check:** every one of the 4,368 listing points falls in exactly
  one polygon, and that polygon equals the listing's `neighbourhood` in **100%** of
  cases. So the **name join is reliable**; PIP serves only as a check
  (agreement ≥ 99%), and as a fallback if a future snapshot has blank names.

## 3. Census workbook (`.xlsm`)

### Safety
The file contains a VBA project (`xl/vbaProject.bin`). Read it **only** with
`openpyxl.load_workbook(path, data_only=True, keep_vba=False)`: macros are never
executed or carried forward. All formula cells have cached values, so
`data_only=True` returns numbers, never `None`.

### Common layout (every sheet)
```
row 1          sheet title (A1)
row 2          (sometimes) analyst scratch sums. IGNORE
row 3 [, 4]    header: 1 row, or 2 rows with merged parent cells
next 25 rows   United States, Massachusetts, Boston, then 22 neighborhoods (col A)
+2 rows        footer: "Source: …", "Table Name: …", "Table ID: …", "Universe: …", optional "Note: …"
```
- Column A = geography name. **Trailing spaces vary by sheet** (`'Back Bay '`), so always `trim()`.
- Columns B… alternate a count with a `%` column. Percentages are fractions (0–1), not 0–100.
- The 25 geographies are identical on all 23 sheets after trimming.

**The 22 census neighborhoods:** Allston, Back Bay, Beacon Hill, Brighton,
Charlestown, Dorchester, Downtown, East Boston, Fenway, Hyde Park, Jamaica Plain,
Longwood, Mattapan, Mission Hill, North End, Roslindale, Roxbury, South Boston,
South Boston Waterfront, South End, West End, West Roxbury.

### Sheets in scope

`census_sheet_config.csv` lists only these four sheets. The other 19 are out of
scope. The ingest step still lands every cell (lossless raw), but staging models only
the sheets listed in the config.

| Sheet | Table ID | Header | Data rows | Value cols | Measures |
|---|---|---|---|---|---|
| Age | B01001 | row 3 | 4–28 | B–O | 14 |
| Household Income | B19001 | row 3 | 4–28 | B–S | 18 |
| Geographic Mobility | B07003 | row 3 | 4–28 | B–L | 11 |
| Vacancy Rates | B25004 | row 3 | 4–28 | B–P | 15 |

All four are ACS 2015-2019, have a single header row, no merged cells, no side
tables, and no non-numeric values. Quirks to handle:

| Sheet | Quirk | Handling |
|---|---|---|
| Age | Row 2 holds analyst scratch formulas (`=SUM(D7,D10)`) above the header | header = row 3 only; row 2 is ignored |
| Household Income | `%` columns rounded to 3 decimals | recompute shares from counts if precision matters |
| Geographic Mobility, Vacancy Rates | Labels end in `:` (`Total:`, `Total Housing Units:`) | strip a trailing `:` from labels in staging |
| Household Income, Vacancy Rates | footer `Note:` lines | stored in config `note` |

### Header-label rule (validated)
For each value column, take the header cell in `header_row_top..header_row_bottom`
and join the parts with ` | `. If the label starts with `%`, prefix it with the
**previous column's label**. Examples: `20-34 years | %`,
`Moved from different state: | %`. The rule also handles 2-row merged headers, in
case more sheets are added later.

A pandas simulation of the long census table (`staging.census_measures`) over these four sheets produced
**1,450 measure rows** (25 geographies × 58 measures), with 0 empty labels,
0 duplicate (topic, geo, measure) keys, and 0 non-numeric values.

### Reconciliation checks (implemented as Step 4 checks)
| Check | Result |
|---|---|
| Σ 22 neighborhoods `age / Total Population` vs Boston row | 683,855 vs 684,379 (−0.08%) |
| Σ 22 neighborhoods `vacancy_rates / Total Housing Units` vs Boston row | 294,406 vs 294,418 |
| Σ 22 neighborhoods `vacancy_rates / Vacant Units` vs Boston row | 24,896 vs 24,896 |
| Σ 22 neighborhoods `geographic_mobility / Total` vs Boston row | 676,246 vs 676,770 (−0.08%) |
| Boston median household income | $71,259 |

Use a tolerance of ±0.5% for the sum-vs-Boston tests. The small gap is consistent
with areas (e.g. Harbor Islands) that are in the city but in no neighborhood.

### Measures used for short-term-rental analysis
| Topic | Measure label | Use |
|---|---|---|
| `age` | `Total Population` | listings per 1,000 residents |
| `age` | `20-34 years \| %`, `Median Age` | age profile |
| `vacancy_rates` | `Total Housing Units` | listings per 1,000 housing units |
| `vacancy_rates` | `Vacant Units`, `Other vacant`, `For seasonal, recreational, or occasional use` | the `Other vacant` footnote says it includes units used for short-term rental |
| `household_income` | `Median Income`, income-bracket shares | income context |
| `geographic_mobility` | `Same house 1 year ago: \| %`, `Moved …` shares | resident turnover |

Housing Tenure (renter share) is not in scope. The housing-unit denominator comes
from Vacancy Rates instead, which has the same `Total Housing Units` value
(294,418 for Boston).

## 4. Crosswalk (`neighbourhood_crosswalk.csv`)

25 Airbnb neighbourhoods (+ Harbor Islands polygon) → 22 census neighborhoods.

| Type | Airbnb → Census |
|---|---|
| exact (21) | same name |
| renamed (1) | Longwood Medical Area → Longwood |
| merged (3) | Chinatown, Leather District → **Downtown**; Bay Village → **South End** |
| unmapped (1) | Harbor Islands → none (no listings, no census row) |

The merged mappings follow how BPDA's ACS tables group neighborhoods: Downtown
includes Chinatown and Leather District, and South End includes Bay Village.
Listings in those areas must be rolled up to the census neighborhood before the
census join:

| Census neighborhood | Airbnb neighbourhoods rolled up | Listings |
|---|---|---|
| Downtown | Downtown 443 + Chinatown 49 + Leather District 4 | 496 |
| South End | South End 282 + Bay Village 104 | 386 |

**Open item:** this grouping came from guidance, not from a BPDA document checked
in this project. Confirm it against BPDA's census-tract-to-neighborhood definitions
before publishing results.

Because of the many-to-one mappings, **marts that join to census data must use the
census-neighborhood grain** (22 rows), aggregating listings through the crosswalk.

## 5. Implications for Phases 2–4

- **Ingest:** keep the cells extraction exactly as profiled. Write
  `(sheet, row_num, col_num, value)` for every non-empty cell, copy merged values
  across their range, and use `keep_vba=False, data_only=True`. Expect 9,086 cells
  across all 23 sheets; the config decides which sheets staging uses.
- **Raw listings schema:** keep `price`, `last_review` and `license` as strings,
  and the IDs as `long`.
- **Geometry:** call `make_valid` on the polygons.
- **Checks to add:** crosswalk covers every listing neighbourhood; census geos =
  the 22 crosswalk targets + 3 summary rows; no duplicate measure keys; population
  and housing-unit sums within ±0.5% of Boston (all done in Step 4); PIP agreement ≥ 99%
  (planned for Step 5).
