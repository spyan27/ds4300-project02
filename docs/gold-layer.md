# Gold layer (Step 5: integration)

The `integrate` job joins the three cleaned datasets on their normalized keys and writes curated Iceberg
tables to the Glue database `marts` (`s3://warehouse/marts/`).

```bash
docker compose run --rm --no-deps integrate
# log ends with "done: 4 curated table(s) written, N check(s) passed, 0 failed"
```

- Code: [jobs/integrate/](../jobs/integrate/). `run_all.py` is the entry point. `joins.py` audits the joins and runs the
  point-in-polygon check. `curated.py` builds the tables. Run plumbing and checks come from [jobs/lib/](../jobs/lib/).
- Engine: PySpark, `spark-submit` in a one-shot container built from the Spark image. It runs after `transform`.
- Output: the 4 tables below, plus `marts.dq_integrate_checks` (every check result) and
  [gold-summary.json](gold-summary.json) (inputs, Q1 cutoffs, join audit, table counts, checks).
- Independent checks: [notebooks/step5_checks.ipynb](../notebooks/step5_checks.ipynb).

## How a run works

The steps are the same as in Step 4:

1. Read `staging.listings`, `neighbourhoods`, `census_measures` and `neighbourhood_crosswalk`. Check that they all come from
   the same cleaning run (`_clean_run_id`).
2. Pivot the census measures the questions need into one row per geography.
3. Audit every join from both sides, and run point-in-polygon.
4. Build the curated tables and run all checks.
5. **If any check fails**, write `gold-summary.json` with `status: failed`, exit 1, and **write no tables**.
   Otherwise create or replace each table, read it back from the catalog, and check the row counts.

Rerun safety is also the same as in Step 4: `createOrReplace`, so no duplicate rows, and the old contents stay as an Iceberg snapshot.

## The joins

```
staging.listings ──neighbourhood_key──► staging.neighbourhoods        (Airbnb polygon: area, geometry)
        │                                        │
        └──── neighbourhood_key = airbnb_neighbourhood_key ────► staging.neighbourhood_crosswalk
                                                                     │  (25 Airbnb names → 22 census names)
                                         census_neighborhood_key = geo_key
                                                                     ▼
                                                        staging.census_measures (pivoted wide)
```

Every key is built by the same `normalize_key` function in Step 4, so the joins are plain equality joins.

**Join audit (`marts.join_audit`).** For each of the 5 joins, the audit has one row per side. Each row gives the
rows on that side, the rows that found a partner, the rows that did not, the unmatched key values, and the
hypothesized reason. Every unmatched key must have a documented reason in `jobs/integrate/joins.py` (`ALLOWED`).
An unexplained one fails the run, because it means the data changed in a way nobody has explained yet.

| # | Join | Left side unmatched | Right side unmatched | Hypothesized reason |
|---|---|---|---|---|
| 1 | listings → polygons | none | Harbor Islands polygon | park islands with no residential housing, so no listings |
| 2 | listings → crosswalk | none | Harbor Islands row | same |
| 3 | polygons → crosswalk | none | none | |
| 4 | crosswalk → census geographies | Harbor Islands (NULL target) | Boston, Massachusetts, United States | no census neighborhood for the islands; the other three are summary rows (city, state, country), not neighborhoods |
| 5 | listings → census neighborhoods (end to end) | none | none | |

The exact counts for each run are in `marts.join_audit` and [gold-summary.json](gold-summary.json).

**Many-to-one roll-ups (not failures).** Chinatown, Leather District and Downtown → census Downtown. Bay Village and South
End → census South End. Longwood Medical Area is renamed to Longwood. Listings are rolled up through the crosswalk, and
census values are attached to listings, never summed across them.

**Point-in-polygon.** As a check on the name join, each listing's coordinates are tested against the repaired
polygons (shapely STRtree). The run fails if fewer than 99% of listings fall inside the polygon of the neighbourhood
they name. Mismatches are expected near boundaries, because Inside Airbnb moves each point up to about 150 m for host privacy.
The result is stored per listing (`pip_neighbourhood_key`, `pip_matches_neighbourhood`), but the joins use the name.

## Tables

Every table carries `_clean_run_id` (the staging run it was built from), `_integrate_run_id` and `_integrated_at`.
The grain of each table is also stored as its Iceberg table comment.

| Table | One row = | Key | Answers |
|---|---|---|---|
| `marts.listing_popularity` | one Airbnb listing (all of `staging.listings`) | `listing_id` | Q1 (detail) |
| `marts.neighborhood_profile` | one BPDA census neighborhood (22) | `census_neighborhood_key` | Q2 |
| `marts.popularity_comparison` | one (variant, popularity tier) | `variant, popularity_tier` | Q1 (summary) |
| `marts.join_audit` | one side of one join | `join_step, side` | spec: join failures |

### `marts.listing_popularity`: one row per listing

Contains all listings, so no listing is dropped between silver and gold. Filters are columns:

- **Listing:** room type, price, minimum nights, reviews, availability, host listing count, license status, Step 4 flags.
- **Airbnb neighbourhood:** `neighbourhood_area_km2`, `neighbourhood_listings`, `neighbourhood_listings_per_km2`.
  Listing density uses the listing's own Airbnb polygon, the finest geography available.
- **Census neighborhood** (through the crosswalk): `census_neighborhood`, `crosswalk_match_type`, and
  `nbhd_median_household_income`, `nbhd_median_age`, `nbhd_share_age_20_34`, `nbhd_share_moved_past_year`,
  `nbhd_listings_per_1000_housing_units`.
- **Q1:** `in_popularity_population` (short-term and not an exact-duplicate copy), `popularity_tier`
  (`top_25` / `rest` / NULL outside the population), `is_top_quartile`, `reviews_ltm_percent_rank`, and the
  robustness tier by `reviews_per_month` (`popularity_tier_rpm`).

**Q1 definition (Step 1):** population = short-term listings (`minimum_nights < 30`) minus the exact-duplicate copy.
The top tier is `number_of_reviews_ltm` ≥ the population's 75th percentile (Spark `percentile`, linear interpolation).
`number_of_reviews_ltm` is an integer with many ties, so the top tier is slightly more than 25%. The exact cutoff and
share are logged and stored in `gold-summary.json`.

### `marts.neighborhood_profile`: one row per census neighborhood

- **Supply:** `listings` (excludes the exact-duplicate copy), `short_term_listings`, `entire_home_listings`,
  `top_quartile_listings`, `distinct_hosts`, shares (entire home, multi-listing host, STR license, missing license),
  median price.
- **Concentration:** `listings_per_km2` (area = sum of the Airbnb polygons rolled into the neighborhood),
  `listings_per_1000_housing_units`, `listings_per_1000_residents`, the short-term versions, and ranks
  (1 = most concentrated).
- **Demographics (ACS 2015-2019):** population, households, housing units, median age, median household income,
  `share_age_20_34`, `share_moved_past_year` (resident turnover = 1 − same house 1 year ago / mobility universe),
  vacancy rate, seasonal and "other vacant" units (the census footnote says "other vacant" includes short-term rentals).
- **Compared with Boston:** `median_household_income_vs_boston` (ratio), `share_age_20_34_vs_boston_pts`,
  `share_moved_past_year_vs_boston_pts` (percentage points), using the Boston row of the same census tables.

Shares are recomputed from counts rather than read from the workbook's `%` columns, because some of those are rounded
to 3 decimals.

### `marts.popularity_comparison`: one row per (variant, tier)

The Q1 answer in table form: for each tier, the listing count and share, reviews, price (median, mean, share missing),
room-type mix, minimum nights, host size, license mix, availability, and the listing-weighted averages of the
neighbourhood features (density, income, share aged 20–34, turnover).

| Variant | Population | Tier by |
|---|---|---|
| `primary` | short-term, excluding the exact-duplicate copy | `number_of_reviews_ltm` |
| `excl_possible_duplicates` | same, minus Step 4's possible duplicates (sensitivity check) | same cutoff |
| `reviews_per_month` | same as primary | `reviews_per_month` (NULL = 0), its own 75th percentile (robustness check) |

## Checks

All results go to `marts.dq_integrate_checks` and `gold-summary.json`. The run fails when:

- the staging inputs come from different cleaning runs;
- a required census measure is missing or NULL for a neighborhood;
- a join leaves an unmatched key with no documented reason;
- point-in-polygon agreement is below 99%;
- a curated key is duplicated or NULL;
- `listing_popularity` rows ≠ `staging.listings` rows, or `neighborhood_profile` rows ≠ census neighborhoods;
- Σ profile listings ≠ listings minus the exact-duplicate copy, or Σ profile area ≠ the area of the mapped polygons;
- a census neighborhood has no listings;
- the Q1 top tier is outside 20–30% of the population;
- a table read back from the catalog has a different row count.
