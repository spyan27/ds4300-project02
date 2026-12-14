# Step 1: Plan — report notes

Sources: [../source-profile.md](../source-profile.md), [../../dbt/seeds/](../../dbt/seeds/),
[../../README.md](../../README.md). Profiling done 2026-12-10.

## What was built

- Source profile of all three files (layout, types, data-quality rules): `docs/source-profile.md`.
- Two seeds that came out of profiling:
  - `dbt/seeds/neighbourhood_crosswalk.csv`: Airbnb neighbourhood → census neighborhood.
  - `dbt/seeds/census_sheet_config.csv`: where each in-scope census table sits in the workbook.
- Platform (Phase 1): Floci emulating S3, Glue Data Catalog, Athena, RDS, DocumentDB;
  Spark 3.5 + Iceberg 1.9.2 container; smoke test that proves Spark → Iceberg → Glue → Athena end to end.

## Datasets

| Role | Dataset | Source | Size |
|---|---|---|---|
| Provided pair | Boston listings (`listings.csv`, summary file) | Inside Airbnb | 4,368 rows × 19 cols |
| Provided pair | Boston neighbourhoods (`neighbourhoods.geojson`) | Inside Airbnb | 26 MultiPolygon features |
| **Third dataset** | ACS Census Data for Boston: Neighborhood Demographics (`2015-2019_neighborhood_tables_2021.12.21.xlsm`) | BPDA on Analyze Boston, <https://data.boston.gov/dataset/neighborhood-demographics>; ACS 2015-2019 5-year | 23 sheets, 4 in scope |

**Join keys**

- listings ↔ neighbourhoods: `listings.neighbourhood` = `properties.neighbourhood` (exact name match: all 25 listing values match a polygon).
- listings/neighbourhoods ↔ census: **neighborhood name**, but the Airbnb side has to be aggregated
  to the census neighborhoods first. In the ACS tables, Chinatown, Leather District and Downtown are
  combined as "Downtown", and South End and Bay Village are combined as "South End", so the Airbnb data
  is rolled up to match **through the crosswalk** (25 Airbnb names → 22 census neighborhoods):
  - 21 exact, 1 renamed (Longwood Medical Area → Longwood),
  - 3 merged (Chinatown, Leather District → Downtown; Bay Village → South End),
  - 1 unmapped (Harbor Islands: polygon only, no listings, no census row).
- So marts that use census data sit at the **census-neighborhood grain (22 rows)**.

## Business questions

1. **[City-wide focus]** What distinguishes Boston's most popular short-term Airbnb listings (the top 25%
   by reviews in the last 12 months) from the rest? This covers both the listing itself (room type, price,
   minimum nights, host size, license status) and the neighbourhood it sits in (listing density per km²,
   median household income, share of residents aged 20–34, resident turnover).
2. **[Neighborhood-specific]** Which neighborhoods have the highest concentration of Airbnb listings, and
   what are their notable neighborhood demographics?

The spec requires each question to need all three datasets (listings, neighbourhoods, census).

- **Q1:** listings give the popularity measure and the listing features; neighbourhood polygons give the
  area for listing density; the census gives the demographics. Neighbourhood features reach each listing
  through the crosswalk (many-to-one), so census values are attached to listings, never summed.
- **Q2:** listings give the counts, neighbourhood polygons give area for concentration (listings per km²)
  alongside listings per 1,000 housing units from the census, and the census gives the demographics.

### Q1: definition of "most popular" (decided 2026-12-13)

- **Metric:** `number_of_reviews_ltm` (reviews in the 12 months before the snapshot), a proxy for recent bookings.
- **Population:** short-term listings only, `minimum_nights < 30` (3,416 listings). Long-term listings collect
  few reviews (median `number_of_reviews_ltm` 0 vs 7 for short-term), so they would all rank at the bottom.
- **"Most popular"** = top 25% of short-term listings by `number_of_reviews_ltm`, compared with the other 75%.
  The cutoff is computed in Step 5 (it is 20 reviews over all listings).
- **Robustness check:** repeat with `reviews_per_month`; its top 25% overlaps 78% with the `ltm` top 25%.

Why not the alternatives (measured on all 4,368 listings):

| Metric | Nulls | Zeros | Median | Top 25% starts at | Problem |
|---|---|---|---|---|---|
| `number_of_reviews` (lifetime) | 0 | 789 | 16 | 74 | Favours old listings; only 61% of its top 25% overlaps the `ltm` top 25% |
| `reviews_per_month` | 789 | 0 | 1.23 | 2.83 | Swings high for new listings (24 have ≤3 reviews but ≥2/month); 789 nulls |
| **`number_of_reviews_ltm`** | **0** | 1,538 | 3 | **20** | Current demand, not skewed by listing age, no nulls (0 = no recent stays) |

## Initial pipeline plan

| Layer | Where | Tool |
|---|---|---|
| Sources | RDS Postgres, DocumentDB, S3 `census-source` | `loadgen` container |
| Bronze | `s3://landing/raw/<dataset>/<date>/` | Python extract job |
| Silver (clean) | Glue DB `staging`, Iceberg | PySpark one-shot `transform` service (decided in Step 4; seeds loaded by Spark) |
| Gold (curated) | Glue DB `marts`, Iceberg | Spark |
| Serving | Athena views / saved queries | Athena via Floci |

Glue databases `raw`, `staging`, `marts` are created by `init/01-bootstrap-lake.sh` with
`LocationUri = s3://warehouse/<db>`.

## Decisions and why

- **Emulate AWS locally with Floci** instead of real AWS: no cost, reproducible for graders via Docker.
- **Census grain for joins**: many-to-one crosswalk means listing-level joins to census would repeat census values.
- **Name join over spatial join**: point-in-polygon agreed with the listing's `neighbourhood` for 100% of
  4,368 listings, so the name is reliable. PIP stays as a test.
- **Only 4 of 23 census sheets in scope** (Age, Household Income, Geographic Mobility, Vacancy Rates):
  clean single-row headers, and they hold the measures the questions need.
- **IDs never through a float**: 19-digit `id`/`host_id` would lose low digits as doubles.

## Numbers

- Listings: 4,368; 25 neighbourhoods; 0 duplicate `id`s.
- Price blank 882 (20.2%); `minimum_nights` ≥ 30 for 913; no reviews 789; licence blank 1,212.
- Room types: Entire home 3,000 · Private 1,278 · Hotel 85 · Shared 5.
- 4 of 26 polygons are invalid geometry (East Boston, Beacon Hill, Downtown, Hyde Park).
- Census check: Σ 22 neighborhoods' population 683,855 vs Boston row 684,379 (−0.08%).
- Roll-ups: Downtown = 443 + 49 + 4 = 496 listings; South End = 282 + 104 = 386.

## Evidence

- `docker compose run --rm smoke-test` → exit 0 (platform works end to end).
- Profile simulation: 1,450 census measure rows (25 geos × 58 measures), 0 duplicate keys, 0 non-numeric.

## Spec checklist

- [x] Choose a dataset pair (Inside Airbnb Boston listings + neighbourhoods).
- [x] Find a third public dataset that joins (BPDA ACS neighborhood tables).
- [x] Record its source, name, join key (Analyze Boston URL; neighborhood name, Airbnb side rolled up).
- [x] Two business questions (city-wide and neighborhood-specific), both using all three datasets.
- [x] Initial pipeline configuration plan.

## Slide ideas

- "The three datasets": table above with a small icon per source system.
- Crosswalk diagram: 25 Airbnb names → 22 census neighborhoods, highlighting the 3 merges and 1 rename.
- Architecture diagram: sources → bronze → silver → gold → Athena.
- The two business questions on their own slide.

## Issues and open questions

- Listings snapshot date not confirmed (latest `last_review` 2026-09-19, so probably late Sep 2026).
- Crosswalk merges (Chinatown/Leather District → Downtown, Bay Village → South End) come from guidance,
  not a BPDA document checked here. Confirm before publishing results.
- Record the Inside Airbnb URL for the report's sources slide (Analyze Boston URL is recorded above).
- ~~Q1: define "most popular"~~ Resolved 2026-12-13: top 25% of short-term listings by `number_of_reviews_ltm` (see above).
