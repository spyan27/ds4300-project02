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

1. **[City-wide focus]** What are notable features related to the most popular listings in Boston on Airbnb?
2. **[Neighborhood-specific]** Which neighborhoods have the highest concentration of Airbnb listings, and
   what are their notable neighborhood demographics?

The spec requires each question to need all three datasets (listings, neighbourhoods, census). Q2 does:
listings give the counts, neighbourhood polygons give area for concentration (listings per km²) alongside
listings per 1,000 housing units from the census, and the census gives the demographics. For Q1, decide
how the neighbourhoods and census data feed in, for example by including the demographics of the
neighborhood a listing sits in as one of the features. Also define "most popular" (e.g. `number_of_reviews`,
`reviews_per_month`, or `number_of_reviews_ltm`).

## Initial pipeline plan

| Layer | Where | Tool |
|---|---|---|
| Sources | RDS Postgres, DocumentDB, S3 `census-source` | `loadgen` container |
| Bronze | `s3://landing/raw/<dataset>/<date>/` | Python extract job |
| Silver (clean) | Glue DB `staging`, Iceberg | Spark (dbt seeds planned) |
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
- [x] Two business questions (city-wide and neighborhood-specific). Still check that Q1 uses all three datasets.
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
- Q1: define "most popular" and how it uses the neighbourhoods and census datasets.
