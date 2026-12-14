# Step 5: Data integration — report notes

Sources: [../gold-layer.md](../gold-layer.md), [../gold-summary.json](../gold-summary.json),
[../../jobs/integrate/](../../jobs/integrate/), [../../notebooks/step5_checks.ipynb](../../notebooks/step5_checks.ipynb).
Built and run 2026-12-14 (UTC), from clean run `003e0c53`.

## What was built

- PySpark job `jobs/integrate/` (`run_all.py`, `joins.py`, `curated.py`), run as the one-shot `integrate`
  service. It runs after `transform` in `docker compose up`, or on its own:
  ```bash
  docker compose run --rm --no-deps integrate
  # log ends with "done: 4 curated table(s) written, 30 check(s) passed, 0 failed"
  ```
- Writes 4 Iceberg tables to Glue database `marts`, plus `marts.dq_integrate_checks` and `docs/gold-summary.json`.
- `notebooks/step5_checks.ipynb`: 54 independent checks; each result is re-derived from `staging` and compared
  with `marts`.
- Compose fix found along the way: Floci's healthcheck now has `start_period: 180s` (see Issues).

## Decisions and why

- **Join on normalized names, verified by geography.** Listings join to polygons by `neighbourhood_key`. A
  point-in-polygon check (shapely) confirms the name: it agreed for 4,368 of 4,368 listings, so the spatial join
  stays a test rather than the join itself.
- **Census grain for census joins.** 25 Airbnb neighbourhoods → 22 census neighborhoods through the crosswalk.
  Census values are *attached* to listings (many-to-one), never summed across listings.
- **Audit both sides of every join, and fail on surprises.** Each unmatched key needs a documented, hypothesized reason in
  code; an unexplained one fails the run. Today's unmatched rows are all expected: Harbor Islands and the 3 census
  summary rows.
- **Keep every listing in the curated listing table.** Filters (short-term, duplicate copy) are columns, so
  silver → gold row counts reconcile exactly (4,368 → 4,368), which Step 6 needs.
- **Supply counts exclude the 1 exact-duplicate copy** (Step 4's open question). Possible duplicates are kept, and Q1 is
  reported with and without them (`excl_possible_duplicates` variant).
- **Q1 density uses the listing's own Airbnb polygon** (26 polygons, the finest geography). Census features use the
  census neighborhood. Q2 density uses the census neighborhood (sum of its polygons), so it sits next to the demographics.
- **Shares recomputed from counts**, not taken from the workbook's `%` columns, some of which are rounded to 3 decimals.
- **Q1 cutoff with ties.** Top tier = `number_of_reviews_ltm` ≥ the 75th percentile (24) of the 3,416 short-term
  listings. Ties at 24 make it 25.9% instead of exactly 25%. This is deterministic and easy to explain, unlike
  `NTILE`, which would split tied listings arbitrarily.
- **Same fail-closed pattern as Step 4**: all checks run before any write; `createOrReplace` for rerun safety.

## Numbers

**Join audit: rows that fail to join** (`marts.join_audit`)

| # | Join (normalized key) | Left rows → unmatched | Right rows → unmatched | Hypothesized reason |
|---|---|---|---|---|
| 1 | listings → polygons (`neighbourhood_key`) | 4,368 → 0 | 26 → 1 (Harbor Islands) | park islands, no residential housing, so no listings |
| 2 | listings → crosswalk | 4,368 → 0 | 26 → 1 (Harbor Islands) | same |
| 3 | polygons → crosswalk | 26 → 0 | 26 → 0 | |
| 4 | crosswalk → census geographies (`census_neighborhood_key = geo_key`) | 26 → 1 (Harbor Islands, NULL target) | 25 → 3 (Boston, Massachusetts, United States) | no BPDA neighborhood for the islands; the 3 are summary rows (city, state, country) |
| 5 | listings → census neighborhoods (end to end) | 4,368 → 0 | 22 → 0 | |

Roll-ups (match, not failure): Downtown ← Chinatown + Downtown + Leather District (496 listings);
South End ← Bay Village + South End (386); Longwood Medical Area → Longwood (renamed).

**Point-in-polygon:** 4,368 / 4,368 agree (100.00%); 0 outside every polygon; 0 on a shared boundary.

**Silver → gold row counts**

| Silver | Rows | Gold | Rows | Note |
|---|---|---|---|---|
| `staging.listings` | 4,368 | `marts.listing_popularity` | 4,368 | none dropped |
| `staging.listings` minus exact-duplicate copy | 4,367 | Σ `marts.neighborhood_profile.listings` | 4,367 | |
| census neighborhoods in `staging.census_measures` | 22 | `marts.neighborhood_profile` | 22 | |
| `staging.neighbourhoods` | 26 | (rolled up) | 22 | Harbor Islands unmapped; mapped area 123.35 of 126.69 km² |
| — | | `marts.popularity_comparison` | 6 | 3 variants × 2 tiers |
| — | | `marts.join_audit` | 10 | 5 joins × 2 sides |

**What one row represents**

| Table | One row = |
|---|---|
| `marts.listing_popularity` | one Airbnb listing, with its Airbnb neighbourhood density, census neighborhood demographics and Q1 tier |
| `marts.neighborhood_profile` | one BPDA census neighborhood: listing supply, concentration (per km², per 1,000 housing units) with ranks, ACS demographics, vs Boston |
| `marts.popularity_comparison` | one (variant, tier): summary statistics of the top 25% vs the rest |
| `marts.join_audit` | one side of one join: total, matched and unmatched rows, unmatched keys, reason |

**Q1 population and cutoffs:** 3,416 short-term listings; `number_of_reviews_ltm` P75 = 24; top tier 885 (25.9%).
The `reviews_per_month` top tier (P75 = 2.88) overlaps 72% with it (Step 1 measured 78% over all listings, not just short-term).

**Preview of Q1** (primary variant; Step 7 serves the final answer)

| | Top 25% (885) | Rest (2,531) |
|---|---|---|
| Median reviews in last 12 months | 38 | 2 |
| Entire home / private room | 84% / 16% | 63% / 33% |
| Median / mean minimum nights | 1 / 1.3 | 2 / 11.4 |
| STR license / exempt / missing | 92% / 5% / 0.6% | 66% / 17% / 16% |
| Median price (price missing) | $298 (4%) | $259.50 (17%) |
| Multi-listing host | 79% | 80% |
| Neighbourhood listings per km² (avg) | 119 | 120 |
| Neighbourhood median household income (avg) | $78,051 | $80,170 |
| Neighbourhood share aged 20–34 / moved in the past year | 39.5% / 24.7% | 37.2% / 22.5% |

The listing features separate the tiers clearly (licensed, entire-home, 1-night minimums). The neighbourhood features barely
differ. Results are the same without possible duplicates (880 vs 2,498 listings; every share within 0.2 pts).

**Preview of Q2** (Boston: income $71,259, aged 20–34 34.7%, moved in the past year 19.8%)

| Rank /km² | Neighborhood | Listings | Per km² | Per 1,000 housing units (rank) | Income vs Boston | Aged 20–34 | Moved past year |
|---|---|---|---|---|---|---|---|
| 1 | Beacon Hill | 238 | 293.8 | 38.7 (3) | 1.56× | 46.9% | 30.7% |
| 2 | North End | 109 | 212.2 | 18.7 (8) | 1.46× | 59.5% | 31.5% |
| 3 | Downtown | 496 | 211.7 | 49.8 (2) | 1.25× | 32.5% | 30.4% |
| 4 | Back Bay | 335 | 207.3 | 28.0 (5) | 1.56× | 41.7% | 29.5% |
| 5 | South End | 386 | 191.5 | 21.1 (7) | 1.22× | 33.9% | 20.6% |

Per 1,000 housing units, Longwood ranks 1st (78.6) only because its housing base is tiny (22 listings).
Dorchester has the most listings (571) but ranks 13th by density (30.3 per km², 18.87 km²).

**Run:** about 1 min inside the `up` chain, 109 s standalone (includes container and JVM start). 54 check results: 30 pass, 24 info, 0 fail.
Full `docker compose up -d --build` (warm images): 144 s to `integrate` exit 0.

## Evidence

- Log: `done: 4 curated table(s) written, 30 check(s) passed, 0 failed` (run `7c6ef37c`; rerun after a label fix also 0 failed).
- `notebooks/step5_checks.ipynb`, run headless with `jupyter nbconvert --execute`: **All 54 checks passed**. It recomputes the
  join audit with `LEFT ANTI JOIN`s, point-in-polygon with plain shapely `covers` (no spatial index), the Q2 profile in SQL,
  and the Q1 cutoff, tiers and comparison in pandas/numpy.
- Athena: row counts of all 4 marts tables equal Spark's; densest neighborhood = Beacon Hill (238) in both engines.
- Rerun safety: 2 runs → PyIceberg shows 2 snapshots per marts table, `total-records` unchanged, 1 data file each.

## Spec checklist

- [x] Join the three datasets on their normalized keys (listings ↔ polygons ↔ crosswalk ↔ census; 5 joins audited).
- [x] Document counts of rows on each side that fail to join, and the hypothesized reason (`marts.join_audit`, table above).
- [x] Build curated Iceberg tables that answer the business questions (`listing_popularity` + `popularity_comparison` for Q1,
      `neighborhood_profile` for Q2).
- [x] Document what an individual row of each curated table represents (table above; also each table's Iceberg comment).

## Slide ideas

- Join diagram (listings → polygons → crosswalk → census) with the unmatched counts on each arrow, Harbor Islands and
  the 3 summary rows called out.
- "Name join, verified by geography": 4,368 / 4,368 points inside their named polygon.
- Gold tables slide: the "one row =" table.
- Q1 preview: two-column top 25% vs rest table (license, room type, minimum nights stand out; neighbourhood doesn't).
- Q2 preview: map or bar chart of listings per km² by census neighborhood, with income vs Boston as colour.

## Issues and open questions

- **Floci unhealthy on `up`** (hit during this step): after an unclean stop (exit 137) Floci took 73 s to listen on 4566,
  longer than the image healthcheck's window of about 35 s, so `up` failed with `container ... is unhealthy` and started nothing.
  Fixed in `docker-compose.yaml` by overriding only the timing (`start_period: 180s`, same test script); verified by a
  full `up` that recreated Floci. Worth a line in the Step 6 notes.
- Longwood's per-housing-unit figure is driven by a tiny denominator. In Step 7, consider ranking Q2 by listings per km²
  and showing per-housing-unit as a second measure, or a minimum housing-unit threshold.
- The `reviews_per_month` top tier includes listings with 0 reviews in the last 12 months (high lifetime average, no recent
  stays). That is one reason `ltm` is the primary metric; mention it on the robustness slide.
- Carried over: polygon areas may include some water, and the crosswalk merges are still unconfirmed against a BPDA document.
