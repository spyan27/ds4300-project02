# Step 7: Athena serving — report notes

Sources: [../athena-summary.json](../athena-summary.json), [../gold-summary.json](../gold-summary.json),
and [../../jobs/serve/run_all.py](../../jobs/serve/run_all.py).

## What was built

- The one-shot `serve` service runs after `integrate` in `docker compose up`.
- It verifies all four curated Iceberg tables are registered in Glue and queryable from Athena:
  `listing_popularity` (4,368 rows), `popularity_comparison` (6), `neighborhood_profile` (22), and
  `join_audit` (10).
- It creates or updates three Athena saved queries, executes each query, checks the expected row count, and
  writes the query text, Athena IDs, and complete result rows to [../athena-summary.json](../athena-summary.json).
- Saved queries are used instead of views because Floci's Athena emulator did not persist Athena `CREATE VIEW`
  statements. The assignment permits saved queries.

## Saved queries and results

### Q1: popularity comparison

Saved query: `Q1 popularity comparison`. It compares the top 25% of short-term listings by reviews in the last
12 months with the rest of the short-term population.

| Tier | Listings | Median reviews LTM | Entire home | Private room | Median minimum nights | STR license | Missing license | Median price | Price missing |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Top 25% | 885 (25.9%) | 38 | 84.3% | 15.5% | 1 | 92.1% | 0.6% | $298.00 | 4.2% |
| Rest | 2,531 (74.1%) | 2 | 63.4% | 33.1% | 2 | 66.1% | 15.9% | $259.50 | 17.1% |

Neighborhood-level averages are much closer: listing density is 118.6 vs. 119.8 per km², median household
income is $78,051 vs. $80,170, ages 20–34 are 39.5% vs. 37.2%, and moved in the past year is 24.7% vs. 22.5%
(top tier vs. rest).

### Q1: robustness

Saved query: `Q1 popularity robustness`. It checks excluding possible duplicates and using
`reviews_per_month` as the alternate tier metric.

| Variant | Top tier | Rest |
|---|---:|---:|
| Excluding possible duplicates | 880 (26.1%) | 2,498 (73.9%) |
| `reviews_per_month` | 855 (25.0%) | 2,561 (75.0%) |

The primary comparison's main listing-feature differences remain similar when possible duplicates are excluded.
The alternate metric is a robustness check, not the primary definition of popularity.

### Q2: neighborhood concentration

Saved query: `Q2 neighborhood concentration`. It returns all 22 census neighborhoods; the five highest by
Airbnb listings per km² are:

| Rank | Neighborhood | Listings | Listings/km² | Listings per 1,000 housing units (rank) | Median household income | Age 20–34 | Moved in past year |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Beacon Hill | 238 | 293.8 | 38.7 (3) | $110,841 | 46.9% | 30.7% |
| 2 | North End | 109 | 212.2 | 18.7 (8) | $103,999 | 59.5% | 31.5% |
| 3 | Downtown | 496 | 211.7 | 49.8 (2) | $88,750 | 32.5% | 30.4% |
| 4 | Back Bay | 335 | 207.3 | 28.0 (5) | $111,185 | 41.7% | 29.5% |
| 5 | South End | 386 | 191.5 | 21.1 (7) | $86,950 | 33.9% | 20.6% |

## Answers to the business questions

1. **What distinguishes the most popular short-term listings?** The top tier is more often an entire home, has a
   one-night median minimum stay, and is more often STR-licensed than the rest. Neighborhood demographics and
   listing density differ much less. The top tier contains 25.9% of the population rather than exactly 25% because
   listings tied at the 24-review cutoff are kept together.
2. **Which neighborhoods have the highest listing concentration, and what are their demographics?** Beacon Hill
   ranks first by area density, followed by North End, Downtown, Back Bay, and South End. The second denominator
   gives a different result: Longwood ranks first per 1,000 housing units because its housing base is small, so
   that measure should be shown with its denominator caveat.

## Spec checklist

- [x] Register curated tables in Glue and verify they are queryable from Athena.
- [x] Create and execute three Athena saved queries.
- [ ] Include these results in the final PDF slide deck. Report-ready results are documented here; the PDF deck
  has not been created in this repository yet.
- [x] Answer both business questions from the query results.

## Slide ideas

- Q1: two-column top-tier vs. rest comparison; highlight listing features, then show that neighborhood averages
  are similar.
- Q2: horizontal bar chart of listings/km² for the top neighborhoods, with median income or age profile as a
  second visual encoding. Include the Longwood housing-denominator caveat in a footnote.

## Evidence

- `docs/athena-summary.json`: all four Glue tables queryable with matching counts; three named saved queries
  created/updated and run; 7 checks passed.
- `docker compose logs serve`: final execution log for the full Step 2–7 pipeline.
