# Step 6: Validation — report notes

Sources: [../../docker-compose.yaml](../../docker-compose.yaml), [../../README.md](../../README.md).
Validation completed locally on 2026-12-14. The complete Steps 2–7 Compose chain passed.

## What was built

- One compose file. The `compose-sources.yaml` overlay was merged into `docker-compose.yaml`, so graders
  run plain `docker compose up` with no `-f` flags.
- The lake bootstrap moved out of the `spark-iceberg` command into its own one-shot `bootstrap` service.
- Pipeline services chained with `depends_on: condition: service_completed_successfully`:
  ```
  floci (healthy) ─► bootstrap ─► loadgen ─► extract ─► transform ─► integrate ─► serve
                         └──────► spark-iceberg (JupyterLab)
  ```
- `integrate` (Step 5) added after `transform` on 2026-12-14.
- `serve` (Step 7) added after `integrate`; it verifies Glue registration, executes three Athena saved queries,
  and writes their results to `docs/athena-summary.json`.
- Floci's healthcheck timing overridden (`start_period: 180s`, image's own test kept): after an unclean stop Floci
  took 73 s to listen, longer than the image's window of about 35 s, and `up` failed with `container ... is unhealthy`.
- `extract` and `transform` no longer sit behind `profiles:`, so `up` runs them. `smoke-test` keeps its
  `test` profile.
- Shared AWS settings moved into one YAML anchor (`x-aws-env`) instead of being repeated per service.
- Run everything:
  ```bash
  docker compose up --build
  # or in the background:
  docker compose up -d --build && docker compose wait serve
  ```
- Run one step on its own: `docker compose run --rm --no-deps <service>`.

## Decisions and why

- **Chain one-shot services, not one big script.** Each step stays its own container with its own image
  and log. A failed step exits non-zero, Compose doesn't start the steps after it, and `up` prints
  `service "<name>" didn't complete successfully`. The checks inside each job become the gate between layers.
- **Separate `bootstrap` service.** `spark-iceberg` runs Jupyter and never exits, so nothing could wait for
  "bootstrap finished" while it was part of that container's command. As a one-shot, both `loadgen` and
  `spark-iceberg` can wait for it.
- **Linear order.** `loadgen` doesn't need the lake buckets, but running it after `bootstrap` keeps a single
  readable chain. The bootstrap takes about 8 s, so the cost is small.
- **Merged file instead of `include:` or `COMPOSE_FILE`.** The overlay also changed `spark-iceberg`'s
  volumes, and `include:` refuses to redefine a service. `COMPOSE_FILE` would need a committed `.env`.
- **Reruns are safe by design.** Each `up` runs the whole chain again: `loadgen` leaves existing sources
  alone (no re-seeding, which matches "don't spam data sources"), `extract` replaces the same day's folder,
  and `transform` creates or replaces each table.

## Row-count reconciliation

| Dataset / measure | Source and bronze | Silver (`staging`) | Curated (`marts`) | Difference |
|---|---:|---:|---:|---|
| Listings | 4,368 rows | `listings`: 4,368 | `listing_popularity`: 4,368 | No listing is dropped. One exact-duplicate copy remains in the listing table but is excluded from neighborhood supply totals, which sum to 4,367. |
| Neighbourhoods | 26 documents | `neighbourhoods`: 26; rings: 44; points: 32,295 | `neighborhood_profile`: 22 | The curated table is at census-neighborhood grain. Harbor Islands has no listing/census match; Airbnb areas are merged or renamed through the crosswalk. |
| Census workbook | 1 object, 23 sheets, 9,031 non-empty source cells | `census_cells`: 9,086; `census_measures`: 1,450 | `neighborhood_profile`: 22 | The 55-cell increase comes from expanding merged workbook cells in the lossless cell table. Measures cover 25 geographies × 58 configured measures; the curated profile contains the 22 neighborhoods. |

Other derived gold tables: `popularity_comparison` has 6 rows (3 variants × 2 tiers), and `join_audit` has 10 rows (5 joins × 2 sides). These have a different grain and are not row-for-row copies of a source dataset.

The source and bronze counts match in the Step 2 baseline and Step 3 manifests. Step 4 reports
`done: 8 silver table(s) written, 72 check(s) passed, 0 failed`; Step 5 reports
`done: 4 curated table(s) written, 30 check(s) passed, 0 failed`.

## Curated key validation

All relevant checks in `docs/gold-summary.json` passed:

| Curated table | Key | Nulls | Duplicate keys |
|---|---|---:|---:|
| `listing_popularity` | `listing_id` | 0 | 0 |
| `neighborhood_profile` | `census_neighborhood_key` | 0 | 0 |
| `popularity_comparison` | (`variant`, `popularity_tier`) | 0 | 0 |
| `join_audit` | (`join_step`, `side`) | 0 | 0 |

`listing_popularity.neighbourhood_key` and `listing_popularity.census_neighborhood_key` also have 0 nulls.

## By-hand record traces

Each source row was queried from RDS PostgreSQL `airbnb.public.listings`, then matched by `listing_id` in
`staging.listings` and `marts.listing_popularity`. The examples demonstrate an exact, merged and renamed
neighborhood mapping.

| Source listing ID | Source record (neighborhood; minimum nights; reviews LTM) | Silver normalized key / short-term flag | Curated census mapping / Q1 tier |
|---:|---|---|---|
| 60356 | Beacon Hill; 32; 2 | `beacon hill`; false | Beacon Hill (`exact`); tier NULL |
| 17559493 | Chinatown; 3; 30 | `chinatown`; true | Downtown (`merged`); `top_25` |
| 23147024 | Longwood Medical Area; 91; 0 | `longwood medical area`; false | Longwood (`renamed`); tier NULL |

The `top_25` result for listing 17559493 is consistent with the Q1 cutoff of 24 reviews LTM. The other two
listings are not in the short-term popularity population because their minimum nights are at least 30.

## Evidence

- Command run: `docker compose up -d --build --force-recreate bootstrap loadgen extract transform integrate serve && docker compose wait serve`;
  `serve` exited with status 0.
- `docker compose ps -a`: `bootstrap`, `loadgen`, `extract`, `transform`, `integrate`, and `serve` all exited with
  status 0; Floci was healthy and `spark-iceberg` was running.
- Logs: `loadgen` confirmed source counts match `data/`; `extract` confirmed all three datasets landed with counts
  matching the Step 2 baseline; `transform`, `integrate`, and `serve` completed with 0 failed checks.
- The three records above were verified against the source Postgres table and the silver and gold Iceberg tables.
- Detailed counts and check results are in `docs/source-baseline.json`, `docs/bronze-manifests/`,
  `docs/silver-summary.json` and `docs/gold-summary.json`.

## Spec checklist

- [x] Compare row counts raw → clean → curated; document differences (table above).
- [x] Join keys in curated tables are not null and unique where expected (checks above and `gold-summary.json`).
- [x] By-hand trace of three records from source system to curated table (table above).
- [x] Run the entire pipeline, including setting up and bootstrapping the source systems, as part of
  `docker compose up`. Steps 2–7 passed in one Compose chain.

## Slide ideas

- Pipeline DAG diagram: the chain above, one box per service, labelled with its step and medallion layer.
- "One command" slide: `docker compose up --build` → table of steps with durations and exit codes.
- "Fails closed" slide: a failed check stops the chain; nothing downstream runs on bad data.

## Issues and open questions

- The forced-failure path (a step exiting non-zero stops the chain) relies on standard Compose behavior and
  hasn't been demonstrated on this repo yet. A quick demo for the deck: break a baseline count, run `up`,
  and screenshot the `didn't complete successfully` message.
- After a Docker Desktop restart, Floci restarts the RDS sidecar but not the DocumentDB one, so `loadgen`
  fails with `No route to host` and the chain stops at Step 2 (README troubleshooting has the fix). A fresh
  clone on a fresh Docker isn't affected. This is worth hardening before grading.
- `docker compose start` after `stop` also reruns the one-shot steps (about 1 min, safe).
- `serve` (Step 7) is in the chain after `integrate`; it executes and validates the three saved Athena queries.
- Full Compose run through `serve`: every one-shot service exited 0 (2026-12-14).
