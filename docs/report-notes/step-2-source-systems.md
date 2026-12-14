# Step 2: Source systems — report notes

Sources: [../source-systems.md](../source-systems.md), [../source-baseline.json](../source-baseline.json),
[../../loadgen/load_sources.py](../../loadgen/load_sources.py), [../../compose-sources.yaml](../../compose-sources.yaml).

## What was built

- `loadgen` one-shot container (compose overlay `compose-sources.yaml`). Through the AWS API it creates
  each source system, loads `data/` into it, counts it, and writes `docs/source-baseline.json`.
- Run:
  ```bash
  docker compose -f docker-compose.yaml -f compose-sources.yaml up -d --build
  docker compose -f docker-compose.yaml -f compose-sources.yaml logs -f loadgen
  # ends with "done: all source counts match the files"
  ```
- Read-only `etluser` login on both databases for the extract jobs (writes are refused).

| Dataset | Source system | Location |
|---|---|---|
| `listings.csv` | Amazon RDS for PostgreSQL | instance `airbnb-db`, db `airbnb`, table `public.listings` |
| `neighbourhoods.geojson` | Amazon DocumentDB (MongoDB-compatible) | cluster `airbnb-geo`, db `airbnb`, collection `neighbourhoods` |
| census `.xlsm` (third dataset) | Amazon S3 | `s3://census-source/bpda/neighborhood-demographics/acs-2015-2019/<file>` |

## Decisions and why

**Listings → RDS PostgreSQL**
- Tabular: same 19 columns every row, `id` unique (4,368/4,368) → table with primary key.
- `BIGINT` keeps the 19-digit IDs exact (no float). Baseline checks `max(id)` matches the file.
- Realistic: listing data lives in an operational relational DB, read by JDBC.
- Stored as published: `price` stays `TEXT`, licence codes keep their messy case. Cleaning is staging's job.
- Postgres `COPY … FORMAT csv` handles the 7 names with embedded newlines.

**Neighbourhoods → DocumentDB**
- Each GeoJSON Feature is a self-contained document, coordinates nested 4 levels deep; a relational table
  would have to flatten it or store a string.
- `_id` = neighbourhood name (26 unique) → reruns can't duplicate polygons.
- MongoDB's data model natively includes GeoJSON.
- **No `2dsphere` index on purpose**: 4 polygons self-intersect and the index would reject them.
  Source keeps data as published; the lakehouse repairs it (`ST_MakeValid`).

**Census → S3 object storage** (third dataset; the spec allows reusing a system, but neither DB fits)
- It's a published file (23 formatted report sheets, merged headers, footnotes), not rows or documents.
  Parsing it is ingest's job.
- S3 keeps it byte for byte; SHA-256 recorded; publisher and ACS vintage stored as object metadata.
- Mirrors reality: downloaded from an open-data portal into a bucket.
- Separate bucket from the lake's `landing` bucket, so the source stays independent of the lakehouse.

**General**
- Endpoints discovered through the AWS API (`describe_db_instances`, `describe_db_clusters`), never hard-coded.
- Loader is idempotent: existing resources are left alone; counts re-measured every run. `RELOAD=1` reloads.

## Numbers (baseline)

| Dataset | Unit | Baseline |
|---|---|---|
| listings | rows | **4,368** (4,368 distinct `id`; max `id` 1777541222885470638) |
| neighbourhoods | documents | **26** (26 distinct names) |
| census | objects / sheets / non-empty cells | **1 / 23 / 9,031** (158,232 bytes, SHA-256 `2ea7ee41…426deb38`) |

- Every count matches the count parsed from the file in `data/` (`matches_file: true` for all three).
- First measured 2026-12-10; the current `source-baseline.json` was re-measured `2026-12-14T02:30:53Z`
  with the same counts.
- Cell count note: the profile expects 9,086 cells; the extra 55 come from copying merged-cell values
  across their ranges. Source holds the workbook as published → 9,031. Raw cells table should reach 9,086.

## Evidence

- `loadgen` log line `done: all source counts match the files`; container exits non-zero on any mismatch.
- `docs/source-baseline.json` with `matches_file: true` per dataset.

## Spec checklist

- [x] Load provided datasets into appropriate DB source systems + document why.
- [x] Load third dataset into an appropriate source system + document why.
- [x] Record row/document counts as a baseline.

## Slide ideas

- "Each dataset in the system it would really come from": 3-column slide, format → system → reason.
- Baseline counts table (above).
- Small callout: "Why no geospatial index" (invalid polygons) — a good detail showing judgement.

## Issues and open questions

- After a Docker restart, Floci restarts the RDS sidecar but not the DocumentDB one, and may report a stale IP.
  Workaround in README troubleshooting (`docker start floci-aws-docdb-airbnb-geo`, re-attach at the reported IP).
- `docker compose down -v` wipes Floci state; the loader must run again afterwards.
- Sources currently come up only with the overlay file, not plain `docker compose up`.
  Step 6 requires the whole pipeline in `docker compose up` — to fix later.
- `data/` is gitignored. Need a plan for graders to get the files (download script or link) — see
  "Additional requirements" in the spec.
