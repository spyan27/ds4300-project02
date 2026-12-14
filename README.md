# ds4300-project02

ELT lakehouse for Boston Airbnb listings joined to neighborhood census data.
All AWS services (S3, Glue Data Catalog, Athena) are emulated locally by
[Floci](https://floci.io). Spark and Iceberg do the compute.

- [docs/project-spec.md](docs/project-spec.md): assignment spec and per-step checklists
- [docs/report-notes/](docs/report-notes/): per-step notes for the final report deck
- [docs/source-profile.md](docs/source-profile.md): Phase 0 source profiling (layouts, data-quality rules)
- [docs/source-systems.md](docs/source-systems.md): where each dataset is loaded, why, and its baseline counts
- [docs/bronze-layer.md](docs/bronze-layer.md): Step 3 extract + load into `s3://landing/raw/`, manifests, rerun safety
- [docs/silver-layer.md](docs/silver-layer.md): Step 4 cleaning into `staging.*` Iceberg tables: types, keys, duplicates, checks
- [docs/silver-summary.json](docs/silver-summary.json): Step 4 summary of the latest cleaning run (inputs, table counts, checks)
- [docs/gold-layer.md](docs/gold-layer.md): Step 5 integration into `marts.*` curated Iceberg tables: joins, join audit, table grain
- [docs/gold-summary.json](docs/gold-summary.json): Step 5 summary of the latest integration run (Q1 cutoffs, join audit, counts, checks)
- [docs/report-notes/step-7-athena.md](docs/report-notes/step-7-athena.md): Step 7 Athena views, query results, and answers
- [docs/athena-summary.json](docs/athena-summary.json): Step 7 Glue/Athena validation and query results
- [docs/floci-lakehouse-config-reference.md](docs/floci-lakehouse-config-reference.md): the platform spec this setup is copied from

## Prerequisites

- Docker Desktop, with **Settings → Advanced → "Allow the default Docker socket to be used"** turned on.
  Floci starts Athena, RDS and DocumentDB as sidecar containers through that socket.
- About **20 GB of free disk** on the host. The Spark image alone is about 2.9 GB.
- Free host ports: `4566` (Floci), `8888` (Jupyter), `4040` (Spark UI).
- Source files in `data/`. They are gitignored; see the source profile for where they come from.

No AWS CLI or Python is needed on the host: everything runs in containers.

## Quick start

One command builds the images, starts the platform and runs the whole pipeline:

```bash
docker compose up --build        # first build takes about 5–10 min
```

Compose streams every service's log. The pipeline is done when you see
`serve-1 exited with code 0`. Floci and Jupyter keep running after that, and
`Ctrl-C` stops everything. To run it in the background instead:

```bash
docker compose up -d --build && docker compose wait serve   # prints serve's exit code
docker compose logs loadgen extract transform integrate serve  # read the step logs afterwards
```

## How `up` runs the pipeline

Each pipeline step is a one-shot service. A step starts only after the one before
it exits with code 0:

```
floci (healthy) ─► bootstrap ─► loadgen ─► extract ─► transform ─► integrate ─► serve
                       └──────► spark-iceberg (JupyterLab)
```

| Service | Step | What it does |
|---|---|---|
| `floci` | platform | S3, Glue, Athena, STS, RDS and DocumentDB emulator at `http://localhost:4566` (web console: `/_floci/ui`) |
| `bootstrap` | platform | runs [init/01-bootstrap-lake.sh](init/01-bootstrap-lake.sh): buckets `warehouse`, `athena-results`, `landing`; Glue databases `raw`, `staging`, `marts` (each with `LocationUri = s3://warehouse/<db>`) |
| `spark-iceberg` | platform | Spark 3.5 + Iceberg 1.9.2, PyIceberg, AWS CLI, JupyterLab at `http://localhost:8888` (no token) |
| `loadgen` | 2 | creates the source systems and loads `data/` into them |
| `extract` | 3 | copies each source, untransformed, into `s3://landing/raw/` (bronze) |
| `transform` | 4 | cleans bronze into Iceberg tables in `staging` (silver) |
| `integrate` | 5 | joins the silver tables into curated Iceberg tables in `marts` (gold) |
| `serve` | 7 | verifies Glue registration, saves Athena queries, and records query results |

If a step fails its checks, it exits non-zero, the steps after it don't start, and
`up` reports `service "<name>" didn't complete successfully`. Every step is safe to
rerun: running `up` again runs the whole chain again without duplicating data.

To rerun a single step without its upstream steps, add `--no-deps`:

```bash
docker compose run --rm --no-deps transform
```

Without `--no-deps`, `run` first reruns every step that the service depends on.

## Smoke test (optional)

```bash
docker compose run --rm smoke-test; echo "exit=$?"
```

Use this to check the platform on its own, for example after a Docker or image change.
Exit code `0` means the platform works end to end. The smoke test is not part
of `up`; it runs only when you call it. It reruns the bootstrap, then checks:

1. The three S3 buckets exist.
2. The three Glue databases exist, each with the right location.
3. Spark can create, insert into and read an Iceberg table. A 19-digit ID must come back exact.
4. The create-or-replace DDL the pipeline jobs rely on works: `CREATE SCHEMA IF NOT EXISTS` followed by `CREATE OR REPLACE TABLE … AS SELECT`.
5. Spark can write and read raw files in `s3a://landing/` through S3A.
6. The table's files land under `s3://warehouse/raw/`.
7. PyIceberg reads the same rows and snapshots.
8. Athena returns the same result. The first run takes about 30 s while the sidecar starts.

When it finishes, the test deletes only what it created (`raw.smoke_test`,
`staging.smoke_test`, `s3://landing/_smoke/`); pipeline data is untouched. To keep the test tables for inspection, set `KEEP_SMOKE=1`:
`KEEP_SMOKE=1 docker compose run --rm smoke-test`.
Scripts: [tests/smoke/](tests/smoke/).

## Step 2: source systems (`loadgen`)

```bash
docker compose logs loadgen                       # after `up`
RELOAD=1 docker compose run --rm --no-deps loadgen   # empty every source and load it again
```

`loadgen` creates the source systems through the AWS API, loads `data/` into them, and counts each one:

| Dataset | Source system | Baseline |
|---|---|---|
| `listings.csv` | RDS PostgreSQL `airbnb-db`, table `listings` | 4,368 rows |
| `neighbourhoods.geojson` | DocumentDB `airbnb-geo`, collection `neighbourhoods` | 26 documents |
| census workbook (`.xlsm`) | S3 bucket `census-source` | 1 object, 23 sheets, 9,031 non-empty cells |

The log ends with `done: all source counts match the files`. If any count
differs from the files, the container exits non-zero. Counts are written to
[docs/source-baseline.json](docs/source-baseline.json). On a rerun, sources that already exist are left alone.
Reasons for each system: [docs/source-systems.md](docs/source-systems.md).

## Step 3: bronze layer (`extract`)

```bash
docker compose run --rm --no-deps extract         # rerun on its own
```

The `extract` service copies each dataset, untransformed, from its source system to
`s3://landing/raw/<dataset>/<YYYY-MM-DD>/`:

| Dataset | Landed as |
|---|---|
| listings | `listings.csv` (Postgres `COPY` output) |
| neighbourhoods | `neighbourhoods.ndjson` (one document per line) |
| census | the `.xlsm`, byte for byte |

Each folder gets a `_manifest.json` with the source system, extract times, files,
checksums and counts. A local copy goes in [docs/bronze-manifests/](docs/bronze-manifests/).
The landed counts are checked against [docs/source-baseline.json](docs/source-baseline.json),
and the job exits non-zero on any mismatch. A rerun on the same day replaces that
day's folder, so data is never duplicated. Details: [docs/bronze-layer.md](docs/bronze-layer.md).

## Step 4: silver layer (`transform`)

```bash
docker compose run --rm --no-deps transform       # rerun on its own
BRONZE_DATE=2026-12-14 docker compose run --rm --no-deps transform   # clean a specific bronze date
```

The `transform` service is a one-shot `spark-submit` of [jobs/clean/run_all.py](jobs/clean/run_all.py)
in the Spark image. It reads the latest complete bronze folder of each dataset (checksums
verified against the manifest), sets explicit types, flattens and explodes the GeoJSON, parses
the census workbook, normalizes join keys and flags duplicates. It writes these Iceberg tables to the Glue database `staging`:

| Table | One row per | Rows |
|---|---|---|
| `listings` | listing | 4,368 |
| `neighbourhoods` (+ `neighbourhood_rings`, `neighbourhood_points`) | neighbourhood polygon (ring, vertex) | 26 (44, 32,295) |
| `census_measures` | topic × geography × measure | 1,450 |
| `census_cells` | workbook cell (lossless) | 9,086 |
| `neighbourhood_crosswalk`, `census_sheet_config` | seed row | 26, 4 |

All checks run before anything is written. If one fails, the job exits non-zero and
leaves the existing tables alone. A rerun replaces each table, so rows are never duplicated, and the old contents
stay as an Iceberg snapshot. Check results go to `staging.dq_clean_checks` and
[docs/silver-summary.json](docs/silver-summary.json). Details: [docs/silver-layer.md](docs/silver-layer.md).

## Step 5: gold layer (`integrate`)

```bash
docker compose run --rm --no-deps integrate       # rerun on its own
```

The `integrate` service is a one-shot `spark-submit` of [jobs/integrate/run_all.py](jobs/integrate/run_all.py).
It joins listings → neighbourhood polygons on `neighbourhood_key`, and both → census through the crosswalk
(25 Airbnb neighbourhoods → 22 census neighborhoods). It audits every join from both sides, checks the name
join against point-in-polygon, and writes these Iceberg tables to the Glue database `marts`:

| Table | One row per | Answers |
|---|---|---|
| `listing_popularity` | listing (all 4,368), with neighbourhood + census features and its Q1 popularity tier | Q1 |
| `popularity_comparison` | (variant, tier): top 25% of short-term listings vs the rest | Q1 |
| `neighborhood_profile` | census neighborhood (22): listing concentration + demographics | Q2 |
| `join_audit` | side of a join: rows that fail to join, and why | spec |

It fails closed like `transform`. Check results go to `marts.dq_integrate_checks` and
[docs/gold-summary.json](docs/gold-summary.json). Details: [docs/gold-layer.md](docs/gold-layer.md).

## Step 7: Athena serving (`serve`)

```bash
docker compose run --rm --no-deps serve       # rerun serving against existing marts tables
```

The `serve` job runs after `integrate`. Spark's Iceberg writes register the four curated tables in the Glue
Data Catalog; `serve` verifies that all four are registered and queryable from Athena. It then creates or
updates three saved queries in Athena:

| Saved query | Answers |
|---|---|
| `q1_popularity_comparison` | What distinguishes the top 25% of short-term listings from the rest? |
| `q1_popularity_robustness` | Does the Q1 comparison hold when possible duplicates are excluded or a different review metric is used? |
| `q2_neighborhood_concentration` | Which neighborhoods have the highest listing concentration, and what are their demographics? |

The job runs each saved query, checks the expected row count, and writes the query text and results to
[docs/athena-summary.json](docs/athena-summary.json). Report-ready results and answers are in
[docs/report-notes/step-7-athena.md](docs/report-notes/step-7-athena.md). The full `docker compose up` chain ends
with `serve`; any failed Glue/Athena check makes the service exit non-zero.

## Everyday commands

```bash
# Shell or one-off commands in the Spark container (AWS CLI is preconfigured)
docker compose exec spark-iceberg bash
docker compose exec spark-iceberg aws s3 ls
docker compose exec spark-iceberg aws glue get-databases

# Run a Spark job
docker compose exec spark-iceberg spark-submit /path/to/job.py

# Stop and start. State persists (FLOCI_STORAGE_MODE=hybrid).
# `start` also reruns the one-shot pipeline steps.
docker compose stop
docker compose start

# Full reset: deletes all buckets, tables and Floci state
docker compose down -v
```

In Spark SQL the default catalog is `glue`, so write `raw.listings`, not
`glue.raw.listings`. In notebooks, a cell starting with `%%sql` runs Spark SQL
and returns a pandas DataFrame.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `Read-only file system` from Spark or Docker | The host disk is full, so Docker Desktop's storage turned read-only. Free disk space, restart Docker Desktop, and optionally run `docker image prune -a` and `docker builder prune`. |
| `Conflict. The container name … is already in use` | Another project uses a fixed container name. This repo's compose file sets no `container_name` for this reason. |
| `port is already allocated` on 4566, 8888 or 4040 | Another Floci or Spark project is running. Stop it first; only one can run at a time. |
| Athena check stays `QUEUED`/`RUNNING` | The Docker socket isn't available to Floci. Check the Docker Desktop setting above. |
| `dependency failed to start: container …-floci-1 is unhealthy` | Floci was slow to restore its state after an unclean stop. The compose healthcheck now allows 180 s. If it still happens, run `docker compose logs floci` (look for `Listening on: http://0.0.0.0:4566`), then run `up` again. |
| `service "bootstrap" didn't complete successfully` | Run `docker compose logs bootstrap`. Later steps and `spark-iceberg` wait for the bootstrap, so they don't start. |
| `loadgen`/`extract`: `DocumentDB connection not ready ... No route to host` after a Docker restart | Floci restarts the RDS sidecar but not the DocumentDB one, and it still reports the old IP. Run `docker start floci-aws-docdb-airbnb-geo`. If its new IP differs from `aws docdb describe-db-clusters` (run in `spark-iceberg`), re-attach it at the reported IP: `docker network disconnect ds4300-project02_lakehouse_net floci-aws-docdb-airbnb-geo && docker network connect --ip <reported-ip> ds4300-project02_lakehouse_net floci-aws-docdb-airbnb-geo`. |
| `CREATE TABLE` rejected by Glue | The database has no `LocationUri`. Create databases only through the bootstrap, or use `CREATE DATABASE … LOCATION 's3://warehouse/<db>'`. |

## Differences from the reference

- `docker-compose.yaml` has no `container_name` lines, to avoid clashes with other
  Floci projects on the same machine. Other containers still reach the services
  by service name (`floci`, `spark-iceberg`).
- The bootstrap runs in its own one-shot `bootstrap` service, not inside the `spark-iceberg`
  command, so the pipeline steps can wait for it to finish.
- `docker-compose.yaml` adds the pipeline services `loadgen`, `extract`, `transform` and `integrate`,
  chained with `depends_on: condition: service_completed_successfully`.
- `docker-compose.yaml` adds the `smoke-test` service, in the `test` profile.
- `docker-compose.yaml` overrides only the timing of Floci's healthcheck (`start_period: 180s`), keeping the image's
  own test. After an unclean stop, Floci can take more than 70 s to restore its state, which is longer than the image's
  roughly 35 s window, and `up` then failed with `container ... is unhealthy`.
- The bootstrap creates the `landing` bucket and the `raw`, `staging` and `marts` databases.
- `spark/log4j2.properties` is written for this repo. The reference's Dockerfile copies it but never shows it.
- `spark/Dockerfile` leaves out the reference's Postgres JDBC jar (Spark never connects to Postgres:
  the bronze extract uses psycopg in the `loadgen` image) and sets `PYTHONPATH=/home/iceberg/jobs`
  so the jobs can import their shared code in `jobs/lib/`.

## Layout

```
docker-compose.yaml        platform + pipeline chain: bootstrap -> loadgen -> extract -> transform -> integrate (+ smoke-test profile)
loadgen/                   source loader (load_sources.py) + bronze extract/load (extract_load.py)
jobs/clean/                Step 4 Spark jobs: bronze -> staging Iceberg tables (run_all.py is the entry point)
jobs/integrate/            Step 5 Spark job: staging -> marts curated Iceberg tables + join audit (run_all.py)
jobs/lib/                  code shared by the Spark jobs: run plumbing + checks (pipeline.py), join keys (keys.py)
.env.example               host-side AWS env vars (only if you install the AWS CLI on the host)
init/                      idempotent bootstrap: buckets + Glue databases
spark/                     Spark image: Dockerfile, catalog config, Jupyter launcher
tests/smoke/               Phase 1 platform smoke test
seeds/                     census sheet config + neighbourhood crosswalk (loaded into staging by Step 4)
docs/                      source profile, source systems, baseline counts, bronze manifests, silver/gold summaries, Floci reference
data/                      raw source files (gitignored)
notebooks/                 Jupyter notebooks (mounted into spark-iceberg): step3/4/5_checks re-check each layer by hand
```
