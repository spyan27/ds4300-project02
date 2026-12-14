# ds4300-project02

An ELT lakehouse that joins Boston Airbnb listings to neighborhood polygons and census demographics.
AWS services (RDS, DocumentDB, S3, Glue Data Catalog, Athena) are emulated locally by
[Floci](https://floci.io). Spark and Iceberg do the compute. One command runs everything.

**Business questions**

1. What distinguishes Boston's most popular short-term Airbnb listings (top 25% by reviews in the last 12 months) from the rest?
2. Which neighborhoods have the highest concentration of Airbnb listings, and what are their demographics?

Answers and query results: [docs/report-notes/step-7-athena.md](docs/report-notes/step-7-athena.md).

## Data sources

The source files are not in git. Download them into `data/` before running the pipeline:

| File | Source |
|---|---|
| `data/listings.csv` | [Inside Airbnb](https://insideairbnb.com/get-the-data/), **Boston, Massachusetts**: `listings.csv` (summary listings) |
| `data/neighbourhoods.geojson` | [Inside Airbnb](https://insideairbnb.com/get-the-data/), **Boston, Massachusetts**: `neighbourhoods.geojson` |
| `data/2015-2019_neighborhood_tables_2021.12.21.xlsm` | [Analyze Boston: Neighborhood Demographics](https://data.boston.gov/dataset/neighborhood-demographics), the 2015-2019 workbook |

Keep the file names exactly as shown. `loadgen` reads these paths and checks its counts against them.

## Run it

**Prerequisites**

- Docker Desktop, with **Settings → Advanced → "Allow the default Docker socket to be used"** turned on.
  Floci starts the Athena, RDS and DocumentDB containers through that socket.
- About 20 GB of free disk space (the Spark image alone is about 2.9 GB).
- Free host ports `4566` (Floci), `8888` (Jupyter) and `4040` (Spark UI).
- The three files above in `data/`. Nothing else is needed on the host: no AWS CLI and no Python.

**One command**

```bash
docker compose up --build
```

The first image build takes about 5–10 minutes, and the pipeline itself takes about 10 more.
It is done when the log shows **`serve-1 exited with code 0`**. Floci and Jupyter keep running
afterwards, and `Ctrl-C` stops everything.

To run it in the background instead:

```bash
docker compose up -d --build && docker compose wait serve        # prints serve's exit code (0 = success)
docker compose logs loadgen extract transform integrate serve    # read each step's log
```

## The pipeline

Each step is a one-shot service. A step starts only after the one before it exits 0:

```
floci (healthy) ─► bootstrap ─► loadgen ─► extract ─► transform ─► integrate ─► serve
                       └──────► spark-iceberg (JupyterLab, http://localhost:8888)
```

| Spec step | Service | What it does | Output | Details |
|---|---|---|---|---|
| — | `bootstrap` | creates S3 buckets `landing`, `warehouse`, `athena-results` and Glue databases `raw`, `staging`, `marts` | | [init/01-bootstrap-lake.sh](init/01-bootstrap-lake.sh) |
| 2 | `loadgen` | creates the source systems and loads `data/` into them: listings → RDS PostgreSQL, neighbourhoods → DocumentDB, census workbook → S3 | baseline counts: [source-baseline.json](docs/source-baseline.json) | [source-systems.md](docs/source-systems.md) |
| 3 | `extract` | copies each source, untransformed, to `s3://landing/raw/<dataset>/<date>/` with a manifest; checks counts against the baseline | [bronze-manifests/](docs/bronze-manifests/) | [bronze-layer.md](docs/bronze-layer.md) |
| 4 | `transform` | Spark: sets types, flattens the GeoJSON, parses the census workbook, normalizes join keys, flags duplicates → Iceberg tables in `staging` | [silver-summary.json](docs/silver-summary.json) | [silver-layer.md](docs/silver-layer.md) |
| 5 | `integrate` | Spark: joins the three datasets, audits every join from both sides → curated Iceberg tables in `marts` | [gold-summary.json](docs/gold-summary.json) | [gold-layer.md](docs/gold-layer.md) |
| 7 | `serve` | checks that the curated tables are registered in Glue and queryable from Athena; creates, runs and checks three saved queries | [athena-summary.json](docs/athena-summary.json) | [step-7-athena.md](docs/report-notes/step-7-athena.md) |

Step 6 (validation) is the chain itself plus the checks inside each job: [step-6-validation.md](docs/report-notes/step-6-validation.md)
has the raw → clean → curated row-count reconciliation and three records traced by hand.

**Fails closed.** Each job runs all of its checks before it writes anything. If a check fails, the job exits non-zero,
the steps after it don't start, and `up` reports `service "<name>" didn't complete successfully`.

**Safe to rerun.** `loadgen` leaves existing sources alone, `extract` replaces the same day's folder, and the Spark
jobs create or replace each table. Running `up` again doesn't duplicate any data.

### Curated tables (`marts`)

| Table | One row per | Rows | Answers |
|---|---|---:|---|
| `listing_popularity` | listing, with its neighbourhood and census features and its Q1 popularity tier | 4,368 | Q1 |
| `popularity_comparison` | (variant, tier): top 25% of short-term listings vs. the rest | 6 | Q1 |
| `neighborhood_profile` | census neighborhood: listing concentration and demographics | 22 | Q2 |
| `join_audit` | side of a join: rows that fail to join, and why | 10 | spec |

### Athena saved queries

| Saved query | Answers |
|---|---|
| `Q1 popularity comparison` | What distinguishes the top 25% from the rest? |
| `Q1 popularity robustness` | Does Q1 hold without possible duplicates, or with a different review metric? |
| `Q2 neighborhood concentration` | Which neighborhoods have the most listings per km², and what are their demographics? |

These are saved queries rather than views because Floci's Athena emulator doesn't persist `CREATE VIEW`.

## Where to check each spec step

| Spec step | Evidence |
|---|---|
| 1. Plan | [step-1-plan.md](docs/report-notes/step-1-plan.md), [source-profile.md](docs/source-profile.md) |
| 2. Source systems | `docker compose logs loadgen`, [source-baseline.json](docs/source-baseline.json), [step-2-source-systems.md](docs/report-notes/step-2-source-systems.md) |
| 3. Bronze | [bronze-manifests/](docs/bronze-manifests/), [step-3-bronze.md](docs/report-notes/step-3-bronze.md), [notebooks/step3_checks.ipynb](notebooks/step3_checks.ipynb) |
| 4. Cleaning | [silver-summary.json](docs/silver-summary.json), [step-4-cleaning.md](docs/report-notes/step-4-cleaning.md), [notebooks/step4_checks.ipynb](notebooks/step4_checks.ipynb) |
| 5. Integration | [gold-summary.json](docs/gold-summary.json) (join audit), [step-5-integration.md](docs/report-notes/step-5-integration.md), [notebooks/step5_checks.ipynb](notebooks/step5_checks.ipynb) |
| 6. Validation | [step-6-validation.md](docs/report-notes/step-6-validation.md) |
| 7. Athena | [athena-summary.json](docs/athena-summary.json), [step-7-athena.md](docs/report-notes/step-7-athena.md) |

The assignment's checklists are in [docs/project-spec.md](docs/project-spec.md).

## Useful commands

```bash
# Rerun one step without its upstream steps (without --no-deps, run reruns them too)
docker compose run --rm --no-deps transform
RELOAD=1 docker compose run --rm --no-deps loadgen                    # empty every source and load it again
BRONZE_DATE=2026-12-14 docker compose run --rm --no-deps transform    # clean a specific bronze date

# Look around (the AWS CLI in the Spark container is preconfigured for Floci)
docker compose exec spark-iceberg aws s3 ls s3://landing/raw/ --recursive
docker compose exec spark-iceberg aws glue get-tables --database-name marts

# Stop and start; state persists. `start` also reruns the whole chain (safe, takes as long as `up`).
docker compose stop
docker compose start

# Full reset: deletes all buckets, tables and Floci state
docker compose down -v
```

In Jupyter, a cell starting with `%%sql` runs Spark SQL. The default catalog is `glue`, so write `marts.join_audit`,
not `glue.marts.join_audit`.

**Platform smoke test (optional).** `docker compose run --rm smoke-test` checks the platform on its own, without the
pipeline: buckets, Glue databases, Spark ↔ Iceberg, S3A, PyIceberg and Athena. Exit code 0 means it works. It cleans up
only what it created. Scripts: [tests/smoke/](tests/smoke/).

## Troubleshooting

| Symptom | Fix |
|---|---|
| Athena check stays `QUEUED`/`RUNNING` | Floci can't reach the Docker socket. Turn on the Docker Desktop setting under Prerequisites. |
| `port is already allocated` on 4566, 8888 or 4040 | Another Floci or Spark project is running. Stop it first. |
| `Read-only file system` from Spark or Docker | The host disk is full. Free some space, restart Docker Desktop, and optionally run `docker image prune -a` and `docker builder prune`. |
| `container …-floci-1 is unhealthy` | Floci was slow to restore its state after an unclean stop. Check `docker compose logs floci` for `Listening on: http://0.0.0.0:4566`, then run `up` again. |
| `service "<name>" didn't complete successfully` | A step's checks failed. Run `docker compose logs <name>`; the failing check is in the last lines. |
| `loadgen`/`extract`: `DocumentDB connection not ready ... No route to host` after a Docker restart | Floci restarts the RDS container but not the DocumentDB one. Run `docker start floci-aws-docdb-airbnb-geo`. If its IP differs from the one `aws docdb describe-db-clusters` reports (run inside `spark-iceberg`), reconnect it at the reported IP: `docker network disconnect ds4300-project02_lakehouse_net floci-aws-docdb-airbnb-geo && docker network connect --ip <reported-ip> ds4300-project02_lakehouse_net floci-aws-docdb-airbnb-geo`. A fresh `docker compose down -v` then `up` also avoids it. |

## Differences from the in-class reference

The platform is copied from [docs/floci-lakehouse-config-reference.md](docs/floci-lakehouse-config-reference.md), with these changes:

- **Pipeline services added:** `bootstrap`, `loadgen`, `extract`, `transform`, `integrate` and `serve`, chained with
  `depends_on: condition: service_completed_successfully`. The bootstrap moved out of the `spark-iceberg` command into
  its own service so the steps can wait for it. It also creates the `landing` bucket and the `raw`, `staging`
  and `marts` databases.
- **`serve` runs Python with boto3, not Spark.** Spark's Iceberg writes already register the tables in Glue, so `serve`
  only checks them through Athena and manages the saved queries.
- **`smoke-test` service** added, in the `test` profile, so `up` doesn't run it.
- **No `container_name` lines**, to avoid name clashes with other Floci projects on the same machine.
- **Floci healthcheck allows 180 s to start** (same test as the image's). After an unclean stop Floci can take over 70 s
  to restore its state, longer than the image's window of about 35 s.
- **Spark image:** no Postgres JDBC jar (Spark never reads Postgres; `extract` uses psycopg), adds `openpyxl`, `shapely`
  and `pyproj`, and sets `PYTHONPATH=/home/iceberg/jobs` for the shared code in `jobs/lib/`. `spark/log4j2.properties`
  is written for this repo, because the reference copies it but never shows it.

## Layout

```
docker-compose.yaml   platform + pipeline: bootstrap -> loadgen -> extract -> transform -> integrate -> serve (+ smoke-test)
init/                 bootstrap script: buckets + Glue databases
loadgen/              Step 2 source loader (load_sources.py) and Step 3 bronze extract (extract_load.py)
jobs/clean/           Step 4 Spark job: bronze -> staging Iceberg tables (entry point run_all.py)
jobs/integrate/       Step 5 Spark job: staging -> marts curated tables + join audit (run_all.py)
jobs/serve/           Step 7 job: Glue/Athena checks, saved queries, query results (run_all.py)
jobs/lib/             code shared by the jobs: run plumbing and checks (pipeline.py), join keys (keys.py)
seeds/                census sheet config + neighbourhood crosswalk (loaded into staging by Step 4)
spark/                Spark image: Dockerfile, catalog config, Jupyter launcher
notebooks/            step3/4/5_checks: re-check each layer by hand in Jupyter
tests/smoke/          platform smoke test
docs/                 layer docs, run summaries (*.json), bronze manifests, report notes, assignment spec
data/                 source files (gitignored; see Data sources)
.env.example          host-side AWS settings, only if you install the AWS CLI on the host
```
