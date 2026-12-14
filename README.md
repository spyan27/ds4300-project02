# ds4300-project02

ELT lakehouse for Boston Airbnb listings joined to neighborhood census data.
All AWS services (S3, Glue Data Catalog, Athena) are emulated locally by
[Floci](https://floci.io). Spark and Iceberg do the compute.

- [docs/project-spec.md](docs/project-spec.md): assignment spec and per-step checklists
- [docs/report-notes/](docs/report-notes/): per-step notes for the final report deck
- [docs/source-profile.md](docs/source-profile.md): Phase 0 source profiling (layouts, data-quality rules)
- [docs/source-systems.md](docs/source-systems.md): where each dataset is loaded, why, and its baseline counts
- [docs/bronze-layer.md](docs/bronze-layer.md): Step 3 extract + load into `s3://landing/raw/`, manifests, rerun safety
- [floci-lakehouse-config-reference.md](floci-lakehouse-config-reference.md): the platform spec this setup is copied from

## Prerequisites

- Docker Desktop, with **Settings → Advanced → "Allow the default Docker socket to be used"** turned on.
  Floci starts Athena as a sidecar container through that socket.
- About **20 GB of free disk** on the host. The Spark image alone is about 2.9 GB.
- Free host ports: `4566` (Floci), `8888` (Jupyter), `4040` (Spark UI).
- Source files in `data/`. They are gitignored; see the source profile for where they come from.

No AWS CLI or Python is needed on the host: everything runs in containers.

## Quick start

```bash
docker compose up -d --build                   # first build takes about 5–10 min
docker compose logs spark-iceberg | grep bootstrap
docker compose run --rm smoke-test; echo "exit=$?"
```

`up` starts two services:

| Service | What it does | Reach it at |
|---|---|---|
| `floci` | S3, Glue, Athena, STS emulator | `http://localhost:4566` (web console: `/_floci/ui`) |
| `spark-iceberg` | Spark 3.5 + Iceberg 1.9.2, PyIceberg, AWS CLI, JupyterLab | `http://localhost:8888` (no token) |

When `spark-iceberg` starts, it runs [init/01-bootstrap-lake.sh](init/01-bootstrap-lake.sh).
The script is idempotent and creates:

- S3 buckets: `warehouse` (Iceberg tables), `athena-results`, `landing` (raw files)
- Glue databases: `raw`, `staging`, `marts`, each with `LocationUri = s3://warehouse/<db>`

## Smoke test

```bash
docker compose run --rm smoke-test
```

Exit code `0` means the platform works end to end. The smoke test is not part
of `up`; it runs only when you call it. It reruns the bootstrap, then checks:

1. The three S3 buckets exist.
2. The three Glue databases exist, each with the right location.
3. Spark can create, insert into and read an Iceberg table. A 19-digit ID must come back exact.
4. The DDL dbt-spark issues works: `CREATE SCHEMA IF NOT EXISTS` followed by `CREATE OR REPLACE TABLE … AS SELECT`.
5. Spark can write and read raw files in `s3a://landing/` through S3A.
6. The table's files land under `s3://warehouse/raw/`.
7. PyIceberg reads the same rows and snapshots.
8. Athena returns the same result. The first run takes about 30 s while the sidecar starts.

When it finishes, the test deletes everything it created, so `landing` is left
empty. To keep the test tables for inspection, set `KEEP_SMOKE=1`:
`KEEP_SMOKE=1 docker compose run --rm smoke-test`.
Scripts: [tests/smoke/](tests/smoke/).

## Source systems

```bash
docker compose -f docker-compose.yaml -f compose-sources.yaml up -d --build
docker compose -f docker-compose.yaml -f compose-sources.yaml logs -f loadgen
```

The [compose-sources.yaml](compose-sources.yaml) overlay adds `loadgen`, a one-shot container. It creates
the source systems through the AWS API, loads `data/` into them, and counts each one:

| Dataset | Source system | Baseline |
|---|---|---|
| `listings.csv` | RDS PostgreSQL `airbnb-db`, table `listings` | 4,368 rows |
| `neighbourhoods.geojson` | DocumentDB `airbnb-geo`, collection `neighbourhoods` | 26 documents |
| census workbook (`.xlsm`) | S3 bucket `census-source` | 1 object, 23 sheets, 9,031 non-empty cells |

The log ends with `done: all source counts match the files`. If any count
differs from the files, the container exits non-zero. Counts are written to
[docs/source-baseline.json](docs/source-baseline.json). The loader is safe to rerun; `RELOAD=1` reloads every source.
Reasons for each system: [docs/source-systems.md](docs/source-systems.md).

## Bronze layer (extract + load)

```bash
docker compose -f docker-compose.yaml -f compose-sources.yaml run --rm extract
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

## Everyday commands

```bash
# Shell or one-off commands in the Spark container (AWS CLI is preconfigured)
docker compose exec spark-iceberg bash
docker compose exec spark-iceberg aws s3 ls
docker compose exec spark-iceberg aws glue get-databases

# Run a Spark job
docker compose exec spark-iceberg spark-submit /path/to/job.py

# Stop and start. State persists (FLOCI_STORAGE_MODE=hybrid)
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
| `spark-iceberg` exits right after starting | The bootstrap failed. Run `docker compose logs spark-iceberg`. |
| `loadgen`/`extract`: `DocumentDB connection not ready ... No route to host` after a Docker restart | Floci restarts the RDS sidecar but not the DocumentDB one, and it still reports the old IP. Run `docker start floci-aws-docdb-airbnb-geo`. If its new IP differs from `aws docdb describe-db-clusters` (run in `spark-iceberg`), re-attach it at the reported IP: `docker network disconnect ds4300-project02_lakehouse_net floci-aws-docdb-airbnb-geo && docker network connect --ip <reported-ip> ds4300-project02_lakehouse_net floci-aws-docdb-airbnb-geo`. |
| `CREATE TABLE` rejected by Glue | The database has no `LocationUri`. Create databases only through the bootstrap, or use `CREATE DATABASE … LOCATION 's3://warehouse/<db>'`. |

## Differences from the reference

- `docker-compose.yaml` has no `container_name` lines, to avoid clashes with other
  Floci projects on the same machine. Other containers still reach the services
  by service name (`floci`, `spark-iceberg`).
- `docker-compose.yaml` adds the `smoke-test` service, in the `test` profile.
- The bootstrap creates the `landing` bucket and the `raw`, `staging` and `marts` databases.
- `spark/log4j2.properties` is written for this repo. The reference's Dockerfile copies it but never shows it.

## Layout

```
docker-compose.yaml        floci + spark-iceberg (+ smoke-test profile)
compose-sources.yaml       overlay: loadgen (source systems + baseline counts), extract (bronze, profile)
loadgen/                   source loader (load_sources.py) + bronze extract/load (extract_load.py)
.env.example               host-side AWS env vars (only if you install the AWS CLI on the host)
init/                      idempotent bootstrap: buckets + Glue databases
spark/                     Spark image: Dockerfile, catalog config, Jupyter launcher
tests/smoke/               Phase 1 platform smoke test
dbt/seeds/                 census sheet config + neighbourhood crosswalk (Phase 0)
docs/                      source profile, source systems, baseline counts
data/                      raw source files (gitignored)
notebooks/                 Jupyter notebooks (mounted into spark-iceberg)
```
