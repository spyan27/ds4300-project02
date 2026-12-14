# Bronze layer: extract and load (Step 3)

[loadgen/extract_load.py](../loadgen/extract_load.py) copies each dataset from
its source system into S3, with no transformation:

```bash
docker compose run --rm --no-deps extract
```

It runs in the `extract` service (the loadgen image). `docker compose up` runs it after
`loadgen` succeeds; the command above reruns it on its own. It uses the read-only
`etluser` login on both databases, and finds endpoints through the AWS API.
The log ends with `done: 3 dataset(s) landed ... all counts match Step 2`. Any
count mismatch makes the job exit non-zero.

## Layout

```
s3://landing/raw/<dataset>/<date_loaded>/
  raw/listings/2026-12-14/listings.csv
  raw/listings/2026-12-14/_manifest.json
  raw/neighbourhoods/2026-12-14/neighbourhoods.ndjson
  raw/neighbourhoods/2026-12-14/_manifest.json
  raw/census/2026-12-14/2015-2019_neighborhood_tables_2021.12.21.xlsm
  raw/census/2026-12-14/_manifest.json
```

`<date_loaded>` is today's date in **UTC** (`YYYY-MM-DD`). Set `LOAD_DATE=...` to
override it. The files go in the `landing` bucket, not in `warehouse`, because
`s3://warehouse/raw/` is where the Glue `raw` database keeps its Iceberg tables.
Raw files in the same place would mix with table data.

## Formats

| Dataset | Source | Landed as | Why this format |
|---|---|---|---|
| listings | RDS PostgreSQL `public.listings` | `listings.csv` | Written by Postgres's own `COPY ... TO STDOUT (FORMAT csv, HEADER)`: values exactly as stored, NULL as an unquoted empty field, `""` for an empty string, embedded newlines quoted. Rows ordered by `id`. Spark reads it with `multiLine=true, escape='"'`. |
| neighbourhoods | DocumentDB `airbnb.neighbourhoods` | `neighbourhoods.ndjson` | One document per line, as stored (including `_id`), in relaxed Extended JSON, which is plain JSON for these documents. Keeps the nested GeoJSON geometry intact. Spark, DuckDB and pandas read JSON Lines directly. Ordered by `_id`. |
| census | S3 `census-source` | the `.xlsm` file | Byte-for-byte copy. The SHA-256 matches the source and the Step 2 baseline. The source object's metadata (publisher, ACS vintage) is carried over. Parsing the workbook into cells happens in the next step. |

Because rows and documents are written in key order, a rerun with unchanged sources
produces files with identical checksums.

## Manifest

Each dataset folder has a `_manifest.json`. A copy of the latest one for each dataset
is written to [bronze-manifests/](bronze-manifests/). Fields:

| Field | Contents |
|---|---|
| `dataset`, `layer`, `load_date`, `location` | what was loaded and where |
| `run_id` | one UUID per run, shared by all datasets in that run |
| `source` | system, location, endpoint, login used, query, method |
| `extract_started_at`, `extract_finished_at`, `loaded_at` | UTC timestamps |
| `format`, `transformation` | file format; always `"none"` |
| `files[]` | name, key, URI, content type, bytes, SHA-256, ETag, record count |
| `counts.source_at_extract` | counts queried in the source, in the same snapshot as the export (listings: one read-only REPEATABLE READ transaction) |
| `counts.landed` | counts parsed from the files **read back from S3** |
| `counts.baseline` | the Step 2 counts from [source-baseline.json](source-baseline.json) |
| `checks` | `landed_matches_source`, `landed_matches_baseline` |
| `replaced_run` | the run this one replaced on the same day, or `null` |

## Count reconciliation with Step 2

Every baseline key is checked against the source at extract time and against the landed file.
First load, run `75e80ad1`, 2026-12-14:

| Dataset | Check | Baseline (Step 2) | Source at extract | Landed in S3 |
|---|---|---|---|---|
| listings | rows | 4,368 | 4,368 | 4,368 |
| | distinct ids | 4,368 | 4,368 | 4,368 |
| | max id | 1777541222885470638 | same | same |
| neighbourhoods | documents | 26 | 26 | 26 |
| | distinct names | 26 | 26 | 26 |
| census | objects | 1 | 1 | 1 |
| | bytes | 158,232 | 158,232 | 158,232 |
| | SHA-256 | `2ea7ee41…426deb38` | same | same |
| | sheets / non-empty cells | 23 / 9,031 | 23 / 9,031 | 23 / 9,031 |

The manifest is written only if all of these match. If any check fails, the folder
is left without a manifest, which marks it as incomplete.

To check a load independently, run [notebooks/step3_checks.ipynb](../notebooks/step3_checks.ipynb)
in JupyterLab (Run All). It reads the landed files with Spark, compares them with the manifests
and the Step 2 baseline, and checks that reruns left one data file per folder.

## Rerunning is safe

A run replaces its date's folder and never adds to it:

1. Delete the old `_manifest.json`. The folder now reads as incomplete.
2. Delete every other object under the folder.
3. Write the data files under fixed names, then list the folder and read the files back to verify them.
4. Write `_manifest.json` last. It is the commit marker.

Tested: running twice on 2026-12-14 left the same 6 objects. The data files had identical
SHA-256s, and the second manifest recorded `replaced_run` = the first run. A run on a new date
writes a new folder, so earlier loads stay as history.

**Downstream jobs should read only folders that have a `_manifest.json`.** A folder
without one is a load that failed or is still running.

## Options

| Variable | Default | Purpose |
|---|---|---|
| `LOAD_DATE` | today (UTC) | folder date |
| `DATASETS` | `listings,neighbourhoods,census` | load a subset, e.g. `DATASETS=census` |

```bash
LOAD_DATE=2026-12-13 DATASETS=listings docker compose run --rm --no-deps extract
```
