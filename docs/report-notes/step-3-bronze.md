# Step 3: Bronze extract and load — report notes

Sources: [../bronze-layer.md](../bronze-layer.md), [../bronze-manifests/](../bronze-manifests/),
[../../loadgen/extract_load.py](../../loadgen/extract_load.py).

## What was built

- `loadgen/extract_load.py` (Python), run as the `extract` service (same image as `loadgen`; runs in `docker compose up` after `loadgen`, or on its own with):
  ```bash
  docker compose run --rm --no-deps extract
  # log ends with "done: 3 dataset(s) landed ... all counts match Step 2"
  ```
- Uses the read-only `etluser` on both databases; endpoints from the AWS API.
- Lands each dataset, untransformed, in `s3://landing/raw/<dataset>/<YYYY-MM-DD>/` with a `_manifest.json`.
  A copy of each latest manifest goes to `docs/bronze-manifests/`.
- Options: `LOAD_DATE` (default today, UTC), `DATASETS` (subset, e.g. `DATASETS=census`).

```
s3://landing/raw/listings/2026-12-14/listings.csv
s3://landing/raw/listings/2026-12-14/_manifest.json
s3://landing/raw/neighbourhoods/2026-12-14/neighbourhoods.ndjson
s3://landing/raw/neighbourhoods/2026-12-14/_manifest.json
s3://landing/raw/census/2026-12-14/2015-2019_neighborhood_tables_2021.12.21.xlsm
s3://landing/raw/census/2026-12-14/_manifest.json
```

## Decisions and why

| Dataset | Format landed | Why |
|---|---|---|
| listings | `listings.csv` via Postgres `COPY … TO STDOUT (FORMAT csv, HEADER)` | Values exactly as stored; NULL vs `""` preserved; embedded newlines quoted. Ordered by `id`. Spark reads with `multiLine=true, escape='"'`. Done in a read-only REPEATABLE READ transaction so the count and export see the same snapshot. |
| neighbourhoods | `neighbourhoods.ndjson`, one doc per line (relaxed Extended JSON, incl. `_id`) | Keeps the nested GeoJSON intact; Spark/DuckDB/pandas read JSON Lines directly. Ordered by `_id`. |
| census | the `.xlsm`, byte for byte | Any parsing into cells would be a transformation; SHA-256 matches source and baseline. Source object metadata (publisher, vintage) carried over. Parsing happens in Step 4. |

- **`landing` bucket, not `warehouse`**: `s3://warehouse/raw/` is where the Glue `raw` database keeps Iceberg
  tables; raw files there would mix with table data.
- **Date in UTC** so the folder name doesn't depend on the machine's time zone.
- **Deterministic output**: rows/docs written in key order → a rerun with unchanged sources gives identical checksums.
- **Counts verified on the files read back from S3**, not on what was in memory.

## Rerun safety (no duplicates on the same day)

A run *replaces* its date's folder:

1. Delete the old `_manifest.json` → folder now reads as incomplete.
2. Delete every other object in the folder.
3. Write data files under fixed names; list the folder and read the files back to verify.
4. Write `_manifest.json` last — it is the commit marker.

Downstream jobs read only folders that have a `_manifest.json`. A new date writes a new folder, so older loads
stay as history.

**Tested:** two runs on 2026-12-14 (run `75e80ad1` then `259eb4a9`) left the same 6 objects; data files had
identical SHA-256s; the second manifest records `replaced_run` = `75e80ad1…`.

## Manifest fields

`dataset`, `layer`, `load_date`, `location`, `run_id` (one UUID per run), `source` (system, location, endpoint,
login, query, method), `extract_started_at` / `extract_finished_at` / `loaded_at` (UTC), `format`,
`transformation: "none"`, `files[]` (name, key, URI, content type, bytes, SHA-256, ETag, record count),
`counts.source_at_extract` / `counts.landed` / `counts.baseline`, `checks`, `replaced_run`.

The manifest is only written if every check passes; otherwise the job exits non-zero and the folder has no manifest.

## Numbers

Count reconciliation, load date 2026-12-14:

| Dataset | Check | Baseline (Step 2) | Source at extract | Landed in S3 |
|---|---|---|---|---|
| listings | rows | 4,368 | 4,368 | 4,368 |
| | distinct ids | 4,368 | 4,368 | 4,368 |
| | max id | 1777541222885470638 | same | same |
| neighbourhoods | documents | 26 | 26 | 26 |
| | distinct names | 26 | 26 | 26 |
| census | objects / bytes | 1 / 158,232 | same | same |
| | SHA-256 | `2ea7ee41…426deb38` | same | same |
| | sheets / non-empty cells | 23 / 9,031 | same | same |

File sizes and extract times (run `259eb4a9`):

| File | Bytes | Extract time |
|---|---|---|
| `listings.csv` | 823,702 | ~26 ms |
| `neighbourhoods.ndjson` | 804,965 | ~65 ms |
| `.xlsm` | 158,232 | ~9 ms |

## Evidence

- Manifests in `docs/bronze-manifests/{listings,neighbourhoods,census}.json`, all with
  `landed_matches_source: true` and `landed_matches_baseline: true`.
- Log line `done: 3 dataset(s) landed ... all counts match Step 2`.
- SHA-256 per file in the manifests — identical across the two same-day runs.

## Spec checklist

- [x] Repeatable Python extract with no transformation.
- [x] Placed under `raw/<dataset>/<date_loaded>/` (in the `landing` bucket) in a downstream-friendly format.
- [x] Manifest per dataset: source system, extract time, file names, row counts (plus checksums).
- [x] Extracted and landed counts match Step 2.
- [x] Safe to run twice on the same day — tested, no duplication.

## Slide ideas

- S3 layout tree (above) next to one trimmed manifest JSON.
- Reconciliation table: baseline → source at extract → landed, all green.
- "Rerun safety in 4 steps" diagram, with `_manifest.json` as the commit marker.
- Format choice table (CSV / NDJSON / XLSM and why).

## Issues and open questions

- Census lands as `.xlsm`, which Spark can't read natively. Justified as "no transformation", but expect the
  question; Step 4 needs an `openpyxl` parse (`data_only=True, keep_vba=False`) before Spark.
- Resolved in Step 6: `extract` now runs as part of `docker compose up`, after `loadgen` exits 0 (see step-6-validation.md).
- Same DocumentDB-after-restart issue as Step 2 can block the extract.
