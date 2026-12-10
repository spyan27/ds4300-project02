# Source systems

Each dataset is loaded into the kind of system it would come from in a real
deployment. The lakehouse then extracts from those systems, not from the files
in `data/`. All three systems are created through the AWS API and emulated by Floci.
The loader is [loadgen/load_sources.py](../loadgen/load_sources.py), and the
machine-readable baseline is [source-baseline.json](source-baseline.json).

```bash
docker compose -f docker-compose.yaml -f compose-sources.yaml up -d --build
docker compose -f docker-compose.yaml -f compose-sources.yaml logs -f loadgen   # ends with "done: all source counts match the files"
```

| Dataset | Role | Source system | Location |
|---|---|---|---|
| `listings.csv` | provided | Amazon RDS for PostgreSQL | instance `airbnb-db`, database `airbnb`, table `public.listings` |
| `neighbourhoods.geojson` | provided | Amazon DocumentDB (MongoDB-compatible) | cluster `airbnb-geo`, database `airbnb`, collection `neighbourhoods` |
| `2015-2019_neighborhood_tables_2021.12.21.xlsm` | third dataset | Amazon S3 | `s3://census-source/bpda/neighborhood-demographics/acs-2015-2019/<file>` |

## Why each system

### `listings.csv` → RDS PostgreSQL (relational)

- **The data is a table.** Every row has the same 19 columns, and `id` is a
  unique key (4,368 of 4,368). That fits a relational table with a primary key.
- **Typed columns protect the IDs.** `id`, `host_id` and `host_profile_id` are
  19-digit integers. In Postgres they are `BIGINT`, so they never pass through a
  float, which would corrupt the low digits (see the source profile). The baseline
  checks this: `max(id)` matches the file exactly.
- **It is what Airbnb-style listing data looks like in practice:** an operational
  database that changes row by row. Spark reads it over JDBC, and the driver is
  already in the Spark image.
- **Values are stored as published.** `price` stays `TEXT`, because other Inside
  Airbnb snapshots write it as `"$1,234.00"`. License codes keep their
  inconsistent case, and blanks become `NULL`. Cleaning belongs to staging, not to the source.
- Postgres parses the CSV itself (`COPY … FORMAT csv`), so the 7 names with
  embedded newlines load intact.

### `neighbourhoods.geojson` → DocumentDB (document store)

- **The data is JSON documents, not rows.** Each GeoJSON Feature is a
  self-contained JSON object: `type`, `properties`, and a `geometry` whose
  coordinates are arrays nested four levels deep (`MultiPolygon` → polygon → ring → point).
  A relational table would have to flatten that structure or store it as an opaque
  string. A document store keeps each feature exactly as published.
- **One document per feature, keyed by name.** `_id` is the neighbourhood name
  (26 unique names for 26 features), so rerunning the loader can never duplicate a polygon.
- **MongoDB's data model includes GeoJSON.** It is the standard document-store
  choice for geographic data.
- **No geospatial index on purpose.** 4 of the 26 polygons self-intersect, and a
  `2dsphere` index rejects invalid geometry. The source keeps the polygons as
  published, and the lakehouse repairs them (`ST_MakeValid`).
- A relational database isn't required for 26 documents. This keeps the two provided
  datasets in systems that match their formats: tabular CSV in a relational
  database, JSON documents in a document database.

### Census workbook → S3 (object storage)

- **The dataset is a published file, not a database.** BPDA distributes it as a
  macro-enabled Excel workbook: 23 sheets, each a formatted report with titles,
  headers that span two rows, merged cells and footnotes (source profile, section 3).
  No row or document model holds it without first parsing it, and parsing
  is the ingest step's job.
- **Object storage keeps the original byte for byte.** The baseline records its
  SHA-256, so the ingest step can prove it parsed the exact published file. The object also
  carries its publisher and ACS vintage as S3 metadata.
- **This is how the data reaches a real pipeline:** downloaded from an open-data
  portal and dropped in a bucket. The ingest step reads it from S3 with
  `openpyxl` (`keep_vba=False, data_only=True`, so macros are never loaded).
- It has its own bucket, separate from the lake's `landing` bucket, so the source
  stays independent of the lakehouse.

## Baseline counts

Measured on 2026-12-10 by querying each source system after the load. Every
count matches the count parsed from the file in `data/`.

| Dataset | Source system | Unit | Baseline |
|---|---|---|---|
| `listings.csv` | RDS PostgreSQL `listings` | rows | **4,368** (4,368 distinct `id`; max `id` 1777541222885470638) |
| `neighbourhoods.geojson` | DocumentDB `neighbourhoods` | documents | **26** (26 distinct names) |
| census workbook | S3 `census-source` | objects / sheets / non-empty cells | **1 / 23 / 9,031** (158,232 bytes, SHA-256 `2ea7ee41…426deb38`) |

**About the cell count:** the source profile expects 9,086 cells. That figure
includes copying merged-cell values across their ranges, which adds 55 cells
(9,031 + 55 = 9,086). The source holds the workbook as published, so its baseline
is 9,031. The raw cells table built in Phase 2 should reach 9,086.

These counts are the reference for the next phase. Raw tables in the lakehouse should
reproduce them (4,368 listing rows, 26 neighbourhood rows, 9,086 cells once merged
ranges are filled).

## Access for the ingest jobs

Each database has a read-only `etluser` / `etlpassword` login. It can read, and a
write is refused. The ingest jobs must use it, not the master user. Endpoints are
discovered through the AWS API, never hard-coded:

```python
import boto3
pg = boto3.client("rds").describe_db_instances(DBInstanceIdentifier="airbnb-db")["DBInstances"][0]["Endpoint"]
jdbc_url = f"jdbc:postgresql://{pg['Address']}:{pg['Port']}/airbnb"

doc = boto3.client("docdb").describe_db_clusters(DBClusterIdentifier="airbnb-geo")["DBClusters"][0]
mongo_uri = f"mongodb://etluser:etlpassword@{doc['Endpoint']}:{doc['Port']}/?authSource=admin&retryWrites=false"
```

Both are reachable only inside the Docker network (`lakehouse_net`). The Spark image
has the Postgres JDBC driver but no MongoDB connector yet. The Phase 2 job can read
the 26 documents with `pymongo`, or the MongoDB Spark connector jar can be added to `spark/Dockerfile`.

## Rerunning

- The loader is idempotent: an existing instance, cluster, bucket, table or object
  is left alone, and the counts are measured again on every run.
- `RELOAD=1 docker compose -f docker-compose.yaml -f compose-sources.yaml run --rm loadgen`
  empties each source and loads it again.
- RDS and DocumentDB run as sidecar containers that Floci starts. `docker compose down -v`
  wipes Floci's state; run the loader again afterwards.
