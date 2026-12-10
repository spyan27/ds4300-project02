"""Load the three project datasets into their source systems on Floci, then
record a baseline count for each one.

| Dataset                  | Source system                    | Unit counted          |
|--------------------------|----------------------------------|-----------------------|
| listings.csv             | RDS PostgreSQL, table `listings` | rows                  |
| neighbourhoods.geojson   | DocumentDB, `neighbourhoods`     | documents (features)  |
| census workbook (.xlsm)  | S3 bucket `census-source`        | objects, sheets, cells|

Every system is created through the AWS API (rds, docdb, s3), as on real AWS.
See docs/source-systems.md for why each dataset lives where it does.

Safe to rerun: an existing instance, cluster, bucket or populated table is
left alone. Set RELOAD=1 to empty each source and load it again.

The baseline is measured by querying each source system after the load, not by
reading the files. Each count is checked against the count parsed from the file
in data/; any mismatch makes the loader exit non-zero. The result is written to
BASELINE_OUT (docs/source-baseline.json through the compose mount).
"""

import csv
import hashlib
import json
import os
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
import openpyxl
import psycopg
import pymongo
from botocore.exceptions import ClientError

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
LISTINGS_CSV = DATA_DIR / "listings.csv"
NEIGHBOURHOODS_GEOJSON = DATA_DIR / "neighbourhoods.geojson"
CENSUS_XLSM = DATA_DIR / "2015-2019_neighborhood_tables_2021.12.21.xlsm"
BASELINE_OUT = os.environ.get("BASELINE_OUT", "/out/source-baseline.json")
RELOAD = os.environ.get("RELOAD", "0") == "1"

# RDS PostgreSQL: Inside Airbnb listings
RDS_INSTANCE = "airbnb-db"
RDS_DB = "airbnb"
RDS_USER = "postgresuser"
RDS_PASSWORD = "postgrespw"
LISTINGS_COLUMNS = [
    "id", "name", "host_id", "host_profile_id", "host_name", "neighbourhood_group",
    "neighbourhood", "latitude", "longitude", "room_type", "price", "minimum_nights",
    "number_of_reviews", "last_review", "reviews_per_month",
    "calculated_host_listings_count", "availability_365", "number_of_reviews_ltm", "license",
]

# DocumentDB: Inside Airbnb neighbourhood polygons
DOCDB_CLUSTER = "airbnb-geo"
DOCDB_INSTANCE = "airbnb-geo-1"
DOCDB_DB = "airbnb"
DOCDB_COLLECTION = "neighbourhoods"
DOCDB_USER = "docdbuser"
DOCDB_PASSWORD = "docdbpassword"
DOCDB_TLS = os.environ.get("DOCDB_TLS", "0") == "1"  # real DocumentDB: TLS on by default

# S3: BPDA census workbook, kept as the published file
CENSUS_BUCKET = "census-source"
CENSUS_KEY = f"bpda/neighborhood-demographics/acs-2015-2019/{CENSUS_XLSM.name}"

WAIT_S = 300


def log(message):
    print(f"[loadgen] {message}", flush=True)


def wait_until(what, check, timeout=WAIT_S, interval=2):
    """Call check() until it returns a truthy value; raise after timeout seconds."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            result = check()
        except Exception as e:  # source still starting: connection refused, auth not ready, ...
            result, last_error = None, e
        else:
            last_error = None
        if result:
            return result
        if time.monotonic() > deadline:
            raise TimeoutError(f"{what} not ready after {timeout}s (last error: {last_error})")
        time.sleep(interval)


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


# ---------------------------------------------------------------- listings → RDS PostgreSQL

def ensure_rds_instance():
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=RDS_INSTANCE,
            Engine="postgres",
            DBInstanceClass="db.t3.micro",
            AllocatedStorage=20,
            DBName=RDS_DB,
            MasterUsername=RDS_USER,
            MasterUserPassword=RDS_PASSWORD,
        )
        log(f"creating RDS instance {RDS_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise
        log(f"RDS instance {RDS_INSTANCE} exists")

    def available():
        db = rds.describe_db_instances(DBInstanceIdentifier=RDS_INSTANCE)["DBInstances"][0]
        return db["Endpoint"] if db["DBInstanceStatus"] == "available" else None

    endpoint = wait_until(f"RDS instance {RDS_INSTANCE}", available)
    log(f"RDS instance available at {endpoint['Address']}:{endpoint['Port']}")
    return endpoint


def pg_connect(endpoint):
    return wait_until(
        "Postgres connection",
        lambda: psycopg.connect(
            host=endpoint["Address"], port=endpoint["Port"], dbname=RDS_DB,
            user=RDS_USER, password=RDS_PASSWORD, autocommit=True,
        ),
        timeout=120,
    )


def load_listings(conn):
    with open(LISTINGS_CSV, newline="", encoding="utf-8") as f:
        header = next(csv.reader(f))
    unknown = [c for c in header if c not in LISTINGS_COLUMNS]
    if unknown or "id" not in header:
        sys.exit(f"[loadgen] listings.csv header does not match the source schema: unknown={unknown}")

    with conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("bootstrap.sql").read_text())
        if RELOAD:
            cur.execute("TRUNCATE listings")
            log("RELOAD=1: truncated listings")
        cur.execute("SELECT count(*) FROM listings")
        if cur.fetchone()[0] > 0:
            log("listings already loaded")
            return
        # Postgres parses the CSV itself: quoted embedded newlines are kept, and an
        # unquoted empty field becomes NULL. The column list comes from the file's
        # header, so a snapshot without e.g. host_profile_id still loads.
        with cur.copy(f"COPY listings ({', '.join(header)}) FROM STDIN WITH (FORMAT csv, HEADER true)") as copy:
            with open(LISTINGS_CSV, "rb") as f:
                while chunk := f.read(1 << 16):
                    copy.write(chunk)
        log(f"loaded {LISTINGS_CSV.name} into RDS {RDS_INSTANCE}/{RDS_DB}.listings")


def listings_counts_from_file():
    with open(LISTINGS_CSV, newline="", encoding="utf-8") as f:
        ids = [int(row["id"]) for row in csv.DictReader(f)]
    return {"rows": len(ids), "distinct_ids": len(set(ids)), "max_id": max(ids)}


def listings_counts_from_source(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*), count(DISTINCT id), max(id) FROM listings")
        rows, distinct_ids, max_id = cur.fetchone()
    return {"rows": rows, "distinct_ids": distinct_ids, "max_id": max_id}


# ---------------------------------------------------------------- neighbourhoods → DocumentDB

def ensure_docdb_cluster():
    docdb = boto3.client("docdb")
    try:
        docdb.create_db_cluster(
            DBClusterIdentifier=DOCDB_CLUSTER,
            Engine="docdb",
            MasterUsername=DOCDB_USER,
            MasterUserPassword=DOCDB_PASSWORD,
        )
        log(f"creating DocumentDB cluster {DOCDB_CLUSTER}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBClusterAlreadyExistsFault", "DBClusterAlreadyExists"):
            raise
        log(f"DocumentDB cluster {DOCDB_CLUSTER} exists")
    try:
        docdb.create_db_instance(
            DBInstanceIdentifier=DOCDB_INSTANCE,
            DBInstanceClass="db.t3.medium",
            Engine="docdb",
            DBClusterIdentifier=DOCDB_CLUSTER,
        )
        log(f"creating DocumentDB instance {DOCDB_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise

    def available():
        cluster = docdb.describe_db_clusters(DBClusterIdentifier=DOCDB_CLUSTER)["DBClusters"][0]
        if cluster["Status"] == "available" and cluster.get("Endpoint"):
            return {"Address": cluster["Endpoint"], "Port": cluster["Port"]}
        return None

    endpoint = wait_until(f"DocumentDB cluster {DOCDB_CLUSTER}", available)
    log(f"DocumentDB cluster available at {endpoint['Address']}:{endpoint['Port']}")
    return endpoint


def mongo_connect(endpoint):
    client = pymongo.MongoClient(
        host=endpoint["Address"], port=endpoint["Port"],
        username=DOCDB_USER, password=DOCDB_PASSWORD,
        tls=DOCDB_TLS, retryWrites=False,  # DocumentDB does not support retryable writes
        serverSelectionTimeoutMS=5000,
    )
    wait_until("DocumentDB connection", lambda: client.admin.command("ping"), timeout=120)
    return client


def ensure_docdb_readonly_user(client):
    """etluser may read the airbnb database and nothing else (mirrors the Postgres login)."""
    if client.admin.command("usersInfo", "etluser")["users"]:
        return
    client.admin.command(
        "createUser", "etluser", pwd="etlpassword", roles=[{"role": "read", "db": DOCDB_DB}],
    )
    log("created DocumentDB read-only user etluser")


def load_neighbourhoods(client):
    collection = client[DOCDB_DB][DOCDB_COLLECTION]
    if RELOAD:
        collection.delete_many({})
        log(f"RELOAD=1: emptied {DOCDB_DB}.{DOCDB_COLLECTION}")
    if collection.estimated_document_count() > 0:
        log(f"{DOCDB_COLLECTION} already loaded")
        return
    with open(NEIGHBOURHOODS_GEOJSON, encoding="utf-8") as f:
        features = json.load(f)["features"]
    # One document per GeoJSON Feature, stored unchanged. The neighbourhood name is
    # unique (26 of 26) and becomes _id, so a reload can never duplicate a polygon.
    # No 2dsphere index: 4 polygons self-intersect (see source profile), which a
    # geospatial index rejects; geometry repair belongs to the lakehouse.
    collection.insert_many([{"_id": f["properties"]["neighbourhood"], **f} for f in features], ordered=True)
    log(f"loaded {len(features)} features into DocumentDB {DOCDB_DB}.{DOCDB_COLLECTION}")


def neighbourhoods_counts_from_file():
    with open(NEIGHBOURHOODS_GEOJSON, encoding="utf-8") as f:
        features = json.load(f)["features"]
    return {
        "documents": len(features),
        "distinct_names": len({f["properties"]["neighbourhood"] for f in features}),
    }


def neighbourhoods_counts_from_source(client):
    collection = client[DOCDB_DB][DOCDB_COLLECTION]
    return {
        "documents": collection.count_documents({}),
        "distinct_names": len(collection.distinct("properties.neighbourhood")),
    }


# ---------------------------------------------------------------- census workbook → S3

def load_census(s3):
    try:
        s3.head_bucket(Bucket=CENSUS_BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=CENSUS_BUCKET)
        log(f"created s3://{CENSUS_BUCKET}")
    if not RELOAD:
        try:
            s3.head_object(Bucket=CENSUS_BUCKET, Key=CENSUS_KEY)
            log(f"s3://{CENSUS_BUCKET}/{CENSUS_KEY} already exists")
            return
        except ClientError as e:
            if e.response["Error"]["Code"] not in ("404", "NoSuchKey", "NotFound"):
                raise
    s3.upload_file(
        str(CENSUS_XLSM), CENSUS_BUCKET, CENSUS_KEY,
        ExtraArgs={
            "ContentType": "application/vnd.ms-excel.sheet.macroEnabled.12",
            "Metadata": {
                "sha256": sha256_of(CENSUS_XLSM),
                "publisher": "BPDA (Analyze Boston)",
                "acs-vintage": "2015-2019",
            },
        },
    )
    log(f"uploaded {CENSUS_XLSM.name} to s3://{CENSUS_BUCKET}/{CENSUS_KEY}")


def workbook_counts(path):
    """Sheets and non-empty cells. Macros are never loaded (keep_vba=False) and
    data_only=True returns cached formula values; see source profile, section 3."""
    wb = openpyxl.load_workbook(path, data_only=True, keep_vba=False)
    cells = sum(
        1
        for ws in wb.worksheets
        for row in ws.iter_rows(values_only=True)
        for v in row
        if v is not None and not (isinstance(v, str) and v.strip() == "")
    )
    return {"sheets": len(wb.worksheets), "non_empty_cells": cells}


def census_counts_from_file():
    return {"objects": 1, "bytes": CENSUS_XLSM.stat().st_size, "sha256": sha256_of(CENSUS_XLSM),
            **workbook_counts(CENSUS_XLSM)}


def census_counts_from_source(s3):
    listed = s3.list_objects_v2(Bucket=CENSUS_BUCKET).get("Contents", [])
    with tempfile.NamedTemporaryFile(suffix=".xlsm") as tmp:
        s3.download_file(CENSUS_BUCKET, CENSUS_KEY, tmp.name)
        return {"objects": len(listed), "bytes": os.path.getsize(tmp.name), "sha256": sha256_of(tmp.name),
                **workbook_counts(tmp.name)}


# ---------------------------------------------------------------- baseline

def compare(name, file, system, location, from_file, from_source):
    mismatches = [k for k in from_file if from_file[k] != from_source.get(k)]
    for k in from_file:
        flag = "ok" if k not in mismatches else "MISMATCH"
        log(f"  {name:15} {k:15} file={from_file[k]!s:<20} source={from_source.get(k)!s:<20} {flag}")
    return {
        "dataset": name,
        "file": file,
        "source_system": system,
        "location": location,
        "counts": from_source,
        "matches_file": not mismatches,
    }, mismatches


def main():
    for path in (LISTINGS_CSV, NEIGHBOURHOODS_GEOJSON, CENSUS_XLSM):
        if not path.exists():
            sys.exit(f"[loadgen] missing source file {path} (see docs/source-profile.md)")

    s3 = boto3.client("s3")

    pg = pg_connect(ensure_rds_instance())
    load_listings(pg)

    mongo = mongo_connect(ensure_docdb_cluster())
    ensure_docdb_readonly_user(mongo)
    load_neighbourhoods(mongo)

    load_census(s3)

    log("baseline counts (measured in each source system, checked against data/):")
    results, failed = [], []
    for args in (
        ("listings", LISTINGS_CSV.name, "Amazon RDS for PostgreSQL",
         f"rds:{RDS_INSTANCE}/{RDS_DB}/public.listings",
         listings_counts_from_file(), listings_counts_from_source(pg)),
        ("neighbourhoods", NEIGHBOURHOODS_GEOJSON.name, "Amazon DocumentDB",
         f"docdb:{DOCDB_CLUSTER}/{DOCDB_DB}.{DOCDB_COLLECTION}",
         neighbourhoods_counts_from_file(), neighbourhoods_counts_from_source(mongo)),
        ("census", CENSUS_XLSM.name, "Amazon S3",
         f"s3://{CENSUS_BUCKET}/{CENSUS_KEY}",
         census_counts_from_file(), census_counts_from_source(s3)),
    ):
        result, mismatches = compare(*args)
        results.append(result)
        failed += [f"{args[0]}.{k}" for k in mismatches]
    pg.close()
    mongo.close()

    baseline = {"measured_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "datasets": results}
    if BASELINE_OUT:
        Path(BASELINE_OUT).write_text(json.dumps(baseline, indent=2, default=str) + "\n")
        log(f"wrote baseline to {BASELINE_OUT}")
    if failed:
        sys.exit(f"[loadgen] FAILED: source counts differ from the files: {', '.join(failed)}")
    log("done: all source counts match the files")


if __name__ == "__main__":
    main()
