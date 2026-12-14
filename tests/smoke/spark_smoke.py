"""Smoke checks 3-5, run with spark-submit (spark-defaults.conf supplies the Glue catalog)."""
import sys

from pyspark.sql import SparkSession

# 19-digit id, the same magnitude as Airbnb listing/host ids (see docs/source-profile.md).
# It must survive Spark -> Iceberg -> PyIceberg/Athena without passing through a double.
BIG_ID = 1780000000000000001


def check(label, ok, detail=""):
    print(f"[smoke] {'PASS' if ok else 'FAIL'} {label} {detail}".rstrip(), flush=True)
    if not ok:
        sys.exit(1)


spark = SparkSession.builder.appName("smoke-test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# --- 3. Create + insert + read an Iceberg table in raw ----------------------
spark.sql("DROP TABLE IF EXISTS raw.smoke_test")
spark.sql("""
    CREATE TABLE raw.smoke_test (id BIGINT, label STRING, loaded_at TIMESTAMP)
    USING iceberg
""")
spark.sql(f"""
    INSERT INTO raw.smoke_test VALUES
      (1, 'one', current_timestamp()),
      (2, 'two', current_timestamp()),
      ({BIG_ID}, 'big', current_timestamp())
""")
row = spark.sql("SELECT count(*) AS n, max(id) AS m FROM raw.smoke_test").first()
check("3 Spark Iceberg create/insert/read raw.smoke_test",
      row.n == 3 and row.m == BIG_ID, f"(rows={row.n}, max_id={row.m})")

# --- 4. DDL the pipeline relies on: schema DDL with no LOCATION + create-or-replace CTAS
# (the clean/integrate jobs write with DataFrame writeTo(...).createOrReplace())
spark.sql("CREATE SCHEMA IF NOT EXISTS staging")  # must be a no-op on the pre-created db
spark.sql("""
    CREATE OR REPLACE TABLE staging.smoke_test
    USING iceberg
    AS SELECT id, upper(label) AS label FROM raw.smoke_test
""")
n = spark.table("staging.smoke_test").count()
check("4 create-or-replace DDL: CREATE SCHEMA IF NOT EXISTS + CREATE OR REPLACE ... AS SELECT in staging",
      n == 3, f"(rows={n})")

# --- 5. Raw files through S3A in the landing bucket ------------------------
path = "s3a://landing/_smoke/"
spark.createDataFrame([(1, "a"), (2, "b")], ["k", "v"]) \
    .write.mode("overwrite").option("header", True).csv(path)
n = spark.read.option("header", True).csv(path).count()
check("5 S3A write/read s3a://landing/_smoke/", n == 2, f"(rows={n})")

spark.stop()
