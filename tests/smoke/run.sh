#!/bin/sh
# Phase 1 platform gate. Runs inside the `smoke-test` container:
#   docker compose run --rm smoke-test
# Fails fast: the first failed check stops the run (later checks depend on earlier ones).
# Cleanup always runs on exit unless KEEP_SMOKE=1.
set -eu

HERE=$(cd "$(dirname "$0")" && pwd)
KEEP_SMOKE="${KEEP_SMOKE:-0}"

pass() { echo "[smoke] PASS $*"; }
fail() { echo "[smoke] FAIL $*"; exit 1; }

finish() {
  status=$?
  if [ "$KEEP_SMOKE" = "1" ]; then
    echo "[smoke] KEEP_SMOKE=1: leaving raw.smoke_test, staging.smoke_test, s3://landing/_smoke/"
  else
    python3 "$HERE/cleanup.py" || echo "[smoke] WARN cleanup failed (see above)"
  fi
  if [ "$status" -eq 0 ]; then
    echo "[smoke] ======== ALL CHECKS PASSED ========"
  else
    echo "[smoke] ======== SMOKE TEST FAILED (exit $status) ========"
  fi
  exit "$status"
}
trap finish EXIT

# --- 1. S3 buckets ---------------------------------------------------------
buckets=$(aws s3api list-buckets --query 'Buckets[].Name' --output text | tr '\t' '\n')
for b in warehouse athena-results landing; do
  echo "$buckets" | grep -qx "$b" || fail "1 bucket s3://$b missing (have: $(echo $buckets))"
done
pass "1 buckets: warehouse, athena-results, landing"

# --- 2. Glue databases with LocationUri ------------------------------------
aws glue get-databases --query 'DatabaseList[].[Name,LocationUri]' --output text
for db in raw staging marts; do
  loc=$(aws glue get-database --name "$db" --query 'Database.LocationUri' --output text 2>/dev/null) \
    || fail "2 Glue database '$db' missing"
  [ "$loc" = "s3://warehouse/$db" ] || fail "2 Glue database '$db' has LocationUri '$loc', expected s3://warehouse/$db"
done
pass "2 Glue databases raw, staging, marts with LocationUri s3://warehouse/<db>"

# --- 3-5. Spark: Iceberg write/read, dbt-style DDL, S3A landing ------------
spark-submit "$HERE/spark_smoke.py" || fail "3-5 spark_smoke.py exited non-zero (see [smoke] lines above)"

# --- 6-7. Files in the lake + PyIceberg read --------------------------------
python3 "$HERE/pyiceberg_smoke.py" || fail "6-7 pyiceberg_smoke.py exited non-zero"

# --- 8. Athena --------------------------------------------------------------
python3 "$HERE/athena_smoke.py" || fail "8 athena_smoke.py exited non-zero"
