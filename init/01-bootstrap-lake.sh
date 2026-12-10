#!/bin/sh
set -eu
ENDPOINT="${AWS_ENDPOINT_URL:-http://localhost:4566}"

ensure_bucket() {
  if aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$1" >/dev/null 2>&1; then
    echo "[bootstrap] s3://$1 exists"
  else
    echo "[bootstrap] creating s3://$1"
    aws --endpoint-url "$ENDPOINT" s3 mb "s3://$1"
  fi
}

ensure_database() {   # $1 = name, $2 = description
  if aws --endpoint-url "$ENDPOINT" glue get-database --name "$1" >/dev/null 2>&1; then
    echo "[bootstrap] Glue database '$1' exists"
  else
    echo "[bootstrap] creating Glue database '$1'"
    aws --endpoint-url "$ENDPOINT" glue create-database \
      --database-input "{\"Name\":\"$1\",\"Description\":\"$2\",\"LocationUri\":\"s3://warehouse/$1\"}"
  fi
}

ensure_bucket warehouse
ensure_bucket athena-results
ensure_bucket landing
# One Glue database per ELT layer, each with LocationUri s3://warehouse/<name>.
# staging and marts are pre-created on purpose: dbt-spark issues
# `create schema if not exists` with no LOCATION, and Floci's Glue rejects
# CREATE TABLE in a database without one (rule 8). Pre-created => dbt's DDL is a no-op.
ensure_database raw     "Raw landed data"
ensure_database staging "Typed / cleaned models"
ensure_database marts   "Business-facing models"

echo "[bootstrap] done"
