"""Smoke check 8: Athena (Floci's DuckDB sidecar) queries the Iceberg table Spark wrote.

The first query can be slow: Floci starts the Athena sidecar container through the
mounted Docker socket (and may need to pull its image). Timeout: ATHENA_TIMEOUT_S.
"""
import os
import sys
import time

import boto3

BIG_ID = 1780000000000000001
TIMEOUT_S = int(os.environ.get("ATHENA_TIMEOUT_S", "180"))

# max(id) cast to text so the 19-digit value can't be rounded through a double anywhere.
QUERY = "SELECT count(*) AS n, CAST(max(id) AS VARCHAR) AS m FROM raw.smoke_test"


def check(label, ok, detail=""):
    print(f"[smoke] {'PASS' if ok else 'FAIL'} {label} {detail}".rstrip(), flush=True)
    if not ok:
        sys.exit(1)


athena = boto3.client("athena")
qid = athena.start_query_execution(
    QueryString=QUERY,
    QueryExecutionContext={"Database": "raw"},
    ResultConfiguration={"OutputLocation": "s3://athena-results/smoke/"},
)["QueryExecutionId"]
print(f"[smoke] Athena query {qid} submitted; waiting up to {TIMEOUT_S}s", flush=True)

start = time.time()
while True:
    status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
    state = status["State"]
    if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
        break
    if time.time() - start > TIMEOUT_S:
        check("8 Athena query", False,
              f"(still {state} after {TIMEOUT_S}s; is the Docker socket mounted/allowed?)")
    time.sleep(2)

check("8a Athena query state", state == "SUCCEEDED",
      f"(state={state}, reason={status.get('StateChangeReason', '')}, {time.time() - start:.0f}s)")

rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
# Rows[0] is the header row; Rows[1] holds the values.
values = [c.get("VarCharValue") for c in rows[1]["Data"]] if len(rows) > 1 else []
check("8b Athena result matches Spark",
      values == ["3", str(BIG_ID)], f"(got={values}, expected=['3', '{BIG_ID}'])")
