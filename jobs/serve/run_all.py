"""Verify curated Glue tables and publish the Step 7 Athena saved queries."""
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3

MARTS_DB = os.environ.get("MARTS_DB", "marts")
OUT_DIR = Path(os.environ.get("OUT_DIR", "/out"))
SUMMARY_FILE = "athena-summary.json"
ATHENA_TIMEOUT_S = int(os.environ.get("ATHENA_TIMEOUT_S", "180"))
RESULTS_LOCATION = os.environ.get("ATHENA_RESULTS_LOCATION", "s3://athena-results/step7/")

CURATED_TABLES = {
    "listing_popularity": 4368,
    "popularity_comparison": 6,
    "neighborhood_profile": 22,
    "join_audit": 10,
}

SAVED_QUERIES = [
    {
        "name": "Q1 popularity comparison",
        "description": "Compare the top 25% of short-term listings by recent reviews with the rest.",
        "query": f"""
            SELECT popularity_tier, listings, share_of_population, median_reviews_ltm,
                   share_entire_home, share_private_room, median_minimum_nights,
                   share_license_str, share_license_exempt, share_license_missing,
                   median_price, share_price_missing, avg_nbhd_listings_per_km2,
                   avg_nbhd_median_household_income, avg_nbhd_share_age_20_34,
                   avg_nbhd_share_moved_past_year
            FROM {MARTS_DB}.popularity_comparison
            WHERE variant = 'primary'
            ORDER BY CASE popularity_tier WHEN 'top_25' THEN 0 ELSE 1 END
        """,
        "expected_rows": 2,
    },
    {
        "name": "Q1 popularity robustness",
        "description": "Test Q1 sensitivity to possible duplicates and an alternate review-rate metric.",
        "query": f"""
            SELECT variant, popularity_tier, listings, share_of_population,
                   median_reviews_ltm, share_entire_home, median_minimum_nights,
                   share_license_str, share_license_missing
            FROM {MARTS_DB}.popularity_comparison
            WHERE variant IN ('excl_possible_duplicates', 'reviews_per_month')
            ORDER BY variant, CASE popularity_tier WHEN 'top_25' THEN 0 ELSE 1 END
        """,
        "expected_rows": 4,
    },
    {
        "name": "Q2 neighborhood concentration",
        "description": "Rank neighborhoods by Airbnb concentration with housing and demographic context.",
        "query": f"""
            SELECT rank_listings_per_km2, census_neighborhood, listings, listings_per_km2,
                   rank_listings_per_1000_housing_units, listings_per_1000_housing_units,
                   median_household_income, share_age_20_34, share_moved_past_year
            FROM {MARTS_DB}.neighborhood_profile
            ORDER BY rank_listings_per_km2, census_neighborhood
        """,
        "expected_rows": 22,
    },
]


def log(message):
    print(f"[serve] {message}", flush=True)


def write_summary(summary):
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / SUMMARY_FILE).write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")


def start_query(athena, query):
    return athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": MARTS_DB},
        ResultConfiguration={"OutputLocation": RESULTS_LOCATION},
    )["QueryExecutionId"]


def wait_for_query(athena, query_id):
    started = time.monotonic()
    while True:
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        status = execution["Status"]
        state = status["State"]
        if state in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            if state != "SUCCEEDED":
                raise RuntimeError(
                    f"Athena query {query_id} ended {state}: {status.get('StateChangeReason', '')}"
                )
            return
        if time.monotonic() - started > ATHENA_TIMEOUT_S:
            raise TimeoutError(f"Athena query {query_id} exceeded {ATHENA_TIMEOUT_S}s")
        time.sleep(2)


def save_named_query(athena, query):
    next_token = None
    while True:
        params = {"WorkGroup": "primary"}
        if next_token:
            params["NextToken"] = next_token
        response = athena.list_named_queries(**params)
        for query_id in response.get("NamedQueryIds", []):
            saved = athena.get_named_query(NamedQueryId=query_id)["NamedQuery"]
            if saved["Name"] == query["name"] and saved["Database"] == MARTS_DB:
                athena.update_named_query(
                    NamedQueryId=query_id,
                    Name=query["name"],
                    Description=query["description"],
                    QueryString=query["query"].strip(),
                )
                return query_id
        next_token = response.get("NextToken")
        if not next_token:
            break
    return athena.create_named_query(
        Name=query["name"],
        Description=query["description"],
        Database=MARTS_DB,
        QueryString=query["query"].strip(),
    )["NamedQueryId"]


def execute_select(athena, query):
    query_id = start_query(athena, query)
    wait_for_query(athena, query_id)

    response = athena.get_query_results(QueryExecutionId=query_id)
    rows = response["ResultSet"]["Rows"]
    if not rows:
        return query_id, []

    columns = [cell.get("VarCharValue", "") for cell in rows[0]["Data"]]
    output = []

    def append_rows(page_rows):
        for row in page_rows:
            values = [cell.get("VarCharValue") for cell in row.get("Data", [])]
            values.extend([None] * (len(columns) - len(values)))
            output.append(dict(zip(columns, values)))

    append_rows(rows[1:])
    while response.get("NextToken"):
        response = athena.get_query_results(
            QueryExecutionId=query_id,
            NextToken=response["NextToken"],
        )
        append_rows(response["ResultSet"]["Rows"])
    return query_id, output


def main():
    started_at = datetime.now(timezone.utc)
    glue = boto3.client("glue")
    athena = boto3.client("athena")
    checks = []
    registered_tables = []
    table_counts = {}
    saved_query_results = []
    summary = {
        "layer": "serving",
        "database": MARTS_DB,
        "started_at": started_at.isoformat(),
        "finished_at": None,
        "glue_tables": registered_tables,
        "table_counts": table_counts,
        "saved_queries": saved_query_results,
        "checks": checks,
        "status": "running",
    }
    write_summary(summary)

    for table_name, expected_count in CURATED_TABLES.items():
        table = glue.get_table(DatabaseName=MARTS_DB, Name=table_name)["Table"]
        registered_tables.append({
            "name": table_name,
            "table_type": table.get("TableType"),
        })
        query_id, rows = execute_select(
            athena,
            f"SELECT count(*) AS row_count FROM {MARTS_DB}.{table_name}",
        )
        actual_count = int(rows[0]["row_count"])
        if actual_count != expected_count:
            raise RuntimeError(
                f"{MARTS_DB}.{table_name} has {actual_count} rows; expected {expected_count}"
            )
        table_counts[table_name] = actual_count
        checks.append({
            "check": f"glue_table_readable.{table_name}",
            "status": "pass",
            "value": actual_count,
            "expected": expected_count,
            "query_id": query_id,
        })
        write_summary(summary)
        log(f"PASS Glue table {MARTS_DB}.{table_name} is registered and queryable ({actual_count} rows)")

    for query in SAVED_QUERIES:
        named_query_id = save_named_query(athena, query)
        query_id, rows = execute_select(athena, query["query"])
        if len(rows) != query["expected_rows"]:
            raise RuntimeError(
                f"Saved query {query['name']} returned {len(rows)} rows; "
                f"expected {query['expected_rows']}"
            )
        saved_query_results.append({
            "name": query["name"],
            "description": query["description"],
            "database": MARTS_DB,
            "named_query_id": named_query_id,
            "query": query["query"].strip(),
            "query_id": query_id,
            "rows": rows,
        })
        checks.append({
            "check": f"athena_saved_query_executed.{query['name']}",
            "status": "pass",
            "value": len(rows),
            "expected": query["expected_rows"],
            "query_id": query_id,
        })
        write_summary(summary)
        log(f"PASS Athena saved query {query['name']} returned {len(rows)} row(s)")

    summary["finished_at"] = datetime.now(timezone.utc).isoformat()
    summary["status"] = "succeeded"
    write_summary(summary)
    log(f"summary written to {OUT_DIR / SUMMARY_FILE}")
    log(f"done: {len(saved_query_results)} Athena saved queries executed, {len(checks)} check(s) passed")


if __name__ == "__main__":
    main()
