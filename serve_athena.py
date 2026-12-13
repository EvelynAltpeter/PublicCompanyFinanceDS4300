"""Verify Glue registration, save three Athena queries and export their results."""
import csv
import hashlib
import json
import os
import re
import time
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parent
DB = "public_company_finance"
TABLE = "gold_retailer_financials"
BUCKET = os.getenv("S3_BUCKET", "ds4300-public-company-finance")
WORKGROUP = "primary"
OUT = ROOT / "output" / "athena"


def client(service):
    return boto3.client(
        service,
        endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "000000000000"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )


def execute(athena, sql):
    sql = sql.strip().rstrip(";").strip()
    for attempt in range(2):
        query_id = athena.start_query_execution(
            QueryString=sql, WorkGroup=WORKGROUP,
            QueryExecutionContext={"Database": DB, "Catalog": "AwsDataCatalog"},
            ResultConfiguration={"OutputLocation": f"s3://{BUCKET}/athena-results/"},
        )["QueryExecutionId"]
        print(f"Query ID: {query_id}", flush=True)
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
            state = status["State"]
            if state == "SUCCEEDED":
                rows = []
                token = None
                while True:
                    args = {"QueryExecutionId": query_id}
                    if token:
                        args["NextToken"] = token
                    page = athena.get_query_results(**args)
                    rows.extend([[cell.get("VarCharValue", "") for cell in row["Data"]]
                                 for row in page["ResultSet"]["Rows"]])
                    token = page.get("NextToken")
                    if not token:
                        return query_id, rows
            if state in ("FAILED", "CANCELLED"):
                reason = status.get("StateChangeReason", "Unknown error")
                if attempt == 0 and "did not become healthy" in reason:
                    print(f"Sidecar startup timeout; retrying: {reason}", flush=True)
                    break
                raise RuntimeError(f"Athena {state}: {reason}")
            time.sleep(2)
        else:
            raise TimeoutError(f"Query {query_id} did not finish within 180 seconds")
    raise RuntimeError("Athena retry exhausted")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    glue = client("glue")
    athena = client("athena")
    table = glue.get_table(DatabaseName=DB, Name=TABLE)["Table"]
    parameters = table.get("Parameters", {})
    if parameters.get("table_type", "").upper() != "ICEBERG" or not parameters.get("metadata_location"):
        raise RuntimeError(f"Glue table missing Iceberg metadata: {parameters}")
    (OUT / "glue_table.json").write_text(json.dumps(table, indent=2, default=str) + "\n")
    print(f"Verified Glue Iceberg registration: {DB}.{TABLE}", flush=True)
    _, rows = execute(athena, f"SELECT COUNT(*) AS n FROM {DB}.{TABLE}")
    with (ROOT / "issuers.csv").open(newline="", encoding="utf-8") as handle:
        expected = sum(1 for _ in csv.DictReader(handle))
    if int(rows[1][0]) != expected:
        raise RuntimeError(f"Gold row count mismatch: {rows}, expected {expected}")
    print(f"Athena Gold count verified: {expected}", flush=True)
    text = (ROOT / "athena_queries.sql").read_text()
    parts = re.split(r"^-- ([a-z_]+)\s*$", text, flags=re.M)
    queries = dict(zip(parts[1::2], (part.strip() for part in parts[2::2])))
    if len(queries) != 3:
        raise ValueError("Expected exactly three named SQL queries")
    summary = []
    for name, sql in queries.items():
        print(f"Running {name}", flush=True)
        token = hashlib.sha256(f"{DB}:{WORKGROUP}:{name}:{sql}".encode()).hexdigest()
        saved_id = athena.create_named_query(
            Name=name, Database=DB, QueryString=sql, WorkGroup=WORKGROUP,
            ClientRequestToken=token,
        )["NamedQueryId"]
        saved = athena.get_named_query(NamedQueryId=saved_id)["NamedQuery"]
        query_id, rows = execute(athena, saved["QueryString"])
        with (OUT / f"{name}.csv").open("w", newline="", encoding="utf-8") as handle:
            csv.writer(handle).writerows(rows)
        summary.append({"name": name, "named_query_id": saved_id,
                        "query_execution_id": query_id, "state": "SUCCEEDED",
                        "result_rows": max(0, len(rows)-1)})
        for row in rows:
            print(" | ".join(row), flush=True)
    (OUT / "query_runs.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("Step 7 completed successfully.", flush=True)


if __name__ == "__main__":
    main()
