
import csv
import io
import json
import os
from pathlib import Path
from datetime import datetime, timezone

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parent
BUCKET = "ds4300-public-company-finance"
DATE = os.getenv(
    "DATE_LOADED",
    datetime.now(timezone.utc).strftime("%Y-%m-%d")
)

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv(
        "AWS_ENDPOINT_URL", "http://localhost:4566"
    ),
    aws_access_key_id="test",
    aws_secret_access_key="test",
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"})
)

baseline = json.loads(
    (ROOT / "output" / "baseline.json").read_text()
)["counts"]

results = {}


def read_json(key):
    response = s3.get_object(Bucket=BUCKET, Key=key)
    with response["Body"] as body:
        return json.load(body)


def check(name, expected, actual):
    passed = expected == actual

    results[name] = {
        "expected": expected,
        "actual": actual,
        "passed": passed
    }

    status = "PASS" if passed else "FAIL"

    print(
        f"{name}: expected={expected:,}, "
        f"actual={actual:,} [{status}]",
        flush=True
    )


# Validate financial statement CSV files.
for table in ["sub", "num", "tag", "pre"]:
    key = f"raw/financial_statements/{DATE}/{table}.csv"

    response = s3.get_object(Bucket=BUCKET, Key=key)

    with io.TextIOWrapper(
        response["Body"], encoding="utf-8", newline=""
    ) as stream:
        reader = csv.reader(stream)
        next(reader)  # Skip header.
        count = sum(1 for _ in reader)

    check(
        table,
        baseline["financial_statement_rows"][table],
        count
    )


# Validate Companyfacts JSON documents.
prefix = f"raw/companyfacts/{DATE}/"

objects = [
    obj
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=prefix
    )
    for obj in page.get("Contents", [])
]

documents = [
    obj for obj in objects
    if obj["Key"].endswith(".json")
    and not obj["Key"].endswith("manifest.json")
]

for obj in documents:
    document = read_json(obj["Key"])

    if "cik" not in document or "facts" not in document:
        raise ValueError(f"Invalid JSON: {obj['Key']}")

check(
    "companyfacts_documents",
    baseline["companyfacts_documents"],
    len(documents)
)


# Validate ticker exchange JSON.
prefix = f"raw/ticker_exchange/{DATE}/"

ticker_files = [
    obj["Key"]
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=prefix
    )
    for obj in page.get("Contents", [])
    if obj["Key"].endswith(".json")
    and not obj["Key"].endswith("manifest.json")
]

check(
    "ticker_exchange_documents",
    baseline["ticker_exchange_documents"],
    len(ticker_files)
)

listing_count = sum(
    len(read_json(key)["data"])
    for key in ticker_files
)

check(
    "ticker_exchange_entries",
    baseline["ticker_exchange_entries"],
    listing_count
)


# Save validation results.
report = {
    "date_loaded": DATE,
    "validated_at": datetime.now(timezone.utc).isoformat(),
    "results": results,
    "all_passed": all(r["passed"] for r in results.values())
}

path = ROOT / "output" / "bronze_validation.json"

path.write_text(json.dumps(report, indent=2) + "\n")

if not report["all_passed"]:
    raise SystemExit("Bronze validation failed.")

print("\nAll Bronze validation checks passed.")