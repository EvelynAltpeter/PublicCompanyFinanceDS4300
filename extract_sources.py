
import csv
import json
import os
import sqlite3
from pathlib import Path
from datetime import datetime, timezone

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parent
DB_PATH = ROOT / "output" / "sec_sources.sqlite"
BASELINE_PATH = ROOT / "output" / "baseline.json"
BRONZE_DIR = ROOT / "output" / "bronze"

BUCKET = os.getenv(
    "S3_BUCKET", "ds4300-public-company-finance"
)

ENDPOINT = os.getenv(
    "AWS_ENDPOINT_URL", "http://localhost:4566"
)

NOW = datetime.now(timezone.utc)
DATE_LOADED = os.getenv("DATE_LOADED") or NOW.strftime("%Y-%m-%d")

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
    region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    config=Config(s3={"addressing_style": "path"})
)


def upload_file(path, dataset):
    key = f"raw/{dataset}/{DATE_LOADED}/{path.name}"

    s3.upload_file(str(path), BUCKET, key)

    print(f"Uploaded: s3://{BUCKET}/{key}", flush=True)

    return key


def write_manifest(dataset, files, counts):
    manifest = {
        "dataset": dataset,
        "source_system": "SQLite",
        "source_database": DB_PATH.name,
        "extracted_at": NOW.isoformat(),
        "date_loaded": DATE_LOADED,
        "files": files,
        "record_counts": counts
    }

    path = BRONZE_DIR / dataset / "manifest.json"

    path.write_text(
        json.dumps(manifest, indent=2) + "\n"
    )

    upload_file(path, dataset)


def extract_statements(db, baseline):
    dataset = "financial_statements"
    folder = BRONZE_DIR / dataset
    folder.mkdir(parents=True, exist_ok=True)

    files = []
    counts = {}

    for table in ["sub", "num", "tag", "pre"]:
        path = folder / f"{table}.csv"

        cursor = db.execute(f"SELECT * FROM {table}")
        columns = [col[0] for col in cursor.description]

        count = 0

        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(columns)

            for row in cursor:
                writer.writerow(row)
                count += 1

        expected = baseline["financial_statement_rows"][table]

        if count != expected:
            raise ValueError(
                f"{table}: expected {expected}, got {count}"
            )

        files.append(upload_file(path, dataset))

        counts[table] = {
            "source_rows": expected,
            "extracted_rows": count
        }

        print(f"{table}: {count:,} rows verified", flush=True)

    write_manifest(dataset, files, counts)


def extract_companyfacts(db, baseline):
    dataset = "companyfacts"
    folder = BRONZE_DIR / dataset
    folder.mkdir(parents=True, exist_ok=True)

    files = []
    count = 0

    for cik, payload in db.execute(
        "SELECT cik, payload FROM companyfacts"
    ):
        path = folder / f"CIK{cik}.json"

        # Preserve the complete original JSON payload.
        path.write_bytes(payload.encode("utf-8"))

        files.append(upload_file(path, dataset))
        count += 1

    expected = baseline["companyfacts_documents"]

    if count != expected:
        raise ValueError("Companyfacts document count mismatch")

    write_manifest(
        dataset,
        files,
        {
            "source_documents": expected,
            "extracted_documents": count
        }
    )


def extract_tickers(db, baseline):
    dataset = "ticker_exchange"
    folder = BRONZE_DIR / dataset
    folder.mkdir(parents=True, exist_ok=True)

    rows = db.execute(
        "SELECT payload FROM ticker_exchange"
    ).fetchall()

    expected = baseline["ticker_exchange_documents"]

    if len(rows) != expected or expected != 1:
        raise ValueError("Ticker document count mismatch")

    payload = rows[0][0]
    document = json.loads(payload)
    listing_count = len(document["data"])

    if listing_count != baseline["ticker_exchange_entries"]:
        raise ValueError("Ticker listing count mismatch")

    path = folder / "company_tickers_exchange.json"
    path.write_bytes(payload.encode("utf-8"))

    key = upload_file(path, dataset)

    write_manifest(
        dataset,
        [key],
        {
            "source_documents": expected,
            "extracted_documents": len(rows),
            "source_listings": baseline["ticker_exchange_entries"],
            "extracted_listings": listing_count
        }
    )


def main():
    if not DB_PATH.exists():
        raise FileNotFoundError(DB_PATH)

    baseline = json.loads(
        BASELINE_PATH.read_text()
    )["counts"]

    # Create the bucket if it does not already exist.
    buckets = s3.list_buckets()["Buckets"]

    if not any(b["Name"] == BUCKET for b in buckets):
        s3.create_bucket(Bucket=BUCKET)

    db = sqlite3.connect(
        DB_PATH.as_uri() + "?mode=ro",
        uri=True
    )

    try:
        extract_statements(db, baseline)
        extract_companyfacts(db, baseline)
        extract_tickers(db, baseline)
    finally:
        db.close()

    print("Bronze extraction completed successfully.")


if __name__ == "__main__":
    main()
