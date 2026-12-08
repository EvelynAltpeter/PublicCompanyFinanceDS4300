"""Load SEC source data and record counts for DS 4300 Project 2."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
from urllib.request import Request, urlopen
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parent
TABLES = ("sub", "num", "tag", "pre")
QUARTER_URL = "https://www.sec.gov/files/dera/data/financial-statement-data-sets/2025q4.zip"
EXCHANGE_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{}.json"


def fetch(path, url, agent):
    if path.is_file():
        return
    if not agent:
        raise SystemExit(f"Missing {path}. Set SEC_USER_AGENT to your name and contact email to download.")
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temporary:
        staging = Path(temporary.name)
        try:
            with urlopen(Request(url, headers={"User-Agent": agent}), timeout=120) as response:
                while chunk := response.read(1024 * 1024):
                    temporary.write(chunk)
            temporary.close()
            staging.replace(path)
        finally:
            staging.unlink(missing_ok=True)
    time.sleep(0.3)


def statement_rows(stream, table, width):
    for number, line in enumerate(stream, start=2):
        row = line.rstrip("\r\n").split("\t")
        if table == "num" and len(row) > width:
            # The SEC wraps segment fields containing literal tabs in quotes.
            segments = "\t".join(row[6:-3])
            if segments.startswith('"') and segments.endswith('"'):
                row = row[:6] + [segments] + row[-3:]
        if len(row) != width:
            raise ValueError(f"{table}.txt line {number}: expected {width} columns, got {len(row)}")
        yield row


def load_statements(db, path):
    counts = {}
    with ZipFile(path) as archive:
        for table in TABLES:
            with io.TextIOWrapper(archive.open(f"{table}.txt"), encoding="utf-8-sig", newline="") as stream:
                columns = next(stream).rstrip("\r\n").split("\t")
                rows = statement_rows(stream, table, len(columns))
                if not all(column.isascii() and column.isidentifier() for column in columns):
                    raise ValueError(f"Unexpected headers for {table}: {columns}")
                definitions = ", ".join(f'"{column}" TEXT' for column in columns)
                placeholders = ", ".join("?" for _ in columns)
                db.execute(f"CREATE TABLE {table} ({definitions})")
                inserted = db.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows).rowcount
                stored = db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                if inserted != stored:
                    raise ValueError(f"Source and database counts differ for {table}")
                counts[table] = stored
                print(f"{table}: {stored:,}", flush=True)
    return counts


def load_json(db, facts_files, exchange_file):
    db.execute("CREATE TABLE companyfacts (cik TEXT PRIMARY KEY, payload TEXT CHECK(json_valid(payload)))")
    for cik, file in facts_files.items():
        payload = file.read_bytes().decode("utf-8")
        doc = json.loads(payload)
        if str(doc["cik"]).zfill(10) != cik or not isinstance(doc["facts"], dict):
            raise ValueError(f"Unexpected Companyfacts document for CIK {cik}")
        db.execute("INSERT INTO companyfacts VALUES (?, ?)", (cik, payload))

    payload = exchange_file.read_bytes().decode("utf-8")
    directory = json.loads(payload)
    if directory["fields"] != ["cik", "name", "ticker", "exchange"]:
        raise ValueError("Unexpected exchange directory columns")
    db.execute("CREATE TABLE ticker_exchange (payload TEXT CHECK(json_valid(payload)))")
    db.execute("INSERT INTO ticker_exchange VALUES (?)", (payload,))
    facts_count = db.execute("SELECT COUNT(*) FROM companyfacts").fetchone()[0]
    document_count, listing_count = db.execute(
        "SELECT COUNT(*), SUM(json_array_length(payload, '$.data')) FROM ticker_exchange"
    ).fetchone()
    if facts_count != len(facts_files) or document_count != 1 or listing_count != len(directory["data"]):
        raise ValueError("Source and database JSON counts differ")
    return {"companyfacts_documents": facts_count,
            "ticker_exchange_documents": document_count, "ticker_exchange_entries": listing_count}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=ROOT / "data")
    parser.add_argument("--output", type=Path, default=ROOT / "output")
    args = parser.parse_args()
    with (ROOT / "issuers.csv").open(newline="") as roster:
        ciks = [row["cik"] for row in csv.DictReader(roster)]
    archive = args.data / "2025q4.zip"
    exchanges = args.data / "company_tickers_exchange.json"
    facts = {cik: args.data / "companyfacts" / f"CIK{cik}.json" for cik in ciks}
    sources = {archive: QUARTER_URL, exchanges: EXCHANGE_URL}
    sources.update({path: FACTS_URL.format(cik) for cik, path in facts.items()})
    agent = os.environ.get("SEC_USER_AGENT")
    for path, url in sources.items():
        fetch(path, url, agent)

    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output) as staging_dir:
        staging = Path(staging_dir)
        database = staging / "sec_sources.sqlite"
        db = sqlite3.connect(database)
        try:
            with db:
                counts = {"financial_statement_rows": load_statements(db, archive)}
                counts.update(load_json(db, facts, exchanges))
        finally:
            db.close()

        snapshots = {}
        for path, url in sources.items():
            with path.open("rb") as handle:
                checksum = hashlib.file_digest(handle, "sha256").hexdigest()
            snapshots[path.relative_to(args.data).as_posix()] = {"url": url, "sha256": checksum}
        baseline = staging / "baseline.json"
        baseline.write_text(json.dumps({"counts": counts, "inputs": snapshots}, indent=2) + "\n")
        database.replace(args.output / database.name)
        baseline.replace(args.output / baseline.name)
    print(json.dumps(counts, indent=2))


if __name__ == "__main__":
    main()
