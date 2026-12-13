"""Audit filing, listing, and prior-year joins from a Bronze export."""
import argparse
import csv
from datetime import date
from decimal import Decimal
import json
from pathlib import Path


def read_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as handle:
        return list(csv.DictReader(handle))


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"), parse_float=Decimal)


def as_cik(value):
    return str(value).strip().zfill(10)


def previous_year(period):
    try:
        return period.replace(year=period.year - 1)
    except ValueError:
        return period.replace(year=period.year - 1, day=28)


def count_join(left, right):
    return {
        "left_keys": len(left),
        "right_keys": len(right),
        "matched_keys": len(left & right),
        "left_only_keys": len(left - right),
        "right_only_keys": len(right - left),
    }


def audit(bronze, roster_path):
    roster = {
        (as_cik(row["cik"]), row["ticker"].strip().upper())
        for row in read_csv(roster_path)
    }
    roster_ciks = {cik for cik, _ in roster}
    filings = read_csv(bronze / "financial_statements/sub.csv")
    eligible_filings = [
        row for row in filings
        if as_cik(row["cik"]) in roster_ciks and row["form"].strip().upper() == "10-Q"
    ]
    latest = {}
    for row in sorted(eligible_filings, key=lambda r: (r["filed"], r["period"], r["adsh"])):
        latest[as_cik(row["cik"])] = row
    filing_counts = count_join(roster_ciks, latest.keys())
    filing_counts.update({
        "eligible_10q_rows": len(eligible_filings),
        "older_eligible_filings_not_selected": len(eligible_filings) - len(latest),
        "archive_rows_outside_roster_10q_scope": len(filings) - len(eligible_filings),
    })

    directory = read_json(bronze / "ticker_exchange/company_tickers_exchange.json")
    columns = directory["fields"]
    listing_keys = set()
    other_ticker_rows = 0
    outside_roster_rows = 0
    for entry in directory["data"]:
        row = dict(zip(columns, entry))
        key = as_cik(row["cik"]), (row["ticker"] or "").strip().upper()
        if key in roster:
            listing_keys.add(key)
        elif key[0] in roster_ciks:
            other_ticker_rows += 1
        else:
            outside_roster_rows += 1
    listing_counts = count_join(roster, listing_keys)
    listing_counts.update({
        "other_ticker_rows_for_roster_ciks": other_ticker_rows,
        "listing_rows_outside_roster": outside_roster_rows,
    })

    expected = set(latest)
    eligible_keys = set()
    selected = {}
    eligible_count = 0
    unselected_count = 0
    ambiguous = []
    companyfacts_observations = 0
    for cik, row in sorted(latest.items()):
        doc = read_json(bronze / f"companyfacts/CIK{cik}.json")
        companyfacts_observations += sum(
            len(observations)
            for concepts in doc["facts"].values()
            for concept in concepts.values()
            for observations in concept["units"].values()
        )
        series = doc["facts"]["us-gaap"]["Assets"]["units"]["USD"]
        archive_date = date.fromisoformat(row["period"])
        current = {
            (date.fromisoformat(fact["end"]), fact["val"])
            for fact in series
            if fact.get("accn") == row["adsh"] and not fact.get("start")
            and fact.get("val") is not None
            and abs((date.fromisoformat(fact["end"]) - archive_date).days) <= 10
        }
        if len(current) != 1:
            raise ValueError(f"{cik}: expected one current Assets fact, got {len(current)}")
        current_period, current_assets = current.pop()
        target = previous_year(current_period)
        candidates = set()
        for fact in series:
            if (fact.get("form") != "10-Q" or fact.get("start")
                    or fact.get("fy") != int(row["fy"]) - 1 or fact.get("fp") != row["fp"]
                    or not fact.get("val") or fact["val"] <= 0
                    or not fact.get("filed")
                    or date.fromisoformat(fact["filed"]) > date.fromisoformat(row["filed"])):
                continue
            end = date.fromisoformat(fact["end"])
            distance = abs((end - target).days)
            if distance <= 10:
                candidates.add((distance, fact["filed"], fact["accn"], end, fact["val"]))
        if not candidates:
            continue
        eligible_keys.add(cik)
        eligible_count += len(candidates)
        closest = min(item[0] for item in candidates)
        latest_filed = max(item[1] for item in candidates if item[0] == closest)
        top = [item for item in candidates if item[:2] == (closest, latest_filed)]
        if len({item[3:] for item in top}) != 1:
            ambiguous.append(cik)
            unselected_count += len(candidates)
            continue
        _, filed, accession, period, assets = min(top, key=lambda item: item[2])
        unselected_count += len(candidates) - 1
        selected[cik] = {
            "current_accession": row["adsh"], "current_assets": str(current_assets),
            "prior_accession": accession, "prior_period": period.isoformat(),
            "prior_filed": filed, "prior_assets": str(assets),
        }

    prior_counts = count_join(expected, eligible_keys)
    prior_counts.update({
        "eligible_candidate_records": eligible_count,
        "selected_candidate_records": len(selected),
        "eligible_records_not_selected": unselected_count,
        "ambiguous_ciks": ambiguous,
    })
    return {
        "filings_by_cik": filing_counts,
        "exchange_by_cik_and_ticker": listing_counts,
        "prior_assets_by_issuer_fiscal_quarter": prior_counts,
        "companyfacts_observations_in_audited_documents": companyfacts_observations,
        "selected_prior_records": selected,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze", type=Path, default=Path("output/bronze"))
    parser.add_argument("--roster", type=Path, default=Path("issuers.csv"))
    args = parser.parse_args()
    print(json.dumps(audit(args.bronze, args.roster), indent=2))


if __name__ == "__main__":
    main()
