# DS 4300 Project 2 · Public company finance

## Step 1 · Plan

**Scope.** Load the entire SEC 2025 Q4 Financial Statement Data Sets release. Analyze a fixed 12-retailer sample listed in `issuers.csv`. The archive groups filings by filing date, so 2025 Q4 means filings released in October–December 2025, even when companies use different fiscal calendars.

| Dataset and publisher | Source database | Join fields and role |
| --- | --- | --- |
| [SEC Financial Statement Data Sets, 2025 Q4](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets) | SQLite tables `sub`, `num`, `tag`, `pre`. Four TSVs have named columns and natural relational joins. Load fields as text to retain the source representations until Silver. | `sub.cik` identifies the filer. `sub.adsh` joins to `num.adsh` and `pre.adsh`. Join the taxonomy on `tag` and `version`. |
| [SEC EDGAR Companyfacts API](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) | SQLite JSON table `companyfacts`. Preserve one complete JSON payload per issuer, with a CIK lookup and no flattening. | Match top-level `cik` to `sub.cik`. Match Companyfacts `accn` to `sub.adsh` for the current filing. Use dated historical facts for the prior-year comparison. |
| [SEC EDGAR company name, CIK, ticker, and exchange associations](https://www.sec.gov/files/company_tickers_exchange.json) | SQLite JSON table `ticker_exchange`. Its single JSON document contains a header array and positional listing records. Keeping the payload intact preserves the published field order and listing entries. | Join the CIK at position 0 of each `data` row to `sub.cik`. Use the chosen ticker in `issuers.csv` to select a listing when an issuer has multiple securities. Group by the exchange from this directory. |

In Silver, trim and zero-pad CIKs to 10 digits and normalize ticker and exchange case. The directory reflects listing metadata at download time. Describe groups as listings in that snapshot and report unmatched or conflicting listing records.

### Business questions

1. **How does median inventory as a share of total assets differ between NYSE- and Nasdaq-listed retailers in our sample?** Use the financial statements archive to select the latest 10-Q filed in the release for each issuer and get the reported balance-sheet values. Cross-check the consolidated USD `InventoryNet` and `Assets` values against Companyfacts for the same accession before calculating the ratio. Use the directory for exchange. Report coverage and show issuer-level ratios alongside group medians. In the initial check, 10 of 12 issuers matched on both standard tags. Kroger and Dollar Tree use other inventory tags and are outside the initial standard-tag comparison.
2. **How does median year-over-year total asset growth differ between the two exchanges, and which issuers grew the most?** Use the financial statements archive for the eligible 10-Q filings and current total assets balance measured by the `Assets` tag. Use Companyfacts for the prior-year total assets value and to verify the current filing. The directory supplies exchange membership. Calculate `(current total assets / prior-year total assets) - 1` at issuer level, then report exchange medians and issuer rankings. The initial check found current matches and prior-year candidates for all 12 issuers.

For the comparison, use consolidated USD instant facts with no segment or co-registrant in NUM. SEC's quarterly files can round dates to month-end. For current Companyfacts values, match the same accession and require the actual fact end to be within ten days of the archive month-end. For the prior-year value, look for the closest end date within ten days of the current fact's one-year anniversary, restricting to 10-Q facts filed by the date of the anchor filing and checking fiscal-quarter alignment. Resolve repeated facts by accession and as-of filing date, flag conflicts and report excluded issuer counts. The sample is purposive and group differences are descriptive.

### Pipeline configuration

- **Sources** — One SQLite database provides relational tables for the quarterly archive and JSON tables for the two nested inputs. A one-shot Docker Compose service bootstraps the database. SQLite runs with Python's standard library and keeps all sources accessible in the same local service without extra database servers.
- **Bronze** — Extract from SQLite without transforming values. Export the four statement tables separately and preserve original JSON payloads. Land snapshots in `s3://<bucket>/raw/<dataset>/<date_loaded>/`, using deterministic filenames and manifests with source identities, extraction timestamps, filenames, and verified counts.
- **Silver** — Spark reads the Bronze inputs, casts types explicitly, unpacks JSON and normalizes keys. Preserve filing/accession and fact dates to audit joins. Write typed tables to Iceberg and log duplicates and rejected records.
- **Gold and serving** — Build an issuer-quarter Iceberg table with one row per selected CIK and filing. Keep exchange, current inventory and assets, prior-year assets, source accession and match status. Register curated tables in Glue and serve issuer inventory ratios, exchange-level comparisons, and asset growth rankings through Athena.
- **Validation** — Reconcile input, Bronze, Silver and Gold counts. Measure unmatched keys, check uniqueness at the curated grain, trace three issuers end to end and extend the Compose bootstrap to run the full pipeline.

## Step 2 · Source setup and baseline

The loader was run against the real SEC files on December 8, 2026. All TSV rows were loaded. In NUM, 22 rows contain a tab inside a quoted segment field. The loader keeps that text in the segment column instead of treating it as a separate field.

| Dataset | Table or unit | Loaded count |
| --- | --- | ---: |
| Financial statements | SUB filings | 6,304 |
| Financial statements | NUM numeric facts | 3,832,977 |
| Financial statements | TAG taxonomy rows | 84,907 |
| Financial statements | PRE presentation rows | 719,346 |
| Companyfacts | Complete issuer JSON documents | 12 |
| Ticker and exchange directory | Complete JSON documents | 1 |
| Ticker and exchange directory | Listing entries in the JSON data array | 10,338 |

### Rebuild the source database

Run from the repository root with your real name or team name and contact email in the SEC User-Agent.

```bash
SEC_USER_AGENT="Your Name your-email@northeastern.edu" docker compose up --abort-on-container-exit --exit-code-from sources
```

For a local run without Docker, use Python 3.11+ with SQLite JSON support.

```bash
SEC_USER_AGENT="Your Name your-email@northeastern.edu" python3 load_sources.py
```

The script caches downloaded files in `data/` and writes the loaded database and count report to `output/sec_sources.sqlite` and `output/baseline.json`. A rebuild reuses cached files. Keep `data/` and `output/` outside Git. If the grading environment cannot reach SEC, supply the cached inputs separately in the same paths. The tracked `baseline_2026-12-08.json` records source URLs and SHA-256 fingerprints from the verified run. The Companyfacts and exchange endpoints update over time, so a fresh download can produce different hashes or listing counts.

## Step 3 — Bronze Layer: Extract and Load

All three datasets are extracted from the SQLite source database using `extract_sources.py` and uploaded to the S3-compatible storage provided by Floci.

### Extraction strategy

- Financial statement tables are exported as CSV files using streaming extraction to minimize memory usage.
- Companyfacts documents are exported as individual JSON files, preserving their original nested structure.
- The ticker and exchange directory is exported as a single JSON document.
- No analytical transformations, filtering, normalization, or deduplication are performed during extraction.

### Storage configuration

Bucket: `ds4300-public-company-finance`

Object naming convention: `raw/<dataset>/<date_loaded>/<filename>`

Each dataset includes a manifest containing its source system, extraction timestamp, filenames, and source and extracted record counts.

### Extraction results

The December 11, 2026 extraction produced 20 S3 objects, including 17 data files and three manifests, totaling approximately 691.3 MiB. All extracted record counts matched the source-system baseline.

### Idempotency

The extraction process was executed twice on December 11, 2026, at approximately 13:05 and 13:14 EST. Both executions produced 20 objects totaling approximately 691.3 MiB.

Deterministic object keys ensure that repeated same-day executions overwrite existing objects rather than create duplicate datasets.