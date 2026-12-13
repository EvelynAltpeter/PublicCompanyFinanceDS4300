# DS 4300 Project 2 · Public Company Finance

Evelyn Altpeter and Catherina Haast · Fall 2026

This project uses SEC filings to compare inventory and year-over-year asset growth across a sample of 12 retailers. Docker Compose runs the pipeline from SQLite source setup through Bronze extraction, Spark and Iceberg transformations, and Athena serving in Floci.

## Run the full pipeline

Install Docker with the Docker Compose plugin and start the Docker engine. Run the following from the repository root with your name and contact email. The first run downloads the SEC inputs and builds the Spark image.

```bash
SEC_USER_AGENT="Your Name your-email@northeastern.edu" docker compose up --build
```

The one-shot jobs run in order: `sources`, `extract`, `transform`, and `serve`. The run is complete when `serve` prints `Step 7 completed successfully.` and all four jobs show `Exited (0)`. Floci and its DuckDB service can stay running. Use a second terminal to check status and logs:

```bash
docker compose ps -a
docker compose logs --tail 60 sources extract transform serve
```

Floci binds to `127.0.0.1:4566` by default. If the class stack already owns that port, change the published port in `compose.yaml` to `127.0.0.1:4567:4566`. Use `localhost:4567` for host-side CLI calls. Compose services still use `http://floci:4566`. The emulator uses local test credentials.

### Data access

Shared data folder: **Not used**. The loader fetches public SEC inputs and reuses files already cached at these paths:

| Cached path | Contents |
| --- | --- |
| `data/2025q4.zip` | SEC quarterly archive, about 63 MB |
| `data/companyfacts/CIK*.json` | One JSON document for each of the 12 CIKs in [issuers.csv](issuers.csv) |
| `data/company_tickers_exchange.json` | SEC ticker and exchange directory, about 507 KB |

To run with prefetched inputs, place them at the same paths before starting Compose. The quarterly archive is fixed to 2025 Q4. Companyfacts and the exchange directory are live SEC feeds, so a fresh download may differ from the recorded snapshot. Each run writes input hashes and counts to `output/baseline.json`. [The December 8 baseline](baseline_2026-12-08.json) records the earlier source snapshot. Keep downloaded data and generated output outside Git.

## Step 1 · Plan

1. How does median inventory as a share of total assets differ between NYSE- and Nasdaq-listed retailers in our sample?
2. How does median year-over-year total asset growth differ between the two exchanges, and which retailers grew the most?

| Input | Role and join keys |
| --- | --- |
| [SEC Financial Statement Data Sets](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets) | Entire 2025 Q4 filing release. `SUB` identifies issuers by CIK and connects to `NUM` and `PRE` by accession. `tag` and `version` identify taxonomy entries in `TAG`. |
| [EDGAR Companyfacts](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) | Verifies current filing values by CIK and accession and supplies prior-year assets. |
| [SEC ticker and exchange directory](https://www.sec.gov/files/company_tickers_exchange.json) | Third dataset. CIK and the roster ticker identify the listing used to group retailers by exchange. |

The archive quarter refers to when the filings were released, so the selected 10-Qs can cover different fiscal periods. Exchange membership reflects the SEC directory snapshot. The 12-retailer sample is purposive, so the exchange comparisons are descriptive.

## Steps 2–4 · Source, Bronze, and Silver

[load_sources.py](load_sources.py) loads the four linked statement TSVs into SQLite tables and retains the two JSON sources as complete payloads. The NUM loader handles embedded tabs inside quoted segment fields. [extract_sources.py](extract_sources.py) streams the four tables as CSV and writes the original JSON documents. Bronze files and per-dataset manifests land in Floci S3 at `s3://ds4300-public-company-finance/raw/<dataset>/<date_loaded>/`.

[validate_bronze.py](validate_bronze.py) compares the S3 objects with the SQLite baseline. The December 11 rerun used the same date and object keys, leaving 17 data files and three manifests. See [the Bronze validation result](results/bronze_validation_2026-12-11.json) and [manifests](results/) for the recorded evidence.

[Build_Finance_Tables.py](Build_Finance_Tables.py) declares input schemas, writes cleaned Iceberg tables, and then builds Gold. It preserves identifiers as strings, restores CIKs to 10 digits, trims accession and tag keys, and normalizes ticker and exchange case. It casts financial values to decimals, dates to date types, and fiscal years, quarter counts, and selected flags to integers. Companyfacts observations and exchange listings become rows in separate Silver tables.

| Dataset | SQLite / Bronze | Silver from December 13 |
| --- | ---: | ---: |
| SUB | 6,304 rows | 6,304 |
| NUM | 3,832,977 rows | 3,832,976 |
| TAG | 84,907 rows | 84,907 |
| PRE | 719,346 rows | 719,346 |
| Companyfacts | 12 documents | 286,563 observations |
| Ticker and exchange directory | 1 document, 10,338 listings | 10,338 listings |

One NUM duplicate was removed after typing. The other differences reflect changes in data granularity when unpacking JSON.

## Steps 5–6 · Gold integration and validation

`public_company_finance.gold_retailer_financials` has one row per retailer’s selected 10-Q. The pipeline selects the latest eligible filing per roster issuer and joins its exchange on CIK and ticker. Current assets and inventory use consolidated USD instant facts. The pipeline compares NUM to Companyfacts for the same filing accession and tag, allowing up to ten days from the archive month-end to the actual Companyfacts period end. Prior-year assets use the same issuer and fiscal quarter, with an eligible 10-Q available by the anchor filing date and a period end within ten days of the prior-year anniversary.

| Check | Verified result |
| --- | --- |
| In-scope filing, listing, and prior-year asset joins | 12 matched keys each; zero left-only and zero right-only |
| Current NUM and Companyfacts checks | 22 matched keys: 12 assets and 10 inventory. Zero keys appeared in only one of the two inputs. |
| Missing inventory | Dollar Tree and Kroger had no qualifying `InventoryNet` under the selected filters. Both remain in asset growth. |
| Gold grain and coverage | 12 rows, 12 unique CIK/accession pairs, zero null CIKs or accessions, 10 inventory ratios and 12 growth ratios |
| Compose validation | The December 13 run rebuilt the sources and Bronze, Silver, and Gold layers. Each applicable one-shot job exited with code 0. |

The 6,292 archive filings and 10,326 listings outside the study scope were excluded before matching. [audit_step5.py](audit_step5.py) reproduces the roster-level checks from local Bronze exports using `python3 audit_step5.py` after extraction.

| Record trace | What it validates |
| --- | --- |
| Walmart · `0000104169-25-000191` | Current assets and inventory matched across sources. Prior accession `0000104169-24-000178` supports 9.59% growth. |
| Costco · `0000909832-25-000169` | The archive month-end and actual fact end differed by seven days. Prior accession `0000909832-24-000079` supports 12.81% growth. |
| Dollar Tree · `0000935703-25-000105` | Gold preserves a null inventory ratio. Prior accession `0000935703-24-000059` supports −41.47% growth. |

## Step 7 · Athena results

Spark writes the Gold Iceberg table through Glue. [serve_athena.py](serve_athena.py) verifies Glue registration and the Athena Gold row count, creates and executes three saved queries from [athena_queries.sql](athena_queries.sql), and writes fresh CSVs, Glue metadata, and query status to `output/athena/`. The checked-in [query run log](results/athena/query_runs.json) records all three queries as successful, and the [Glue table metadata](results/athena/glue_table.json) records the Iceberg registration.

| Metric | NYSE | Nasdaq |
| --- | ---: | ---: |
| [Median inventory / assets](results/athena/inventory_by_exchange.csv) | 26.58% (7 retailers) | 22.64% (3 retailers) |
| [Median year-over-year asset growth](results/athena/asset_growth_by_exchange.csv) | 1.66% (8 retailers) | 6.50% (4 retailers) |

NYSE had the higher median inventory share in the sample, while Nasdaq had the higher median asset growth. [Retailer growth rankings](results/athena/retailer_growth_rankings.csv) place Lowe’s first at 19.47%, followed by Costco at 12.81% and Walmart at 9.59%. Both median queries average the middle ranked value or values within each exchange.
