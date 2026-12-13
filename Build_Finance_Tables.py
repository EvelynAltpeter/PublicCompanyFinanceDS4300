"""Build and validate the finance Silver and Gold Iceberg tables."""

import argparse
import csv
from datetime import date
import json
import os
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F, types as T


STATEMENT_COLUMNS = {
    "sub": (
        "adsh cik name sic countryba stprba cityba zipba bas1 bas2 baph "
        "countryma stprma cityma zipma mas1 mas2 countryinc stprinc ein former "
        "changed afs wksi fye form period fy fp filed accepted prevrpt detail "
        "instance nciks aciks"
    ).split(),
    "num": "adsh tag version ddate qtrs uom segments coreg value footnote".split(),
    "tag": "tag version custom abstract datatype iord crdr tlabel doc".split(),
    "pre": "adsh report line stmt inpth rfile tag version plabel negating".split(),
}


def read_statement(spark, path, name):
    # Preserve raw text until per-table casts can be validated.
    schema = T.StructType([
        T.StructField(column, T.StringType()) for column in STATEMENT_COLUMNS[name]
    ])
    return (
        spark.read.schema(schema)
        .option("header", True)
        .option("enforceSchema", False)
        .option("multiLine", True)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(path)
    )


def build_tables(spark, load_date, bucket, baseline, issuer_rows):
    bronze_root = f"s3a://{bucket}/raw"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS glue.public_company_finance")

    # Clean filings.
    sub_path = f"{bronze_root}/financial_statements/{load_date}/sub.csv"

    sub_raw = read_statement(spark, sub_path, "sub")

    sub_count = sub_raw.count()
    print(f"SUB rows: {sub_count:,}")
    assert sub_count == baseline["financial_statement_rows"]["sub"], "SUB count differs from baseline"

    sub_raw.select("cik", "adsh", "form", "period").show(5, truncate=False)

    cik = F.trim(F.col("cik"))

    sub_clean = (
        sub_raw
        .withColumn("cik", F.when(cik.rlike(r"^[0-9]{1,10}$"), F.lpad(cik, 10, "0")))
        .withColumn("adsh", F.trim(F.col("adsh")))
        .withColumn("form", F.upper(F.trim(F.col("form"))))
        .withColumn("period", F.to_date("period", "yyyyMMdd"))
        .dropDuplicates()
    )

    clean_count = sub_clean.count()
    print(f"Exact duplicates removed: {sub_count - clean_count:,}")

    missing_keys = sub_clean.filter(
        F.col("cik").isNull() | F.col("adsh").isNull() | (F.col("adsh") == "")
    ).count()
    duplicate_accessions = (
        sub_clean.groupBy("adsh").count().filter(F.col("count") > 1).count()
    )

    print(f"Rows with missing or invalid keys: {missing_keys:,}")
    print(f"Accessions still duplicated: {duplicate_accessions:,}")
    assert missing_keys == 0 and duplicate_accessions == 0

    sub_typed = (
        sub_clean
        .withColumn("_filed_raw", F.trim("filed"))
        .withColumn("_fy_raw", F.trim("fy"))
        .withColumn("filed", F.to_date("_filed_raw", "yyyyMMdd"))
        .withColumn("fy", F.expr("try_cast(_fy_raw AS INT)"))
    )

    failed_casts = sub_typed.filter(
        ((F.col("_filed_raw") != "") & F.col("filed").isNull())
        | ((F.col("_fy_raw") != "") & F.col("fy").isNull())
    ).count()
    assert failed_casts == 0, f"SUB rows with failed casts: {failed_casts}"

    sub_typed.drop("_filed_raw", "_fy_raw").createOrReplaceTempView("sub_typed")

    spark.sql("""
        CREATE OR REPLACE TABLE glue.public_company_finance.silver_sub
        USING iceberg
        LOCATION 's3://warehouse/public_company_finance/silver_sub'
        AS SELECT * FROM sub_typed
    """)

    sub_final = spark.table("glue.public_company_finance.silver_sub")
    assert sub_final.count() == clean_count

    # Flatten exchange listings and Companyfacts.
    ticker_path = (
        f"{bronze_root}/ticker_exchange/{load_date}/company_tickers_exchange.json"
    )
    # Positional SEC records mix numeric CIKs and text in the same array.
    # Read each scalar as text, then normalize CIK, ticker and exchange below.
    ticker_schema = T.StructType([
        T.StructField("fields", T.ArrayType(T.StringType())),
        T.StructField("data", T.ArrayType(T.ArrayType(T.StringType()))),
    ])
    ticker_raw = (
        spark.read.schema(ticker_schema)
        .option("multiLine", True)
        .option("mode", "FAILFAST")
        .json(ticker_path)
    )

    assert ticker_raw.count() == baseline["ticker_exchange_documents"]
    assert ticker_raw.select("fields").first()[0] == [
        "cik", "name", "ticker", "exchange"
    ]

    listings = ticker_raw.select(F.explode("data").alias("listing"))
    raw_listing_count = listings.count()
    assert raw_listing_count == baseline["ticker_exchange_entries"]

    cik = F.trim(F.col("listing").getItem(0).cast("string"))

    ticker_clean = listings.select(
        F.when(cik.rlike(r"^[0-9]{1,10}$"), F.lpad(cik, 10, "0")).alias("cik"),
        F.trim(F.col("listing").getItem(1)).alias("company_name"),
        F.upper(F.trim(F.col("listing").getItem(2))).alias("ticker"),
        F.upper(F.trim(F.col("listing").getItem(3))).alias("exchange"),
    ).dropDuplicates()

    clean_listing_count = ticker_clean.count()
    print(f"Raw listings: {raw_listing_count:,}")
    print(f"Duplicate rows removed: {raw_listing_count - clean_listing_count:,}")
    ticker_clean.show(5, truncate=False)

    ticker_clean.createOrReplaceTempView("ticker_clean")

    spark.sql("""
        CREATE OR REPLACE TABLE glue.public_company_finance.silver_ticker_exchange
        USING iceberg
        LOCATION 's3://warehouse/public_company_finance/silver_ticker_exchange'
        AS SELECT * FROM ticker_clean
    """)

    assert spark.table(
        "glue.public_company_finance.silver_ticker_exchange"
    ).count() == clean_listing_count

    print(f"Silver ticker exchange verified: {clean_listing_count:,} rows")

    observation = T.StructType([
        T.StructField("start", T.StringType()),
        T.StructField("end", T.StringType()),
        T.StructField("val", T.DecimalType(38, 10)),
        T.StructField("accn", T.StringType()),
        T.StructField("fy", T.IntegerType()),
        T.StructField("fp", T.StringType()),
        T.StructField("form", T.StringType()),
        T.StructField("filed", T.StringType()),
        T.StructField("frame", T.StringType()),
    ])

    concept_schema = T.StructType([
        T.StructField("label", T.StringType()),
        T.StructField("description", T.StringType()),
        T.StructField("units", T.MapType(T.StringType(), T.ArrayType(observation))),
    ])

    companyfacts_schema = T.StructType([
        T.StructField("cik", T.LongType()),
        T.StructField("entityName", T.StringType()),
        T.StructField("facts", T.MapType(T.StringType(), T.MapType(T.StringType(), concept_schema))),
    ])

    facts_raw = (
        spark.read.schema(companyfacts_schema)
        .option("multiLine", True)
        .option("mode", "FAILFAST")
        .json(f"{bronze_root}/companyfacts/{load_date}/CIK*.json")
    )
    assert facts_raw.count() == baseline["companyfacts_documents"]

    facts_flat = (
        facts_raw.select(
            F.lpad(F.col("cik").cast("string"), 10, "0").alias("cik"),
            F.col("entityName").alias("company_name"),
            F.explode("facts").alias("taxonomy", "concepts"),
        )
        .select("cik", "company_name", "taxonomy",
                F.explode("concepts").alias("tag", "concept"))
        .select("cik", "company_name", "taxonomy", "tag",
                "concept.label", "concept.description",
                F.explode("concept.units").alias("unit", "observations"))
        .select("cik", "company_name", "taxonomy", "tag", "label", "description", "unit",
                F.explode("observations").alias("fact"))
        .select("cik", "company_name", "taxonomy", "tag", "label", "description", "unit",
                "fact.*")
        .withColumn("start", F.to_date("start"))
        .withColumn("end", F.to_date("end"))
        .withColumn("filed", F.to_date("filed"))
    )

    facts_clean = facts_flat.dropDuplicates()
    flat_count = facts_flat.count()
    clean_facts_count = facts_clean.count()

    print(f"Flattened observations: {flat_count:,}")
    print(f"Exact duplicate observations removed: {flat_count - clean_facts_count:,}")
    facts_clean.filter(
        (F.col("taxonomy") == "us-gaap")
        & F.col("tag").isin("Assets", "InventoryNet")
        & (F.col("unit") == "USD")
    ).select("cik", "tag", "end", "val", "accn", "filed").show(5, truncate=False)

    facts_clean.createOrReplaceTempView("facts_clean")

    spark.sql("""
        CREATE OR REPLACE TABLE glue.public_company_finance.silver_companyfacts
        USING iceberg
        LOCATION 's3://warehouse/public_company_finance/silver_companyfacts'
        AS SELECT * FROM facts_clean
    """)

    assert spark.table(
        "glue.public_company_finance.silver_companyfacts"
    ).count() == clean_facts_count

    print(f"Silver Companyfacts verified: {clean_facts_count:,} observations")

    # Clean the remaining statement tables.
    num_path = f"{bronze_root}/financial_statements/{load_date}/num.csv"

    num_raw = read_statement(spark, num_path, "num")

    num_raw_count = num_raw.count()
    print(f"Bronze NUM rows: {num_raw_count:,}")
    assert num_raw_count == baseline["financial_statement_rows"]["num"]

    num_typed = num_raw.select(
        F.trim("adsh").alias("adsh"),
        F.trim("tag").alias("tag"),
        F.trim("version").alias("version"),
        F.to_date(F.trim("ddate"), "yyyyMMdd").alias("ddate"),
        F.expr("try_cast(trim(qtrs) AS INT)").alias("qtrs"),
        F.trim("uom").alias("uom"),
        F.col("segments"),
        F.trim("coreg").alias("coreg"),
        F.expr("try_cast(trim(value) AS DECIMAL(38, 10))").alias("value"),
        F.col("footnote"),
        F.col("value").alias("_raw_value"),
    )

    failed_values = num_typed.filter(
        (F.trim("_raw_value") != "") & F.col("value").isNull()
    )
    failed_value_count = failed_values.count()
    print(f"Nonblank values that failed the decimal cast: {failed_value_count:,}")

    if failed_value_count:
        failed_values.select("adsh", "tag", "_raw_value").show(10, truncate=False)

    assert failed_value_count == 0
    num_clean = num_typed.drop("_raw_value").dropDuplicates().persist(StorageLevel.DISK_ONLY)
    num_clean_count = num_clean.count()
    print(f"Duplicate rows removed after typing: {num_raw_count - num_clean_count:,}")

    num_clean.createOrReplaceTempView("num_clean")

    spark.sql("""
        CREATE OR REPLACE TABLE glue.public_company_finance.silver_num
        USING iceberg
        LOCATION 's3://warehouse/public_company_finance/silver_num'
        AS SELECT * FROM num_clean
    """)

    assert spark.table("glue.public_company_finance.silver_num").count() == num_clean_count
    print(f"Silver NUM verified: {num_clean_count:,} rows")
    num_clean.unpersist()

    for name, int_columns, key_columns in [
        ("tag", ("custom", "abstract"), ("tag", "version")),
        ("pre", ("report", "line", "negating"), ("adsh", "tag", "version")),
    ]:
        path = f"{bronze_root}/financial_statements/{load_date}/{name}.csv"

        raw = read_statement(spark, path, name)
        raw_count = raw.count()
        assert raw_count == baseline["financial_statement_rows"][name], f"{name}: got {raw_count:,} Bronze rows"

        clean = raw
        for column in key_columns:
            clean = clean.withColumn(column, F.trim(F.col(column)))
        for column in int_columns:
            clean = clean.withColumn(column, F.trim(F.col(column)).cast("int"))

        clean = clean.dropDuplicates()
        clean_count = clean.count()
        table = f"glue.public_company_finance.silver_{name}"
        clean.createOrReplaceTempView(f"{name}_clean")

        spark.sql(f"""
            CREATE OR REPLACE TABLE {table}
            USING iceberg
            LOCATION 's3://warehouse/public_company_finance/silver_{name}'
            AS SELECT * FROM {name}_clean
        """)

        assert spark.table(table).count() == clean_count
        print(
            f"{name.upper()}: {raw_count:,} Bronze → {clean_count:,} Silver "
            f"({raw_count - clean_count:,} duplicates removed)"
        )

    # Integrate retailer filings and validate the Gold table.
    roster = spark.createDataFrame(issuer_rows, ["ticker", "cik"])
    expected_issuers = len(issuer_rows)

    namespace = "glue.public_company_finance"
    filing_order = Window.partitionBy("cik").orderBy(
        F.desc_nulls_last("filed"), F.desc("period"), F.desc("adsh")
    )

    latest_filings = (
        spark.table(f"{namespace}.silver_sub")
        .filter(F.col("form") == "10-Q")
        .join(roster.select("cik"), "cik", "left_semi")
        .withColumn("filing_rank", F.row_number().over(filing_order))
        .filter(F.col("filing_rank") == 1)
        .select("cik", "adsh", "period", "filed", "fy", "fp")
    )

    listing_keys = (
        spark.table(f"{namespace}.silver_ticker_exchange")
        .select("cik", "ticker", "exchange")
        .distinct()
    )

    retailer_filings = (
        roster.join(latest_filings, "cik", "left")
        .join(listing_keys, ["cik", "ticker"], "left")
    )

    retailer_filings.orderBy("ticker").show(12, truncate=False)
    retailer_filings.groupBy("exchange").count().show()

    print("Missing 10-Q:", retailer_filings.filter(F.col("adsh").isNull()).count())
    print("Missing exchange:", retailer_filings.filter(F.col("exchange").isNull()).count())
    assert retailer_filings.count() == roster.count(), "Check for multiple exchange matches"

    retailer_filings.createOrReplaceTempView("retailer_filings")

    current_checks = spark.sql("""
        WITH expected AS (
            SELECT r.*, metric.tag
            FROM retailer_filings r
            CROSS JOIN (SELECT explode(array('Assets', 'InventoryNet')) AS tag) metric
        ),
        num_candidates AS (
            SELECT e.adsh, e.tag,
                   COUNT(DISTINCT n.value) AS num_value_count,
                   MAX(n.value) AS num_value
            FROM expected e
            JOIN glue.public_company_finance.silver_num n
                ON n.adsh = e.adsh AND n.tag = e.tag AND n.ddate = e.period
            WHERE n.version LIKE 'us-gaap/%'
              AND n.uom = 'USD' AND n.qtrs = 0
              AND COALESCE(TRIM(n.segments), '') = ''
              AND COALESCE(TRIM(n.coreg), '') = ''
            GROUP BY e.adsh, e.tag
        ),
        facts_candidates AS (
            SELECT e.adsh, e.tag,
                   COUNT(DISTINCT f.end, f.val) AS facts_value_count,
                   MAX(f.end) AS facts_period,
                   MAX(f.val) AS facts_value
            FROM expected e
            JOIN glue.public_company_finance.silver_companyfacts f
                ON f.cik = e.cik AND f.accn = e.adsh AND f.tag = e.tag
            WHERE f.taxonomy = 'us-gaap' AND f.unit = 'USD'
              AND f.start IS NULL AND f.val IS NOT NULL
              AND ABS(DATEDIFF(f.end, e.period)) <= 10
            GROUP BY e.adsh, e.tag
        )
        SELECT e.*, n.num_value, f.facts_period, f.facts_value,
               COALESCE(n.num_value_count, 0) AS num_value_count,
               COALESCE(f.facts_value_count, 0) AS facts_value_count,
               CASE
                   WHEN COALESCE(n.num_value_count, 0) > 1
                     OR COALESCE(f.facts_value_count, 0) > 1 THEN 'AMBIGUOUS'
                   WHEN COALESCE(n.num_value_count, 0) = 0 THEN 'MISSING NUM'
                   WHEN COALESCE(f.facts_value_count, 0) = 0 THEN 'MISSING COMPANYFACTS'
                   WHEN n.num_value = f.facts_value THEN 'MATCH'
                   ELSE 'VALUE MISMATCH'
               END AS check_result
        FROM expected e
        LEFT JOIN num_candidates n ON n.adsh = e.adsh AND n.tag = e.tag
        LEFT JOIN facts_candidates f ON f.adsh = e.adsh AND f.tag = e.tag
    """)

    assert current_checks.count() == 2 * expected_issuers
    current_checks.groupBy("tag", "check_result").count().orderBy(
        "tag", "check_result"
    ).show(truncate=False)

    current_checks.filter(F.col("check_result") != "MATCH").select(
        "ticker", "exchange", "tag", "num_value_count", "facts_value_count",
        "check_result"
    ).orderBy("ticker", "tag").show(24, truncate=False)

    current_checks.createOrReplaceTempView("current_checks")

    prior_checks = spark.sql("""
        WITH candidates AS (
            SELECT c.cik, c.adsh, p.end AS prior_period, p.val AS prior_assets,
                   p.accn AS prior_accession, p.filed AS prior_filed,
                   DENSE_RANK() OVER (
                       PARTITION BY c.cik, c.adsh
                       ORDER BY ABS(DATEDIFF(p.end, ADD_MONTHS(c.facts_period, -12))),
                                p.filed DESC
                   ) AS preference_rank
            FROM current_checks c
            JOIN glue.public_company_finance.silver_companyfacts p
              ON p.cik = c.cik AND p.fy = c.fy - 1 AND p.fp = c.fp
            WHERE c.tag = 'Assets' AND c.check_result = 'MATCH'
              AND p.taxonomy = 'us-gaap' AND p.tag = 'Assets' AND p.unit = 'USD'
              AND p.form = '10-Q' AND p.start IS NULL AND p.val > 0
              AND p.filed <= c.filed
              AND ABS(DATEDIFF(p.end, ADD_MONTHS(c.facts_period, -12))) <= 10
        ),
        best AS (
            SELECT cik, adsh,
                   COUNT(DISTINCT prior_period, prior_assets) AS candidate_count,
                   MAX(prior_period) AS prior_period,
                   MAX(prior_assets) AS prior_assets,
                   MIN(prior_accession) AS prior_accession,
                   MAX(prior_filed) AS prior_filed
            FROM candidates
            WHERE preference_rank = 1
            GROUP BY cik, adsh
        )
        SELECT r.cik, r.adsh, r.ticker,
               CASE WHEN b.candidate_count = 1 THEN b.prior_period END AS prior_period,
               CASE WHEN b.candidate_count = 1 THEN b.prior_assets END AS prior_assets,
               CASE WHEN b.candidate_count = 1 THEN b.prior_accession END AS prior_accession,
               CASE WHEN b.candidate_count = 1 THEN b.prior_filed END AS prior_filed,
               CASE
                   WHEN b.candidate_count IS NULL THEN 'MISSING'
                   WHEN b.candidate_count = 1 THEN 'MATCH'
                   ELSE 'AMBIGUOUS'
               END AS prior_status
        FROM retailer_filings r
        LEFT JOIN best b ON r.cik = b.cik AND r.adsh = b.adsh
    """)

    prior_checks.orderBy("ticker").show(12, truncate=False)
    prior_checks.groupBy("prior_status").count().show()

    prior_checks.createOrReplaceTempView("prior_checks")

    curated = spark.sql("""
        SELECT r.*,
               a.facts_period AS actual_period_end,
               CASE WHEN a.check_result = 'MATCH' THEN a.num_value END AS total_assets,
               CASE WHEN i.check_result = 'MATCH' THEN i.num_value END AS inventory,
               p.prior_period, p.prior_assets, p.prior_accession, p.prior_filed,
               a.check_result AS assets_status,
               i.check_result AS inventory_status,
               p.prior_status,
               CASE WHEN a.check_result = 'MATCH' AND i.check_result = 'MATCH'
                         AND a.num_value > 0
                    THEN 100.0 * (i.num_value / a.num_value)
               END AS inventory_pct,
               CASE WHEN a.check_result = 'MATCH' AND p.prior_status = 'MATCH'
                    THEN 100.0 * (a.num_value / p.prior_assets - 1)
               END AS asset_growth_pct
        FROM retailer_filings r
        JOIN current_checks a ON a.cik = r.cik AND a.adsh = r.adsh AND a.tag = 'Assets'
        JOIN current_checks i ON i.cik = r.cik AND i.adsh = r.adsh AND i.tag = 'InventoryNet'
        JOIN prior_checks p ON p.cik = r.cik AND p.adsh = r.adsh
    """)

    assert curated.count() == expected_issuers
    assert curated.select("cik", "adsh").distinct().count() == expected_issuers
    curated.createOrReplaceTempView("curated_retailer_financials")

    spark.sql("""
        CREATE OR REPLACE TABLE glue.public_company_finance.gold_retailer_financials
        USING iceberg
        LOCATION 's3://warehouse/public_company_finance/gold_retailer_financials'
        AS SELECT * FROM curated_retailer_financials
    """)

    gold = spark.table("glue.public_company_finance.gold_retailer_financials")
    assert gold.count() == expected_issuers

    gold.select(
        "ticker", "exchange", "inventory_status", "prior_status",
        F.round("inventory_pct", 2).alias("inventory_pct"),
        F.round("asset_growth_pct", 2).alias("asset_growth_pct"),
    ).orderBy("ticker").show(12, truncate=False)

    spark.sql("""
        SELECT exchange,
               COUNT(*) AS retailers,
               COUNT(inventory_pct) AS inventory_n,
               ROUND(PERCENTILE(CAST(inventory_pct AS DOUBLE), 0.5), 2)
                   AS median_inventory_pct,
               COUNT(asset_growth_pct) AS growth_n,
               ROUND(PERCENTILE(CAST(asset_growth_pct AS DOUBLE), 0.5), 2)
                   AS median_asset_growth_pct
        FROM glue.public_company_finance.gold_retailer_financials
        GROUP BY exchange
        ORDER BY exchange
    """).show()

    assert gold.filter("cik IS NULL OR adsh IS NULL").count() == 0
    assert gold.select("cik", "adsh").distinct().count() == expected_issuers

    gold.selectExpr(
        "COUNT(*) AS rows",
        "COUNT(DISTINCT cik, adsh) AS unique_filing_keys",
        "COUNT(*) - COUNT(cik) AS null_ciks",
        "COUNT(*) - COUNT(adsh) AS null_accessions",
        "COUNT(inventory_pct) AS inventory_coverage",
        "COUNT(asset_growth_pct) AS growth_coverage",
    ).show()

    gold.filter(F.col("ticker").isin("WMT", "COST", "DLTR")).select(
        "ticker", "cik", "exchange", "adsh", "period", "actual_period_end",
        "total_assets", "inventory", "inventory_status",
        "prior_period", "prior_accession", "prior_assets",
    ).orderBy("ticker").show(truncate=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default=os.getenv("DATE_LOADED"))
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET", "ds4300-public-company-finance"))
    parser.add_argument("--project-dir", type=Path, default=Path(__file__).resolve().parent)
    args = parser.parse_args()
    if not args.date:
        parser.error("Pass --date or set DATE_LOADED to the validated Bronze partition date.")
    try:
        load_date = date.fromisoformat(args.date).isoformat()
    except ValueError:
        parser.error("Use YYYY-MM-DD for the Bronze partition date.")

    with (args.project_dir / "output" / "baseline.json").open(encoding="utf-8") as handle:
        baseline = json.load(handle)["counts"]
    with (args.project_dir / "issuers.csv").open(encoding="utf-8", newline="") as handle:
        issuer_rows = [(row["ticker"].strip().upper(), row["cik"].strip().zfill(10))
                       for row in csv.DictReader(handle)]

    spark = SparkSession.builder.appName("Public Company Finance ELT").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        build_tables(spark, load_date, args.bucket, baseline, issuer_rows)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
