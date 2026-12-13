-- inventory_by_exchange
WITH ranked AS (
    SELECT exchange, CAST(inventory_pct AS DOUBLE) AS metric,
           ROW_NUMBER() OVER (PARTITION BY exchange ORDER BY inventory_pct) AS rn,
           COUNT(*) OVER (PARTITION BY exchange) AS n
    FROM public_company_finance.gold_retailer_financials
    WHERE inventory_pct IS NOT NULL
), medians AS (
    SELECT exchange, MAX(n) AS valid_retailers, ROUND(AVG(metric), 2) AS median_inventory_pct
    FROM ranked WHERE 2 * rn BETWEEN n AND n + 2
    GROUP BY exchange
), cohort AS (
    SELECT exchange, COUNT(*) AS total_retailers
    FROM public_company_finance.gold_retailer_financials GROUP BY exchange
)
SELECT c.exchange, c.total_retailers, COALESCE(m.valid_retailers, 0) AS valid_retailers,
       m.median_inventory_pct
FROM cohort c LEFT JOIN medians m ON c.exchange = m.exchange
ORDER BY c.exchange;

-- asset_growth_by_exchange
WITH ranked AS (
    SELECT exchange, CAST(asset_growth_pct AS DOUBLE) AS metric,
           ROW_NUMBER() OVER (PARTITION BY exchange ORDER BY asset_growth_pct) AS rn,
           COUNT(*) OVER (PARTITION BY exchange) AS n
    FROM public_company_finance.gold_retailer_financials
    WHERE asset_growth_pct IS NOT NULL
), medians AS (
    SELECT exchange, MAX(n) AS valid_retailers, ROUND(AVG(metric), 2) AS median_asset_growth_pct
    FROM ranked WHERE 2 * rn BETWEEN n AND n + 2
    GROUP BY exchange
), cohort AS (
    SELECT exchange, COUNT(*) AS total_retailers
    FROM public_company_finance.gold_retailer_financials GROUP BY exchange
)
SELECT c.exchange, c.total_retailers, COALESCE(m.valid_retailers, 0) AS valid_retailers,
       m.median_asset_growth_pct
FROM cohort c LEFT JOIN medians m ON c.exchange = m.exchange
ORDER BY c.exchange;

-- retailer_growth_rankings
SELECT RANK() OVER (ORDER BY asset_growth_pct DESC) AS growth_rank,
       ticker, exchange, actual_period_end, prior_period, total_assets, prior_assets,
       ROUND(asset_growth_pct, 2) AS asset_growth_pct
FROM public_company_finance.gold_retailer_financials
WHERE asset_growth_pct IS NOT NULL
ORDER BY growth_rank, ticker;
