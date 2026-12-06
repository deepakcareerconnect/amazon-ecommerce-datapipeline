-- Silver quality summary for one snapshot.
SELECT
  ingestion_date,
  COUNT(*) AS valid_products,
  COUNT(DISTINCT category) AS distinct_categories,
  SUM(CASE WHEN brand IS NULL THEN 1 ELSE 0 END) AS null_brand_rows,
  COUNT(DISTINCT source_run_id) AS source_runs
FROM ecommerce_silver.products
WHERE ingestion_date = ?
GROUP BY ingestion_date;
