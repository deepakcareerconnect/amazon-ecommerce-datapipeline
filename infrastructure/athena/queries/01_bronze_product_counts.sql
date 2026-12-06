-- Bronze row counts by source category for one ingestion date.
SELECT
  category,
  COUNT(*) AS product_rows
FROM ecommerce_bronze.products
WHERE ingestion_date = ?
GROUP BY category
ORDER BY category;
