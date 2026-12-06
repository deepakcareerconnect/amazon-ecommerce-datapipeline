-- Rating distribution by category and bucket.
SELECT
  category,
  rating_bucket,
  product_count
FROM ecommerce_gold.rating_analysis
WHERE ingestion_date = ?
ORDER BY category, rating_bucket;
