-- Top-priced products per category for one snapshot.
SELECT
  category,
  price_rank,
  product_id,
  title,
  brand,
  price
FROM ecommerce_gold.top_expensive_products
WHERE ingestion_date = ?
ORDER BY category, price_rank;
