-- Low-stock products for one snapshot.
SELECT
  product_id,
  title,
  category,
  stock,
  availability_status
FROM ecommerce_gold.low_stock_products
WHERE ingestion_date = ?
ORDER BY stock, product_id;
