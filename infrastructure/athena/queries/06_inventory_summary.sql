-- One-row daily inventory summary.
SELECT
  total_products,
  total_stock,
  total_inventory_value,
  low_stock_count,
  out_of_stock_count,
  avg_price,
  avg_rating,
  distinct_categories
FROM ecommerce_gold.inventory_summary
WHERE ingestion_date = ?;
