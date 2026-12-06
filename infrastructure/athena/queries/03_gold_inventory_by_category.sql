-- Category-level inventory and pricing metrics.
SELECT
  category,
  product_count,
  total_stock,
  total_inventory_value,
  low_stock_count,
  out_of_stock_count,
  avg_price,
  avg_rating
FROM ecommerce_gold.category_metrics
WHERE ingestion_date = ?
ORDER BY total_inventory_value DESC, category;
