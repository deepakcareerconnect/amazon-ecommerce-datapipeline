-- Quarantine reasons for one snapshot. Review source files before changing logic.
SELECT
  reason,
  COUNT(*) AS row_count
FROM ecommerce_silver.products_quarantine
CROSS JOIN UNNEST(error_reasons) AS t(reason)
WHERE ingestion_date = ?
GROUP BY reason
ORDER BY row_count DESC, reason;
