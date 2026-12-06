-- Generated from lambdas/common/catalog_specs.py.
-- Primary path: register_catalog Lambda -> Glue Data Catalog APIs.
-- Do not use MSCK REPAIR: partitions are registered explicitly by the pipeline.

CREATE DATABASE IF NOT EXISTS ecommerce_bronze COMMENT 'Immutable raw-aligned product and category records.';
CREATE DATABASE IF NOT EXISTS ecommerce_silver COMMENT 'Validated, normalised and deduplicated daily snapshot.';
CREATE DATABASE IF NOT EXISTS ecommerce_gold COMMENT 'Analytics-ready dimensions, facts, and aggregates.';

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_bronze.products (
  product_id bigint,
  title string,
  source_run_id string,
  source_file string,
  source_system string,
  source_ingested_at timestamp,
  processed_at timestamp,
  source_updated_at timestamp,
  source_record_hash string,
  raw_payload string
)
PARTITIONED BY (ingestion_date string, category string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/bronze/products/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_bronze.categories (
  category string,
  source_run_id string,
  source_file string,
  source_system string,
  source_ingested_at timestamp,
  processed_at timestamp,
  raw_payload string
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/bronze/categories/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_bronze.products_quarantine (
  dataset string,
  source_file string,
  source_run_id string,
  record_index bigint,
  error_reasons array<string>,
  raw_payload string,
  source_ingested_at timestamp,
  processed_at timestamp
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/bronze/_quarantine/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_silver.products (
  product_id bigint,
  title string,
  description string,
  category string,
  brand string,
  sku string,
  tags array<string>,
  price double,
  discount_percentage double,
  final_price double,
  rating double,
  stock bigint,
  weight double,
  dimension_width double,
  dimension_height double,
  dimension_depth double,
  warranty_information string,
  shipping_information string,
  availability_status string,
  return_policy string,
  minimum_order_quantity bigint,
  meta_created_at timestamp,
  meta_updated_at timestamp,
  barcode string,
  thumbnail string,
  source_run_id string,
  source_file string,
  source_system string,
  source_updated_at timestamp,
  source_ingested_at timestamp,
  source_record_hash string,
  processed_at timestamp
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/silver/products/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_silver.categories (
  category string,
  source_run_id string,
  source_file string,
  source_system string,
  source_ingested_at timestamp,
  processed_at timestamp
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/silver/categories/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_silver.products_quarantine (
  product_id bigint,
  title string,
  category string,
  source_file string,
  source_run_id string,
  error_reasons array<string>,
  raw_payload string,
  source_record_hash string,
  source_ingested_at timestamp,
  processed_at timestamp
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/silver/quarantine/products/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_gold.dim_product (
  product_id bigint,
  title string,
  description string,
  category string,
  brand string,
  sku string,
  tags array<string>,
  weight double,
  dimension_width double,
  dimension_height double,
  dimension_depth double,
  warranty_information string,
  shipping_information string,
  availability_status string,
  return_policy string,
  minimum_order_quantity bigint,
  barcode string,
  meta_created_at timestamp,
  meta_updated_at timestamp,
  thumbnail string
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/gold/dimensions/dim_product/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_gold.dim_category (
  category_key string,
  category_name string
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/gold/dimensions/dim_category/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_gold.fact_inventory (
  product_id bigint,
  category string,
  price double,
  discounted_price double,
  stock bigint,
  inventory_value double,
  rating double,
  is_low_stock boolean,
  availability_status string,
  source_run_id string
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/gold/facts/fact_inventory/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_gold.category_metrics (
  category string,
  product_count bigint,
  avg_price double,
  min_price double,
  max_price double,
  avg_rating double,
  total_stock bigint,
  total_inventory_value double,
  low_stock_count bigint,
  out_of_stock_count bigint
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/gold/analytics/category_metrics/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_gold.top_expensive_products (
  category string,
  price_rank bigint,
  product_id bigint,
  title string,
  brand string,
  price double
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/gold/analytics/top_expensive_products/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_gold.low_stock_products (
  product_id bigint,
  title string,
  category string,
  stock bigint,
  availability_status string,
  is_low_stock boolean
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/gold/analytics/low_stock_products/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_gold.rating_analysis (
  category string,
  rating_bucket string,
  product_count bigint
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/gold/analytics/rating_analysis/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_gold.inventory_summary (
  total_products bigint,
  total_stock bigint,
  total_inventory_value double,
  low_stock_count bigint,
  out_of_stock_count bigint,
  avg_price double,
  avg_rating double,
  distinct_categories bigint
)
PARTITIONED BY (ingestion_date string)
STORED AS PARQUET
LOCATION 's3://amazon-ecommerce-data-lake/gold/analytics/inventory_summary/'
TBLPROPERTIES ('parquet.compression'='SNAPPY', 'classification'='parquet');
