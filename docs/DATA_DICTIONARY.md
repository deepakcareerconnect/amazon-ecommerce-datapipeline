# Data Dictionary

All facts and dimensions are stored as Parquet with Snappy compression. Partition keys are represented by
S3 path segments and are registered in the Glue Data Catalog; they are not duplicated as Parquet columns.

Timestamps are stored as `timestamp` with microsecond precision and UTC semantics. `ingestion_date` is a
logical UTC date supplied by the pipeline, not a source event date.

## 1. Bronze Layer

### 1.1 `ecommerce_bronze.products`

**Grain:** one row per raw product record.
**Location:** `s3://amazon-ecommerce-data-lake/bronze/products/`
**Partitions:** `ingestion_date`, `category`

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `product_id` | `bigint` | yes | Source `id` when it can be interpreted as an integer. Invalid IDs remain here for silver quarantine. |
| `title` | `string` | yes | Source product title, otherwise null. |
| `source_run_id` | `string` | no | Existing ingestion `run_id`. |
| `source_file` | `string` | no | Full `s3://` URI of the raw page. |
| `source_system` | `string` | no | Source system, currently `DummyJSON`. |
| `source_ingested_at` | `timestamp` | no | Raw S3 object `LastModified`, UTC. |
| `processed_at` | `timestamp` | no | Time the bronze Lambda processed the record. |
| `source_updated_at` | `timestamp` | yes | Source `meta.updatedAt`, UTC when parseable. |
| `source_record_hash` | `string` | no | SHA-256 of canonical raw JSON plus source URI. |
| `raw_payload` | `string` | no | Canonical JSON of the complete source product record. |

Bronze is raw-aligned: business-invalid values are not removed here. Bronze is the audit and replay layer.

### 1.2 `ecommerce_bronze.categories`

**Grain:** one row per category reference value.
**Location:** `s3://amazon-ecommerce-data-lake/bronze/categories/`
**Partitions:** `ingestion_date`

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `category` | `string` | no | Category slug/name from the raw categories payload. |
| `source_run_id` | `string` | no | Raw run ID. |
| `source_file` | `string` | no | Raw category object URI. |
| `source_system` | `string` | no | `DummyJSON`. |
| `source_ingested_at` | `timestamp` | no | Raw S3 object `LastModified`. |
| `processed_at` | `timestamp` | no | Bronze processing time. |
| `raw_payload` | `string` | no | Canonical JSON of the source category value. |

### 1.3 `ecommerce_bronze.products_quarantine`

**Grain:** one row per structurally malformed product record or page.
**Location:** `s3://amazon-ecommerce-data-lake/bronze/_quarantine/`
**Partitions:** `ingestion_date`

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `dataset` | `string` | no | `products` or `categories`. |
| `source_file` | `string` | no | Raw object URI where the problem occurred. |
| `source_run_id` | `string` | no | Raw run ID. |
| `record_index` | `bigint` | yes | Index within the page, when applicable. |
| `error_reasons` | `array<string>` | no | Structural reasons such as `invalid_json:JSONDecodeError`. |
| `raw_payload` | `string` | yes | Raw content or URI; deliberately bounded for malformed JSON. |
| `source_ingested_at` | `timestamp` | no | Raw object `LastModified`. |
| `processed_at` | `timestamp` | no | Processing time. |

## 2. Silver Layer

### 2.1 `ecommerce_silver.products`

**Grain:** one row per unique valid product for the daily snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/silver/products/`
**Partitions:** `ingestion_date`
**Primary key:** `product_id` within the snapshot.

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `product_id` | `bigint` | no | Positive source product ID. |
| `title` | `string` | no | Normalized title. |
| `description` | `string` | yes | Source description, whitespace preserved. |
| `category` | `string` | no | Product category slug. |
| `brand` | `string` | yes | Source brand; may be null. |
| `sku` | `string` | no | Source SKU. |
| `tags` | `array<string>` | yes | String tags; non-string tags are rejected. |
| `price` | `double` | no | Non-negative source price. |
| `discount_percentage` | `double` | no | 0–100 percentage, defaulted to 0 when absent. |
| `final_price` | `double` | no | `price * (1 - discount_percentage / 100)`, rounded to 2 decimals. |
| `rating` | `double` | no | 0–5 rating, defaulted to 0 when absent. |
| `stock` | `bigint` | no | Non-negative stock units. |
| `weight` | `double` | yes | Non-negative weight when present. |
| `dimension_width` | `double` | yes | Non-negative width when present. |
| `dimension_height` | `double` | yes | Non-negative height when present. |
| `dimension_depth` | `double` | yes | Non-negative depth when present. |
| `warranty_information` | `string` | yes | Source warranty text. |
| `shipping_information` | `string` | yes | Source shipping text. |
| `availability_status` | `string` | yes | Source availability, e.g. `In Stock`. |
| `return_policy` | `string` | yes | Source return-policy text. |
| `minimum_order_quantity` | `bigint` | yes | Positive minimum order quantity when present. |
| `meta_created_at` | `timestamp` | yes | Source `meta.createdAt`. |
| `meta_updated_at` | `timestamp` | yes | Source `meta.updatedAt`. |
| `barcode` | `string` | yes | Source barcode. |
| `thumbnail` | `string` | yes | Source thumbnail URL. |
| `source_run_id` | `string` | no | Raw run that supplied the retained record. |
| `source_file` | `string` | no | Raw source URI. |
| `source_system` | `string` | no | `DummyJSON`. |
| `source_updated_at` | `timestamp` | yes | Alias of `meta_updated_at`, used for dedup precedence. |
| `source_ingested_at` | `timestamp` | no | Raw object `LastModified`, used as the second dedup key. |
| `source_record_hash` | `string` | no | Deterministic SHA-256 tie-break key. |
| `processed_at` | `timestamp` | no | Silver processing time. |

### 2.2 `ecommerce_silver.categories`

**Grain:** one row per category reference value.
**Location:** `s3://amazon-ecommerce-data-lake/silver/categories/`
**Partitions:** `ingestion_date`

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `category` | `string` | no | Category slug/name. |
| `source_run_id` | `string` | no | Raw run ID. |
| `source_file` | `string` | no | Raw category URI. |
| `source_system` | `string` | no | `DummyJSON`. |
| `source_ingested_at` | `timestamp` | no | Raw object `LastModified`. |
| `processed_at` | `timestamp` | no | Silver processing time. |

### 2.3 `ecommerce_silver.products_quarantine`

**Grain:** one row per product rejected by silver validation.
**Location:** `s3://amazon-ecommerce-data-lake/silver/quarantine/products/`
**Partitions:** `ingestion_date`

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `product_id` | `bigint` | yes | Parsed ID when available. |
| `title` | `string` | yes | Parsed title when available. |
| `category` | `string` | yes | Parsed category when available. |
| `source_file` | `string` | no | Raw source URI. |
| `source_run_id` | `string` | no | Raw run ID. |
| `error_reasons` | `array<string>` | no | All blocking validation reasons. |
| `raw_payload` | `string` | yes | Original canonical raw JSON. |
| `source_record_hash` | `string` | yes | Deterministic record hash. |
| `source_ingested_at` | `timestamp` | no | Raw object `LastModified`. |
| `processed_at` | `timestamp` | no | Silver processing time. |

## 3. Gold Layer

### 3.1 `ecommerce_gold.dim_product`

**Grain:** one row per product per snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/gold/dimensions/dim_product/`
**Partitions:** `ingestion_date`

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `product_id` | `bigint` | no | Product natural key. |
| `title` | `string` | no | Product title. |
| `description` | `string` | yes | Product description. |
| `category` | `string` | no | Category slug (joins to `dim_category.category_key`). |
| `brand` | `string` | yes | Brand. |
| `sku` | `string` | no | SKU. |
| `tags` | `array<string>` | yes | Tags. |
| `weight` | `double` | yes | Weight. |
| `dimension_width` | `double` | yes | Width. |
| `dimension_height` | `double` | yes | Height. |
| `dimension_depth` | `double` | yes | Depth. |
| `warranty_information` | `string` | yes | Warranty. |
| `shipping_information` | `string` | yes | Shipping. |
| `availability_status` | `string` | yes | Availability. |
| `return_policy` | `string` | yes | Return policy. |
| `minimum_order_quantity` | `bigint` | yes | Minimum order quantity. |
| `barcode` | `string` | yes | Barcode. |
| `meta_created_at` | `timestamp` | yes | Source creation time. |
| `meta_updated_at` | `timestamp` | yes | Source update time. |
| `thumbnail` | `string` | yes | Thumbnail URL. |

This dimension intentionally excludes price, stock, rating, and inventory measures; those belong in
`fact_inventory`.

### 3.2 `ecommerce_gold.dim_category`

**Grain:** one row per product category in the snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/gold/dimensions/dim_category/`
**Partitions:** `ingestion_date`

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `category_key` | `string` | no | Category slug. |
| `category_name` | `string` | no | Display name; currently the same slug. |

### 3.3 `ecommerce_gold.fact_inventory`

**Grain:** one row per product per daily snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/gold/facts/fact_inventory/`
**Partitions:** `ingestion_date`

| Column | Athena type | Nullable | Description |
|---|---|---:|---|
| `product_id` | `bigint` | no | Product natural key. |
| `category` | `string` | no | Category slug. |
| `price` | `double` | no | List price. |
| `discounted_price` | `double` | no | Price after discount. |
| `stock` | `bigint` | no | Stock units. |
| `inventory_value` | `double` | no | `price * stock`, rounded to 2 decimals. |
| `rating` | `double` | no | Rating 0–5. |
| `is_low_stock` | `boolean` | no | `stock <= LOW_STOCK_THRESHOLD`. |
| `availability_status` | `string` | yes | Source availability. |
| `source_run_id` | `string` | no | Raw run that supplied the retained product row. |

### 3.4 `ecommerce_gold.category_metrics`

**Grain:** one row per category per snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/gold/analytics/category_metrics/`
**Partitions:** `ingestion_date`

| Column | Athena type | Description |
|---|---|---|
| `category` | `string` | Category slug. |
| `product_count` | `bigint` | Number of products. |
| `avg_price` | `double` | Mean list price. |
| `min_price` | `double` | Minimum list price. |
| `max_price` | `double` | Maximum list price. |
| `avg_rating` | `double` | Mean rating. |
| `total_stock` | `bigint` | Sum of stock units. |
| `total_inventory_value` | `double` | Sum of `price * stock`. |
| `low_stock_count` | `bigint` | Products at or below the threshold. |
| `out_of_stock_count` | `bigint` | `stock = 0` or availability `Out of Stock`. |

### 3.5 `ecommerce_gold.top_expensive_products`

**Grain:** up to N rows per category per snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/gold/analytics/top_expensive_products/`
**Partitions:** `ingestion_date`

| Column | Athena type | Description |
|---|---|---|
| `category` | `string` | Category slug. |
| `price_rank` | `bigint` | 1-based rank within category. |
| `product_id` | `bigint` | Product ID. |
| `title` | `string` | Product title. |
| `brand` | `string` | Brand, if present. |
| `price` | `double` | List price. |

Tie-break: price descending, then product ID ascending.

### 3.6 `ecommerce_gold.low_stock_products`

**Grain:** one row per low-stock/out-of-stock product per snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/gold/analytics/low_stock_products/`
**Partitions:** `ingestion_date`

| Column | Athena type | Description |
|---|---|---|
| `product_id` | `bigint` | Product ID. |
| `title` | `string` | Product title. |
| `category` | `string` | Category slug. |
| `stock` | `bigint` | Stock units. |
| `availability_status` | `string` | Source availability. |
| `is_low_stock` | `boolean` | Always true for rows in this table. |

### 3.7 `ecommerce_gold.rating_analysis`

**Grain:** one row per category and rating bucket per snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/gold/analytics/rating_analysis/`
**Partitions:** `ingestion_date`

| Column | Athena type | Description |
|---|---|---|
| `category` | `string` | Category slug. |
| `rating_bucket` | `string` | `0-1`, `1-2`, `2-3`, `3-4`, or `4-5`. |
| `product_count` | `bigint` | Number of products in the bucket. |

### 3.8 `ecommerce_gold.inventory_summary`

**Grain:** one row per snapshot.
**Location:** `s3://amazon-ecommerce-data-lake/gold/analytics/inventory_summary/`
**Partitions:** `ingestion_date`

| Column | Athena type | Description |
|---|---|---|
| `total_products` | `bigint` | Total products in the snapshot. |
| `total_stock` | `bigint` | Sum of stock units. |
| `total_inventory_value` | `double` | Sum of `price * stock`. |
| `low_stock_count` | `bigint` | Low-stock product count. |
| `out_of_stock_count` | `bigint` | Out-of-stock product count. |
| `avg_price` | `double` | Mean list price. |
| `avg_rating` | `double` | Mean rating. |
| `distinct_categories` | `bigint` | Distinct product categories. |

## 4. Manifests, Markers, and Quality Artifacts

| Artifact | Location | Contents |
|---|---|---|
| Bronze manifest | `bronze/_manifests/ingestion_date=.../run_id=....json` | Inputs, outputs, counts, status, quarantine URI |
| Bronze failure manifest | `bronze/_manifests/ingestion_date=.../failures/run_id=....json` | Failed run metadata; never overwrites success |
| Bronze success marker | `bronze/_SUCCESS/ingestion_date=.../run_id=....json` | Manifest URI/checksum and commit time |
| Silver manifest | `silver/_manifests/ingestion_date=.../snapshot.json` | Canonical inputs, outputs, counts, quality |
| Silver failure manifest | `silver/_manifests/ingestion_date=.../failures/run_id=....json` | Failed run metadata |
| Silver success marker | `silver/_SUCCESS/ingestion_date=....json` | Canonical manifest pointer |
| Silver quality metrics | `silver/_quality/ingestion_date=.../metrics.json` | Null counts, ranges, category list, duplicates, quarantine |
| Gold manifest | `gold/_manifests/ingestion_date=.../snapshot.json` | Gold table outputs and summary |
| Gold failure manifest | `gold/_manifests/ingestion_date=.../failures/run_id=....json` | Failed run metadata |
| Gold success marker | `gold/_SUCCESS/ingestion_date=....json` | Canonical manifest pointer |
| Pipeline run report | `gold/reports/pipeline_run_summary/ingestion_date=.../run_id=....json` | Table row counts and summary |
| Catalog report | `gold/reports/catalog_registration/ingestion_date=.../run_id=....json` | Database/table/partition registration status |

Manifest `counts` are layer-specific. All manifests include `manifest_version`, `schema_version`,
`dedup_precedence_version`, timestamps, and `run_id`.

## 5. Nullability and Validation Notes

- PyArrow fields marked nullable may be `null` after validation; fields marked non-null are guaranteed by
  the silver validation path.
- Bronze allows invalid business values by design; silver is the first layer with guaranteed required
  fields.
- `brand` is the most frequently null field in the current data.
- `tags` can be null if absent; non-string individual tags cause validation failure.
- `source_updated_at` is null when the source `meta.updatedAt` cannot be parsed; dedup ranks null as oldest.
- `ingestion_date` is a partition value, not a source event date.

## 6. Currency, Units, and Derived Values

- `price`, `discounted_price`, `final_price`, and `inventory_value` use the source currency units
  (DummyJSON sample data is treated as USD for documentation).
- `inventory_value` uses list price, not discounted price.
- `discount_percentage` is expressed as a percentage (for example `10.0` means 10%).
- Dimensions are expressed in the source units; the pipeline does not convert units.
- `rating` is on a 0–5 scale.
