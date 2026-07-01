# Data Model

## Gold Layer Star Schema

**Fact table:** `gold_fact_sales` (grain: one row per sales transaction)

| Column | Type | Notes |
|---|---|---|
| sales_transaction_id | BIGINT | Natural key, source system PK |
| transaction_date | DATE | Partition column |
| customer_id | BIGINT | FK -> gold_dim_customer |
| product_id | BIGINT | FK -> gold_dim_product |
| region | VARCHAR(50) | Denormalized for fast slicing |
| customer_segment | VARCHAR(50) | Denormalized from dim_customer |
| product_category | VARCHAR(50) | Denormalized from dim_product |
| quantity | INT | |
| net_amount | DECIMAL(18,2) | |
| gross_margin | DECIMAL(18,2) | net_amount - (unit_cost * quantity) |

**Dimension tables:**

- `gold_dim_customer` (customer_id, customer_segment, customer_country, ...)
- `gold_dim_product` (product_id, product_category, unit_cost, ...)

**Aggregate table:** `gold_agg_daily_sales_by_region` — pre-aggregated grain
(transaction_date, region) built with salted aggregation to avoid skew from
high-volume regions (see `src/gold/build_gold.py`). Powers the Power BI
landing-page KPIs without scanning the full fact table.

## Watermark Control Table

`control.pipeline_watermark` — append-only log of CDC checkpoints per pipeline.
See `src/utils/watermark_manager.py` docstring for the full rationale and schema.

## Medallion Layer Responsibilities

| Layer | Responsibility | Write pattern |
|---|---|---|
| Bronze | Raw, immutable, source-of-truth copy | Append-only |
| Silver | Cleansed, deduplicated, conformed, dimension-enriched | MERGE (upsert) |
| Gold | Business aggregates & star schema for BI | MERGE (fact) / overwrite (aggregates) |
