-- =============================================================================
-- synapse_external_tables.sql
-- Run against the Synapse Serverless SQL Pool (or Dedicated Pool, where noted)
-- to expose Gold Delta tables for Power BI without duplicating data.
-- =============================================================================

-- 1. Master key + credential (one-time setup) for reading ADLS Gen2 via
--    the Synapse workspace's managed identity / service principal.
IF NOT EXISTS (SELECT * FROM sys.symmetric_keys WHERE name = '##MS_DatabaseMasterKey##')
BEGIN
    CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<use Key Vault-sourced password>';
END;

CREATE DATABASE SCOPED CREDENTIAL cred_adls_managed_identity
WITH IDENTITY = 'Managed Identity';
GO

CREATE EXTERNAL DATA SOURCE ds_gold_lake
WITH (
    LOCATION   = 'abfss://sales-lake@adlssalesanalyticsdev.dfs.core.windows.net/gold',
    CREDENTIAL = cred_adls_managed_identity
);
GO

CREATE EXTERNAL FILE FORMAT ff_delta
WITH (FORMAT_TYPE = DELTA);
GO

-- 2. Serverless external tables directly over the Gold Delta files.
--    Power BI can connect straight to these via DirectQuery for
--    near-real-time dashboards without a separate load step.
CREATE EXTERNAL TABLE ext_gold_fact_sales (
    sales_transaction_id  BIGINT,
    transaction_date      DATE,
    customer_id           BIGINT,
    product_id            BIGINT,
    region                VARCHAR(50),
    customer_segment      VARCHAR(50),
    product_category      VARCHAR(50),
    quantity              INT,
    net_amount            DECIMAL(18,2),
    gross_margin          DECIMAL(18,2)
)
WITH (
    LOCATION      = 'fact_sales',
    DATA_SOURCE   = ds_gold_lake,
    FILE_FORMAT   = ff_delta
);
GO

CREATE EXTERNAL TABLE ext_gold_agg_daily_sales_by_region (
    transaction_date   DATE,
    region             VARCHAR(50),
    total_sales        DECIMAL(18,2),
    total_margin       DECIMAL(18,2),
    transaction_count  BIGINT
)
WITH (
    LOCATION      = 'agg_daily_sales_by_region',
    DATA_SOURCE   = ds_gold_lake,
    FILE_FORMAT   = ff_delta
);
GO

-- 3. Serverless view joining fact + a lightweight regional summary --
--    this is what the Power BI dashboard actually points to, so any future
--    column changes to the base tables don't break the report's data model.
CREATE OR ALTER VIEW vw_powerbi_sales_summary AS
SELECT
    f.transaction_date,
    f.region,
    f.customer_segment,
    f.product_category,
    SUM(f.net_amount)     AS net_sales,
    SUM(f.gross_margin)   AS gross_margin,
    COUNT(*)              AS transactions
FROM ext_gold_fact_sales f
GROUP BY f.transaction_date, f.region, f.customer_segment, f.product_category;
GO

-- =============================================================================
-- 4. (Dedicated SQL Pool only) -- physical Gold tables loaded by
--    src/gold/build_gold.py via the Synapse Spark connector (COPY/PolyBase
--    under the hood). Distribution/index choices tuned for the fact table's
--    query patterns (filter by date, group by region/segment).
-- =============================================================================
-- CREATE TABLE gold.fact_sales (
--     sales_transaction_id  BIGINT,
--     transaction_date      DATE,
--     customer_id           BIGINT,
--     product_id            BIGINT,
--     region                VARCHAR(50),
--     customer_segment      VARCHAR(50),
--     product_category      VARCHAR(50),
--     quantity              INT,
--     net_amount            DECIMAL(18,2),
--     gross_margin          DECIMAL(18,2)
-- )
-- WITH (
--     DISTRIBUTION = HASH(customer_id),
--     CLUSTERED COLUMNSTORE INDEX,
--     PARTITION (transaction_date RANGE RIGHT FOR VALUES (
--         '2025-01-01','2025-04-01','2025-07-01','2025-10-01','2026-01-01'
--     ))
-- );
