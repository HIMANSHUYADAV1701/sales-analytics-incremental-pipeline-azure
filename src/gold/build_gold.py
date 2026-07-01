# Databricks notebook source
"""
build_gold.py
---------------
Gold layer: business-level star schema + aggregates, optimized for BI
consumption. Finalized datasets are written to Delta (Gold) and then loaded
into Azure Synapse Analytics dedicated SQL pool for Power BI DirectQuery /
Import consumption.

Key optimization: skew handling via salting.
  A small number of regions/customers (e.g. "ONLINE" region, top-tier
  national accounts) generate a disproportionate share of transactions.
  A plain groupBy/join on region or customer_id sends those keys to a single
  reducer task, which becomes the long pole of the job. We salt the skewed
  key with a random bucket suffix, aggregate at the salted-key grain, then
  re-aggregate to the true grain -- turning one hot partition into N.
"""

import sys
from pyspark.sql import functions as F

sys.path.append("../..")
from src.utils.config import load_config, get_secret
from src.utils.spark_session import get_spark

dbutils.widgets.text("run_id", "")
run_id = dbutils.widgets.get("run_id")

cfg = load_config()
spark = get_spark("gold-build-sales", cfg)

silver_fact_table = cfg.get("tables", "silver", "fact")
gold_path = cfg.get("storage", "gold_path")
salt_buckets = cfg.get("spark", "skew_salt_buckets", default=12)

silver_df = spark.read.table(silver_fact_table)

# --- 1. Skew-safe daily aggregation by region ---
# Step A: salt the skewed grouping key (region) with a random bucket 0..N-1
salted_df = silver_df.withColumn(
    "_salt", (F.rand() * salt_buckets).cast("int")
)

# Step B: partial aggregation at the salted grain -- spreads the hot
# "ONLINE" region across `salt_buckets` reducers instead of one.
partial_agg_df = (
    salted_df.groupBy("transaction_date", "region", "_salt")
    .agg(
        F.sum("net_amount").alias("total_sales"),
        F.sum("gross_margin").alias("total_margin"),
        F.count("sales_transaction_id").alias("transaction_count"),
    )
)

# Step C: final re-aggregation collapses the salt buckets back to the true
# (transaction_date, region) grain. This second shuffle is over a much
# smaller, pre-aggregated dataset, so the cost is negligible compared to
# the skew it avoided in step B.
daily_sales_by_region_df = (
    partial_agg_df.groupBy("transaction_date", "region")
    .agg(
        F.sum("total_sales").alias("total_sales"),
        F.sum("total_margin").alias("total_margin"),
        F.sum("transaction_count").alias("transaction_count"),
    )
    .orderBy("transaction_date", "region")
)

agg_path = f"{gold_path}/agg_daily_sales_by_region"
(
    daily_sales_by_region_df.write.format("delta")
    .mode("overwrite")
    .partitionBy("transaction_date")
    .option("overwriteSchema", "true")
    .save(agg_path)
)

# --- 2. Gold fact table (grain = transaction), partition-pruned incremental write ---
fact_path = f"{gold_path}/fact_sales"
gold_fact_df = silver_df.select(
    "sales_transaction_id", "transaction_date", "customer_id", "product_id",
    "region", "customer_segment", "product_category",
    "quantity", "net_amount", "gross_margin",
)

from delta.tables import DeltaTable

if DeltaTable.isDeltaTable(spark, fact_path):
    gold_fact_tbl = DeltaTable.forPath(spark, fact_path)
    (
        gold_fact_tbl.alias("tgt")
        .merge(gold_fact_df.alias("src"), "tgt.sales_transaction_id = src.sales_transaction_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        gold_fact_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("transaction_date")
        .save(fact_path)
    )

# --- 3. OPTIMIZE + Z-ORDER for downstream Synapse/Power BI read performance ---
spark.sql(f"OPTIMIZE delta.`{fact_path}` ZORDER BY (customer_id, product_id)")
spark.sql(f"OPTIMIZE delta.`{agg_path}` ZORDER BY (region)")

# --- 4. Load finalized Gold datasets into Synapse dedicated SQL pool ---
# Uses the Synapse Spark connector's staging-storage + PolyBase/COPY pattern
# so large writes bypass row-by-row JDBC inserts.
synapse_conn_string = get_secret(cfg.get("key_vault", "secrets", "synapse_conn_string"), dbutils=dbutils)
staging_path = f"abfss://{cfg.get('synapse', 'staging_storage_container')}@{cfg.get('storage', 'storage_account')}.dfs.core.windows.net/staging"

def load_to_synapse(df, table_name: str):
    (
        df.write
        .format("com.databricks.spark.sqldw")   # Synapse connector
        .option("url", synapse_conn_string)
        .option("forwardSparkAzureStorageCredentials", "true")
        .option("dbTable", f"{cfg.get('synapse', 'target_schema')}.{table_name}")
        .option("tempDir", staging_path)
        .mode("overwrite")
        .save()
    )

load_to_synapse(gold_fact_df, cfg.get("tables", "gold", "fact_sales"))
load_to_synapse(daily_sales_by_region_df, cfg.get("tables", "gold", "agg_daily_sales"))

print(f"[{run_id}] Gold build + Synapse load complete.")
dbutils.notebook.exit(f"SUCCESS: run_id={run_id}")
