# Databricks notebook source
"""
transform_silver.py
---------------------
Silver layer: cleansed, conformed, deduplicated data. Reads only the newly
landed Bronze partitions (partition pruning on _ingestion_date) rather than
rescanning the full Bronze history on every run.

Key optimizations:
  - Partition pruning: filters on `_ingestion_date` push down to the Delta
    transaction log, so only newly ingested partitions are scanned.
  - Broadcast joins: dimension lookups (customer, product) are small enough
    to broadcast, avoiding a shuffle on the much larger fact stream.
  - Late-arriving duplicate handling via row_number() window dedup on the
    natural key, keeping the most recently modified version.
"""

import sys
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.append("../..")
from src.utils.config import load_config
from src.utils.spark_session import get_spark

dbutils.widgets.text("run_id", "")
dbutils.widgets.text("processing_date", "")   # ADF passes yesterday's/today's date
run_id = dbutils.widgets.get("run_id")
processing_date = dbutils.widgets.get("processing_date")

cfg = load_config()
spark = get_spark("silver-transform-sales", cfg)

bronze_path = cfg.get("storage", "bronze_path")
silver_path = cfg.get("storage", "silver_path")

# --- 1. Partition-pruned read: only the partition(s) ADF says were just loaded ---
bronze_df = spark.read.format("delta").load(bronze_path)
if processing_date:
    bronze_df = bronze_df.where(F.col("_ingestion_date") == processing_date)
else:
    # fallback for ad-hoc/backfill runs: last 2 days
    bronze_df = bronze_df.where(F.col("_ingestion_date") >= F.date_sub(F.current_date(), 2))

print(f"[{run_id}] Silver read {bronze_df.count()} raw Bronze rows for {processing_date or 'last 2 days'}")

# --- 2. Cleanse & standardize ---
cleansed_df = (
    bronze_df
    .filter(F.col("sales_transaction_id").isNotNull())
    .filter(F.col("net_amount").isNotNull() & (F.col("net_amount") >= 0))
    .withColumn("sales_transaction_id", F.col("sales_transaction_id").cast("long"))
    .withColumn("customer_id", F.col("customer_id").cast("long"))
    .withColumn("product_id", F.col("product_id").cast("long"))
    .withColumn("net_amount", F.round(F.col("net_amount").cast("decimal(18,2)"), 2))
    .withColumn("region", F.upper(F.trim(F.col("region"))))
    .withColumn("transaction_date", F.to_date("transaction_date"))
)

# --- 3. Deduplicate: keep the latest version per natural key (handles
#        re-sent CDC rows / corrections that arrive with a later last_modified_utc) ---
dedup_window = Window.partitionBy("sales_transaction_id").orderBy(F.col("last_modified_utc").desc())
deduped_df = (
    cleansed_df
    .withColumn("_rn", F.row_number().over(dedup_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# --- 4. Broadcast join against small dimension tables ---
# Both dimensions are small (<100MB), well under spark.sql.autoBroadcastJoinThreshold
# configured in get_spark(), but we hint explicitly to make the intent
# self-documenting and robust to future dimension growth changing Spark's
# automatic cost-based decision.
dim_customer_df = spark.read.table(cfg.get("tables", "silver", "dim_customer")) \
    .select("customer_id", "customer_segment", "customer_country")
dim_product_df = spark.read.table(cfg.get("tables", "silver", "dim_product")) \
    .select("product_id", "product_category", "unit_cost")

enriched_df = (
    deduped_df
    .join(F.broadcast(dim_customer_df), on="customer_id", how="left")
    .join(F.broadcast(dim_product_df), on="product_id", how="left")
    .withColumn("gross_margin", F.col("net_amount") - (F.col("unit_cost") * F.col("quantity")))
)

# --- 5. Merge into Silver Delta table (idempotent upsert on natural key) ---
from delta.tables import DeltaTable

silver_table_name = cfg.get("tables", "silver", "fact")

if DeltaTable.isDeltaTable(spark, silver_path):
    silver_tbl = DeltaTable.forPath(spark, silver_path)
    (
        silver_tbl.alias("tgt")
        .merge(
            enriched_df.alias("src"),
            "tgt.sales_transaction_id = src.sales_transaction_id",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        enriched_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("transaction_date")
        .save(silver_path)
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {silver_table_name} USING DELTA LOCATION '{silver_path}'"
    )

print(f"[{run_id}] Silver MERGE complete: {enriched_df.count()} rows upserted")
dbutils.notebook.exit(f"SUCCESS: run_id={run_id}")
