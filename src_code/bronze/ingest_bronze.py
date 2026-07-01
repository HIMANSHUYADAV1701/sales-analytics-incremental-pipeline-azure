# Databricks notebook source
"""
ingest_bronze.py
------------------
Bronze layer: raw, append-only ingestion from the source OLTP system into
Delta on ADLS Gen2, using watermark-based CDC.

Triggered by ADF (see adf/pipeline/pl_incremental_sales_pipeline.json) as a
Databricks notebook activity. ADF passes `run_id` as a base parameter so the
run is traceable end-to-end in control.pipeline_watermark and
control.pipeline_run_log.

Flow:
  1. Read last successful watermark from Delta control table.
  2. Pull only rows from source where watermark_column > last_watermark
     (pushed down to the source via JDBC predicate, not filtered client-side).
  3. Append to Bronze Delta table, partitioned by ingestion date.
  4. Compute max(watermark_column) actually ingested and commit it -- NOT
     "now()" -- so a slow-arriving late row from the source can't be skipped.
"""

import sys
from datetime import datetime, timezone
from pyspark.sql import functions as F

sys.path.append("../..")
from src.utils.config import load_config, get_secret
from src.utils.spark_session import get_spark
from src.utils.watermark_manager import WatermarkManager

# --- Databricks widget params (set by ADF Databricks notebook activity) ---
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("env", "dev")
run_id = dbutils.widgets.get("run_id") or datetime.now(timezone.utc).strftime("adhoc-%Y%m%d%H%M%S")

cfg = load_config()
spark = get_spark("bronze-ingest-sales", cfg)

PIPELINE_NAME = "bronze_sales_transactions_cdc"
watermark_col = cfg.get("watermark", "watermark_column")
bronze_path = cfg.get("storage", "bronze_path")

wm_mgr = WatermarkManager(
    spark=spark,
    table_path=cfg.get("watermark", "table_path"),
    table_name=cfg.get("watermark", "table_name"),
)

# 1. Resolve source JDBC connection string from Key Vault (via Databricks secret scope)
jdbc_conn_string = get_secret(cfg.get("source", "jdbc_secret_name"), dbutils=dbutils)

# 2. Get last watermark (defaults to 1900-01-01 on first run)
last_watermark = wm_mgr.get_last_watermark(
    pipeline_name=PIPELINE_NAME,
    default_value=cfg.get("watermark", "default_start_value"),
)
wm_mgr.start_run(PIPELINE_NAME, watermark_col, run_id)
print(f"[{run_id}] Ingesting {cfg.get('source', 'table')} where {watermark_col} > {last_watermark}")

# 3. Predicate pushdown: filter happens in SQL Server, not in Spark, so we
#    never pull the full table across the wire.
source_table = cfg.get("source", "table")
push_down_query = (
    f"(SELECT * FROM {source_table} "
    f"WHERE {watermark_col} > '{last_watermark}') AS cdc_slice"
)

try:
    source_df = (
        spark.read.format("jdbc")
        .option("url", jdbc_conn_string)
        .option("dbtable", push_down_query)
        .option("fetchsize", 50000)
        .option("numPartitions", 8)
        .option("partitionColumn", "sales_transaction_id")
        .option("lowerBound", 1)
        .option("upperBound", 100000000)
        .load()
    )

    row_count = source_df.count()

    if row_count == 0:
        print(f"[{run_id}] No new/changed rows since {last_watermark}. Skipping write.")
        # Re-commit the same watermark as a no-op SUCCESS so downstream ADF
        # activities and monitoring see a clean run, not a stall.
        wm_mgr.commit_watermark(
            pipeline_name=PIPELINE_NAME,
            new_watermark_value=datetime.fromisoformat(last_watermark.replace("Z", "+00:00")),
            watermark_column=watermark_col,
            rows_processed=0,
            run_id=run_id,
        )
    else:
        bronze_df = (
            source_df
            .withColumn("_ingested_at_utc", F.current_timestamp())
            .withColumn("_source_system", F.lit(cfg.get("source", "system_name")))
            .withColumn("_run_id", F.lit(run_id))
            .withColumn("_ingestion_date", F.to_date("_ingested_at_utc"))
        )

        (
            bronze_df.write.format("delta")
            .mode("append")
            .partitionBy("_ingestion_date")
            .option("mergeSchema", "true")   # tolerate additive source schema drift
            .save(bronze_path)
        )

        new_watermark = source_df.agg(F.max(watermark_col)).collect()[0][0]

        wm_mgr.commit_watermark(
            pipeline_name=PIPELINE_NAME,
            new_watermark_value=new_watermark,
            watermark_column=watermark_col,
            rows_processed=row_count,
            run_id=run_id,
        )
        print(f"[{run_id}] Ingested {row_count} rows. New watermark: {new_watermark}")

except Exception as e:
    wm_mgr.mark_failed(PIPELINE_NAME, watermark_col, run_id)
    dbutils.notebook.exit(f"FAILED: {e}")
    raise

dbutils.notebook.exit(f"SUCCESS: run_id={run_id}")
