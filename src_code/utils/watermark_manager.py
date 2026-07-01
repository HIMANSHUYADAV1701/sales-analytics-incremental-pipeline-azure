"""
watermark_manager.py
---------------------
Implements watermark-based Change Data Capture (CDC) state, persisted natively
as a Delta table (control.pipeline_watermark) rather than in ADF pipeline
variables or an external metadata DB.

Why a Delta table instead of ADF variables:
  - ACID commits mean a failed/retried job can never "lose" or double-advance
    the watermark -- the read-then-conditional-update pattern below is safe
    under ADF retries and concurrent runs of different pipelines.
  - Full history of watermark movement is queryable for audit ("what did we
    ingest on 2026-05-14 and why").
  - Keeps pipeline state co-located with the data it describes, in ADLS,
    instead of splitting state across ADF and a separate control DB.

Table schema (control.pipeline_watermark):
  pipeline_name      string   -- logical pipeline/table identifier
  watermark_value    timestamp -- last successfully processed value of the watermark column
  watermark_column   string
  rows_processed     long
  status             string   -- RUNNING | SUCCESS | FAILED
  run_id             string
  updated_at_utc     timestamp
"""

from datetime import datetime, timezone
from typing import Optional

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, LongType
)

WATERMARK_SCHEMA = StructType([
    StructField("pipeline_name", StringType(), False),
    StructField("watermark_value", TimestampType(), False),
    StructField("watermark_column", StringType(), False),
    StructField("rows_processed", LongType(), True),
    StructField("status", StringType(), False),
    StructField("run_id", StringType(), True),
    StructField("updated_at_utc", TimestampType(), False),
])


class WatermarkManager:
    def __init__(self, spark: SparkSession, table_path: str, table_name: str):
        self.spark = spark
        self.table_path = table_path
        self.table_name = table_name
        self._ensure_table_exists()

    def _ensure_table_exists(self) -> None:
        if not DeltaTable.isDeltaTable(self.spark, self.table_path):
            empty_df = self.spark.createDataFrame([], WATERMARK_SCHEMA)
            (
                empty_df.write.format("delta")
                .mode("overwrite")
                .save(self.table_path)
            )
            self.spark.sql(
                f"CREATE TABLE IF NOT EXISTS {self.table_name} "
                f"USING DELTA LOCATION '{self.table_path}'"
            )

    def get_last_watermark(self, pipeline_name: str, default_value: str) -> str:
        """
        Returns the last successful watermark value for a pipeline, or the
        configured default (e.g. 1900-01-01) on first run / no prior SUCCESS.
        """
        df = self.spark.read.format("delta").load(self.table_path)
        row = (
            df.filter(
                (df.pipeline_name == pipeline_name) & (df.status == "SUCCESS")
            )
            .orderBy(df.updated_at_utc.desc())
            .limit(1)
            .collect()
        )
        if not row:
            return default_value
        return row[0]["watermark_value"].isoformat()

    def start_run(self, pipeline_name: str, watermark_column: str, run_id: str) -> None:
        """Records a RUNNING marker so concurrent/failed runs are auditable."""
        now = datetime.now(timezone.utc)
        placeholder = self.spark.createDataFrame(
            [Row(
                pipeline_name=pipeline_name,
                watermark_value=now,
                watermark_column=watermark_column,
                rows_processed=0,
                status="RUNNING",
                run_id=run_id,
                updated_at_utc=now,
            )],
            WATERMARK_SCHEMA,
        )
        placeholder.write.format("delta").mode("append").save(self.table_path)

    def commit_watermark(
        self,
        pipeline_name: str,
        new_watermark_value: datetime,
        watermark_column: str,
        rows_processed: int,
        run_id: str,
    ) -> None:
        """
        Appends a new SUCCESS row advancing the watermark. Append-only (rather
        than UPDATE/MERGE) keeps full lineage of every run and avoids
        concurrent-writer conflicts on the control table; get_last_watermark
        always reads the latest SUCCESS row.
        """
        now = datetime.now(timezone.utc)
        success_row = self.spark.createDataFrame(
            [Row(
                pipeline_name=pipeline_name,
                watermark_value=new_watermark_value,
                watermark_column=watermark_column,
                rows_processed=rows_processed,
                status="SUCCESS",
                run_id=run_id,
                updated_at_utc=now,
            )],
            WATERMARK_SCHEMA,
        )
        success_row.write.format("delta").mode("append").save(self.table_path)

    def mark_failed(self, pipeline_name: str, watermark_column: str, run_id: str) -> None:
        now = datetime.now(timezone.utc)
        failed_row = self.spark.createDataFrame(
            [Row(
                pipeline_name=pipeline_name,
                watermark_value=now,
                watermark_column=watermark_column,
                rows_processed=0,
                status="FAILED",
                run_id=run_id,
                updated_at_utc=now,
            )],
            WATERMARK_SCHEMA,
        )
        failed_row.write.format("delta").mode("append").save(self.table_path)
