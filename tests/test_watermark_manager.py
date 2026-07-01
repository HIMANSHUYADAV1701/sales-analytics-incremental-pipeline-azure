"""
test_watermark_manager.py
---------------------------
Runs against a local PySpark session (no Databricks cluster needed) so these
tests can execute in CI (see .github/workflows/ci.yml). Uses local temp dirs
in place of ADLS paths.
"""

import shutil
import tempfile
from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession

from src.utils.watermark_manager import WatermarkManager


@pytest.fixture(scope="module")
def spark():
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("test-watermark-manager")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.fixture()
def tmp_table_path():
    path = tempfile.mkdtemp(prefix="watermark_test_")
    yield path
    shutil.rmtree(path, ignore_errors=True)


def test_first_run_returns_default_watermark(spark, tmp_table_path):
    mgr = WatermarkManager(spark, table_path=tmp_table_path, table_name="test_control.watermark_a")
    result = mgr.get_last_watermark("pipeline_x", default_value="1900-01-01T00:00:00.000Z")
    assert result == "1900-01-01T00:00:00.000Z"


def test_commit_and_retrieve_watermark(spark, tmp_table_path):
    mgr = WatermarkManager(spark, table_path=tmp_table_path, table_name="test_control.watermark_b")
    mgr.start_run("pipeline_y", "last_modified_utc", run_id="run-1")

    new_wm = datetime(2026, 6, 15, 12, 30, 0, tzinfo=timezone.utc)
    mgr.commit_watermark(
        pipeline_name="pipeline_y",
        new_watermark_value=new_wm,
        watermark_column="last_modified_utc",
        rows_processed=1500,
        run_id="run-1",
    )

    result = mgr.get_last_watermark("pipeline_y", default_value="1900-01-01T00:00:00.000Z")
    assert result.startswith("2026-06-15T12:30:00")


def test_watermark_only_advances_on_success(spark, tmp_table_path):
    mgr = WatermarkManager(spark, table_path=tmp_table_path, table_name="test_control.watermark_c")
    mgr.start_run("pipeline_z", "last_modified_utc", run_id="run-1")
    mgr.mark_failed("pipeline_z", "last_modified_utc", run_id="run-1")

    # No SUCCESS row was ever written -> should still return the default
    result = mgr.get_last_watermark("pipeline_z", default_value="1900-01-01T00:00:00.000Z")
    assert result == "1900-01-01T00:00:00.000Z"


def test_failed_run_does_not_block_subsequent_success(spark, tmp_table_path):
    mgr = WatermarkManager(spark, table_path=tmp_table_path, table_name="test_control.watermark_d")
    mgr.start_run("pipeline_w", "last_modified_utc", run_id="run-1")
    mgr.mark_failed("pipeline_w", "last_modified_utc", run_id="run-1")

    new_wm = datetime(2026, 6, 20, 0, 0, 0, tzinfo=timezone.utc)
    mgr.commit_watermark(
        pipeline_name="pipeline_w",
        new_watermark_value=new_wm,
        watermark_column="last_modified_utc",
        rows_processed=42,
        run_id="run-2",
    )

    result = mgr.get_last_watermark("pipeline_w", default_value="1900-01-01T00:00:00.000Z")
    assert result.startswith("2026-06-20T00:00:00")
