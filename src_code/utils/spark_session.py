"""
spark_session.py
-----------------
Builds/returns the Spark session with the performance settings used across
Bronze -> Silver -> Gold jobs. On Databricks, `spark` is already provided by
the notebook runtime; get_spark() simply fetches the active session and
applies job-specific tuning so behaviour is consistent whether the job runs
interactively or via an ADF-triggered Databricks job.
"""

from pyspark.sql import SparkSession
from src.utils.config import PipelineConfig


def get_spark(app_name: str, cfg: PipelineConfig) -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    shuffle_partitions = cfg.get("spark", "shuffle_partitions", default=200)
    broadcast_threshold = cfg.get("spark", "broadcast_threshold_bytes", default=104857600)
    aqe_enabled = cfg.get("spark", "aqe_enabled", default=True)

    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(broadcast_threshold))

    # Adaptive Query Execution: lets Spark coalesce post-shuffle partitions
    # and dynamically switch skewed sort-merge joins to skew-optimized joins
    # at runtime -- complements the manual salting used in build_gold.py for
    # the small number of keys skewed badly enough that AQE alone doesn't
    # fully resolve them.
    spark.conf.set("spark.sql.adaptive.enabled", str(aqe_enabled).lower())
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", str(aqe_enabled).lower())
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", str(aqe_enabled).lower())

    # Delta-specific: keep small-file counts sane on incremental MERGE writes.
    spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")

    return spark
