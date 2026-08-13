"""Construction reproductible d'une SparkSession pour le cluster standalone."""

from __future__ import annotations

import os

from src.common.config import load_spark_config


def build_spark_session(app_name: str, master: str | None = None):
    from pyspark.sql import SparkSession

    config = load_spark_config()["spark"]
    builder = SparkSession.builder.appName(app_name).master(
        master or os.getenv("SPARK_MASTER_URL", config["master"])
    )
    settings = {
        "spark.executor.memory": os.getenv(
            "SPARK_EXECUTOR_MEMORY", config["executor_memory"]
        ),
        "spark.driver.memory": os.getenv(
            "SPARK_DRIVER_MEMORY", config["driver_memory"]
        ),
        "spark.executor.cores": str(config["executor_cores"]),
        "spark.cores.max": str(config["total_executor_cores"]),
        "spark.sql.shuffle.partitions": str(config["sql_shuffle_partitions"]),
        "spark.default.parallelism": str(config["default_parallelism"]),
        "spark.serializer": config["serializer"],
        "spark.sql.session.timeZone": config["timezone"],
        "spark.sql.adaptive.enabled": str(config["adaptive_enabled"]).lower(),
        "spark.sql.parquet.compression.codec": config["parquet_compression"],
    }
    for key, value in settings.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
