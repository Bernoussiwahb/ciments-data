"""Construit les tables Gold avec ratios pondérés et disponibilité documentée."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.manifest import RunManifest
from src.common.spark_utils import build_spark_session


GOLD_TABLES = (
    "gold_equipment_hourly_kpi",
    "gold_equipment_daily_kpi",
    "gold_site_daily_kpi",
    "gold_data_quality_daily",
    "gold_alarms_daily",
    "gold_pipeline_performance",
)


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-input", required=True)
    parser.add_argument("--quarantine-input", required=True)
    parser.add_argument("--output", default="hdfs://namenode:9000/data/gold")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--frequency-seconds", type=int, default=60)
    parser.add_argument("--manifests-dir", type=Path, default=PROJECT_ROOT / "manifests")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def add_common_kpis(grouped, interval_hours: float):
    from pyspark.sql import functions as F

    aggregated = grouped.agg(
        F.sum("production_tonnes").alias("total_production_tonnes"),
        F.avg("production_rate_tph").alias("average_production_rate_tph"),
        F.sum("electrical_energy_kwh").alias("total_electrical_energy_kwh"),
        F.sum(F.when(F.col("operating_state") == "RUNNING", 1).otherwise(0)).alias("running_measurements"),
        F.sum(F.when(F.col("operating_state") == "STOPPED", 1).otherwise(0)).alias("stopped_measurements"),
        F.sum(F.when(F.col("operating_state") == "IDLE", 1).otherwise(0)).alias("idle_measurements"),
        F.sum(F.when(F.col("operating_state") == "MAINTENANCE", 1).otherwise(0)).alias("maintenance_measurements"),
        F.avg("temperature_c").alias("average_temperature_c"),
        F.max("temperature_c").alias("maximum_temperature_c"),
        F.avg("vibration_mm_s").alias("average_vibration_mm_s"),
        F.max("vibration_mm_s").alias("maximum_vibration_mm_s"),
        F.sum("alarm_count").alias("alarm_count"),
        F.count(F.lit(1)).alias("measurement_count"),
    )
    required = F.col("running_measurements") + F.col("stopped_measurements") + F.col("idle_measurements")
    return (
        aggregated.withColumn(
            "weighted_specific_energy_kwh_t",
            F.when(
                F.col("total_production_tonnes") > 0,
                F.col("total_electrical_energy_kwh") / F.col("total_production_tonnes"),
            ),
        )
        .withColumn("running_hours", F.col("running_measurements") * F.lit(interval_hours))
        .withColumn("stopped_hours", F.col("stopped_measurements") * F.lit(interval_hours))
        .withColumn("idle_hours", F.col("idle_measurements") * F.lit(interval_hours))
        .withColumn("maintenance_hours", F.col("maintenance_measurements") * F.lit(interval_hours))
        .withColumn("availability_rate", F.when(required > 0, F.col("running_measurements") / required))
    )


def load_manifest_rows(directory: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not directory.exists():
        return rows
    for path in sorted(directory.rglob("*.json")):
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(value, dict) or "pipeline" not in value or "run_id" not in value:
            continue
        rows.append(
            {
                "run_id": str(value.get("run_id")),
                "pipeline": str(value.get("pipeline")),
                "status": str(value.get("status")),
                "start_time": value.get("start_time"),
                "end_time": value.get("end_time"),
                "duration_seconds": (
                    float(value["duration_seconds"])
                    if value.get("duration_seconds") is not None
                    else None
                ),
                "rows_read": int(value.get("rows_read") or 0),
                "rows_written": int(value.get("rows_written") or 0),
                "rows_rejected": int(value.get("rows_rejected") or 0),
                "spark_partitions": (
                    int(value["spark_partitions"])
                    if value.get("spark_partitions") is not None
                    else None
                ),
                "parameters_json": json.dumps(value.get("parameters", {}), ensure_ascii=False),
                "manifest_path": str(path),
            }
        )
    return rows


def pipeline_performance_dataframe(spark, directory: Path):
    from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("run_id", StringType(), False), StructField("pipeline", StringType(), False),
            StructField("status", StringType(), False), StructField("start_time", StringType(), True),
            StructField("end_time", StringType(), True), StructField("duration_seconds", DoubleType(), True),
            StructField("rows_read", LongType(), False), StructField("rows_written", LongType(), False),
            StructField("rows_rejected", LongType(), False), StructField("spark_partitions", IntegerType(), True),
            StructField("parameters_json", StringType(), False), StructField("manifest_path", StringType(), False),
        ]
    )
    return spark.createDataFrame(load_manifest_rows(directory), schema=schema)


def destination(root: str, table: str, batch_id: str) -> str:
    return f"{root.rstrip('/')}/{table}/batch_id={batch_id}"


def prepare_destinations(spark, paths: list[str], overwrite: bool) -> None:
    jvm = spark.sparkContext._jvm
    configuration = spark.sparkContext._jsc.hadoopConfiguration()
    for value in paths:
        filesystem = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI.create(value), configuration)
        path = jvm.org.apache.hadoop.fs.Path(value)
        if filesystem.exists(path):
            if not overwrite:
                raise FileExistsError(f"Destination Gold existante: {value}")
            filesystem.delete(path, True)


def main(argv: list[str] | None = None) -> int:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    args = parse_arguments(argv)
    paths = {table: destination(args.output, table, args.batch_id) for table in GOLD_TABLES}
    manifest = RunManifest(
        "build_gold_spark", args.silver_input, args.output,
        parameters={"batch_id": args.batch_id, "frequency_seconds": args.frequency_seconds, "overwrite": args.overwrite},
    )
    spark = build_spark_session("build-gold", args.master)
    silver = None
    try:
        prepare_destinations(spark, list(paths.values()), args.overwrite)
        silver = spark.read.parquet(args.silver_input).persist(StorageLevel.MEMORY_AND_DISK)
        quarantine = spark.read.parquet(args.quarantine_input)
        manifest.rows_read = silver.count()
        interval_hours = args.frequency_seconds / 3600.0
        enriched = silver.withColumn("event_date", F.to_date("timestamp")).withColumn("event_hour", F.hour("timestamp"))
        equipment_keys = ["site_id", "workshop_id", "equipment_id", "equipment_type"]
        hourly = add_common_kpis(enriched.groupBy(*equipment_keys, "event_date", "event_hour"), interval_hours)
        daily = add_common_kpis(enriched.groupBy(*equipment_keys, "event_date"), interval_hours)
        site_daily = add_common_kpis(enriched.groupBy("site_id", "event_date"), interval_hours)
        alarms_daily = enriched.groupBy(*equipment_keys, "event_date").agg(
            F.sum("alarm_count").alias("alarm_count"),
            F.sum(F.when(F.col("alarm_count") > 0, 1).otherwise(0)).alias("measurements_with_alarm"),
            F.count(F.lit(1)).alias("measurement_count"),
        )
        valid_daily = enriched.groupBy("event_date").agg(F.count(F.lit(1)).alias("valid_rows"))
        rejected_daily = (
            quarantine.withColumn(
                "event_date",
                F.coalesce(F.to_date(F.to_timestamp(F.get_json_object("original_data", "$.timestamp"))), F.col("rejection_date")),
            )
            .groupBy("event_date")
            .agg(F.count(F.lit(1)).alias("rejected_rows"))
        )
        quality_daily = (
            valid_daily.join(rejected_daily, "event_date", "full")
            .fillna(0, subset=["valid_rows", "rejected_rows"])
            .withColumn("total_rows", F.col("valid_rows") + F.col("rejected_rows"))
            .withColumn("validity_rate", F.when(F.col("total_rows") > 0, F.col("valid_rows") / F.col("total_rows")))
        )
        performance = pipeline_performance_dataframe(spark, args.manifests_dir)
        tables = {
            "gold_equipment_hourly_kpi": hourly,
            "gold_equipment_daily_kpi": daily,
            "gold_site_daily_kpi": site_daily,
            "gold_data_quality_daily": quality_daily,
            "gold_alarms_daily": alarms_daily,
            "gold_pipeline_performance": performance,
        }
        table_counts = {}
        for table_name, dataframe in tables.items():
            count = dataframe.count()
            table_counts[table_name] = count
            dataframe.withColumn("gold_batch_id", F.lit(args.batch_id)).withColumn(
                "gold_timestamp", F.current_timestamp()
            ).write.mode("errorifexists").parquet(paths[table_name])
        manifest.rows_written = sum(table_counts.values())
        manifest.spark_partitions = silver.rdd.getNumPartitions()
        manifest.metrics = {"tables": table_counts, "paths": paths}
        manifest.finish("SUCCESS")
        path = manifest.write()
        print(json.dumps({"status": manifest.status, "tables": table_counts, "manifest": str(path)}, ensure_ascii=False))
        return 0
    except Exception as exc:
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        if silver is not None:
            silver.unpersist()
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
