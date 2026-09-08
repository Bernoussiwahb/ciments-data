"""Consomme Kafka avec event time, watermark, fenêtres de 5 min et checkpoints HDFS."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.config import (
    load_equipment_config,
    load_kafka_config,
    load_notification_config,
)
from src.common.manifest import RunManifest
from src.common.schemas import measurement_typed_schema
from src.common.spark_utils import build_spark_session
from src.streaming.alert_detection import ALERT_COLUMNS, build_streaming_alerts


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    kafka = load_kafka_config()["kafka"]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=kafka["bootstrap_servers_container"])
    parser.add_argument("--topic", default=kafka["topic"])
    parser.add_argument("--alerts-topic", default=kafka["alerts_topic"])
    parser.add_argument(
        "--disable-alerts",
        action="store_true",
        help="Désactive uniquement la publication des alertes Kafka.",
    )
    parser.add_argument("--bronze-output", default="hdfs://namenode:9000/data/bronze/streaming_measurements")
    parser.add_argument("--metrics-output", default="hdfs://namenode:9000/data/gold/gold_streaming_metrics")
    parser.add_argument("--checkpoint-root", default="hdfs://namenode:9000/checkpoints/industrial_stream")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default=kafka["starting_offsets"])
    parser.add_argument("--watermark", default=kafka["watermark"])
    parser.add_argument("--window", default=kafka["window"])
    parser.add_argument("--trigger", default=kafka["trigger"])
    parser.add_argument("--max-offsets-per-trigger", type=int, default=int(kafka["max_offsets_per_trigger"]))
    parser.add_argument("--run-seconds", type=int, default=0, help="0 = jusqu'à interruption")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def progress_metrics(queries) -> dict:
    metrics = {}
    for query in queries:
        history = list(query.recentProgress)
        if not history:
            metrics[query.name] = {"status": "NO_COMPLETED_MICRO_BATCH"}
            continue
        progress = history[-1]
        event_time = next(
            (item.get("eventTime") for item in reversed(history) if item.get("eventTime")),
            None,
        )
        metrics[query.name] = {
            "batch_id": progress.get("batchId"),
            "completed_micro_batches": len(history),
            "num_input_rows": sum(int(item.get("numInputRows") or 0) for item in history),
            "num_output_rows": sum(
                max(int(item.get("sink", {}).get("numOutputRows") or 0), 0)
                for item in history
            ),
            "peak_input_rows_per_second": max(float(item.get("inputRowsPerSecond") or 0.0) for item in history),
            "peak_processed_rows_per_second": max(
                float(item.get("processedRowsPerSecond") or 0.0) for item in history
            ),
            "duration_ms": progress.get("durationMs"),
            "event_time": event_time,
        }
    return metrics


def source_rows_read(metrics: dict) -> int:
    """Retourne le volume source sans multiplier les branches d'alerte."""
    bronze_metrics = metrics.get("streaming_bronze", {})
    if not isinstance(bronze_metrics, dict):
        return 0
    return int(bronze_metrics.get("num_input_rows") or 0)


def main(argv: list[str] | None = None) -> int:
    from pyspark.sql import functions as F

    args = parse_arguments(argv)
    manifest = RunManifest(
        "process_measurements_stream",
        f"kafka://{args.bootstrap_servers}/{args.topic}",
        args.metrics_output,
        parameters=vars(args),
    )
    spark = build_spark_session("industrial-structured-streaming", args.master)
    queries = []
    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
            .load()
        )
        parsed = (
            source.select(
                F.col("value").cast("string").alias("raw_payload"),
                F.col("timestamp").alias("kafka_timestamp"),
                "partition", "offset",
            )
            .withColumn("measurement", F.from_json("raw_payload", measurement_typed_schema()))
            .select("raw_payload", "kafka_timestamp", "partition", "offset", "measurement.*")
            .withColumn("processing_time", F.current_timestamp())
            .withColumn(
                "latency_seconds",
                F.greatest(
                    F.lit(0.0),
                    F.col("processing_time").cast("double") - F.col("timestamp").cast("double"),
                ),
            )
        )
        bronze_query = (
            parsed.writeStream.queryName("streaming_bronze")
            .format("parquet")
            .outputMode("append")
            .option("path", args.bronze_output)
            .option("checkpointLocation", f"{args.checkpoint_root.rstrip('/')}/bronze")
            .trigger(processingTime=args.trigger)
            .start()
        )
        metrics = (
            parsed.where(F.col("timestamp").isNotNull())
            .withWatermark("timestamp", args.watermark)
            .groupBy(F.window("timestamp", args.window), "site_id", "equipment_id", "equipment_type")
            .agg(
                F.count(F.lit(1)).alias("message_count"),
                F.avg("production_rate_tph").alias("average_production_rate_tph_5m"),
                F.avg("electrical_power_kw").alias("average_electrical_power_kw_5m"),
                F.max("temperature_c").alias("maximum_temperature_c_5m"),
                F.sum("alarm_count").alias("alarm_count_5m"),
                F.avg("latency_seconds").alias("average_latency_seconds"),
                F.max("latency_seconds").alias("maximum_latency_seconds"),
            )
            .withColumn("messages_per_minute", F.col("message_count") / F.lit(5.0))
            .withColumn("throughput_messages_per_second", F.col("message_count") / F.lit(300.0))
            .withColumn("metric_timestamp", F.current_timestamp())
        )
        metrics_query = (
            metrics.writeStream.queryName("streaming_metrics")
            .format("parquet")
            .outputMode("append")
            .option("path", args.metrics_output)
            .option("checkpointLocation", f"{args.checkpoint_root.rstrip('/')}/metrics")
            .trigger(processingTime=args.trigger)
            .start()
        )
        queries = [bronze_query, metrics_query]
        notification_config = load_notification_config()
        alerts_enabled = bool(notification_config["notifications"].get("enabled", True))
        if alerts_enabled and not args.disable_alerts:
            alerts = build_streaming_alerts(
                parsed,
                notification_config,
                load_equipment_config(),
            )
            alert_messages = alerts.select(
                F.col("equipment_id").cast("string").alias("key"),
                F.to_json(F.struct(*[F.col(column) for column in ALERT_COLUMNS])).alias(
                    "value"
                ),
            )
            alerts_query = (
                alert_messages.writeStream.queryName("streaming_alerts")
                .format("kafka")
                .outputMode("append")
                .option("kafka.bootstrap.servers", args.bootstrap_servers)
                .option("topic", args.alerts_topic)
                .option(
                    "checkpointLocation",
                    f"{args.checkpoint_root.rstrip('/')}/alerts",
                )
                .trigger(processingTime=args.trigger)
                .start()
            )
            queries.append(alerts_query)
        if args.run_seconds > 0:
            time.sleep(args.run_seconds)
            for query in queries:
                query.stop()
        else:
            spark.streams.awaitAnyTermination()
        manifest.metrics = progress_metrics(queries)
        # Bronze est la branche de référence à une ligne par message. La requête
        # d'alertes contient une union de règles et Spark comptabilise donc la
        # même source une fois par branche dans numInputRows.
        manifest.rows_read = source_rows_read(manifest.metrics)
        manifest.finish("SUCCESS")
        path = manifest.write()
        print(json.dumps({"status": manifest.status, "metrics": manifest.metrics, "manifest": str(path)}, ensure_ascii=False))
        return 0
    except Exception as exc:
        manifest.metrics = progress_metrics(queries)
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
