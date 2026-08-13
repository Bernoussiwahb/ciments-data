"""Valide les sorties HDFS d'une exécution Spark Structured Streaming."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.manifest import RunManifest
from src.common.spark_utils import build_spark_session


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze-input", required=True)
    parser.add_argument("--metrics-input", required=True)
    parser.add_argument("--expected-messages", type=int, default=None)
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_arguments(argv)
    manifest = RunManifest("validate_streaming_spark", args.bronze_input, args.metrics_input)
    spark = build_spark_session("validate-structured-streaming", args.master)
    try:
        bronze = spark.read.parquet(args.bronze_input)
        metrics = spark.read.parquet(args.metrics_input)
        bronze_rows = bronze.count()
        metrics_rows = metrics.count()
        required_bronze = {"measurement_id", "timestamp", "processing_time", "latency_seconds", "offset"}
        required_metrics = {
            "window", "message_count", "messages_per_minute", "throughput_messages_per_second",
            "average_latency_seconds", "maximum_latency_seconds",
        }
        checks = [
            {"check": "bronze_non_empty", "passed": bronze_rows > 0, "actual": bronze_rows},
            {"check": "metrics_non_empty", "passed": metrics_rows > 0, "actual": metrics_rows},
            {
                "check": "bronze_schema",
                "passed": required_bronze.issubset(bronze.columns),
                "actual": sorted(required_bronze - set(bronze.columns)),
            },
            {
                "check": "metrics_schema",
                "passed": required_metrics.issubset(metrics.columns),
                "actual": sorted(required_metrics - set(metrics.columns)),
            },
            {
                "check": "non_negative_stream_metrics",
                "passed": metrics.where(
                    "message_count < 0 OR messages_per_minute < 0 OR throughput_messages_per_second < 0 "
                    "OR average_latency_seconds < 0 OR maximum_latency_seconds < 0"
                ).limit(1).count() == 0,
                "actual": None,
            },
        ]
        if args.expected_messages is not None:
            checks.append(
                {
                    "check": "expected_message_count",
                    "passed": bronze_rows == args.expected_messages,
                    "actual": bronze_rows,
                    "expected": args.expected_messages,
                }
            )
        manifest.rows_read = bronze_rows
        manifest.rows_written = metrics_rows
        manifest.metrics = {"checks": checks}
        passed = all(check["passed"] for check in checks)
        manifest.finish("SUCCESS" if passed else "FAILED")
        path = manifest.write(Path("manifests/validation/streaming.json"))
        print(json.dumps({**manifest.to_dict(), "manifest": str(path)}, ensure_ascii=False))
        return 0 if passed else 1
    except Exception as exc:
        manifest.finish("FAILED", str(exc))
        manifest.write(Path("manifests/validation/streaming.json"))
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
