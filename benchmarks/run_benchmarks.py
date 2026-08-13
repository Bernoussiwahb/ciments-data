"""Exécute des mesures Spark réelles et écrit le résultat tabulaire standard.

Le script ne synthétise aucune durée. Une ligne SUCCESS n'est ajoutée qu'après
l'action Spark correspondante; les volumes non exécutés sont marqués explicitement.
"""

from __future__ import annotations

import argparse
import csv
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.schemas import measurement_string_schema
from src.common.spark_utils import build_spark_session

FIELDS = [
    "benchmark_id", "timestamp", "dataset_rows", "worker_count", "partition_strategy",
    "spark_partitions", "input_format", "stage", "duration_seconds", "rows_processed",
    "rows_per_second", "input_size_mb", "output_size_mb", "status", "notes",
]


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv-input", required=True)
    parser.add_argument("--parquet-input", required=True)
    parser.add_argument("--dataset-rows", type=int, required=True)
    parser.add_argument("--worker-count", type=int, required=True)
    parser.add_argument("--spark-partitions", type=int, default=8)
    parser.add_argument("--unpartitioned-output", required=True)
    parser.add_argument("--results", type=Path, default=Path("benchmarks/results/benchmark_results.csv"))
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def hdfs_size_bytes(spark, path: str) -> int:
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    java_path = jvm.org.apache.hadoop.fs.Path(path)
    return int(java_path.getFileSystem(conf).getContentSummary(java_path).getLength())


def measured(action) -> tuple[float, object]:
    start = perf_counter()
    value = action()
    return perf_counter() - start, value


def result_row(args, *, stage: str, duration: float, rows: int, input_format: str,
               partition_strategy: str, input_bytes: int, output_bytes: int,
               notes: str) -> dict[str, object]:
    return {
        "benchmark_id": uuid.uuid4().hex,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "dataset_rows": args.dataset_rows,
        "worker_count": args.worker_count,
        "partition_strategy": partition_strategy,
        "spark_partitions": args.spark_partitions,
        "input_format": input_format,
        "stage": stage,
        "duration_seconds": round(duration, 6),
        "rows_processed": rows,
        "rows_per_second": round(rows / duration, 3) if duration > 0 else None,
        "input_size_mb": round(input_bytes / 1_048_576, 6),
        "output_size_mb": round(output_bytes / 1_048_576, 6),
        "status": "SUCCESS",
        "notes": notes,
    }


def append_results(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_header = not path.exists() or path.stat().st_size == 0
    with path.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        if write_header:
            writer.writeheader()
        writer.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    from pyspark.sql import functions as F

    args = parse_arguments(argv)
    spark = build_spark_session("ciments-real-benchmarks", args.master)
    spark.conf.set("spark.sql.shuffle.partitions", str(args.spark_partitions))
    rows: list[dict[str, object]] = []
    try:
        csv_bytes = hdfs_size_bytes(spark, args.csv_input)
        parquet_bytes = hdfs_size_bytes(spark, args.parquet_input)

        csv_df = spark.read.option("header", True).schema(measurement_string_schema()).csv(args.csv_input)
        csv_seconds, csv_value = measured(
            lambda: csv_df.agg(F.count("*").alias("rows"), F.sum(F.col("electrical_energy_kwh").cast("double")).alias("energy")).first()
        )
        if int(csv_value["rows"]) != args.dataset_rows:
            raise RuntimeError(f"CSV: {csv_value['rows']} lignes, attendu {args.dataset_rows}")
        rows.append(result_row(args, stage="scan_aggregate", duration=csv_seconds,
                               rows=args.dataset_rows, input_format="csv",
                               partition_strategy="raw_files", input_bytes=csv_bytes,
                               output_bytes=parquet_bytes, notes=f"energy_sum={csv_value['energy']}"))

        parquet_df = spark.read.parquet(args.parquet_input)
        parquet_seconds, parquet_value = measured(
            lambda: parquet_df.agg(F.count("*").alias("rows"), F.sum(F.col("electrical_energy_kwh").cast("double")).alias("energy")).first()
        )
        if int(parquet_value["rows"]) != args.dataset_rows:
            raise RuntimeError(f"Parquet: {parquet_value['rows']} lignes, attendu {args.dataset_rows}")
        rows.append(result_row(args, stage="scan_aggregate", duration=parquet_seconds,
                               rows=args.dataset_rows, input_format="parquet",
                               partition_strategy="event_date", input_bytes=parquet_bytes,
                               output_bytes=parquet_bytes, notes=f"energy_sum={parquet_value['energy']}"))

        write_seconds, _ = measured(
            lambda: parquet_df.drop("event_year", "event_month", "event_day").repartition(args.spark_partitions)
            .write.mode("overwrite").option("compression", "snappy").parquet(args.unpartitioned_output)
        )
        unpartitioned_bytes = hdfs_size_bytes(spark, args.unpartitioned_output)
        rows.append(result_row(args, stage="parquet_write", duration=write_seconds,
                               rows=args.dataset_rows, input_format="parquet",
                               partition_strategy="unpartitioned", input_bytes=parquet_bytes,
                               output_bytes=unpartitioned_bytes, notes="repartition before write"))

        event_day = parquet_df.where(F.col("event_day").isNotNull()).select("event_day").first()[0]
        partition_seconds, partition_count = measured(
            lambda: parquet_df.where(F.col("event_day") == event_day).count()
        )
        rows.append(result_row(args, stage="filtered_scan", duration=partition_seconds,
                               rows=int(partition_count), input_format="parquet",
                               partition_strategy="event_date", input_bytes=parquet_bytes,
                               output_bytes=parquet_bytes, notes=f"event_day={event_day}; partition pruning"))

        unpartitioned = spark.read.parquet(args.unpartitioned_output)
        unpartitioned_seconds, unpartitioned_count = measured(
            lambda: unpartitioned.where(F.dayofmonth("timestamp") == event_day).count()
        )
        rows.append(result_row(args, stage="filtered_scan", duration=unpartitioned_seconds,
                               rows=int(unpartitioned_count), input_format="parquet",
                               partition_strategy="unpartitioned", input_bytes=unpartitioned_bytes,
                               output_bytes=unpartitioned_bytes, notes=f"dayofmonth(timestamp)={event_day}"))
        append_results(args.results, rows)
        print({"status": "SUCCESS", "measurements": len(rows), "results": str(args.results)})
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
