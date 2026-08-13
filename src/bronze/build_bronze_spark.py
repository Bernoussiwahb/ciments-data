"""Construit Bronze Parquet dans HDFS en préservant les valeurs Raw sous forme de chaînes."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.manifest import RunManifest
from src.common.schemas import measurement_string_schema
from src.common.spark_utils import build_spark_session


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", default="hdfs://namenode:9000/data/bronze/measurements")
    parser.add_argument("--source-format", choices=("csv", "jsonl"), required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    args = parse_arguments(argv)
    output = f"{args.output.rstrip('/')}/batch_id={args.batch_id}"
    manifest = RunManifest(
        pipeline="build_bronze_spark",
        input_path=args.input,
        output_path=output,
        parameters={"source_format": args.source_format, "batch_id": args.batch_id, "overwrite": args.overwrite},
    )
    spark = build_spark_session("build-bronze", args.master)
    bronze = None
    try:
        reader = spark.read.schema(measurement_string_schema())
        raw = (
            reader.option("header", True).option("mode", "PERMISSIVE").csv(args.input)
            if args.source_format == "csv"
            else reader.option("mode", "PERMISSIVE").json(args.input)
        )
        parsed_timestamp = F.to_timestamp("timestamp")
        bronze = (
            raw.withColumn("source_file", F.input_file_name())
            .withColumn("source_format", F.lit(args.source_format))
            .withColumn("ingestion_timestamp", F.current_timestamp())
            .withColumn("batch_id", F.lit(args.batch_id))
            .withColumn("pipeline_name", F.lit("build_bronze_spark"))
            .withColumn("ingestion_date", F.current_date())
            .withColumn("event_year", F.year(parsed_timestamp))
            .withColumn("event_month", F.month(parsed_timestamp))
            .withColumn("event_day", F.dayofmonth(parsed_timestamp))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        manifest.rows_read = bronze.count()
        manifest.spark_partitions = bronze.rdd.getNumPartitions()
        mode = "overwrite" if args.overwrite else "errorifexists"
        (
            bronze.write.mode(mode)
            .partitionBy("ingestion_date", "event_year", "event_month", "event_day")
            .parquet(output)
        )
        manifest.rows_written = spark.read.parquet(output).count()
        manifest.metrics = {"storage_format": "parquet", "compression": "snappy"}
        manifest.finish("SUCCESS")
        path = manifest.write()
        print(json.dumps({"status": manifest.status, "rows_written": manifest.rows_written, "manifest": str(path)}, ensure_ascii=False))
        return 0
    except Exception as exc:
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        if bronze is not None:
            bronze.unpersist()
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
