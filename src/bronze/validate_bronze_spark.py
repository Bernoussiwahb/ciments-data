"""Valide la présence, le schéma, les volumes et les partitions Bronze."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.manifest import RunManifest
from src.common.schemas import MEASUREMENT_FIELDS, measurement_string_schema
from src.common.spark_utils import build_spark_session


def check(name: str, passed: bool, actual, expected=None) -> dict:
    return {"check": name, "passed": bool(passed), "actual": actual, "expected": expected}


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-input", required=True)
    parser.add_argument("--bronze-input", required=True)
    parser.add_argument("--source-format", choices=("csv", "jsonl"), required=True)
    parser.add_argument("--report", type=Path, default=PROJECT_ROOT / "manifests" / "validation" / "bronze.json")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    from pyspark.sql import functions as F

    args = parse_arguments(argv)
    manifest = RunManifest("validate_bronze_spark", args.bronze_input, str(args.report))
    spark = build_spark_session("validate-bronze", args.master)
    try:
        reader = spark.read.schema(measurement_string_schema())
        raw = (
            reader.option("header", True).csv(args.raw_input)
            if args.source_format == "csv"
            else reader.json(args.raw_input)
        )
        bronze = spark.read.parquet(args.bronze_input)
        raw_count = raw.count()
        bronze_count = bronze.count()
        required_metadata = {
            "source_file", "source_format", "ingestion_timestamp", "batch_id", "pipeline_name",
            "ingestion_date", "event_year", "event_month", "event_day",
        }
        source_types = {field.name: field.dataType.simpleString() for field in bronze.schema.fields if field.name in MEASUREMENT_FIELDS}
        duplicate_count = (
            bronze.where(F.col("measurement_id").isNotNull())
            .groupBy("measurement_id").count().where(F.col("count") > 1).count()
        )
        null_counts = {
            field: bronze.where(F.col(field).isNull() | (F.trim(F.col(field)) == "")).count()
            for field in ("measurement_id", "timestamp", "site_id", "equipment_id")
        }
        checks = [
            check("bronze_not_empty", bronze_count > 0, bronze_count, "> 0"),
            check("raw_equals_bronze", raw_count == bronze_count, bronze_count, raw_count),
            check("source_columns_present", set(MEASUREMENT_FIELDS).issubset(bronze.columns), sorted(bronze.columns)),
            check("metadata_columns_present", required_metadata.issubset(bronze.columns), sorted(required_metadata - set(bronze.columns)), []),
            check("source_types_are_strings", all(value == "string" for value in source_types.values()), source_types, "all string"),
            check("partition_columns_present", {"ingestion_date", "event_year", "event_month", "event_day"}.issubset(bronze.columns), bronze.columns),
        ]
        passed = all(item["passed"] for item in checks)
        manifest.rows_read = raw_count
        manifest.rows_written = bronze_count
        manifest.metrics = {"checks": checks, "duplicate_measurement_ids": duplicate_count, "null_counts": null_counts}
        manifest.finish("SUCCESS" if passed else "FAILED", None if passed else "Un ou plusieurs contrôles Bronze ont échoué")
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(manifest.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        manifest.write()
        print(json.dumps(manifest.to_dict(), ensure_ascii=False))
        return 0 if passed else 1
    except Exception as exc:
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
