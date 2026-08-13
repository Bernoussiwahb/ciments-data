"""Valide les clés, totaux et formules Gold par recalcul depuis Silver."""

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


def check(name: str, passed: bool, actual, expected=None) -> dict:
    return {"check": name, "passed": bool(passed), "actual": actual, "expected": expected}


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-input", required=True)
    parser.add_argument("--quarantine-input", required=True)
    parser.add_argument("--gold-root", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--report", type=Path, default=PROJECT_ROOT / "manifests" / "validation" / "gold.json")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def table_path(root: str, table: str, batch_id: str) -> str:
    return f"{root.rstrip('/')}/{table}/batch_id={batch_id}"


def main(argv: list[str] | None = None) -> int:
    from pyspark.sql import functions as F

    args = parse_arguments(argv)
    spark = build_spark_session("validate-gold", args.master)
    manifest = RunManifest("validate_gold_spark", args.gold_root, str(args.report))
    try:
        silver = spark.read.parquet(args.silver_input).withColumn("event_date", F.to_date("timestamp"))
        quarantine = spark.read.parquet(args.quarantine_input)
        equipment_daily = spark.read.parquet(table_path(args.gold_root, "gold_equipment_daily_kpi", args.batch_id))
        site_daily = spark.read.parquet(table_path(args.gold_root, "gold_site_daily_kpi", args.batch_id))
        quality_daily = spark.read.parquet(table_path(args.gold_root, "gold_data_quality_daily", args.batch_id))
        alarms_daily = spark.read.parquet(table_path(args.gold_root, "gold_alarms_daily", args.batch_id))
        performance = spark.read.parquet(table_path(args.gold_root, "gold_pipeline_performance", args.batch_id))
        source_totals = silver.groupBy("event_date").agg(
            F.sum("production_tonnes").alias("expected_production"),
            F.sum("electrical_energy_kwh").alias("expected_energy"),
        )
        gold_totals = site_daily.groupBy("event_date").agg(
            F.sum("total_production_tonnes").alias("actual_production"),
            F.sum("total_electrical_energy_kwh").alias("actual_energy"),
        )
        discrepancies = source_totals.join(gold_totals, "event_date", "full").where(
            (F.abs(F.col("expected_production") - F.col("actual_production")) > 1e-6)
            | (F.abs(F.col("expected_energy") - F.col("actual_energy")) > 1e-6)
        ).count()
        duplicate_equipment_keys = equipment_daily.groupBy(
            "site_id", "workshop_id", "equipment_id", "event_date"
        ).count().where(F.col("count") > 1).count()
        invalid_ratios = equipment_daily.where(
            (F.col("total_production_tonnes") > 0)
            & (F.abs(
                F.col("weighted_specific_energy_kwh_t")
                - F.col("total_electrical_energy_kwh") / F.col("total_production_tonnes")
            ) > 1e-6)
        ).count()
        invalid_availability = equipment_daily.where(
            (F.col("availability_rate") < 0) | (F.col("availability_rate") > 1)
        ).count()
        source_count = silver.count() + quarantine.count()
        quality_count = quality_daily.agg(F.sum("total_rows")).first()[0] or 0
        checks = [
            check("site_daily_totals_recalculated", discrepancies == 0, discrepancies, 0),
            check("equipment_daily_keys_unique", duplicate_equipment_keys == 0, duplicate_equipment_keys, 0),
            check("weighted_specific_energy", invalid_ratios == 0, invalid_ratios, 0),
            check("availability_between_zero_and_one", invalid_availability == 0, invalid_availability, 0),
            check("quality_total_matches_layers", quality_count == source_count, quality_count, source_count),
            check("alarms_table_present", alarms_daily.columns != [], alarms_daily.columns),
            check("pipeline_performance_schema", {"run_id", "pipeline", "status", "duration_seconds"}.issubset(performance.columns), performance.columns),
        ]
        passed = all(item["passed"] for item in checks)
        manifest.rows_read = source_count
        manifest.rows_written = equipment_daily.count() + site_daily.count() + quality_daily.count() + alarms_daily.count() + performance.count()
        manifest.metrics = {"checks": checks}
        manifest.finish("SUCCESS" if passed else "FAILED", None if passed else "Validation Gold échouée")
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
