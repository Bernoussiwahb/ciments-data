"""Recalcule les invariants Silver et la conservation Bronze = Valid + Quarantaine."""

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


def result(name: str, passed: bool, actual, expected=None) -> dict:
    return {"check": name, "passed": bool(passed), "actual": actual, "expected": expected}


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze-input", required=True)
    parser.add_argument("--silver-input", required=True)
    parser.add_argument("--quarantine-input", required=True)
    parser.add_argument("--frequency-seconds", type=int, default=60)
    parser.add_argument("--report", type=Path, default=PROJECT_ROOT / "manifests" / "validation" / "silver.json")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    from pyspark.sql import functions as F

    args = parse_arguments(argv)
    spark = build_spark_session("validate-silver", args.master)
    manifest = RunManifest("validate_silver_spark", args.silver_input, str(args.report))
    try:
        bronze = spark.read.parquet(args.bronze_input)
        silver = spark.read.parquet(args.silver_input)
        quarantine = spark.read.parquet(args.quarantine_input)
        bronze_count, silver_count, quarantine_count = bronze.count(), silver.count(), quarantine.count()
        duplicates = silver.groupBy("measurement_id").count().where(F.col("count") > 1).count()
        required_nulls = sum(
            silver.where(F.col(field).isNull()).count()
            for field in ("measurement_id", "timestamp", "site_id", "workshop_id", "equipment_id", "operating_state")
        )
        invalid_states = silver.where(~F.col("operating_state").isin("RUNNING", "STOPPED", "IDLE", "MAINTENANCE")).count()
        expected_energy = F.col("electrical_power_kw") * F.lit(args.frequency_seconds / 3600.0)
        invalid_energy = silver.where(
            F.abs(F.col("electrical_energy_kwh") - expected_energy)
            / F.greatest(F.abs(expected_energy), F.lit(1e-9)) > 0.02
        ).count()
        invalid_state_production = silver.where(
            F.col("operating_state").isin("STOPPED", "IDLE", "MAINTENANCE")
            & ((F.abs(F.col("production_rate_tph")) > 1e-9) | (F.abs(F.col("production_tonnes")) > 1e-9))
        ).count()
        expected_ratio = F.col("electrical_energy_kwh") / F.col("production_tonnes")
        invalid_ratio = silver.where(
            ((F.col("production_tonnes") > 0) & (
                F.col("specific_energy_kwh_t").isNull()
                | (F.abs(F.col("specific_energy_kwh_t") - expected_ratio) / F.greatest(F.abs(expected_ratio), F.lit(1e-9)) > 0.02)
            ))
            | ((F.col("production_tonnes") <= 0) & F.col("specific_energy_kwh_t").isNotNull())
        ).count()
        quarantine_columns = {"original_data", "quality_rule_id", "error_code", "error_message", "severity", "rejection_timestamp", "batch_id", "pipeline_name"}
        checks = [
            result("bronze_conservation", bronze_count == silver_count + quarantine_count, silver_count + quarantine_count, bronze_count),
            result("silver_has_no_duplicate_ids", duplicates == 0, duplicates, 0),
            result("silver_required_fields_not_null", required_nulls == 0, required_nulls, 0),
            result("silver_states_allowed", invalid_states == 0, invalid_states, 0),
            result("energy_formula", invalid_energy == 0, invalid_energy, 0),
            result("production_state_consistency", invalid_state_production == 0, invalid_state_production, 0),
            result("specific_energy_formula", invalid_ratio == 0, invalid_ratio, 0),
            result("quarantine_schema", quarantine_columns.issubset(quarantine.columns), sorted(quarantine_columns - set(quarantine.columns)), []),
            result("silver_partition_columns", {"event_year", "event_month", "event_day"}.issubset(silver.columns), silver.columns),
        ]
        passed = all(item["passed"] for item in checks)
        manifest.rows_read = bronze_count
        manifest.rows_written = silver_count
        manifest.rows_rejected = quarantine_count
        manifest.metrics = {"checks": checks}
        manifest.finish("SUCCESS" if passed else "FAILED", None if passed else "Validation Silver échouée")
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
