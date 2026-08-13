"""Type Bronze, applique les règles qualité Spark et sépare Silver/Quarantaine."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.config import load_equipment_config, load_project_config
from src.common.manifest import RunManifest
from src.common.schemas import MEASUREMENT_FIELDS
from src.common.spark_utils import build_spark_session


RULES = {
    "DQ-001": ("MISSING_REQUIRED_FIELD", "champ obligatoire absent"),
    "DQ-002": ("INVALID_TIMESTAMP", "timestamp ISO 8601 invalide"),
    "DQ-003": ("INVALID_IDENTIFIER", "format d'identifiant invalide"),
    "DQ-004": ("UNKNOWN_EQUIPMENT_TYPE", "type d'équipement inconnu"),
    "DQ-005": ("UNKNOWN_OPERATING_STATE", "état de fonctionnement inconnu"),
    "DQ-006": ("INVALID_NUMERIC_VALUE", "valeur numérique illisible"),
    "DQ-007": ("NEGATIVE_FORBIDDEN", "valeur négative interdite"),
    "DQ-008": ("PHYSICAL_RANGE_VIOLATION", "valeur hors plage physique configurée"),
    "DQ-009": ("PRODUCTION_STATE_INCONSISTENCY", "production non nulle hors RUNNING"),
    "DQ-010": ("MAINTENANCE_FLAG_INCONSISTENCY", "indicateur maintenance incohérent"),
    "DQ-011": ("ENERGY_FORMULA_INCONSISTENCY", "énergie différente de puissance × durée"),
    "DQ-012": ("SPECIFIC_ENERGY_INCONSISTENCY", "consommation spécifique incohérente"),
    "DQ-013": ("DUPLICATE_MEASUREMENT_ID", "measurement_id déjà observé dans le batch"),
}

NUMERIC_FIELDS = (
    "production_rate_tph", "production_tonnes", "electrical_power_kw",
    "electrical_energy_kwh", "specific_energy_kwh_t", "temperature_c",
    "pressure_bar", "vibration_mm_s", "current_ampere", "rotation_speed_rpm",
)


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--silver-output", default="hdfs://namenode:9000/data/silver/measurements")
    parser.add_argument("--quarantine-output", default="hdfs://namenode:9000/data/quarantine/measurements")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--frequency-seconds", type=int, default=60)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def output_paths(silver_root: str, quarantine_root: str, batch_id: str) -> tuple[str, str]:
    return (
        f"{silver_root.rstrip('/')}/batch_id={batch_id}",
        f"{quarantine_root.rstrip('/')}/batch_id={batch_id}",
    )


def prepare_destinations(spark, paths: tuple[str, str], overwrite: bool) -> None:
    jvm = spark.sparkContext._jvm
    configuration = spark.sparkContext._jsc.hadoopConfiguration()
    for value in paths:
        filesystem = jvm.org.apache.hadoop.fs.FileSystem.get(
            jvm.java.net.URI.create(value), configuration
        )
        path = jvm.org.apache.hadoop.fs.Path(value)
        if filesystem.exists(path):
            if not overwrite:
                raise FileExistsError(f"Destination HDFS existante: {value}")
            filesystem.delete(path, True)


def profile_dataframe(spark):
    config = load_equipment_config()["equipment_types"]
    rows = []
    range_fields = (
        "production_rate_tph", "electrical_power_kw", "temperature_c", "pressure_bar",
        "vibration_mm_s", "current_ampere", "rotation_speed_rpm",
    )
    for equipment_type, profile in config.items():
        row = {"profile_equipment_type": equipment_type}
        for field in range_fields:
            row[f"{field}_min"] = float(profile[field][0])
            row[f"{field}_max"] = float(profile[field][1])
        rows.append(row)
    return spark.createDataFrame(rows)


def main(argv: list[str] | None = None) -> int:
    from pyspark import StorageLevel
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    args = parse_arguments(argv)
    silver_output, quarantine_output = output_paths(
        args.silver_output, args.quarantine_output, args.batch_id
    )
    manifest = RunManifest(
        "build_silver_spark",
        args.input,
        silver_output,
        parameters={"batch_id": args.batch_id, "frequency_seconds": args.frequency_seconds, "overwrite": args.overwrite},
    )
    spark = build_spark_session("build-silver", args.master)
    assessed = None
    try:
        prepare_destinations(spark, (silver_output, quarantine_output), args.overwrite)
        project_config = load_project_config()
        energy_tolerance = float(project_config["quality"]["energy_relative_tolerance"])
        ratio_tolerance = float(project_config["quality"]["specific_energy_relative_tolerance"])
        allowed_states = project_config["quality"]["allowed_states"]
        bronze = spark.read.parquet(args.input)
        manifest.rows_read = bronze.count()
        original_data = F.to_json(F.struct(*[F.col(name) for name in MEASUREMENT_FIELDS]))
        typed = bronze.withColumn("_original_data", original_data).select(
            *[F.col(name).alias(f"raw_{name}") for name in MEASUREMENT_FIELDS],
            *[F.col(name) for name in bronze.columns if name not in MEASUREMENT_FIELDS],
            F.col("_original_data").alias("original_data"),
        )
        for field in ("measurement_id", "site_id", "workshop_id", "equipment_id", "equipment_type", "operating_state"):
            typed = typed.withColumn(field, F.trim(F.col(f"raw_{field}")))
        typed = typed.withColumn("timestamp", F.to_timestamp("raw_timestamp"))
        for field in NUMERIC_FIELDS:
            typed = typed.withColumn(field, F.col(f"raw_{field}").cast("double"))
        typed = typed.withColumn("alarm_count", F.col("raw_alarm_count").cast("integer"))
        typed = typed.withColumn("maintenance_flag", F.col("raw_maintenance_flag").cast("boolean"))
        profiles = F.broadcast(profile_dataframe(spark))
        typed = typed.join(
            profiles,
            typed.equipment_type == profiles.profile_equipment_type,
            "left",
        )
        duplicate_window = Window.partitionBy("measurement_id").orderBy(
            F.col("ingestion_timestamp"), F.col("source_file")
        )
        typed = typed.withColumn("_duplicate_rank", F.row_number().over(duplicate_window))

        required_fields = ("measurement_id", "timestamp", "site_id", "workshop_id", "equipment_id")
        missing_required = F.lit(False)
        for field in required_fields:
            raw_name = f"raw_{field}"
            missing_required = missing_required | F.col(raw_name).isNull() | (F.trim(F.col(raw_name)) == "")
        identifier_invalid = F.lit(False)
        for field in ("site_id", "workshop_id", "equipment_id"):
            identifier_invalid = identifier_invalid | ~F.col(field).rlike(r"^[A-Z0-9]+(?:[_-][A-Z0-9]+)*$")
        numeric_invalid = F.lit(False)
        for field in NUMERIC_FIELDS:
            if field == "specific_energy_kwh_t":
                continue
            numeric_invalid = numeric_invalid | (
                F.col(f"raw_{field}").isNotNull()
                & (F.trim(F.col(f"raw_{field}")) != "")
                & F.col(field).isNull()
            )
        negative_forbidden = F.lit(False)
        for field in NUMERIC_FIELDS:
            negative_forbidden = negative_forbidden | (F.col(field) < 0)
        physical_invalid = F.lit(False)
        for field in (
            "production_rate_tph", "electrical_power_kw", "temperature_c", "pressure_bar",
            "vibration_mm_s", "current_ampere", "rotation_speed_rpm",
        ):
            physical_invalid = physical_invalid | (
                (F.col("operating_state") == "RUNNING")
                & ((F.col(field) < F.col(f"{field}_min")) | (F.col(field) > F.col(f"{field}_max")))
            )
        production_state_invalid = (
            F.col("operating_state").isin("STOPPED", "IDLE", "MAINTENANCE")
            & ((F.abs(F.col("production_rate_tph")) > 1e-9) | (F.abs(F.col("production_tonnes")) > 1e-9))
        )
        maintenance_invalid = F.col("maintenance_flag") != (F.col("operating_state") == "MAINTENANCE")
        expected_energy = F.col("electrical_power_kw") * F.lit(args.frequency_seconds / 3600.0)
        energy_invalid = (
            F.col("electrical_power_kw").isNotNull()
            & F.col("electrical_energy_kwh").isNotNull()
            & (F.abs(F.col("electrical_energy_kwh") - expected_energy) / F.greatest(F.abs(expected_energy), F.lit(1e-9)) > energy_tolerance)
        )
        expected_ratio = F.col("electrical_energy_kwh") / F.col("production_tonnes")
        ratio_invalid = (
            ((F.col("production_tonnes") > 0) & (
                F.col("specific_energy_kwh_t").isNull()
                | (F.abs(F.col("specific_energy_kwh_t") - expected_ratio) / F.greatest(F.abs(expected_ratio), F.lit(1e-9)) > ratio_tolerance)
            ))
            | ((F.col("production_tonnes") <= 0) & F.col("specific_energy_kwh_t").isNotNull())
        )
        conditions = [
            ("DQ-001", missing_required),
            ("DQ-002", F.col("raw_timestamp").isNotNull() & F.col("timestamp").isNull()),
            ("DQ-003", identifier_invalid),
            ("DQ-004", F.col("profile_equipment_type").isNull()),
            ("DQ-005", ~F.col("operating_state").isin(*allowed_states)),
            ("DQ-006", numeric_invalid),
            ("DQ-007", negative_forbidden),
            ("DQ-008", physical_invalid),
            ("DQ-009", production_state_invalid),
            ("DQ-010", maintenance_invalid),
            ("DQ-011", energy_invalid),
            ("DQ-012", ratio_invalid),
            ("DQ-013", (F.col("_duplicate_rank") > 1) & F.col("measurement_id").isNotNull()),
        ]
        issue_array = F.array(*[F.when(condition, F.lit(rule_id)) for rule_id, condition in conditions])
        assessed = typed.withColumn("quality_rule_ids", F.filter(issue_array, lambda value: value.isNotNull()))
        assessed = assessed.withColumn("is_valid", F.size("quality_rule_ids") == 0).persist(StorageLevel.MEMORY_AND_DISK)
        valid = (
            assessed.where("is_valid")
            .select(
                "measurement_id", "timestamp", "site_id", "workshop_id", "equipment_id", "equipment_type",
                "operating_state", *NUMERIC_FIELDS, "alarm_count", "maintenance_flag",
                F.lit("VALID").alias("data_quality_flag"),
                F.col("raw_data_quality_flag").alias("source_data_quality_flag"),
                "source_file", "source_format", "ingestion_timestamp", "batch_id",
                F.lit("build_silver_spark").alias("pipeline_name"),
                F.current_timestamp().alias("silver_timestamp"),
                F.year("timestamp").alias("event_year"), F.month("timestamp").alias("event_month"),
                F.dayofmonth("timestamp").alias("event_day"),
            )
        )
        rule_code_map = F.create_map(*[item for rule_id, (code, _) in RULES.items() for item in (F.lit(rule_id), F.lit(code))])
        rule_message_map = F.create_map(*[item for rule_id, (_, message) in RULES.items() for item in (F.lit(rule_id), F.lit(message))])
        quarantine = (
            assessed.where(~F.col("is_valid"))
            .withColumn("quality_rule_id", F.element_at("quality_rule_ids", 1))
            .select(
                "original_data", "quality_rule_ids", "quality_rule_id",
                F.element_at(rule_code_map, F.col("quality_rule_id")).alias("error_code"),
                F.element_at(rule_message_map, F.col("quality_rule_id")).alias("error_message"),
                F.lit("ERROR").alias("severity"),
                F.current_timestamp().alias("rejection_timestamp"),
                "batch_id", F.lit("build_silver_spark").alias("pipeline_name"),
                F.current_date().alias("rejection_date"),
            )
        )
        valid_count = valid.count()
        quarantine_count = quarantine.count()
        manifest.spark_partitions = assessed.rdd.getNumPartitions()
        valid.write.mode("errorifexists").partitionBy("event_year", "event_month", "event_day").parquet(silver_output)
        if quarantine_count:
            quarantine.write.mode("errorifexists").partitionBy("rejection_date").parquet(quarantine_output)
        else:
            quarantine.write.mode("errorifexists").parquet(quarantine_output)
        manifest.rows_written = valid_count
        manifest.rows_rejected = quarantine_count
        manifest.metrics = {"quarantine_output": quarantine_output, "quality_rules": list(RULES)}
        status = "SUCCESS" if valid_count + quarantine_count == manifest.rows_read else "FAILED"
        manifest.finish(status, None if status == "SUCCESS" else "Conservation des lignes non respectée")
        path = manifest.write()
        print(json.dumps({"status": manifest.status, "valid_rows": valid_count, "quarantine_rows": quarantine_count, "manifest": str(path)}, ensure_ascii=False))
        return 0 if status == "SUCCESS" else 1
    except Exception as exc:
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        if assessed is not None:
            assessed.unpersist()
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
