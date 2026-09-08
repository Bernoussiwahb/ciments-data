"""Exporte des tables Gold HDFS compactes en CSV locaux pour Streamlit."""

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

TABLES = (
    "gold_equipment_daily_kpi",
    "gold_site_daily_kpi",
    "gold_data_quality_daily",
    "gold_alarms_daily",
    "gold_pipeline_performance",
)


def write_dashboard_csv(dataframe, output_path: str) -> None:
    """Écrit un CSV RFC 4180 lisible par Spark et Pandas.

    Le caractère de citation sert aussi à échapper les guillemets internes.
    Cela produit des guillemets doublés dans les colonnes JSON au lieu du
    format historique Spark avec antislash.
    """
    (
        dataframe.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .option("quote", '"')
        .option("escape", '"')
        .csv(output_path)
    )


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-root", default="hdfs://namenode:9000/data/gold")
    parser.add_argument(
        "--streaming-metrics",
        default="hdfs://namenode:9000/data/gold/gold_streaming_metrics/validation-20260813",
    )
    parser.add_argument("--output", default="file:///opt/project/data/dashboard")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_arguments(argv)
    manifest = RunManifest("export_gold_for_dashboard", args.gold_root, args.output)
    spark = build_spark_session("export-gold-dashboard", args.master)
    exported: dict[str, int] = {}
    try:
        for table in TABLES:
            dataframe = spark.read.option("basePath", f"{args.gold_root.rstrip('/')}/{table}").parquet(
                f"{args.gold_root.rstrip('/')}/{table}"
            )
            count = dataframe.count()
            write_dashboard_csv(dataframe, f"{args.output.rstrip('/')}/{table}")
            exported[table] = count
        streaming = spark.read.parquet(args.streaming_metrics).select(
            "*",
            "window.start",
            "window.end",
        ).drop("window")
        streaming_count = streaming.count()
        write_dashboard_csv(streaming, f"{args.output.rstrip('/')}/gold_streaming_metrics")
        exported["gold_streaming_metrics"] = streaming_count
        manifest.rows_read = sum(exported.values())
        manifest.rows_written = manifest.rows_read
        manifest.metrics = {"exported_tables": exported}
        manifest.finish("SUCCESS")
        path = manifest.write()
        print(json.dumps({"status": "SUCCESS", "tables": exported, "manifest": str(path)}))
        return 0
    except Exception as exc:
        manifest.metrics = {"exported_tables": exported}
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
