"""Exécute un fichier Spark SQL et mesure réellement chaque instruction."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from time import perf_counter

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.manifest import RunManifest
from src.common.spark_utils import build_spark_session


def statements(path: Path) -> list[str]:
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("--")]
    return [part.strip() for part in "\n".join(lines).split(";") if part.strip()]


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path, required=True)
    parser.add_argument(
        "--bootstrap-file",
        type=Path,
        help="Fichier SQL exécuté dans la même session avant les requêtes mesurées (création des tables).",
    )
    parser.add_argument("--show-rows", type=int, default=20)
    parser.add_argument("--explain", action="store_true")
    parser.add_argument("--master", default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_arguments(argv)
    bootstrap_statements = statements(args.bootstrap_file) if args.bootstrap_file else []
    sql_statements = statements(args.file)
    manifest = RunManifest(
        "run_spark_sql",
        str(args.file),
        "STDOUT",
        parameters={
            "show_rows": args.show_rows,
            "explain": args.explain,
            "bootstrap_file": str(args.bootstrap_file) if args.bootstrap_file else None,
        },
    )
    spark = build_spark_session("run-spark-sql", args.master)
    timings = []
    try:
        for query in bootstrap_statements:
            spark.sql(query)
        for index, query in enumerate(sql_statements, start=1):
            started = perf_counter()
            dataframe = spark.sql(query)
            if dataframe.columns:
                if args.explain:
                    dataframe.explain(mode="formatted")
                dataframe.show(args.show_rows, truncate=False)
            duration = perf_counter() - started
            timings.append({"statement_index": index, "duration_seconds": duration, "sql": query})
        manifest.rows_read = len(sql_statements)
        manifest.rows_written = len(sql_statements)
        manifest.metrics = {
            "bootstrap_statement_count": len(bootstrap_statements),
            "query_timings": timings,
            "total_query_seconds": sum(item["duration_seconds"] for item in timings),
        }
        manifest.finish("SUCCESS")
        path = manifest.write()
        print(json.dumps({"status": manifest.status, "timings": timings, "manifest": str(path)}, ensure_ascii=False))
        return 0
    except Exception as exc:
        manifest.metrics = {"query_timings": timings}
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
