"""Copie sans transformation des fichiers synthétiques locaux vers HDFS Raw."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.manifest import RunManifest
from src.common.spark_utils import build_spark_session


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def count_records(path: Path) -> int:
    with path.open("rb") as stream:
        lines = sum(1 for _ in stream)
    return max(0, lines - 1) if path.suffix.lower() == ".csv" else lines


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--pattern", default="measurements_part_*.*")
    parser.add_argument("--hdfs-output", default="hdfs://namenode:9000/data/raw/measurements")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_arguments(argv)
    files = [path.resolve() for path in sorted(args.input_dir.glob(args.pattern))]
    if not files:
        raise FileNotFoundError(f"Aucun fichier correspondant à {args.pattern}")
    output = f"{args.hdfs_output.rstrip('/')}/batch_id={args.batch_id}"
    manifest = RunManifest(
        pipeline="ingest_batch_to_hdfs",
        input_path=str(args.input_dir.resolve()),
        output_path=output,
        parameters={"pattern": args.pattern, "batch_id": args.batch_id, "overwrite": args.overwrite},
    )
    spark = build_spark_session("ingest-batch-to-hdfs", master="local[1]")
    try:
        jvm = spark.sparkContext._jvm
        configuration = spark.sparkContext._jsc.hadoopConfiguration()
        uri = jvm.java.net.URI.create(output)
        filesystem = jvm.org.apache.hadoop.fs.FileSystem.get(uri, configuration)
        destination = jvm.org.apache.hadoop.fs.Path(output)
        if filesystem.exists(destination):
            if not args.overwrite:
                raise FileExistsError(f"Destination HDFS existante: {output}")
            filesystem.delete(destination, True)
        filesystem.mkdirs(destination)
        file_metrics = []
        for source in files:
            target = jvm.org.apache.hadoop.fs.Path(f"{output}/{source.name}")
            filesystem.copyFromLocalFile(
                False,
                False,
                jvm.org.apache.hadoop.fs.Path(source.as_uri()),
                target,
            )
            rows = count_records(source)
            manifest.rows_read += rows
            manifest.rows_written += rows
            file_metrics.append(
                {
                    "name": source.name,
                    "bytes": source.stat().st_size,
                    "rows": rows,
                    "sha256": sha256_file(source),
                }
            )
        manifest.metrics = {"files": file_metrics, "total_bytes": sum(item["bytes"] for item in file_metrics)}
        manifest.finish("SUCCESS")
        manifest_path = manifest.write()
        print(json.dumps({"status": manifest.status, "manifest": str(manifest_path), **manifest.metrics}, ensure_ascii=False))
        return 0
    except Exception as exc:
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
