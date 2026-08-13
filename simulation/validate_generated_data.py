"""Valide en streaming les fichiers générés et écrit un rapport JSON factuel."""

from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Iterator
from uuid import uuid4

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.config import load_equipment_config
from src.common.manifest import RunManifest
from src.common.quality_rules import validate_measurement


def rows_from_file(path: Path) -> Iterator[dict[str, Any]]:
    if path.suffix.lower() == ".csv":
        with path.open("r", encoding="utf-8", newline="") as stream:
            yield from csv.DictReader(stream)
        return
    if path.suffix.lower() == ".jsonl":
        with path.open("r", encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, start=1):
                try:
                    value = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"JSON invalide {path}:{line_number}: {exc}") from exc
                if not isinstance(value, dict):
                    raise ValueError(f"Objet JSON attendu {path}:{line_number}")
                yield value
        return
    raise ValueError(f"Format non supporté: {path}")


def flush_identifiers(connection: sqlite3.Connection, identifiers: list[str]) -> int:
    before = connection.total_changes
    connection.executemany(
        "INSERT OR IGNORE INTO measurement_ids(measurement_id) VALUES (?)",
        ((identifier,) for identifier in identifiers),
    )
    connection.commit()
    inserted = connection.total_changes - before
    return len(identifiers) - inserted


def validate_files(
    files: list[Path], frequency_seconds: int, batch_size: int, report_path: Path
) -> dict[str, Any]:
    config = load_equipment_config()
    profiles = config["equipment_types"]
    manifest = RunManifest(
        pipeline="validate_generated_data",
        input_path=",".join(str(path) for path in files),
        output_path=str(report_path),
        parameters={
            "frequency_seconds": frequency_seconds,
            "batch_size": batch_size,
        },
    )
    temp_dir = PROJECT_ROOT / ".tmp"
    temp_dir.mkdir(parents=True, exist_ok=True)
    sqlite_path = temp_dir / f"quality_ids_{uuid4().hex}.sqlite"
    connection = sqlite3.connect(sqlite_path)
    connection.execute("CREATE TABLE measurement_ids (measurement_id TEXT PRIMARY KEY)")
    counts: Counter[str] = Counter()
    invalid_rows = 0
    duplicate_rows = 0
    samples: list[dict[str, Any]] = []
    identifier_batch: list[str] = []
    try:
        for path in files:
            for row_number, row in enumerate(rows_from_file(path), start=1):
                manifest.rows_read += 1
                issues = validate_measurement(row, profiles, frequency_seconds)
                identifier = row.get("measurement_id")
                if identifier:
                    identifier_batch.append(str(identifier))
                if len(identifier_batch) >= batch_size:
                    duplicates = flush_identifiers(connection, identifier_batch)
                    duplicate_rows += duplicates
                    counts["DQ-013:DUPLICATE_MEASUREMENT_ID"] += duplicates
                    identifier_batch.clear()
                if issues:
                    invalid_rows += 1
                    for issue in issues:
                        counts[f"{issue.rule_id}:{issue.error_code}"] += 1
                    if len(samples) < 20:
                        samples.append(
                            {
                                "file": str(path),
                                "row_number": row_number,
                                "measurement_id": identifier,
                                "issues": [issue.__dict__ for issue in issues],
                            }
                        )
        if identifier_batch:
            duplicates = flush_identifiers(connection, identifier_batch)
            duplicate_rows += duplicates
            counts["DQ-013:DUPLICATE_MEASUREMENT_ID"] += duplicates
        invalid_rows_with_duplicates = min(
            manifest.rows_read, invalid_rows + duplicate_rows
        )
        manifest.rows_written = manifest.rows_read
        manifest.rows_rejected = invalid_rows_with_duplicates
        manifest.metrics = {
            "valid_rows": manifest.rows_read - invalid_rows_with_duplicates,
            "invalid_rows": invalid_rows_with_duplicates,
            "duplicate_rows": duplicate_rows,
            "validity_rate": (
                (manifest.rows_read - invalid_rows_with_duplicates) / manifest.rows_read
                if manifest.rows_read
                else None
            ),
            "issue_counts": dict(sorted(counts.items())),
            "issue_samples": samples,
        }
        manifest.finish("SUCCESS")
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(manifest.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
        )
        manifest.write()
        return manifest.to_dict()
    except Exception as exc:
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        connection.close()
        sqlite_path.unlink(missing_ok=True)


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--pattern", default="measurements_part_*.*")
    parser.add_argument("--frequency-seconds", type=int, default=60)
    parser.add_argument("--batch-size", type=int, default=10000)
    parser.add_argument(
        "--report",
        type=Path,
        default=PROJECT_ROOT / "manifests" / "validation" / "generated_data.json",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_arguments(argv)
    files = sorted(args.input_dir.resolve().glob(args.pattern))
    if not files:
        raise FileNotFoundError(f"Aucun fichier trouvé dans {args.input_dir}")
    report = validate_files(files, args.frequency_seconds, args.batch_size, args.report)
    print(json.dumps(report, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
