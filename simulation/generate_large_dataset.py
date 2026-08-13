"""Génère des mesures industrielles synthétiques sans charger le dataset en RAM."""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, TextIO

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.config import load_equipment_config
from src.common.logging_utils import configure_logging, log_extra
from src.common.manifest import RunManifest
from src.common.metrics import safe_specific_energy
from src.common.schemas import MEASUREMENT_FIELDS


STATE_NAMES = ("RUNNING", "STOPPED", "IDLE", "MAINTENANCE")
FREQUENCY_PATTERN = re.compile(r"^(?P<value>[1-9][0-9]*)(?P<unit>s|sec|m|min|h)$")


@dataclass(frozen=True)
class Equipment:
    equipment_id: str
    equipment_type: str
    site_id: str
    workshop_id: str
    profile: dict[str, Any]


def parse_datetime(value: str) -> datetime:
    normalized = value.strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Date ISO 8601 invalide: {value}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def parse_frequency_seconds(value: str) -> int:
    match = FREQUENCY_PATTERN.fullmatch(value.strip().lower())
    if not match:
        raise argparse.ArgumentTypeError(
            "Fréquence attendue: entier suivi de s/sec, m/min ou h (exemple 1min)."
        )
    amount = int(match.group("value"))
    multiplier = {"s": 1, "sec": 1, "m": 60, "min": 60, "h": 3600}[
        match.group("unit")
    ]
    return amount * multiplier


def interpolate(bounds: list[float], load: float, rng: random.Random, noise: float) -> float:
    low, high = float(bounds[0]), float(bounds[1])
    span = high - low
    value = low + span * load + rng.gauss(0.0, span * noise)
    return min(high, max(low, value))


def build_equipment(
    equipment_count: int, site_count: int, config: dict[str, Any]
) -> list[Equipment]:
    profiles = config["equipment_types"]
    type_names = list(profiles)
    equipment: list[Equipment] = []
    per_type_counter: dict[tuple[str, str], int] = {}
    for index in range(equipment_count):
        equipment_type = type_names[index % len(type_names)]
        site_id = f"SITE_{index % site_count + 1:03d}"
        key = (site_id, equipment_type)
        per_type_counter[key] = per_type_counter.get(key, 0) + 1
        serial = per_type_counter[key]
        equipment_id = f"{site_id}-{equipment_type.upper()}-{serial:03d}"
        profile = profiles[equipment_type]
        equipment.append(
            Equipment(
                equipment_id=equipment_id,
                equipment_type=equipment_type,
                site_id=site_id,
                workshop_id=str(profile["workshop"]),
                profile=profile,
            )
        )
    return equipment


class SyntheticMeasurementGenerator:
    """Générateur déterministe conservant uniquement un état par équipement."""

    def __init__(
        self,
        equipment: list[Equipment],
        start_date: datetime,
        end_date: datetime,
        frequency_seconds: int,
        seed: int,
        invalid_rate: float,
        config: dict[str, Any],
    ) -> None:
        if not equipment:
            raise ValueError("Au moins un équipement est requis.")
        if end_date < start_date:
            raise ValueError("end-date doit être postérieure ou égale à start-date.")
        if not 0.0 <= invalid_rate <= 1.0:
            raise ValueError("invalid-rate doit être compris entre 0 et 1.")
        self.equipment = equipment
        self.start_date = start_date
        self.end_date = end_date
        self.frequency_seconds = frequency_seconds
        self.rng = random.Random(seed)
        self.invalid_rate = invalid_rate
        self.transitions = config["state_transition_probabilities"]
        self.invalid_types = tuple(config["invalid_types"])
        self.states = {item.equipment_id: "RUNNING" for item in equipment}
        self.previous_row: dict[str, Any] | None = None
        interval_seconds = int((end_date - start_date).total_seconds())
        self.time_step_count = max(1, interval_seconds // frequency_seconds + 1)

    def _next_state(self, current: str) -> str:
        probabilities = self.transitions[current]
        threshold = self.rng.random()
        cumulative = 0.0
        for state in STATE_NAMES:
            cumulative += float(probabilities[state])
            if threshold <= cumulative:
                return state
        return STATE_NAMES[-1]

    def _normal_row(self, index: int) -> dict[str, Any]:
        equipment_index = index % len(self.equipment)
        item = self.equipment[equipment_index]
        time_index = (index // len(self.equipment)) % self.time_step_count
        event_time = self.start_date + timedelta(
            seconds=time_index * self.frequency_seconds
        )
        state = self._next_state(self.states[item.equipment_id])
        self.states[item.equipment_id] = state
        running = state == "RUNNING"
        load = self.rng.uniform(0.15, 1.0) if running else 0.0
        profile = item.profile

        production_bounds = profile["production_rate_tph"]
        production_rate = (
            interpolate(production_bounds, load, self.rng, 0.025)
            if running and float(production_bounds[1]) > 0
            else 0.0
        )
        power_bounds = profile["electrical_power_kw"]
        if running:
            power = interpolate(power_bounds, load, self.rng, 0.02)
        else:
            state_factor = {"IDLE": 0.15, "STOPPED": 0.04, "MAINTENANCE": 0.08}[
                state
            ]
            power = float(power_bounds[0]) * state_factor

        hours = self.frequency_seconds / 3600.0
        production_tonnes = production_rate * hours
        energy = power * hours
        specific_energy = safe_specific_energy(energy, production_tonnes)
        sensor_load = load if running else self.rng.uniform(0.0, 0.12)
        temperature = interpolate(
            profile["temperature_c"], sensor_load, self.rng, 0.025
        )
        pressure = interpolate(profile["pressure_bar"], sensor_load, self.rng, 0.03)
        vibration = interpolate(
            profile["vibration_mm_s"], sensor_load, self.rng, 0.035
        )
        current = interpolate(profile["current_ampere"], sensor_load, self.rng, 0.025)
        speed = (
            interpolate(profile["rotation_speed_rpm"], load, self.rng, 0.02)
            if running
            else 0.0
        )
        alarm_count = 1 if self.rng.random() < (0.012 if running else 0.004) else 0
        measurement_id = f"M-{index:012d}-{item.equipment_id}"
        timestamp = event_time.isoformat().replace("+00:00", "Z")

        return {
            "measurement_id": measurement_id,
            "timestamp": timestamp,
            "site_id": item.site_id,
            "workshop_id": item.workshop_id,
            "equipment_id": item.equipment_id,
            "equipment_type": item.equipment_type,
            "operating_state": state,
            "production_rate_tph": round(production_rate, 6),
            "production_tonnes": round(production_tonnes, 6),
            "electrical_power_kw": round(power, 6),
            "electrical_energy_kwh": round(energy, 6),
            "specific_energy_kwh_t": (
                round(specific_energy, 6) if specific_energy is not None else None
            ),
            "temperature_c": round(temperature, 6),
            "pressure_bar": round(pressure, 6),
            "vibration_mm_s": round(vibration, 6),
            "current_ampere": round(current, 6),
            "rotation_speed_rpm": round(speed, 6),
            "alarm_count": alarm_count,
            "maintenance_flag": state == "MAINTENANCE",
            "data_quality_flag": "VALID",
        }

    def _inject_invalid(self, row: dict[str, Any]) -> tuple[dict[str, Any], str]:
        invalid_type = self.rng.choice(self.invalid_types)
        if invalid_type == "duplicate" and self.previous_row is not None:
            duplicate = dict(self.previous_row)
            duplicate["data_quality_flag"] = "INJECTED_DUPLICATE"
            return duplicate, invalid_type
        if invalid_type == "null_required":
            row[self.rng.choice(("measurement_id", "site_id", "equipment_id"))] = None
        elif invalid_type == "negative_forbidden":
            row["electrical_power_kw"] = -abs(float(row["electrical_power_kw"]))
            row["electrical_energy_kwh"] = -abs(float(row["electrical_energy_kwh"]))
        elif invalid_type == "unknown_state":
            row["operating_state"] = "UNKNOWN"
        elif invalid_type == "invalid_identifier":
            row["equipment_id"] = "INVALID EQUIPMENT ID"
        elif invalid_type == "formula_inconsistency":
            row["electrical_energy_kwh"] = round(
                float(row["electrical_energy_kwh"]) * 1.5 + 1.0, 6
            )
        elif invalid_type == "invalid_timestamp":
            row["timestamp"] = "not-a-timestamp"
        elif invalid_type == "physical_out_of_range":
            equipment_type = str(row["equipment_type"])
            profile = next(
                item.profile
                for item in self.equipment
                if item.equipment_type == equipment_type
            )
            low, high = profile["temperature_c"]
            row["temperature_c"] = float(high) + 10.0 * (float(high) - float(low) + 1)
        row["data_quality_flag"] = f"INJECTED_{invalid_type.upper()}"
        return row, invalid_type

    def rows(self, count: int) -> Iterator[tuple[dict[str, Any], str | None]]:
        for index in range(count):
            row = self._normal_row(index)
            # Le doublon éventuel copie toujours la dernière ligne métier valide,
            # ce qui permet d'isoler la règle d'unicité des autres erreurs injectées.
            previous_valid_row = dict(row)
            invalid_type = None
            if self.invalid_rate > 0 and self.rng.random() < self.invalid_rate:
                row, invalid_type = self._inject_invalid(row)
            self.previous_row = previous_valid_row
            yield row, invalid_type


def open_output(path: Path, output_format: str) -> tuple[TextIO, Any]:
    stream = path.open("w", encoding="utf-8", newline="")
    if output_format == "csv":
        writer = csv.DictWriter(stream, fieldnames=MEASUREMENT_FIELDS)
        writer.writeheader()
        return stream, writer
    return stream, None


def write_row(stream: TextIO, writer: Any, output_format: str, row: dict[str, Any]) -> None:
    if output_format == "csv":
        writer.writerow(row)
    else:
        stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def generate_files(args: argparse.Namespace) -> tuple[RunManifest, Path]:
    config = load_equipment_config()
    equipment = build_equipment(args.equipment_count, args.site_count, config)
    generator = SyntheticMeasurementGenerator(
        equipment=equipment,
        start_date=args.start_date,
        end_date=args.end_date,
        frequency_seconds=args.frequency,
        seed=args.seed,
        invalid_rate=args.invalid_rate,
        config=config,
    )
    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    extension = "csv" if args.output_format == "csv" else "jsonl"
    existing = sorted(output_dir.glob(f"measurements_part_*.{extension}"))
    if existing and not args.overwrite:
        raise FileExistsError(
            f"{len(existing)} fichier(s) cible(s) existent déjà dans {output_dir}; "
            "utilisez --overwrite explicitement."
        )
    if args.overwrite:
        for path in existing:
            path.unlink()

    manifest = RunManifest(
        pipeline="generate_large_dataset",
        input_path="SYNTHETIC_GENERATOR",
        output_path=str(output_dir),
        parameters={
            "rows": args.rows,
            "equipment_count": args.equipment_count,
            "site_count": args.site_count,
            "start_date": args.start_date.isoformat(),
            "end_date": args.end_date.isoformat(),
            "frequency_seconds": args.frequency,
            "batch_size": args.batch_size,
            "output_format": args.output_format,
            "files": args.files,
            "seed": args.seed,
            "invalid_rate": args.invalid_rate,
        },
    )
    logger = configure_logging(manifest.pipeline)
    logger.info("Début de la génération synthétique", extra=log_extra(manifest.run_id))
    rows_per_file = math.ceil(args.rows / args.files)
    invalid_counts: dict[str, int] = {}
    output_files: list[Path] = []
    stream: TextIO | None = None
    writer: Any = None
    current_file_index = -1
    try:
        for index, (row, invalid_type) in enumerate(generator.rows(args.rows)):
            file_index = min(index // rows_per_file, args.files - 1)
            if file_index != current_file_index:
                if stream is not None:
                    stream.close()
                current_file_index = file_index
                path = output_dir / f"measurements_part_{file_index + 1:05d}.{extension}"
                output_files.append(path)
                stream, writer = open_output(path, args.output_format)
            if stream is None:
                raise RuntimeError("Flux de sortie non initialisé.")
            write_row(stream, writer, args.output_format, row)
            if invalid_type:
                invalid_counts[invalid_type] = invalid_counts.get(invalid_type, 0) + 1
            if (index + 1) % args.batch_size == 0:
                stream.flush()
            manifest.rows_written = index + 1
        if stream is not None:
            stream.close()
            stream = None
        manifest.metrics = {
            "invalid_rows_injected": sum(invalid_counts.values()),
            "invalid_counts": invalid_counts,
            "output_files": [
                {"path": str(path), "bytes": path.stat().st_size}
                for path in output_files
            ],
            "total_bytes": sum(path.stat().st_size for path in output_files),
        }
        manifest.finish("SUCCESS")
    except Exception as exc:
        if stream is not None:
            stream.close()
        manifest.finish("FAILED", str(exc))
        manifest.write()
        logger.exception("Échec de la génération", extra=log_extra(manifest.run_id))
        raise
    manifest_path = manifest.write()
    logger.info(
        "Génération terminée: %s lignes, %s octets",
        manifest.rows_written,
        manifest.metrics["total_bytes"],
        extra=log_extra(manifest.run_id),
    )
    return manifest, manifest_path


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("La valeur doit être strictement positive.")
    return parsed


def rate(value: str) -> float:
    parsed = float(value)
    if not 0.0 <= parsed <= 1.0:
        raise argparse.ArgumentTypeError("Le taux doit être compris entre 0 et 1.")
    return parsed


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=positive_int, required=True)
    parser.add_argument("--equipment-count", type=positive_int, default=9)
    parser.add_argument("--site-count", type=positive_int, default=1)
    parser.add_argument("--start-date", type=parse_datetime, default=parse_datetime("2026-01-01"))
    parser.add_argument("--end-date", type=parse_datetime, default=parse_datetime("2026-12-31T23:59:59Z"))
    parser.add_argument("--frequency", type=parse_frequency_seconds, default=parse_frequency_seconds("1min"))
    parser.add_argument("--batch-size", type=positive_int, default=50000)
    parser.add_argument("--output-format", choices=("csv", "jsonl"), default="csv")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "data" / "generated")
    parser.add_argument("--files", type=positive_int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--invalid-rate", type=rate, default=0.01)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args(argv)
    if args.files > args.rows:
        parser.error("--files ne peut pas dépasser --rows.")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_arguments(argv)
    manifest, manifest_path = generate_files(args)
    print(
        json.dumps(
            {
                "status": manifest.status,
                "run_id": manifest.run_id,
                "rows_written": manifest.rows_written,
                "duration_seconds": manifest.duration_seconds,
                "manifest": str(manifest_path),
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
