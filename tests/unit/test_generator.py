import csv
from argparse import Namespace

from simulation.generate_large_dataset import (
    SyntheticMeasurementGenerator,
    build_equipment,
    generate_files,
    parse_datetime,
    parse_frequency_seconds,
)
from src.common.config import load_equipment_config


def make_generator(seed: int = 42) -> SyntheticMeasurementGenerator:
    config = load_equipment_config()
    return SyntheticMeasurementGenerator(
        build_equipment(9, 2, config),
        parse_datetime("2026-01-01"),
        parse_datetime("2026-02-01"),
        60,
        seed,
        0.0,
        config,
    )


def test_frequency_parser() -> None:
    assert parse_frequency_seconds("60s") == 60
    assert parse_frequency_seconds("5min") == 300
    assert parse_frequency_seconds("2h") == 7200


def test_generation_is_reproducible_with_seed() -> None:
    first = [row for row, _ in make_generator().rows(30)]
    second = [row for row, _ in make_generator().rows(30)]
    assert first == second


def test_energy_and_production_formulas() -> None:
    for row, _ in make_generator().rows(500):
        assert abs(row["electrical_energy_kwh"] - row["electrical_power_kw"] / 60) < 2e-6
        if row["operating_state"] in {"STOPPED", "IDLE", "MAINTENANCE"}:
            assert row["production_tonnes"] == 0
        if row["production_tonnes"] > 0:
            expected = row["electrical_energy_kwh"] / row["production_tonnes"]
            assert abs(row["specific_energy_kwh_t"] - expected) < 2e-5


def test_chunked_writer_creates_requested_files(tmp_path) -> None:
    args = Namespace(
        rows=125,
        equipment_count=9,
        site_count=2,
        start_date=parse_datetime("2026-01-01"),
        end_date=parse_datetime("2026-02-01"),
        frequency=60,
        batch_size=11,
        output_format="csv",
        output_dir=tmp_path,
        files=3,
        seed=7,
        invalid_rate=0.05,
        overwrite=False,
    )
    manifest, path = generate_files(args)
    files = sorted(tmp_path.glob("*.csv"))
    row_count = 0
    for file_path in files:
        with file_path.open(encoding="utf-8", newline="") as stream:
            row_count += sum(1 for _ in csv.DictReader(stream))
    assert len(files) == 3
    assert row_count == 125
    assert manifest.rows_written == 125
    assert path.is_file()
