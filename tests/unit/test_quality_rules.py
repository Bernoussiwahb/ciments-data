from copy import deepcopy

from simulation.generate_large_dataset import (
    SyntheticMeasurementGenerator,
    build_equipment,
    parse_datetime,
)
from src.common.config import load_equipment_config
from src.common.quality_rules import validate_measurement


def valid_row() -> tuple[dict, dict]:
    config = load_equipment_config()
    equipment = build_equipment(1, 1, config)
    generator = SyntheticMeasurementGenerator(
        equipment,
        parse_datetime("2026-01-01"),
        parse_datetime("2026-01-02"),
        60,
        42,
        0.0,
        config,
    )
    row, _ = next(generator.rows(1))
    return row, config


def test_valid_generated_row_has_no_quality_issue() -> None:
    row, config = valid_row()
    assert validate_measurement(row, config["equipment_types"], 60) == []


def test_formula_and_identifier_errors_are_detected() -> None:
    row, config = valid_row()
    broken = deepcopy(row)
    broken["equipment_id"] = "bad id"
    broken["electrical_energy_kwh"] = float(row["electrical_energy_kwh"]) * 2
    codes = {issue.error_code for issue in validate_measurement(broken, config["equipment_types"], 60)}
    assert "INVALID_IDENTIFIER" in codes
    assert "ENERGY_FORMULA_INCONSISTENCY" in codes
