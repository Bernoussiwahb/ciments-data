"""Règles qualité déterministes; une erreur de donnée n'est pas un événement métier."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any


IDENTIFIER_PATTERN = re.compile(r"^[A-Z0-9]+(?:[_-][A-Z0-9]+)*$")
ALLOWED_STATES = {"RUNNING", "STOPPED", "IDLE", "MAINTENANCE"}
NUMERIC_FIELDS = (
    "production_rate_tph",
    "production_tonnes",
    "electrical_power_kw",
    "electrical_energy_kwh",
    "temperature_c",
    "pressure_bar",
    "vibration_mm_s",
    "current_ampere",
    "rotation_speed_rpm",
)


@dataclass(frozen=True)
class QualityIssue:
    rule_id: str
    error_code: str
    error_message: str
    severity: str = "ERROR"


def _number(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _relative_difference(actual: float, expected: float) -> float:
    denominator = max(abs(expected), 1e-9)
    return abs(actual - expected) / denominator


def validate_measurement(
    row: dict[str, Any],
    profiles: dict[str, dict[str, Any]],
    frequency_seconds: int,
    energy_tolerance: float = 0.02,
    ratio_tolerance: float = 0.02,
) -> list[QualityIssue]:
    """Valide une ligne indépendamment de sa marque d'injection synthétique."""
    issues: list[QualityIssue] = []
    for field in ("measurement_id", "timestamp", "site_id", "workshop_id", "equipment_id"):
        if row.get(field) in (None, ""):
            issues.append(
                QualityIssue("DQ-001", "MISSING_REQUIRED_FIELD", f"{field} est obligatoire")
            )

    timestamp = row.get("timestamp")
    if timestamp not in (None, ""):
        try:
            datetime.fromisoformat(str(timestamp).replace("Z", "+00:00"))
        except ValueError:
            issues.append(QualityIssue("DQ-002", "INVALID_TIMESTAMP", "timestamp ISO 8601 invalide"))

    for field in ("site_id", "workshop_id", "equipment_id"):
        value = row.get(field)
        if value not in (None, "") and not IDENTIFIER_PATTERN.fullmatch(str(value)):
            issues.append(
                QualityIssue("DQ-003", "INVALID_IDENTIFIER", f"format invalide pour {field}")
            )

    equipment_type = str(row.get("equipment_type") or "")
    profile = profiles.get(equipment_type)
    if profile is None:
        issues.append(QualityIssue("DQ-004", "UNKNOWN_EQUIPMENT_TYPE", "type d'équipement inconnu"))

    state = str(row.get("operating_state") or "")
    if state not in ALLOWED_STATES:
        issues.append(QualityIssue("DQ-005", "UNKNOWN_OPERATING_STATE", "état de fonctionnement inconnu"))

    numeric = {field: _number(row.get(field)) for field in NUMERIC_FIELDS}
    invalid_numeric = [
        field
        for field, value in numeric.items()
        if row.get(field) not in (None, "") and value is None
    ]
    for field in invalid_numeric:
        issues.append(QualityIssue("DQ-006", "INVALID_NUMERIC_VALUE", f"{field} n'est pas numérique"))
    for field, value in numeric.items():
        if value is not None and value < 0:
            issues.append(QualityIssue("DQ-007", "NEGATIVE_FORBIDDEN", f"{field} ne peut pas être négatif"))

    if profile:
        for field in (
            "production_rate_tph",
            "electrical_power_kw",
            "temperature_c",
            "pressure_bar",
            "vibration_mm_s",
            "current_ampere",
            "rotation_speed_rpm",
        ):
            value = numeric[field]
            if value is None:
                continue
            low, high = map(float, profile[field])
            if state == "RUNNING" and not low <= value <= high:
                issues.append(QualityIssue("DQ-008", "PHYSICAL_RANGE_VIOLATION", f"{field} hors plage pour {equipment_type}"))

    production_rate = numeric["production_rate_tph"]
    production = numeric["production_tonnes"]
    if state in {"STOPPED", "IDLE", "MAINTENANCE"}:
        if (production_rate or 0.0) > 1e-9 or (production or 0.0) > 1e-9:
            issues.append(QualityIssue("DQ-009", "PRODUCTION_STATE_INCONSISTENCY", "production attendue nulle dans cet état"))

    maintenance_flag = str(row.get("maintenance_flag")).lower() in {"true", "1"}
    if maintenance_flag != (state == "MAINTENANCE"):
        issues.append(QualityIssue("DQ-010", "MAINTENANCE_FLAG_INCONSISTENCY", "maintenance_flag incohérent avec operating_state"))

    power = numeric["electrical_power_kw"]
    energy = numeric["electrical_energy_kwh"]
    if power is not None and power >= 0 and energy is not None and energy >= 0:
        expected_energy = power * frequency_seconds / 3600.0
        if _relative_difference(energy, expected_energy) > energy_tolerance:
            issues.append(QualityIssue("DQ-011", "ENERGY_FORMULA_INCONSISTENCY", "énergie différente de puissance × durée"))

    ratio = _number(row.get("specific_energy_kwh_t"))
    if production is not None and production > 0 and energy is not None and ratio is not None:
        expected_ratio = energy / production
        if _relative_difference(ratio, expected_ratio) > ratio_tolerance:
            issues.append(QualityIssue("DQ-012", "SPECIFIC_ENERGY_INCONSISTENCY", "ratio énergie/production incohérent"))
    if production is not None and production <= 0 and ratio is not None:
        issues.append(QualityIssue("DQ-012", "SPECIFIC_ENERGY_WITHOUT_PRODUCTION", "ratio interdit sans production"))
    return issues
