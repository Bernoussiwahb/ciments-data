"""Formules métier partagées et testables sans Spark."""

from __future__ import annotations


def safe_specific_energy(energy_kwh: float, production_tonnes: float) -> float | None:
    """Retourne énergie/production; le ratio n'existe pas si la production est nulle."""
    if production_tonnes <= 0:
        return None
    return energy_kwh / production_tonnes


def weighted_specific_energy(
    total_energy_kwh: float, total_production_tonnes: float
) -> float | None:
    """Ratio pondéré correct: somme énergie / somme production."""
    return safe_specific_energy(total_energy_kwh, total_production_tonnes)


def availability_rate(
    running_count: int, stopped_count: int, idle_count: int
) -> float | None:
    """RUNNING / (RUNNING + STOPPED + IDLE), maintenance planifiée exclue."""
    required_time = running_count + stopped_count + idle_count
    if required_time <= 0:
        return None
    return running_count / required_time
