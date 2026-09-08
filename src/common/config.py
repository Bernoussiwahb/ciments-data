"""Chargement centralisé des configurations YAML du projet."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "config"


def load_yaml(path: str | Path) -> dict[str, Any]:
    """Charge un document YAML et garantit une racine de type mapping."""
    resolved = Path(path)
    if not resolved.is_absolute():
        resolved = PROJECT_ROOT / resolved
    if not resolved.is_file():
        raise FileNotFoundError(f"Configuration introuvable: {resolved}")
    with resolved.open("r", encoding="utf-8") as stream:
        value = yaml.safe_load(stream)
    if not isinstance(value, dict):
        raise ValueError(f"La racine YAML doit être un mapping: {resolved}")
    return value


def load_project_config() -> dict[str, Any]:
    return load_yaml(CONFIG_DIR / "project.yml")


def load_spark_config() -> dict[str, Any]:
    return load_yaml(CONFIG_DIR / "spark.yml")


def load_kafka_config() -> dict[str, Any]:
    return load_yaml(CONFIG_DIR / "kafka.yml")


def load_equipment_config() -> dict[str, Any]:
    return load_yaml(CONFIG_DIR / "equipment_ranges.yml")


def load_notification_config() -> dict[str, Any]:
    return load_yaml(CONFIG_DIR / "notifications.yml")
