"""Manifestes JSON issus exclusivement des métriques d'exécution observées."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Any
from uuid import uuid4

from src.common.config import PROJECT_ROOT


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class RunManifest:
    pipeline: str
    input_path: str
    output_path: str
    parameters: dict[str, Any] = field(default_factory=dict)
    metrics: dict[str, Any] = field(default_factory=dict)
    run_id: str = field(default_factory=lambda: uuid4().hex)
    status: str = "RUNNING"
    start_time: str = field(default_factory=utc_now)
    end_time: str | None = None
    duration_seconds: float | None = None
    rows_read: int = 0
    rows_written: int = 0
    rows_rejected: int = 0
    spark_partitions: int | None = None
    error_message: str | None = None
    _started_at: float = field(default_factory=perf_counter, repr=False)

    def finish(self, status: str = "SUCCESS", error_message: str | None = None) -> None:
        self.status = status
        self.error_message = error_message
        self.end_time = utc_now()
        self.duration_seconds = round(perf_counter() - self._started_at, 6)

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value.pop("_started_at", None)
        return value

    def write(self, directory: str | Path | None = None) -> Path:
        base = Path(directory) if directory else PROJECT_ROOT / "manifests" / self.pipeline
        base.mkdir(parents=True, exist_ok=True)
        destination = base / f"{self.run_id}.json"
        temporary = destination.with_suffix(".tmp")
        temporary.write_text(
            json.dumps(self.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
        )
        temporary.replace(destination)
        return destination
