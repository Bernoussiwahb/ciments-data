"""Persistance SQLite et déduplication des incidents de notification."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


SEVERITY_RANK = {"INFO": 0, "WARNING": 1, "CRITICAL": 2}
VALID_STATUSES = {"OPEN", "ACKNOWLEDGED", "RESOLVED"}
REQUIRED_FIELDS = (
    "alert_id",
    "dedup_key",
    "event_timestamp",
    "detected_at",
    "equipment_id",
    "rule_id",
    "category",
    "severity",
    "metric",
    "observed_value",
    "threshold",
    "message",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def normalise_alert(payload: dict[str, Any]) -> dict[str, Any]:
    """Valide un événement d'alerte reçu depuis Kafka."""
    missing = [field for field in REQUIRED_FIELDS if payload.get(field) is None]
    if missing:
        raise ValueError(f"Champs d'alerte manquants: {', '.join(missing)}")
    severity = str(payload["severity"]).upper()
    if severity not in SEVERITY_RANK:
        raise ValueError(f"Sévérité inconnue: {severity}")
    return {
        "alert_id": str(payload["alert_id"]),
        "dedup_key": str(payload["dedup_key"]),
        "event_timestamp": str(payload["event_timestamp"]),
        "detected_at": str(payload["detected_at"]),
        "site_id": str(payload.get("site_id") or "UNKNOWN"),
        "workshop_id": str(payload.get("workshop_id") or "UNKNOWN"),
        "equipment_id": str(payload["equipment_id"]),
        "equipment_type": str(payload.get("equipment_type") or "UNKNOWN"),
        "rule_id": str(payload["rule_id"]),
        "category": str(payload["category"]).upper(),
        "severity": severity,
        "metric": str(payload["metric"]),
        "observed_value": float(payload["observed_value"]),
        "threshold": float(payload["threshold"]),
        "message": str(payload["message"]),
    }


class NotificationStore:
    """Stocke les incidents et regroupe les répétitions pendant un cooldown."""

    def __init__(self, database_path: str | Path) -> None:
        self.database_path = str(database_path)
        self._database_uri = False
        self._keeper: sqlite3.Connection | None = None
        if self.database_path == ":memory:":
            self.database_path = (
                f"file:ciments-notifications-{id(self)}?mode=memory&cache=shared"
            )
            self._database_uri = True
            self._keeper = sqlite3.connect(
                self.database_path,
                uri=True,
                check_same_thread=False,
            )
        else:
            Path(self.database_path).parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.database_path,
            timeout=15,
            uri=self._database_uri,
        )
        connection.row_factory = sqlite3.Row
        return connection

    def _initialize(self) -> None:
        with self._connect() as connection:
            connection.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS notifications (
                    alert_id TEXT PRIMARY KEY,
                    dedup_key TEXT NOT NULL,
                    event_timestamp TEXT NOT NULL,
                    detected_at TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    last_seen_at TEXT NOT NULL,
                    last_received_at TEXT NOT NULL,
                    site_id TEXT NOT NULL,
                    workshop_id TEXT NOT NULL,
                    equipment_id TEXT NOT NULL,
                    equipment_type TEXT NOT NULL,
                    rule_id TEXT NOT NULL,
                    category TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    metric TEXT NOT NULL,
                    observed_value REAL NOT NULL,
                    threshold_value REAL NOT NULL,
                    message TEXT NOT NULL,
                    status TEXT NOT NULL,
                    occurrence_count INTEGER NOT NULL DEFAULT 1,
                    acknowledged_at TEXT,
                    resolved_at TEXT,
                    email_status TEXT NOT NULL DEFAULT 'PENDING',
                    email_attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_notifications_status
                    ON notifications(status, last_received_at DESC);
                CREATE INDEX IF NOT EXISTS idx_notifications_dedup
                    ON notifications(dedup_key, status, last_received_at DESC);
                """
            )

    @staticmethod
    def _row(row: sqlite3.Row | None) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    def ingest(
        self,
        alert: dict[str, Any],
        cooldown_seconds: int,
        *,
        received_at: str | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Insère ou regroupe une alerte; retourne (incident, doit_notifier)."""
        received_at = received_at or utc_now()
        with self._connect() as connection:
            exact = connection.execute(
                "SELECT * FROM notifications WHERE alert_id = ?",
                (alert["alert_id"],),
            ).fetchone()
            if exact is not None:
                return dict(exact), False

            current = connection.execute(
                """
                SELECT * FROM notifications
                WHERE dedup_key = ? AND status = 'OPEN'
                ORDER BY last_received_at DESC
                LIMIT 1
                """,
                (alert["dedup_key"],),
            ).fetchone()
            if current is not None:
                elapsed = (
                    parse_timestamp(received_at)
                    - parse_timestamp(current["last_received_at"])
                ).total_seconds()
                if elapsed <= cooldown_seconds:
                    escalated = SEVERITY_RANK[alert["severity"]] > SEVERITY_RANK[
                        current["severity"]
                    ]
                    severity = alert["severity"] if escalated else current["severity"]
                    connection.execute(
                        """
                        UPDATE notifications
                        SET event_timestamp = ?, detected_at = ?,
                            last_seen_at = ?, last_received_at = ?,
                            severity = ?, observed_value = ?, threshold_value = ?,
                            message = ?, occurrence_count = occurrence_count + 1
                        WHERE alert_id = ?
                        """,
                        (
                            alert["event_timestamp"],
                            alert["detected_at"],
                            alert["event_timestamp"],
                            received_at,
                            severity,
                            alert["observed_value"],
                            alert["threshold"],
                            alert["message"],
                            current["alert_id"],
                        ),
                    )
                    updated = connection.execute(
                        "SELECT * FROM notifications WHERE alert_id = ?",
                        (current["alert_id"],),
                    ).fetchone()
                    return dict(updated), escalated

            connection.execute(
                """
                INSERT INTO notifications (
                    alert_id, dedup_key, event_timestamp, detected_at,
                    received_at, last_seen_at, last_received_at,
                    site_id, workshop_id, equipment_id, equipment_type,
                    rule_id, category, severity, metric, observed_value,
                    threshold_value, message, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN')
                """,
                (
                    alert["alert_id"],
                    alert["dedup_key"],
                    alert["event_timestamp"],
                    alert["detected_at"],
                    received_at,
                    alert["event_timestamp"],
                    received_at,
                    alert["site_id"],
                    alert["workshop_id"],
                    alert["equipment_id"],
                    alert["equipment_type"],
                    alert["rule_id"],
                    alert["category"],
                    alert["severity"],
                    alert["metric"],
                    alert["observed_value"],
                    alert["threshold"],
                    alert["message"],
                ),
            )
            inserted = connection.execute(
                "SELECT * FROM notifications WHERE alert_id = ?",
                (alert["alert_id"],),
            ).fetchone()
            return dict(inserted), True

    def list_notifications(
        self,
        *,
        status: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        query = "SELECT * FROM notifications"
        parameters: list[Any] = []
        if status:
            status = status.upper()
            if status not in VALID_STATUSES:
                raise ValueError(f"Statut inconnu: {status}")
            query += " WHERE status = ?"
            parameters.append(status)
        query += " ORDER BY last_received_at DESC LIMIT ?"
        parameters.append(limit)
        with self._connect() as connection:
            return [
                dict(row)
                for row in connection.execute(query, parameters).fetchall()
            ]

    def stats(self) -> dict[str, Any]:
        with self._connect() as connection:
            total = connection.execute(
                "SELECT COUNT(*) FROM notifications"
            ).fetchone()[0]
            open_count = connection.execute(
                "SELECT COUNT(*) FROM notifications WHERE status = 'OPEN'"
            ).fetchone()[0]
            severity_rows = connection.execute(
                """
                SELECT severity, COUNT(*) AS count
                FROM notifications
                WHERE status = 'OPEN'
                GROUP BY severity
                """
            ).fetchall()
        return {
            "total": int(total),
            "open": int(open_count),
            "open_by_severity": {
                str(row["severity"]): int(row["count"]) for row in severity_rows
            },
        }

    def set_status(self, alert_id: str, status: str) -> dict[str, Any] | None:
        status = status.upper()
        if status not in {"ACKNOWLEDGED", "RESOLVED"}:
            raise ValueError(f"Transition de statut interdite: {status}")
        now = utc_now()
        timestamp_column = (
            "acknowledged_at" if status == "ACKNOWLEDGED" else "resolved_at"
        )
        with self._connect() as connection:
            connection.execute(
                f"UPDATE notifications SET status = ?, {timestamp_column} = ? "
                "WHERE alert_id = ?",
                (status, now, alert_id),
            )
            return self._row(
                connection.execute(
                    "SELECT * FROM notifications WHERE alert_id = ?",
                    (alert_id,),
                ).fetchone()
            )

    def update_delivery(
        self,
        alert_id: str,
        *,
        status: str,
        attempts: int,
        error: str | None = None,
    ) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                UPDATE notifications
                SET email_status = ?, email_attempts = ?, last_error = ?
                WHERE alert_id = ?
                """,
                (status, attempts, error, alert_id),
            )
