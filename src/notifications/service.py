"""Consommateur Kafka, envoi SMTP et API du centre de notifications."""

from __future__ import annotations

import argparse
import json
import os
import signal
import smtplib
import sys
import threading
import time
from dataclasses import dataclass
from email.message import EmailMessage
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.config import load_kafka_config, load_notification_config
from src.notifications.store import (
    SEVERITY_RANK,
    NotificationStore,
    normalise_alert,
)


def env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    alert_topic: str
    dead_letter_topic: str
    consumer_group: str
    cooldown_seconds: int
    database_path: str
    api_host: str
    api_port: int
    email_enabled: bool
    smtp_host: str
    smtp_port: int
    smtp_sender: str
    smtp_recipients: tuple[str, ...]
    smtp_username: str | None
    smtp_password: str | None
    smtp_starttls: bool
    subject_prefix: str
    minimum_severity: str
    retry_attempts: int

    @classmethod
    def load(cls) -> "Settings":
        kafka = load_kafka_config()["kafka"]
        notifications = load_notification_config()["notifications"]
        email = notifications["email"]
        configured_recipients = ",".join(str(item) for item in email["recipients"])
        recipients = tuple(
            item.strip()
            for item in os.getenv("SMTP_RECIPIENTS", configured_recipients).split(",")
            if item.strip()
        )
        if not recipients:
            raise ValueError("Au moins un destinataire SMTP doit être configuré")
        minimum_severity = os.getenv(
            "NOTIFICATION_MINIMUM_SEVERITY",
            str(email["minimum_severity"]),
        ).upper()
        if minimum_severity not in SEVERITY_RANK:
            raise ValueError(f"Sévérité SMTP inconnue: {minimum_severity}")
        return cls(
            bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS",
                str(kafka["bootstrap_servers_container"]),
            ),
            alert_topic=os.getenv("KAFKA_ALERTS_TOPIC", str(kafka["alerts_topic"])),
            dead_letter_topic=os.getenv(
                "KAFKA_ALERTS_DLQ_TOPIC",
                str(kafka["alerts_dead_letter_topic"]),
            ),
            consumer_group=os.getenv(
                "NOTIFICATION_CONSUMER_GROUP",
                str(notifications["consumer_group"]),
            ),
            cooldown_seconds=int(
                os.getenv(
                    "NOTIFICATION_COOLDOWN_SECONDS",
                    str(notifications["cooldown_seconds"]),
                )
            ),
            database_path=os.getenv(
                "NOTIFICATION_DB_PATH",
                str(notifications["database_path"]),
            ),
            api_host=os.getenv("NOTIFICATION_API_HOST", str(notifications["api_host"])),
            api_port=int(
                os.getenv("NOTIFICATION_API_PORT", str(notifications["api_port"]))
            ),
            email_enabled=env_bool("NOTIFICATION_EMAIL_ENABLED", bool(email["enabled"])),
            smtp_host=os.getenv("SMTP_HOST", str(email["smtp_host"])),
            smtp_port=int(os.getenv("SMTP_PORT", str(email["smtp_port"]))),
            smtp_sender=os.getenv("SMTP_SENDER", str(email["sender"])),
            smtp_recipients=recipients,
            smtp_username=os.getenv("SMTP_USERNAME"),
            smtp_password=os.getenv("SMTP_PASSWORD"),
            smtp_starttls=env_bool("SMTP_STARTTLS", False),
            subject_prefix=os.getenv("SMTP_SUBJECT_PREFIX", str(email["subject_prefix"])),
            minimum_severity=minimum_severity,
            retry_attempts=max(
                1,
                int(os.getenv("SMTP_RETRY_ATTEMPTS", str(email["retry_attempts"]))),
            ),
        )


class NotificationRuntime:
    def __init__(self, settings: Settings, store: NotificationStore) -> None:
        self.settings = settings
        self.store = store
        self.kafka_connected = False
        self.producer = None

    def health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "kafka_connected": self.kafka_connected,
            "database": self.settings.database_path,
            "email_enabled": self.settings.email_enabled,
        }

    def _email_message(self, incident: dict[str, Any]) -> EmailMessage:
        message = EmailMessage()
        message["From"] = self.settings.smtp_sender
        message["To"] = ", ".join(self.settings.smtp_recipients)
        message["Subject"] = (
            f"{self.settings.subject_prefix} {incident['severity']} - "
            f"{incident['equipment_id']} - {incident['rule_id']}"
        )
        message.set_content(
            "\n".join(
                (
                    "Une alerte industrielle synthétique a été détectée.",
                    "",
                    f"Incident : {incident['alert_id']}",
                    f"Sévérité : {incident['severity']}",
                    f"Catégorie : {incident['category']}",
                    f"Site : {incident['site_id']}",
                    f"Atelier : {incident['workshop_id']}",
                    f"Équipement : {incident['equipment_id']}",
                    f"Type : {incident['equipment_type']}",
                    f"Règle : {incident['rule_id']}",
                    f"Métrique : {incident['metric']}",
                    f"Valeur observée : {incident['observed_value']}",
                    f"Seuil : {incident['threshold_value']}",
                    f"Date événement : {incident['event_timestamp']}",
                    f"Message : {incident['message']}",
                    "",
                    "Prototype local utilisant exclusivement des données synthétiques.",
                )
            )
        )
        return message

    def send_email(self, incident: dict[str, Any]) -> tuple[bool, int, str | None]:
        last_error = None
        message = self._email_message(incident)
        for attempt in range(1, self.settings.retry_attempts + 1):
            try:
                with smtplib.SMTP(
                    self.settings.smtp_host,
                    self.settings.smtp_port,
                    timeout=10,
                ) as smtp:
                    if self.settings.smtp_starttls:
                        smtp.starttls()
                    if self.settings.smtp_username:
                        smtp.login(
                            self.settings.smtp_username,
                            self.settings.smtp_password or "",
                        )
                    smtp.send_message(message)
                return True, attempt, None
            except (OSError, smtplib.SMTPException) as exc:
                last_error = str(exc)
                if attempt < self.settings.retry_attempts:
                    time.sleep(float(attempt))
        return False, self.settings.retry_attempts, last_error

    def publish_dead_letter(self, payload: Any, error: str) -> None:
        if self.producer is None:
            return
        value = json.dumps(
            {
                "failed_at": time.time(),
                "error": error,
                "payload": payload,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        self.producer.send(self.settings.dead_letter_topic, value=value)

    def handle_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        alert = normalise_alert(payload)
        incident, should_notify = self.store.ingest(
            alert,
            self.settings.cooldown_seconds,
        )
        if not should_notify:
            return incident

        severity_is_notifiable = (
            SEVERITY_RANK[incident["severity"]]
            >= SEVERITY_RANK[self.settings.minimum_severity]
        )
        if not self.settings.email_enabled:
            self.store.update_delivery(
                incident["alert_id"],
                status="DISABLED",
                attempts=0,
            )
        elif not severity_is_notifiable:
            self.store.update_delivery(
                incident["alert_id"],
                status="SKIPPED",
                attempts=0,
            )
        else:
            delivered, attempts, error = self.send_email(incident)
            self.store.update_delivery(
                incident["alert_id"],
                status="SENT" if delivered else "FAILED",
                attempts=attempts,
                error=error,
            )
            if not delivered:
                self.publish_dead_letter(incident, error or "Échec SMTP inconnu")
        return incident


def make_api_handler(runtime: NotificationRuntime):
    class NotificationAPIHandler(BaseHTTPRequestHandler):
        def _respond(self, status: int, payload: Any) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            try:
                if parsed.path == "/health":
                    self._respond(200, runtime.health())
                    return
                if parsed.path == "/stats":
                    self._respond(200, runtime.store.stats())
                    return
                if parsed.path == "/notifications":
                    query = parse_qs(parsed.query)
                    status = query.get("status", [None])[0]
                    limit = int(query.get("limit", ["200"])[0])
                    self._respond(
                        200,
                        runtime.store.list_notifications(
                            status=status,
                            limit=limit,
                        ),
                    )
                    return
                self._respond(404, {"error": "Ressource introuvable"})
            except (TypeError, ValueError) as exc:
                self._respond(400, {"error": str(exc)})

        def do_POST(self) -> None:
            parts = [unquote(part) for part in urlparse(self.path).path.split("/") if part]
            if len(parts) != 3 or parts[0] != "notifications":
                self._respond(404, {"error": "Ressource introuvable"})
                return
            action = parts[2]
            status = {
                "acknowledge": "ACKNOWLEDGED",
                "resolve": "RESOLVED",
            }.get(action)
            if status is None:
                self._respond(400, {"error": f"Action inconnue: {action}"})
                return
            incident = runtime.store.set_status(parts[1], status)
            if incident is None:
                self._respond(404, {"error": "Alerte introuvable"})
                return
            self._respond(200, incident)

        def log_message(self, format_string: str, *args: Any) -> None:
            print(
                json.dumps(
                    {
                        "component": "notification-api",
                        "client": self.client_address[0],
                        "message": format_string % args,
                    },
                    ensure_ascii=False,
                )
            )

    return NotificationAPIHandler


def ensure_topics(settings: Settings) -> None:
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(
        bootstrap_servers=settings.bootstrap_servers,
        client_id="notification-topic-admin",
    )
    try:
        for topic in (settings.alert_topic, settings.dead_letter_topic):
            try:
                admin.create_topics(
                    [
                        NewTopic(
                            topic,
                            num_partitions=3,
                            replication_factor=1,
                        )
                    ]
                )
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()


def consume(runtime: NotificationRuntime, stop_event: threading.Event) -> None:
    from kafka import KafkaConsumer, KafkaProducer

    settings = runtime.settings
    ensure_topics(settings)
    consumer = KafkaConsumer(
        settings.alert_topic,
        bootstrap_servers=settings.bootstrap_servers,
        group_id=settings.consumer_group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=1000,
    )
    producer = KafkaProducer(
        bootstrap_servers=settings.bootstrap_servers,
        acks="all",
    )
    runtime.producer = producer
    runtime.kafka_connected = True
    try:
        while not stop_event.is_set():
            records = consumer.poll(timeout_ms=1000, max_records=100)
            for messages in records.values():
                for record in messages:
                    raw_payload = record.value.decode("utf-8", errors="replace")
                    try:
                        payload = json.loads(raw_payload)
                        if not isinstance(payload, dict):
                            raise ValueError("La charge utile doit être un objet JSON")
                        incident = runtime.handle_payload(payload)
                        print(
                            json.dumps(
                                {
                                    "component": "notification-service",
                                    "alert_id": incident["alert_id"],
                                    "status": "PROCESSED",
                                },
                                ensure_ascii=False,
                            )
                        )
                    except Exception as exc:
                        runtime.publish_dead_letter(raw_payload, str(exc))
                        print(
                            json.dumps(
                                {
                                    "component": "notification-service",
                                    "status": "DEAD_LETTER",
                                    "error": str(exc),
                                },
                                ensure_ascii=False,
                            )
                        )
            if records:
                producer.flush(timeout=10)
                consumer.commit()
    finally:
        runtime.kafka_connected = False
        consumer.close()
        producer.flush(timeout=10)
        producer.close(timeout=10)


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--print-settings",
        action="store_true",
        help="Valide et affiche la configuration non sensible puis quitte.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_arguments(argv)
    settings = Settings.load()
    if args.print_settings:
        safe = {
            **settings.__dict__,
            "smtp_password": "***" if settings.smtp_password else None,
        }
        print(json.dumps(safe, ensure_ascii=False, indent=2))
        return 0

    store = NotificationStore(settings.database_path)
    runtime = NotificationRuntime(settings, store)
    stop_event = threading.Event()
    server = ThreadingHTTPServer(
        (settings.api_host, settings.api_port),
        make_api_handler(runtime),
    )
    api_thread = threading.Thread(target=server.serve_forever, daemon=True)
    api_thread.start()

    def stop(_signum=None, _frame=None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    try:
        while not stop_event.is_set():
            try:
                consume(runtime, stop_event)
            except Exception as exc:
                runtime.kafka_connected = False
                print(
                    json.dumps(
                        {
                            "component": "notification-service",
                            "status": "KAFKA_RETRY",
                            "error": str(exc),
                        },
                        ensure_ascii=False,
                    )
                )
                stop_event.wait(3)
    finally:
        server.shutdown()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

