"""Publie une alerte synthétique déterministe pour tester la chaîne de notification."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.config import load_kafka_config


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    kafka = load_kafka_config()["kafka"]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=kafka["bootstrap_servers_host"],
    )
    parser.add_argument("--topic", default=kafka["alerts_topic"])
    parser.add_argument("--site-id", default="SITE_01")
    parser.add_argument("--workshop-id", default="CLINKER")
    parser.add_argument("--equipment-id", default="KILN_001")
    parser.add_argument("--equipment-type", default="rotary_kiln")
    parser.add_argument("--rule-id", default="DEMO-HIGH-TEMPERATURE")
    parser.add_argument(
        "--severity",
        choices=("INFO", "WARNING", "CRITICAL"),
        default="CRITICAL",
    )
    parser.add_argument("--metric", default="temperature_c")
    parser.add_argument("--observed-value", type=float, default=1145.0)
    parser.add_argument("--threshold", type=float, default=1138.5)
    return parser.parse_args(argv)


def ensure_topic(bootstrap_servers: str, topic: str) -> None:
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id="notification-demo-topic-admin",
    )
    try:
        admin.create_topics(
            [NewTopic(topic, num_partitions=3, replication_factor=1)]
        )
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def main(argv: list[str] | None = None) -> int:
    from kafka import KafkaProducer

    args = parse_arguments(argv)
    ensure_topic(args.bootstrap_servers, args.topic)
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    alert_id = uuid4().hex
    payload = {
        "alert_id": alert_id,
        "dedup_key": f"{args.site_id}|{args.equipment_id}|{args.rule_id}",
        "event_timestamp": now,
        "detected_at": now,
        "site_id": args.site_id,
        "workshop_id": args.workshop_id,
        "equipment_id": args.equipment_id,
        "equipment_type": args.equipment_type,
        "rule_id": args.rule_id,
        "category": "DEMO",
        "severity": args.severity,
        "metric": args.metric,
        "observed_value": args.observed_value,
        "threshold": args.threshold,
        "message": (
            f"Alerte synthétique de démonstration : {args.metric}="
            f"{args.observed_value}, seuil={args.threshold}"
        ),
    }
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        acks="all",
    )
    try:
        producer.send(
            args.topic,
            key=args.equipment_id.encode("utf-8"),
            value=json.dumps(
                payload,
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8"),
        ).get(timeout=30)
        producer.flush(timeout=30)
    finally:
        producer.close(timeout=30)
    print(
        json.dumps(
            {
                "status": "SUCCESS",
                "topic": args.topic,
                "alert_id": alert_id,
                "payload": payload,
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
