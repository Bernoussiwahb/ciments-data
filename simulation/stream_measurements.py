"""Produit dans Kafka des mesures industrielles synthétiques horodatées à l'event time."""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from simulation.generate_large_dataset import SyntheticMeasurementGenerator, build_equipment
from src.common.config import load_equipment_config, load_kafka_config
from src.common.manifest import RunManifest


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    kafka = load_kafka_config()["kafka"]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=kafka["bootstrap_servers_host"])
    parser.add_argument("--topic", default=kafka["topic"])
    parser.add_argument("--partitions", type=int, default=int(kafka["partitions"]))
    parser.add_argument("--messages", type=int, default=0, help="0 = jusqu'à Ctrl+C")
    parser.add_argument("--messages-per-second", type=float, default=20.0)
    parser.add_argument("--equipment-count", type=int, default=9)
    parser.add_argument("--site-count", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--invalid-rate", type=float, default=0.005)
    parser.add_argument("--late-event-rate", type=float, default=0.02)
    parser.add_argument("--late-by-seconds", type=int, default=900)
    parser.add_argument(
        "--event-time-step-seconds",
        type=float,
        default=0.0,
        help="Avance simulée de l'event time par message; 0 utilise l'horloge réelle.",
    )
    return parser.parse_args(argv)


def ensure_topic(bootstrap_servers: str, topic: str, partitions: int) -> None:
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers, client_id="ciments-topic-admin")
    try:
        admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def main(argv: list[str] | None = None) -> int:
    from kafka import KafkaProducer

    args = parse_arguments(argv)
    if args.messages_per_second <= 0:
        raise ValueError("messages-per-second doit être positif")
    ensure_topic(args.bootstrap_servers, args.topic, args.partitions)
    config = load_equipment_config()
    start = datetime.now(timezone.utc)
    generator = SyntheticMeasurementGenerator(
        build_equipment(args.equipment_count, args.site_count, config),
        start,
        start + timedelta(days=1),
        1,
        args.seed,
        args.invalid_rate,
        config,
    )
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        acks="all",
        linger_ms=20,
        batch_size=32768,
    )
    manifest = RunManifest(
        "stream_measurements",
        "SYNTHETIC_STREAM_GENERATOR",
        f"kafka://{args.bootstrap_servers}/{args.topic}",
        parameters=vars(args),
    )
    interval = 1.0 / args.messages_per_second
    sent = 0
    late_events = 0
    started = time.perf_counter()
    try:
        for row, _ in generator.rows(args.messages if args.messages > 0 else sys.maxsize):
            event_time = (
                start + timedelta(seconds=sent * args.event_time_step_seconds)
                if args.event_time_step_seconds > 0
                else datetime.now(timezone.utc)
            )
            if generator.rng.random() < args.late_event_rate:
                event_time -= timedelta(seconds=args.late_by_seconds)
                late_events += 1
            row["timestamp"] = event_time.isoformat().replace("+00:00", "Z")
            key = str(row.get("equipment_id") or "UNKNOWN").encode("utf-8")
            value = json.dumps(
                row, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
            producer.send(args.topic, key=key, value=value)
            sent += 1
            target = started + sent * interval
            delay = target - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        manifest.rows_written = sent
        manifest.metrics = {"late_events_sent": late_events}
        manifest.finish("FAILED", str(exc))
        manifest.write()
        raise
    finally:
        producer.flush(timeout=30)
        producer.close(timeout=30)
    elapsed = max(time.perf_counter() - started, 1e-9)
    manifest.rows_written = sent
    manifest.metrics = {
        "late_events_sent": late_events,
        "observed_messages_per_second": sent / elapsed,
    }
    manifest.finish("SUCCESS")
    path = manifest.write()
    print(json.dumps({"status": manifest.status, "messages_sent": sent, "duration_seconds": manifest.duration_seconds, "manifest": str(path)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
