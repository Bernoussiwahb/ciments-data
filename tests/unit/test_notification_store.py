from src.notifications.store import NotificationStore, normalise_alert


def alert(
    alert_id: str = "alert-1",
    *,
    severity: str = "WARNING",
    observed_value: float = 95.0,
) -> dict:
    return normalise_alert(
        {
            "alert_id": alert_id,
            "dedup_key": "SITE_01|EQ_001|ALERT-HIGH-TEMPERATURE",
            "event_timestamp": "2026-09-08T10:00:00Z",
            "detected_at": "2026-09-08T10:00:01Z",
            "site_id": "SITE_01",
            "workshop_id": "CLINKER",
            "equipment_id": "EQ_001",
            "equipment_type": "rotary_kiln",
            "rule_id": "ALERT-HIGH-TEMPERATURE",
            "category": "PROCESS",
            "severity": severity,
            "metric": "temperature_c",
            "observed_value": observed_value,
            "threshold": 90.0,
            "message": "Température élevée",
        }
    )


def test_new_alert_is_persisted_and_notifiable() -> None:
    store = NotificationStore(":memory:")

    incident, should_notify = store.ingest(
        alert(),
        600,
        received_at="2026-09-08T10:00:02Z",
    )

    assert should_notify is True
    assert incident["status"] == "OPEN"
    assert incident["occurrence_count"] == 1
    assert store.stats()["open"] == 1


def test_exact_kafka_replay_is_idempotent() -> None:
    store = NotificationStore(":memory:")
    store.ingest(alert(), 600, received_at="2026-09-08T10:00:02Z")

    incident, should_notify = store.ingest(
        alert(),
        600,
        received_at="2026-09-08T10:00:03Z",
    )

    assert should_notify is False
    assert incident["occurrence_count"] == 1
    assert len(store.list_notifications()) == 1


def test_repeated_rule_is_grouped_during_cooldown() -> None:
    store = NotificationStore(":memory:")
    store.ingest(alert(), 600, received_at="2026-09-08T10:00:02Z")

    incident, should_notify = store.ingest(
        alert("alert-2", observed_value=96.0),
        600,
        received_at="2026-09-08T10:05:00Z",
    )

    assert should_notify is False
    assert incident["alert_id"] == "alert-1"
    assert incident["occurrence_count"] == 2
    assert incident["observed_value"] == 96.0


def test_severity_escalation_sends_a_new_notification() -> None:
    store = NotificationStore(":memory:")
    store.ingest(alert(), 600, received_at="2026-09-08T10:00:02Z")

    incident, should_notify = store.ingest(
        alert("alert-2", severity="CRITICAL", observed_value=99.0),
        600,
        received_at="2026-09-08T10:05:00Z",
    )

    assert should_notify is True
    assert incident["severity"] == "CRITICAL"
    assert incident["occurrence_count"] == 2


def test_acknowledged_incident_does_not_absorb_a_new_alert() -> None:
    store = NotificationStore(":memory:")
    first, _ = store.ingest(
        alert(),
        600,
        received_at="2026-09-08T10:00:02Z",
    )
    store.set_status(first["alert_id"], "ACKNOWLEDGED")

    second, should_notify = store.ingest(
        alert("alert-2"),
        600,
        received_at="2026-09-08T10:05:00Z",
    )

    assert should_notify is True
    assert second["alert_id"] == "alert-2"
    assert len(store.list_notifications()) == 2
