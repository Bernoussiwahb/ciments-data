"""Construction des alertes métier à partir du flux de mesures Spark."""

from __future__ import annotations

from functools import reduce
from typing import Any


ALERT_COLUMNS = (
    "alert_id",
    "dedup_key",
    "event_timestamp",
    "detected_at",
    "site_id",
    "workshop_id",
    "equipment_id",
    "equipment_type",
    "rule_id",
    "category",
    "severity",
    "metric",
    "observed_value",
    "threshold",
    "message",
)


def thresholds_by_equipment(
    field: str,
    ratio: float,
    equipment_config: dict[str, Any],
) -> dict[str, float]:
    """Calcule un seuil par type d'équipement depuis les maxima synthétiques."""
    if not 0 < ratio <= 1:
        raise ValueError(f"Le ratio de seuil doit être dans ]0, 1], reçu: {ratio}")
    thresholds: dict[str, float] = {}
    for equipment_type, profile in equipment_config["equipment_types"].items():
        bounds = profile.get(field)
        if not isinstance(bounds, list) or len(bounds) != 2:
            raise ValueError(f"Plage {field} absente pour {equipment_type}")
        thresholds[equipment_type] = float(bounds[1]) * ratio
    return thresholds


def _mapping_expression(values: dict[str, float]):
    from pyspark.sql import functions as F

    entries = []
    for key, value in sorted(values.items()):
        entries.extend((F.lit(key), F.lit(float(value))))
    return F.element_at(F.create_map(*entries), F.col("equipment_type"))


def _alert_frame(
    source,
    *,
    condition,
    rule_id: str,
    category: str,
    severity,
    metric: str,
    observed,
    threshold,
    label: str,
):
    from pyspark.sql import functions as F

    alert_id = F.sha2(
        F.concat_ws(
            "|",
            F.coalesce(F.col("measurement_id"), F.lit("UNKNOWN")),
            F.lit(rule_id),
            F.col("partition").cast("string"),
            F.col("offset").cast("string"),
        ),
        256,
    )
    dedup_key = F.concat_ws(
        "|",
        F.coalesce(F.col("site_id"), F.lit("UNKNOWN")),
        F.coalesce(F.col("equipment_id"), F.lit("UNKNOWN")),
        F.lit(rule_id),
    )
    message = F.concat(
        F.lit(f"{label} : valeur="),
        observed.cast("string"),
        F.lit(", seuil="),
        threshold.cast("string"),
    )
    return source.where(condition & F.col("timestamp").isNotNull()).select(
        alert_id.alias("alert_id"),
        dedup_key.alias("dedup_key"),
        F.col("timestamp").alias("event_timestamp"),
        F.current_timestamp().alias("detected_at"),
        "site_id",
        "workshop_id",
        "equipment_id",
        "equipment_type",
        F.lit(rule_id).alias("rule_id"),
        F.lit(category).alias("category"),
        severity.alias("severity"),
        F.lit(metric).alias("metric"),
        observed.cast("double").alias("observed_value"),
        threshold.cast("double").alias("threshold"),
        message.alias("message"),
    )


def build_streaming_alerts(
    parsed,
    notification_config: dict[str, Any],
    equipment_config: dict[str, Any],
):
    """Retourne un DataFrame streaming contenant une ligne par règle déclenchée."""
    from pyspark.sql import functions as F

    rules = notification_config["notifications"]["rules"]
    frames = []

    alarm_rule = rules.get("alarm_count", {})
    if alarm_rule.get("enabled", False):
        threshold = F.lit(float(alarm_rule["threshold"]))
        observed = F.col("alarm_count").cast("double")
        frames.append(
            _alert_frame(
                parsed,
                condition=observed > threshold,
                rule_id=str(alarm_rule["rule_id"]),
                category=str(alarm_rule["category"]),
                severity=F.lit(str(alarm_rule["severity"])),
                metric="alarm_count",
                observed=observed,
                threshold=threshold,
                label=str(alarm_rule["label"]),
            )
        )

    for field in ("temperature_c", "vibration_mm_s"):
        rule = rules.get(field, {})
        if not rule.get("enabled", False):
            continue
        warning_values = thresholds_by_equipment(
            field,
            float(rule["warning_ratio_of_max"]),
            equipment_config,
        )
        critical_values = thresholds_by_equipment(
            field,
            float(rule["critical_ratio_of_max"]),
            equipment_config,
        )
        warning = _mapping_expression(warning_values)
        critical = _mapping_expression(critical_values)
        observed = F.col(field).cast("double")
        severity = F.when(observed >= critical, F.lit("CRITICAL")).otherwise(
            F.lit("WARNING")
        )
        threshold = F.when(observed >= critical, critical).otherwise(warning)
        frames.append(
            _alert_frame(
                parsed,
                condition=warning.isNotNull() & (observed >= warning),
                rule_id=str(rule["rule_id"]),
                category=str(rule["category"]),
                severity=severity,
                metric=field,
                observed=observed,
                threshold=threshold,
                label=str(rule["label"]),
            )
        )

    if not frames:
        raise ValueError("Au moins une règle de notification doit être activée")
    return reduce(lambda left, right: left.unionByName(right), frames).select(
        *ALERT_COLUMNS
    )

