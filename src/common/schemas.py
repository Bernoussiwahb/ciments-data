"""Schéma canonique des mesures synthétiques, exprimé sans inférence Spark."""

from __future__ import annotations


MEASUREMENT_FIELDS = (
    "measurement_id",
    "timestamp",
    "site_id",
    "workshop_id",
    "equipment_id",
    "equipment_type",
    "operating_state",
    "production_rate_tph",
    "production_tonnes",
    "electrical_power_kw",
    "electrical_energy_kwh",
    "specific_energy_kwh_t",
    "temperature_c",
    "pressure_bar",
    "vibration_mm_s",
    "current_ampere",
    "rotation_speed_rpm",
    "alarm_count",
    "maintenance_flag",
    "data_quality_flag",
)


def measurement_string_schema():
    """Schéma Raw/Bronze: valeurs source conservées sous forme de chaînes."""
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType([StructField(field, StringType(), True) for field in MEASUREMENT_FIELDS])


def measurement_typed_schema():
    """Schéma canonique typé utilisé pour les événements JSON streaming."""
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    doubles = {
        "production_rate_tph",
        "production_tonnes",
        "electrical_power_kw",
        "electrical_energy_kwh",
        "specific_energy_kwh_t",
        "temperature_c",
        "pressure_bar",
        "vibration_mm_s",
        "current_ampere",
        "rotation_speed_rpm",
    }
    fields = []
    for name in MEASUREMENT_FIELDS:
        data_type = StringType()
        if name == "timestamp":
            data_type = TimestampType()
        elif name in doubles:
            data_type = DoubleType()
        elif name == "alarm_count":
            data_type = IntegerType()
        elif name == "maintenance_flag":
            data_type = BooleanType()
        fields.append(StructField(name, data_type, True))
    return StructType(fields)
