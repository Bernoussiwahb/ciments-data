import pytest

from src.common.config import load_equipment_config
from src.streaming.alert_detection import thresholds_by_equipment


def test_thresholds_are_derived_from_each_equipment_profile() -> None:
    config = load_equipment_config()
    thresholds = thresholds_by_equipment("temperature_c", 0.95, config)

    assert thresholds["rotary_kiln"] == pytest.approx(1150.0 * 0.95)
    assert thresholds["conveyor"] == pytest.approx(70.0 * 0.95)
    assert set(thresholds) == set(config["equipment_types"])


def test_invalid_threshold_ratio_is_rejected() -> None:
    with pytest.raises(ValueError, match="ratio"):
        thresholds_by_equipment("temperature_c", 1.2, load_equipment_config())

