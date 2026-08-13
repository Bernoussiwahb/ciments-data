from src.common.metrics import availability_rate, safe_specific_energy, weighted_specific_energy


def test_specific_energy_is_weighted_from_totals() -> None:
    assert weighted_specific_energy(300.0, 10.0) == 30.0
    assert safe_specific_energy(10.0, 0.0) is None


def test_availability_excludes_maintenance() -> None:
    assert availability_rate(80, 10, 10) == 0.8
    assert availability_rate(0, 0, 0) is None
