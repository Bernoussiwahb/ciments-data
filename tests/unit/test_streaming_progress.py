from src.streaming.process_measurements_stream import source_rows_read


def test_source_rows_use_bronze_instead_of_alert_union() -> None:
    metrics = {
        "streaming_bronze": {"num_input_rows": 300},
        "streaming_metrics": {"num_input_rows": 300},
        "streaming_alerts": {"num_input_rows": 900},
    }

    assert source_rows_read(metrics) == 300


def test_source_rows_default_to_zero_without_completed_bronze_batch() -> None:
    assert source_rows_read({"streaming_alerts": {"num_input_rows": 12}}) == 0
