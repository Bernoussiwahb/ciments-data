import json

from src.common.manifest import RunManifest


def test_manifest_uses_observed_values(tmp_path) -> None:
    manifest = RunManifest("test", "input", "output", parameters={"seed": 42})
    manifest.rows_read = 3
    manifest.rows_written = 2
    manifest.rows_rejected = 1
    manifest.finish("SUCCESS")
    path = manifest.write(tmp_path)
    stored = json.loads(path.read_text(encoding="utf-8"))
    assert stored["rows_read"] == 3
    assert stored["rows_written"] == 2
    assert stored["rows_rejected"] == 1
    assert stored["duration_seconds"] >= 0
    assert stored["status"] == "SUCCESS"
