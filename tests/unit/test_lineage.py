"""Tests for the lineage event emitter."""

from __future__ import annotations

import json
from pathlib import Path

from lakehouse.lineage import Dataset, Job, LineageEventType, emit


def test_emit_writes_json_event(tmp_path: Path) -> None:
    job = Job(name="test.job")
    out = emit(
        LineageEventType.START,
        job,
        run_id="abc-123",
        inputs=[Dataset(name="s3://in")],
        outputs=[Dataset(name="s3://out")],
        out_dir=tmp_path,
    )

    assert out.exists()
    payload = json.loads(out.read_text())
    assert payload["eventType"] == "START"
    assert payload["run"]["runId"] == "abc-123"
    assert payload["job"]["name"] == "test.job"
    assert payload["inputs"][0]["name"] == "s3://in"
    assert payload["outputs"][0]["name"] == "s3://out"
    assert payload["producer"].startswith("retail-lakehouse")


def test_emit_creates_out_dir(tmp_path: Path) -> None:
    nested = tmp_path / "nested" / "lineage"
    emit(LineageEventType.COMPLETE, Job(name="t"), out_dir=nested)
    assert nested.exists()
    assert any(nested.iterdir())


def test_emit_run_id_defaults_to_uuid(tmp_path: Path) -> None:
    out = emit(LineageEventType.COMPLETE, Job(name="t"), out_dir=tmp_path)
    payload = json.loads(out.read_text())
    assert len(payload["run"]["runId"]) == 36  # UUID v4 length
