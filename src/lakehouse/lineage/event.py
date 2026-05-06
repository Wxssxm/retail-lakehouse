"""Light-weight OpenLineage-style event emitter.

This is not a full OpenLineage client — those exist (`openlineage-python`) and
ship Marquez integrations. We emit a JSON file per event into `data/lineage/`
that any OpenLineage-compatible aggregator can ingest. The shape of the
JSON intentionally matches the OpenLineage v1 spec so downstream tools
(Marquez, DataHub) can consume it as-is.

Spec: https://openlineage.io/docs/spec/run-cycle
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

PRODUCER = "retail-lakehouse/0.1.0"


class LineageEventType(StrEnum):
    START = "START"
    COMPLETE = "COMPLETE"
    FAIL = "FAIL"


@dataclass
class Job:
    name: str
    namespace: str = "retail-lakehouse"


@dataclass
class Dataset:
    name: str
    namespace: str = "retail-lakehouse"
    facets: dict = field(default_factory=dict)


@dataclass
class LineageEvent:
    event_type: LineageEventType
    event_time: str
    run: dict
    job: Job
    inputs: list[Dataset]
    outputs: list[Dataset]
    producer: str = PRODUCER

    def to_dict(self) -> dict:
        return {
            "eventType": str(self.event_type),
            "eventTime": self.event_time,
            "run": self.run,
            "job": asdict(self.job),
            "inputs": [asdict(d) for d in self.inputs],
            "outputs": [asdict(d) for d in self.outputs],
            "producer": self.producer,
        }


def emit(
    event_type: LineageEventType,
    job: Job,
    *,
    run_id: str | None = None,
    inputs: list[Dataset] | None = None,
    outputs: list[Dataset] | None = None,
    out_dir: Path,
) -> Path:
    """Write one lineage event as JSON. Returns the file path."""
    out_dir.mkdir(parents=True, exist_ok=True)
    rid = run_id or str(uuid.uuid4())
    event = LineageEvent(
        event_type=event_type,
        event_time=datetime.now(tz=UTC).isoformat(),
        run={"runId": rid},
        job=job,
        inputs=inputs or [],
        outputs=outputs or [],
    )
    file_path = out_dir / f"{event.event_time.replace(':', '-')}_{job.name}_{event_type}.json"
    file_path.write_text(json.dumps(event.to_dict(), indent=2))
    return file_path
