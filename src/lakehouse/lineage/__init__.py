"""OpenLineage-style event emission."""

from lakehouse.lineage.event import (
    Dataset,
    Job,
    LineageEvent,
    LineageEventType,
    emit,
)

__all__ = ["Dataset", "Job", "LineageEvent", "LineageEventType", "emit"]
