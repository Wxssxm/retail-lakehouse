"""Inline quality-gate checks executed between layers."""

from lakehouse.quality.checks import (
    GateResult,
    QualityGate,
    bronze_to_silver_gate,
    silver_to_gold_gate,
)

__all__ = ["GateResult", "QualityGate", "bronze_to_silver_gate", "silver_to_gold_gate"]
