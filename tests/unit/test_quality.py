"""Tests for the quality gates."""

from __future__ import annotations

import polars as pl

from lakehouse.quality import bronze_to_silver_gate, silver_to_gold_gate


def test_bronze_to_silver_passes_with_full_schema() -> None:
    df = pl.DataFrame(
        {
            "invoice_id": ["1"],
            "stock_code": ["A"],
            "description": ["x"],
            "quantity": [1],
            "invoice_date": ["2024-01-01"],
            "unit_price": [1.0],
            "customer_id": [1],
            "country": ["FR"],
        }
    )
    gate = bronze_to_silver_gate(df)
    assert gate.passed


def test_bronze_to_silver_fails_when_columns_missing() -> None:
    df = pl.DataFrame({"invoice_id": ["1"]})
    gate = bronze_to_silver_gate(df)
    assert not gate.passed
    failed_names = {f.name for f in gate.failures}
    assert "required_columns" in failed_names


def test_silver_to_gold_passes_on_clean_data(good_silver_df) -> None:
    assert silver_to_gold_gate(good_silver_df).passed


def test_silver_to_gold_flags_negatives_and_missing_region(bad_silver_df) -> None:
    gate = silver_to_gold_gate(bad_silver_df)
    failed = {f.name for f in gate.failures}
    assert "no_negative_quantity" in failed
    assert "region_enrichment" in failed


def test_silver_to_gold_flags_missing_customer_for_completed() -> None:
    df = pl.DataFrame(
        {
            "invoice_id": ["1"],
            "stock_code": ["A"],
            "description": ["x"],
            "quantity": [1],
            "invoice_date": ["2024-01-01"],
            "unit_price": [1.0],
            "customer_id": [None],
            "country": ["FR"],
            "is_cancelled": [False],
            "region": ["Western Europe"],
            "revenue": [1.0],
        }
    )
    gate = silver_to_gold_gate(df)
    failed = {f.name for f in gate.failures}
    assert "customer_id_filled_for_completed" in failed
