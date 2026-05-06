"""Pytest fixtures."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_CSV = REPO_ROOT / "data" / "sample" / "online_retail_sample.csv"


@pytest.fixture(scope="session")
def sample_csv() -> Path:
    if not SAMPLE_CSV.exists():
        pytest.skip(f"sample CSV missing — run scripts/generate_sample.py first ({SAMPLE_CSV})")
    return SAMPLE_CSV


@pytest.fixture
def good_silver_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "invoice_id": ["500001", "500002", "500003"],
            "stock_code": ["A", "B", "C"],
            "description": ["x", "y", "z"],
            "quantity": [1, 2, 3],
            "invoice_date": ["2024-01-01", "2024-01-02", "2024-01-03"],
            "unit_price": [1.0, 2.0, 3.0],
            "customer_id": [12001, 12002, 12003],
            "country": ["France", "Germany", "United Kingdom"],
            "is_cancelled": [False, False, False],
            "region": ["Western Europe", "Western Europe", "Western Europe"],
            "revenue": [1.0, 4.0, 9.0],
        }
    )


@pytest.fixture
def bad_silver_df(good_silver_df: pl.DataFrame) -> pl.DataFrame:
    return good_silver_df.with_columns(
        pl.Series("quantity", [-1, 2, 3]),
        pl.Series("region", [None, "Western Europe", "Western Europe"]),
    )
