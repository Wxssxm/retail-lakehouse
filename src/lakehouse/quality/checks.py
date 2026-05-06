"""Quality gates between layers — small, explicit, testable.

A gate is a list of named checks; if any fail, the layer transition aborts.
This is the same idea as the data-quality-framework project, but inline and
opinionated for this lakehouse rather than driven by a YAML contract.
"""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl


@dataclass(frozen=True)
class GateResult:
    name: str
    passed: bool
    failed_count: int
    message: str = ""


@dataclass
class QualityGate:
    name: str
    results: list[GateResult]

    @property
    def passed(self) -> bool:
        return all(r.passed for r in self.results)

    @property
    def failures(self) -> list[GateResult]:
        return [r for r in self.results if not r.passed]


# ---------- Bronze -> Silver gate -------------------------------------------


def _required_columns_present(df: pl.DataFrame, required: set[str]) -> GateResult:
    missing = sorted(required - set(df.columns))
    return GateResult(
        name="required_columns",
        passed=not missing,
        failed_count=len(missing),
        message=f"missing={missing}" if missing else "all columns present",
    )


def _no_null_invoice_id(df: pl.DataFrame) -> GateResult:
    nulls = int(df["invoice_id"].is_null().sum())
    return GateResult("no_null_invoice_id", nulls == 0, nulls)


def _no_null_stock_code(df: pl.DataFrame) -> GateResult:
    nulls = int(df["stock_code"].is_null().sum())
    return GateResult("no_null_stock_code", nulls == 0, nulls)


def _row_count_min(df: pl.DataFrame, min_rows: int = 1) -> GateResult:
    n = df.height
    return GateResult(
        "row_count_min",
        n >= min_rows,
        0 if n >= min_rows else 1,
        message=f"n={n}, min={min_rows}",
    )


BRONZE_REQUIRED: set[str] = {
    "invoice_id",
    "stock_code",
    "description",
    "quantity",
    "invoice_date",
    "unit_price",
    "customer_id",
    "country",
}


def bronze_to_silver_gate(df: pl.DataFrame) -> QualityGate:
    return QualityGate(
        name="bronze_to_silver",
        results=[
            _required_columns_present(df, BRONZE_REQUIRED),
            (
                _no_null_invoice_id(df)
                if "invoice_id" in df.columns
                else GateResult("no_null_invoice_id", False, 0, "column missing")
            ),
            (
                _no_null_stock_code(df)
                if "stock_code" in df.columns
                else GateResult("no_null_stock_code", False, 0, "column missing")
            ),
            _row_count_min(df),
        ],
    )


# ---------- Silver -> Gold gate ---------------------------------------------


def _no_negative_quantity(df: pl.DataFrame) -> GateResult:
    negatives = int((df["quantity"] < 0).sum()) if "quantity" in df.columns else 0
    return GateResult("no_negative_quantity", negatives == 0, negatives)


def _no_zero_unit_price(df: pl.DataFrame) -> GateResult:
    zeros = int((df["unit_price"] == 0).sum()) if "unit_price" in df.columns else 0
    return GateResult("no_zero_unit_price", zeros == 0, zeros)


def _customer_id_filled_for_completed(df: pl.DataFrame) -> GateResult:
    """In the Silver layer, every non-cancelled invoice should have a customer_id."""
    if not {"customer_id", "is_cancelled"}.issubset(df.columns):
        return GateResult("customer_id_filled", False, 0, "columns missing")
    n_missing = int(
        df.filter(~pl.col("is_cancelled")).select(pl.col("customer_id").is_null().sum()).item()
    )
    return GateResult("customer_id_filled_for_completed", n_missing == 0, n_missing)


def _has_region_enrichment(df: pl.DataFrame) -> GateResult:
    if "region" not in df.columns:
        return GateResult("region_enrichment", False, 0, "column missing")
    nulls = int(df["region"].is_null().sum())
    return GateResult("region_enrichment", nulls == 0, nulls)


def silver_to_gold_gate(df: pl.DataFrame) -> QualityGate:
    return QualityGate(
        name="silver_to_gold",
        results=[
            _no_negative_quantity(df),
            _no_zero_unit_price(df),
            _customer_id_filled_for_completed(df),
            _has_region_enrichment(df),
            _row_count_min(df),
        ],
    )
