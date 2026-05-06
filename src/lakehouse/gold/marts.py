"""Gold layer: build RFM segments, cohort retention, and basket pairs.

We use DuckDB on the Silver parquet — no copies, no warehouse. Each Gold
asset is a Parquet file under data/gold/.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import duckdb
from loguru import logger

from lakehouse.lineage import Dataset, Job, LineageEventType, emit
from lakehouse.quality import silver_to_gold_gate
from lakehouse.silver import read_silver


class QualityGateError(Exception):
    pass


def _build_rfm(con: duckdb.DuckDBPyConnection, silver_path: Path, gold_dir: Path) -> Path:
    out = gold_dir / "rfm_segments.parquet"
    snapshot = datetime.now(tz=UTC).date().isoformat()
    con.execute(f"""
        COPY (
            WITH per_customer AS (
                SELECT
                    customer_id,
                    DATE '{snapshot}' - MAX(invoice_date)::DATE AS recency_days,
                    COUNT(DISTINCT invoice_id) AS frequency,
                    ROUND(SUM(revenue), 2) AS monetary_eur
                FROM read_parquet('{silver_path}')
                WHERE customer_id IS NOT NULL AND NOT is_cancelled
                GROUP BY customer_id
            )
            SELECT
                customer_id,
                recency_days,
                frequency,
                monetary_eur,
                NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
                NTILE(5) OVER (ORDER BY frequency)        AS f_score,
                NTILE(5) OVER (ORDER BY monetary_eur)     AS m_score
            FROM per_customer
        ) TO '{out}' (FORMAT 'parquet', COMPRESSION 'zstd')
        """)
    return out


def _build_cohort_retention(
    con: duckdb.DuckDBPyConnection, silver_path: Path, gold_dir: Path
) -> Path:
    out = gold_dir / "cohort_retention.parquet"
    con.execute(f"""
        COPY (
            WITH first_purchase AS (
                SELECT customer_id,
                       DATE_TRUNC('month', MIN(invoice_date))::DATE AS cohort_month
                FROM read_parquet('{silver_path}')
                WHERE customer_id IS NOT NULL AND NOT is_cancelled
                GROUP BY customer_id
            ),
            tx AS (
                SELECT
                    f.cohort_month,
                    DATE_TRUNC('month', t.invoice_date)::DATE AS active_month,
                    t.customer_id
                FROM read_parquet('{silver_path}') t
                JOIN first_purchase f USING (customer_id)
                WHERE NOT t.is_cancelled
            )
            SELECT
                cohort_month,
                active_month,
                COUNT(DISTINCT customer_id) AS active_customers,
                date_diff('month', cohort_month, active_month) AS months_since_signup
            FROM tx
            GROUP BY cohort_month, active_month
            ORDER BY cohort_month, active_month
        ) TO '{out}' (FORMAT 'parquet', COMPRESSION 'zstd')
        """)
    return out


def _build_basket_pairs(con: duckdb.DuckDBPyConnection, silver_path: Path, gold_dir: Path) -> Path:
    out = gold_dir / "basket_pairs.parquet"
    con.execute(f"""
        COPY (
            WITH lines AS (
                SELECT invoice_id, stock_code
                FROM read_parquet('{silver_path}')
                WHERE NOT is_cancelled
                GROUP BY invoice_id, stock_code
            )
            SELECT
                a.stock_code AS product_a,
                b.stock_code AS product_b,
                COUNT(*) AS co_occurrence
            FROM lines a
            JOIN lines b USING (invoice_id)
            WHERE a.stock_code < b.stock_code
            GROUP BY a.stock_code, b.stock_code
            HAVING COUNT(*) >= 2
            ORDER BY co_occurrence DESC
            LIMIT 100
        ) TO '{out}' (FORMAT 'parquet', COMPRESSION 'zstd')
        """)
    return out


def build_gold(silver_dir: Path, gold_dir: Path, lineage_dir: Path) -> dict[str, Path]:
    """Run the silver->gold quality gate, then build all 3 marts."""
    job = Job(name="gold.build")
    inputs = [Dataset(name=str(silver_dir))]
    outputs = [Dataset(name=str(gold_dir))]
    emit(LineageEventType.START, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)

    try:
        df = read_silver(silver_dir)
        gate = silver_to_gold_gate(df)
        if not gate.passed:
            for f in gate.failures:
                logger.error("silver->gold gate FAIL: {} ({})", f.name, f.message)
            emit(LineageEventType.FAIL, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)
            raise QualityGateError(f"{len(gate.failures)} silver->gold gate(s) failed")

        gold_dir.mkdir(parents=True, exist_ok=True)
        silver_path = silver_dir / "transactions.parquet"
        with duckdb.connect(":memory:") as con:
            paths = {
                "rfm_segments": _build_rfm(con, silver_path, gold_dir),
                "cohort_retention": _build_cohort_retention(con, silver_path, gold_dir),
                "basket_pairs": _build_basket_pairs(con, silver_path, gold_dir),
            }

        for name, path in paths.items():
            logger.success("gold: built {} -> {}", name, path)
        emit(LineageEventType.COMPLETE, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)
        return paths

    except Exception as exc:
        emit(LineageEventType.FAIL, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)
        logger.exception("gold build failed: {}", exc)
        raise
