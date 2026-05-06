"""Silver: clean, deduplicate, enrich (country -> region).

Typical retail-data hygiene happens here:
- Drop fully-duplicate rows
- Coerce a sensible `is_cancelled` flag (Online Retail II uses leading 'C')
- Drop or mark rows with quantity <= 0 / unit_price <= 0
- Country -> Region enrichment via a small lookup table
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
from loguru import logger

from lakehouse.bronze import read_bronze
from lakehouse.lineage import Dataset, Job, LineageEventType, emit
from lakehouse.quality import bronze_to_silver_gate

COUNTRY_TO_REGION: dict[str, str] = {
    # Western Europe
    "United Kingdom": "Western Europe",
    "France": "Western Europe",
    "Germany": "Western Europe",
    "Belgium": "Western Europe",
    "Netherlands": "Western Europe",
    "Switzerland": "Western Europe",
    "Austria": "Western Europe",
    "Ireland": "Western Europe",
    "EIRE": "Western Europe",
    "Iceland": "Western Europe",
    "Luxembourg": "Western Europe",
    # Southern Europe
    "Italy": "Southern Europe",
    "Spain": "Southern Europe",
    "Portugal": "Southern Europe",
    "Greece": "Southern Europe",
    "Malta": "Southern Europe",
    "Cyprus": "Southern Europe",
    # Northern Europe
    "Sweden": "Northern Europe",
    "Norway": "Northern Europe",
    "Denmark": "Northern Europe",
    "Finland": "Northern Europe",
    "Lithuania": "Northern Europe",
    "Channel Islands": "Northern Europe",
    # Eastern Europe
    "Poland": "Eastern Europe",
    "Czech Republic": "Eastern Europe",
    # Other
    "USA": "North America",
    "Canada": "North America",
    "Australia": "Oceania",
    "Japan": "Asia",
    "Israel": "Middle East",
    "United Arab Emirates": "Middle East",
    "Saudi Arabia": "Middle East",
    "Bahrain": "Middle East",
    "Brazil": "Latin America",
    "Singapore": "Asia",
    "Hong Kong": "Asia",
    "Lebanon": "Middle East",
    "RSA": "Africa",
    "South Africa": "Africa",
    "Unspecified": "Unknown",
    "European Community": "Other Europe",
}


class QualityGateError(Exception):
    pass


def bronze_to_silver(bronze_dir: Path, silver_dir: Path, lineage_dir: Path) -> int:
    """Read bronze, transform, write silver. Aborts if the gate fails."""
    job = Job(name="silver.transform")
    inputs = [Dataset(name=str(bronze_dir))]
    outputs = [Dataset(name=str(silver_dir))]
    emit(LineageEventType.START, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)

    try:
        df = read_bronze(bronze_dir)

        # Quality gate before we write Silver.
        gate = bronze_to_silver_gate(df)
        if not gate.passed:
            for f in gate.failures:
                logger.error("bronze->silver gate FAIL: {} ({})", f.name, f.message)
            emit(LineageEventType.FAIL, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)
            raise QualityGateError(f"{len(gate.failures)} bronze->silver gate(s) failed")

        # Cleaning.
        before = df.height
        df = df.unique()
        deduped = before - df.height

        df = df.with_columns(
            pl.col("invoice_id").cast(pl.Utf8).str.starts_with("C").alias("is_cancelled"),
            pl.col("country")
            .map_elements(lambda c: COUNTRY_TO_REGION.get(c, "Other"), return_dtype=pl.Utf8)
            .alias("region"),
        )
        df = df.filter((pl.col("quantity") > 0) & (pl.col("unit_price") > 0))
        df = df.with_columns((pl.col("quantity") * pl.col("unit_price")).round(2).alias("revenue"))

        silver_dir.mkdir(parents=True, exist_ok=True)
        out = silver_dir / "transactions.parquet"
        df.write_parquet(out, compression="zstd")
        logger.success(
            "silver: {} rows after cleaning ({} duplicates removed) -> {}",
            df.height,
            deduped,
            out,
        )
        emit(LineageEventType.COMPLETE, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)
        return df.height

    except Exception as exc:
        emit(LineageEventType.FAIL, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)
        logger.exception("silver transform failed: {}", exc)
        raise


def read_silver(silver_dir: Path) -> pl.DataFrame:
    return pl.read_parquet(silver_dir / "transactions.parquet")
