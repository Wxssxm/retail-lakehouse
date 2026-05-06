"""Bronze: read source CSV, write date-partitioned Parquet.

The Bronze layer is the raw landing zone. We do almost nothing here:
parse the CSV, normalise column names, and partition by `invoice_date` so
downstream Silver can prune partitions on date ranges.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
from loguru import logger

from lakehouse.lineage import Dataset, Job, LineageEventType, emit

# Mapping from typical Online Retail II column names to our canonical schema.
SOURCE_TO_CANONICAL: dict[str, str] = {
    "InvoiceNo": "invoice_id",
    "Invoice": "invoice_id",
    "StockCode": "stock_code",
    "Description": "description",
    "Quantity": "quantity",
    "InvoiceDate": "invoice_date",
    "UnitPrice": "unit_price",
    "Price": "unit_price",
    "CustomerID": "customer_id",
    "Customer ID": "customer_id",
    "Country": "country",
    # Tolerate already-canonical CSVs:
    "invoice_id": "invoice_id",
    "stock_code": "stock_code",
    "description": "description",
    "quantity": "quantity",
    "invoice_date": "invoice_date",
    "unit_price": "unit_price",
    "customer_id": "customer_id",
    "country": "country",
}


def _normalise_columns(df: pl.DataFrame) -> pl.DataFrame:
    rename = {c: SOURCE_TO_CANONICAL[c] for c in df.columns if c in SOURCE_TO_CANONICAL}
    df = df.rename(rename)
    missing = {"invoice_id", "stock_code", "invoice_date", "quantity"} - set(df.columns)
    if missing:
        raise ValueError(f"source CSV missing required columns after rename: {missing}")
    return df


def ingest_to_bronze(source: Path, bronze_dir: Path, lineage_dir: Path) -> int:
    """Read source CSV, write date-partitioned parquet under bronze_dir.

    Returns the number of rows written.
    """
    job = Job(name="bronze.ingest")
    inputs = [Dataset(name=str(source))]
    outputs = [Dataset(name=str(bronze_dir))]
    emit(LineageEventType.START, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)

    try:
        df = pl.read_csv(source, try_parse_dates=True)
        df = _normalise_columns(df)
        df = df.with_columns(pl.col("invoice_date").dt.date().alias("partition_date"))

        bronze_dir.mkdir(parents=True, exist_ok=True)
        partition_dates = df["partition_date"].unique().to_list()
        for d in partition_dates:
            sub = df.filter(pl.col("partition_date") == d)
            target = bronze_dir / f"invoice_date={d.isoformat()}"
            target.mkdir(parents=True, exist_ok=True)
            sub.drop("partition_date").write_parquet(target / "part-0.parquet", compression="zstd")

        logger.success(
            "bronze: wrote {} rows across {} date partitions to {}",
            df.height,
            len(partition_dates),
            bronze_dir,
        )
        emit(LineageEventType.COMPLETE, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)
        return df.height

    except Exception as exc:
        emit(LineageEventType.FAIL, job, inputs=inputs, outputs=outputs, out_dir=lineage_dir)
        logger.exception("bronze ingest failed: {}", exc)
        raise


def read_bronze(bronze_dir: Path) -> pl.DataFrame:
    """Read all bronze partitions back into one DataFrame."""
    files = list(bronze_dir.rglob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"no bronze parquet files in {bronze_dir}")
    return pl.concat([pl.read_parquet(f) for f in files])
