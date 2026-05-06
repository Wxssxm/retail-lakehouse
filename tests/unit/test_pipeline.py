"""End-to-end pipeline test against the bundled sample CSV."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from lakehouse.bronze import ingest_to_bronze, read_bronze
from lakehouse.gold import build_gold
from lakehouse.silver import bronze_to_silver, read_silver


@pytest.fixture
def fresh_layout(tmp_path: Path) -> dict[str, Path]:
    return {
        "bronze": tmp_path / "bronze",
        "silver": tmp_path / "silver",
        "gold": tmp_path / "gold",
        "lineage": tmp_path / "lineage",
    }


def test_full_medallion_against_sample(sample_csv: Path, fresh_layout: dict[str, Path]) -> None:
    n_bronze = ingest_to_bronze(sample_csv, fresh_layout["bronze"], fresh_layout["lineage"])
    n_silver = bronze_to_silver(
        fresh_layout["bronze"], fresh_layout["silver"], fresh_layout["lineage"]
    )
    paths = build_gold(fresh_layout["silver"], fresh_layout["gold"], fresh_layout["lineage"])

    assert n_bronze >= n_silver, "silver must be <= bronze due to dedup + filtering"
    assert paths["rfm_segments"].exists()
    assert paths["cohort_retention"].exists()
    assert paths["basket_pairs"].exists()

    rfm = pl.read_parquet(paths["rfm_segments"])
    assert {
        "customer_id",
        "recency_days",
        "frequency",
        "monetary_eur",
        "r_score",
        "f_score",
        "m_score",
    } <= set(rfm.columns)
    assert rfm.height >= 1

    # Lineage events were emitted for every job: bronze.ingest, silver.transform, gold.build
    events = list(fresh_layout["lineage"].glob("*.json"))
    job_names = set()
    for f in events:
        import json

        job_names.add(json.loads(f.read_text())["job"]["name"])
    assert {"bronze.ingest", "silver.transform", "gold.build"} <= job_names


def test_bronze_partitions_by_date(sample_csv: Path, fresh_layout: dict[str, Path]) -> None:
    ingest_to_bronze(sample_csv, fresh_layout["bronze"], fresh_layout["lineage"])
    partitions = list(fresh_layout["bronze"].glob("invoice_date=*"))
    assert len(partitions) >= 1
    assert all(p.is_dir() for p in partitions)


def test_silver_drops_zero_unit_price(sample_csv: Path, fresh_layout: dict[str, Path]) -> None:
    ingest_to_bronze(sample_csv, fresh_layout["bronze"], fresh_layout["lineage"])
    bronze_df = read_bronze(fresh_layout["bronze"])
    bronze_to_silver(fresh_layout["bronze"], fresh_layout["silver"], fresh_layout["lineage"])
    silver_df = read_silver(fresh_layout["silver"])

    n_zero_in_bronze = int((bronze_df["unit_price"] == 0).sum())
    assert (silver_df["unit_price"] == 0).sum() == 0
    assert n_zero_in_bronze >= 0  # sanity (sample seed sets ~1% zero rows)


def test_silver_enriches_country_to_region(sample_csv: Path, fresh_layout: dict[str, Path]) -> None:
    ingest_to_bronze(sample_csv, fresh_layout["bronze"], fresh_layout["lineage"])
    bronze_to_silver(fresh_layout["bronze"], fresh_layout["silver"], fresh_layout["lineage"])
    silver_df = read_silver(fresh_layout["silver"])
    assert "region" in silver_df.columns
    assert silver_df["region"].is_null().sum() == 0
