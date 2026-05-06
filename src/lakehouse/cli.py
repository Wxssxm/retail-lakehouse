"""Typer CLI."""

from __future__ import annotations

import typer
from rich.console import Console

from lakehouse.bronze import ingest_to_bronze
from lakehouse.config import get_settings
from lakehouse.gold import build_gold
from lakehouse.silver import bronze_to_silver

app = typer.Typer(
    name="lakehouse",
    help="Bronze/Silver/Gold lakehouse on DuckDB + Parquet for retail analytics.",
    no_args_is_help=True,
    add_completion=False,
)
console = Console()


@app.command()
def bronze() -> None:
    """Ingest source CSV into the Bronze layer (date-partitioned parquet)."""
    s = get_settings()
    n = ingest_to_bronze(s.sample_source, s.bronze_dir, s.lineage_dir)
    console.print(f"[green]bronze: {n} rows[/]")


@app.command()
def silver() -> None:
    """Promote Bronze -> Silver (cleaning + dedup + enrichment)."""
    s = get_settings()
    n = bronze_to_silver(s.bronze_dir, s.silver_dir, s.lineage_dir)
    console.print(f"[green]silver: {n} rows[/]")


@app.command()
def gold() -> None:
    """Build Gold marts from Silver (RFM, cohort, basket)."""
    s = get_settings()
    paths = build_gold(s.silver_dir, s.gold_dir, s.lineage_dir)
    for name, path in paths.items():
        console.print(f"[green]{name}[/]: {path}")


@app.command(name="all")
def cmd_all() -> None:
    """Run the entire medallion pipeline end to end."""
    bronze()
    silver()
    gold()


if __name__ == "__main__":
    app()
