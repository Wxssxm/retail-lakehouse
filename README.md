# Retail Lakehouse

> Bronze / Silver / Gold lakehouse on DuckDB + Parquet for retail analytics, with **quality gates** between every layer transition and **OpenLineage** event emission for downstream observability.

[![CI](https://github.com/wxssxm/retail-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/wxssxm/retail-lakehouse/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue)](https://www.python.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.x-FFCD00?logo=duckdb)](https://duckdb.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A complete medallion-architecture pipeline for an Online-Retail-II-style dataset:
- **Bronze** = raw, untouched, partitioned by date
- **Silver** = cleaned, deduped, enriched
- **Gold** = business-ready marts (RFM, cohort retention, basket pairs)

Every layer transition is gated by an explicit quality contract that aborts the pipeline if it fails — and every job emits OpenLineage-spec-shaped events so a downstream Marquez or DataHub can reconstruct the dataset graph automatically.

## Architecture

```mermaid
flowchart LR
    subgraph source[" "]
        A[CSV<br/>Online Retail II shape]
    end

    subgraph bronze["Bronze (parquet, partitioned by invoice_date)"]
        B[bronze.ingest]
    end

    subgraph silver["Silver (parquet, single file)"]
        C[silver.transform]
    end

    subgraph gold["Gold (3 DuckDB-built parquet marts)"]
        G1[rfm_segments]
        G2[cohort_retention]
        G3[basket_pairs]
    end

    A -->|read_csv + normalise schema| B
    B -->|bronze_to_silver_gate| C
    C -->|silver_to_gold_gate| G1
    C -->|silver_to_gold_gate| G2
    C -->|silver_to_gold_gate| G3

    B -. lineage .-> L[(data/lineage/<br/>OpenLineage events)]
    C -. lineage .-> L
    G1 -. lineage .-> L
    G2 -. lineage .-> L
    G3 -. lineage .-> L

    style A fill:#FAF3E0
    style bronze fill:#CD7F32,color:#fff
    style silver fill:#C0C0C0
    style gold fill:#FFD700
    style L fill:#E8F4F8
```

## Stack

| Layer | Technology |
| --- | --- |
| Engine | [DuckDB](https://duckdb.org) for Gold SQL marts |
| DataFrame | [Polars](https://pola.rs) 1.10+ for Bronze/Silver |
| Storage | Parquet (zstd) on the local filesystem |
| Lineage | OpenLineage spec — JSON events into `data/lineage/` |
| Quality | Inline check functions, gate-aborts on failure |
| Config | [pydantic-settings](https://docs.pydantic.dev/) |
| CLI | [Typer](https://typer.tiangolo.com) + [Rich](https://rich.readthedocs.io) |
| Tests | pytest, 76 % coverage |

## Quickstart

```bash
git clone https://github.com/wxssxm/retail-lakehouse.git
cd retail-lakehouse
cp .env.example .env

make install                                  # uv venv + deps
uv run python scripts/generate_sample.py      # writes data/sample/online_retail_sample.csv

make all                                      # bronze + silver + gold
ls data/bronze/                               # date-partitioned parquet
ls data/silver/                               # transactions.parquet
ls data/gold/                                 # rfm_segments.parquet, cohort_retention.parquet, basket_pairs.parquet
ls data/lineage/                              # OpenLineage events (one per job per phase)
```

A full sample run produces 623 Bronze rows → 592 Silver rows (after dedup + filtering) → 3 Gold marts in well under a second on a laptop.

## Layers in detail

### Bronze — `lakehouse.bronze.ingest`

```python
ingest_to_bronze(source: Path, bronze_dir: Path, lineage_dir: Path) -> int
```

- Reads the source CSV with Polars
- Normalises column names from common Online-Retail-II variants
  (`InvoiceNo`, `Invoice`, `Customer ID` → `invoice_id`, `customer_id`, …)
- Writes one Parquet file per `invoice_date` partition
- Emits `START` / `COMPLETE` / `FAIL` lineage events under the job `bronze.ingest`

### Silver — `lakehouse.silver.transform`

```python
bronze_to_silver(bronze_dir: Path, silver_dir: Path, lineage_dir: Path) -> int
```

- Reads every Bronze parquet partition
- **Runs `bronze_to_silver_gate(df)`** — aborts with `QualityGateError` if any check fails
- Removes exact-duplicate rows
- Adds `is_cancelled` (leading-C heuristic on `invoice_id`)
- Country → Region enrichment (~30-country lookup, falls back to `"Other"`)
- Filters out rows with `quantity <= 0` or `unit_price <= 0`
- Computes `revenue = quantity * unit_price`

### Gold — `lakehouse.gold.marts`

```python
build_gold(silver_dir: Path, gold_dir: Path, lineage_dir: Path) -> dict[str, Path]
```

Three DuckDB-SQL marts, each written as a separate Parquet file:

| Mart | What it is |
| --- | --- |
| `rfm_segments` | One row per customer with `recency_days`, `frequency`, `monetary_eur`, plus 1-5 NTILE scores for R, F, M |
| `cohort_retention` | (cohort_month × active_month) with the count of distinct customers — drop into a heatmap for the classic retention curve |
| `basket_pairs` | Top 100 product pairs by co-occurrence in the same invoice — input for any naive market-basket recommender |

## Quality gates

Gates are explicit functions, not configuration. Each returns a `QualityGate` with named `GateResult`s that get logged. The pipeline raises and refuses to write the next layer if any gate fails — there is no silent corruption.

```python
# lakehouse.quality.checks

bronze_to_silver_gate(df) checks:
  - required_columns: BRONZE_REQUIRED set is fully present
  - no_null_invoice_id
  - no_null_stock_code
  - row_count_min (>= 1)

silver_to_gold_gate(df) checks:
  - no_negative_quantity
  - no_zero_unit_price
  - customer_id_filled_for_completed (non-cancelled invoices must have a customer)
  - region_enrichment (country → region mapping populated)
  - row_count_min
```

Adding a new check is mechanical: write a `def _foo(df) -> GateResult`, append it to the gate's `results=[...]`, write a unit test.

## OpenLineage events

Every job emits three events: one on `START`, one on either `COMPLETE` or `FAIL`. Events follow the [OpenLineage v1 spec](https://openlineage.io/docs/spec/run-cycle):

```json
{
  "eventType": "COMPLETE",
  "eventTime": "2026-05-06T10:15:22+00:00",
  "run": { "runId": "9f1a..." },
  "job": { "name": "silver.transform", "namespace": "retail-lakehouse" },
  "inputs":  [ { "name": "data/bronze", "namespace": "retail-lakehouse", "facets": {} } ],
  "outputs": [ { "name": "data/silver", "namespace": "retail-lakehouse", "facets": {} } ],
  "producer": "retail-lakehouse/0.1.0"
}
```

Drop `data/lineage/*.json` into a Marquez instance and the dataset graph rebuilds itself. The CI even asserts that lineage events are emitted on every run.

## CLI

```bash
lakehouse --help                  # see all subcommands
lakehouse bronze                  # CSV  -> data/bronze/
lakehouse silver                  # data/bronze -> data/silver/
lakehouse gold                    # data/silver -> data/gold/
lakehouse all                     # bronze + silver + gold
```

## Project layout

```
retail-lakehouse/
├── src/lakehouse/
│   ├── bronze/         # ingest_to_bronze + read_bronze
│   ├── silver/         # bronze_to_silver + COUNTRY_TO_REGION
│   ├── gold/           # RFM, cohort, basket via DuckDB SQL
│   ├── quality/        # GateResult, QualityGate, gate functions
│   ├── lineage/        # OpenLineage event emitter
│   ├── config.py
│   └── cli.py
├── data/sample/        # bundled CSV (200 invoices, ~620 lines)
├── scripts/generate_sample.py    # reproducible sample generator
├── tests/unit/         # 12 tests covering every layer + gates + lineage
├── pyproject.toml
└── README.md
```

## Testing

```bash
make test                # 12 tests, 76 % coverage, 70 % CI gate
uv run pytest -v
```

| Suite | What it covers |
| --- | --- |
| `test_quality` | Each gate fires on every kind of violation; passes on clean DataFrames |
| `test_lineage` | Event JSON shape, default UUID run id, output dir creation |
| `test_pipeline` | Full end-to-end medallion against the bundled sample, partition layout, dedup, region enrichment, lineage events were emitted for every job |

## Reliability touches

- **Gates abort, not warn** — a failed gate raises `QualityGateError`, leaving Silver/Gold un-written. There is no half-built layer to undo.
- **Idempotent layers** — re-running each layer overwrites its own outputs deterministically; no cleanup step needed.
- **Lineage on failure too** — a failing Silver run still emits a `FAIL` event so observability tools see the broken transition rather than a missing job.
- **Source schema tolerance** — Bronze accepts both the original Online Retail II names (`InvoiceNo`, `CustomerID`) and pre-normalised lower-case names without configuration.
- **Sample committed but layer outputs gitignored** — `data/sample/` is in the repo so CI runs end-to-end without external dependencies; `data/{bronze,silver,gold,lineage}/` are derived and gitignored.

## Roadmap

- [ ] Marquez compose service in `docker-compose.yml` for live lineage UI
- [ ] dbt-duckdb take-over of the Gold layer (parametric incremental marts)
- [ ] S3-backed Parquet (DuckDB does this natively, the configuration is the only delta)
- [ ] Time-travel via Iceberg / Delta on the Silver layer
- [ ] Streaming variant (Kafka topic → Bronze CDC → micro-batch Silver)

## License

MIT — see [LICENSE](LICENSE).

## Author

**Wassim Fayala** — Data Engineer apprenti @ La Forge (Paris)

[LinkedIn](https://www.linkedin.com/in/wassim-fayala/) · wassimfayala2@gmail.com
