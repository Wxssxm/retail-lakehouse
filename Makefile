.PHONY: help install run bronze silver gold all test lint format clean notebook

help:
	@echo "Available targets:"
	@echo "  install     Create venv + install dev deps"
	@echo "  bronze      Land source -> data/bronze/ (parquet by invoice_date)"
	@echo "  silver      data/bronze -> data/silver/ with cleaning + enrichment"
	@echo "  gold        data/silver -> data/gold/ with RFM, cohort, basket marts"
	@echo "  all         bronze + silver + gold (full medallion pipeline)"
	@echo "  notebook    Launch the demo Jupyter notebook"
	@echo "  test        pytest with coverage"
	@echo "  lint        ruff + black checks"
	@echo "  format      Auto-fix lint and format"
	@echo "  clean       Remove venv, caches, and derived data"

install:
	uv venv --python 3.11
	uv pip install -e ".[dev]"

bronze:
	uv run lakehouse bronze

silver:
	uv run lakehouse silver

gold:
	uv run lakehouse gold

all:
	uv run lakehouse all

notebook:
	uv run jupyter notebook notebooks/medallion_demo.ipynb

test:
	uv run pytest --cov=src/lakehouse --cov-report=term-missing --cov-fail-under=70

lint:
	uv run ruff check .
	uv run black --check .

format:
	uv run ruff check --fix .
	uv run black .

clean:
	rm -rf .venv __pycache__ .pytest_cache .ruff_cache .coverage htmlcov dist build
	rm -rf data/bronze data/silver data/gold data/lineage
	find . -type d -name __pycache__ -exec rm -rf {} +
