.PHONY: install test lint format typecheck clean news openapi

install:
	uv venv && uv sync --all-extras && uv pip install -e ".[dev,duckdb]"

test:
	pytest -x -q

lint:
	ruff check ingestion/ bridge/ tests/
	lint-imports

format:
	ruff format ingestion/ bridge/ tests/
	ruff check --fix ingestion/ bridge/ tests/

typecheck:
	mypy ingestion/ bridge/

news:
	.venv/bin/python -m ingestion run configs/universe_news.yaml

openapi:  ## Export HTTP API schema to docs/openapi.json (committed contract)
	.venv/bin/python scripts/export_openapi.py docs/openapi.json

clean:
	rm -rf .venv __pycache__ .pytest_cache .ruff_cache .mypy_cache
