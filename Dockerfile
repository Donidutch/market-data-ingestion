FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml ./
COPY ingestion ./ingestion
RUN pip install --no-cache-dir ".[duckdb]"
COPY configs ./configs
COPY bridge ./bridge
COPY migrations ./migrations

EXPOSE 8001
# Multi-feed alt-data service: starts all feeds + DuckDB sink + /health endpoint
CMD ["ingest", "serve", "--config", "configs/alt_data_service.yaml"]
