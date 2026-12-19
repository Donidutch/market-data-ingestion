"""Export the HTTP API's OpenAPI schema to a JSON file.

Usage: python scripts/export_openapi.py [output_path]

The committed copy at docs/openapi.json is the contract consumers (TradingLib)
code against; CI fails if it drifts from the live app. Regenerate with
``make openapi`` after any route change.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from ingestion.api.app import build_app
from ingestion.core.models import IngestionConfig


def main() -> None:
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("docs/openapi.json")
    app = build_app(IngestionConfig())
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(app.openapi(), indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
