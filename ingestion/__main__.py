from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from pathlib import Path
from typing import cast

_DEFAULT_CONFIG = "configs/ingestion.dev.yaml"


def main() -> None:
    try:
        from dotenv import load_dotenv

        # Search upward for .env; also check sibling TradingLib repo
        _here = Path(__file__).resolve()
        _candidates = [
            _here.parent.parent / ".env",  # ingestion/.env
            _here.parent.parent.parent / "TradingLib" / ".env",  # sibling repo
        ]
        for _p in _candidates:
            if _p.exists():
                load_dotenv(_p, override=False)
    except ImportError:
        pass

    parser = argparse.ArgumentParser(description="Ingestion Service")
    sub = parser.add_subparsers(dest="command")

    serve = sub.add_parser("serve", help="Start the API server")
    serve.add_argument("--config", type=Path, default=None)
    serve.add_argument("--host", default="0.0.0.0")
    serve.add_argument("--port", type=int, default=None)
    serve.add_argument(
        "--log-level",
        default=None,
        choices=["debug", "info", "warning", "error"],
    )

    run = sub.add_parser("run", help="Run a single feed from a YAML config")
    run.add_argument("config", type=Path)
    run.add_argument("--max-events", type=int, default=None)
    run.add_argument("--state-dir", type=Path, default=None)
    run.add_argument(
        "--log-level",
        default="info",
        choices=["debug", "info", "warning", "error"],
    )

    ingest = sub.add_parser(
        "ingest",
        help="Alias for run: ingest a single feed from a YAML config",
    )
    ingest.add_argument("config", type=Path)
    ingest.add_argument("--max-events", type=int, default=None)
    ingest.add_argument("--state-dir", type=Path, default=None)
    ingest.add_argument(
        "--log-level",
        default="info",
        choices=["debug", "info", "warning", "error"],
    )

    args = parser.parse_args()

    if args.command in {"run", "ingest"}:
        logging.basicConfig(
            level=getattr(logging, args.log_level.upper()),
            format="%(asctime)s %(levelname)-8s %(name)s %(message)s",
        )
        if not args.config.exists():
            print(f"Config file not found: {args.config}", file=sys.stderr)
            sys.exit(1)
        from ingestion.cli import run_feed

        asyncio.run(run_feed(args.config, max_events=args.max_events, state_dir=args.state_dir))

    else:
        import uvicorn

        from ingestion.api.app import build_app
        from ingestion.core.loader import load_config
        from ingestion.core.logging import LogStyle, configure_logging

        config_path = getattr(args, "config", None) or Path(
            os.environ.get("INGESTION_CONFIG", _DEFAULT_CONFIG)
        )
        if not config_path.exists():
            print(f"Config file not found: {config_path}", file=sys.stderr)
            sys.exit(1)

        config = load_config(config_path)
        log_level = getattr(args, "log_level", None) or config.api.log_level
        style_env = os.environ.get("INGESTION_LOG_STYLE", "console")
        if style_env not in {"console", "json", "logfmt", "loguru"}:
            style_env = "console"
        configure_logging(
            level=log_level,
            style=cast("LogStyle", style_env),
            service="ingestion-api",
        )

        uvicorn.run(
            build_app(config),
            host=getattr(args, "host", "0.0.0.0"),
            port=getattr(args, "port", None) or config.api.port,
            log_level=log_level.lower(),
        )


if __name__ == "__main__":
    main()
