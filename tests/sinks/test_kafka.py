from __future__ import annotations

import importlib
import sys

import pytest


def _aiokafka_available() -> bool:
    try:
        import aiokafka  # noqa: F401

        return True
    except ImportError:
        return False


def test_kafka_sink_import_error_without_aiokafka() -> None:
    """KafkaSink must raise ImportError at construction if aiokafka is absent."""
    # Temporarily hide aiokafka from the module cache
    aiokafka_mod = sys.modules.pop("aiokafka", None)
    kafka_mod_name = "ingestion.sinks.kafka"
    kafka_mod = sys.modules.pop(kafka_mod_name, None)

    try:
        import ingestion.sinks.kafka as kafka_module

        importlib.reload(kafka_module)

        if kafka_module._AIOKAFKA_AVAILABLE:
            # aiokafka is installed — the ImportError path is not reachable
            pytest.skip("aiokafka is installed; ImportError path not exercisable")

        with pytest.raises(ImportError, match="aiokafka"):
            kafka_module.KafkaSink(bootstrap_servers="localhost:9092")
    finally:
        if aiokafka_mod is not None:
            sys.modules["aiokafka"] = aiokafka_mod
        if kafka_mod is not None:
            sys.modules[kafka_mod_name] = kafka_mod


@pytest.mark.skipif(not _aiokafka_available(), reason="aiokafka not installed")
async def test_kafka_sink_name() -> None:
    from ingestion.sinks.kafka import KafkaSink

    sink = KafkaSink(bootstrap_servers="localhost:9092", topic_prefix="test")
    assert sink.name == "kafka"
