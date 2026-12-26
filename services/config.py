"""Shared settings. Explicit process variables win over the repository's .env."""

import os
import re
from pathlib import Path

from dotenv import load_dotenv

from services.products import PRODUCTS

load_dotenv(Path(__file__).resolve().parents[1] / ".env")


def database_url() -> str:
    return os.getenv("DATABASE_URL", "")


def redis_url() -> str:
    return os.getenv("REDIS_URL", "redis://localhost:6379")


def csv_env(name: str, default: str) -> list[str]:
    return [item.strip() for item in os.getenv(name, default).split(",") if item.strip()]


def kafka_bootstrap_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def _positive_int(name: str, default: int) -> int:
    value = os.getenv(name, str(default))
    if not re.fullmatch(r"[1-9][0-9]{0,3}", value):
        raise ValueError(f"{name} must be a whole number from 1 to 9999, not {value!r}")
    return int(value)


def kafka_partitions() -> int:
    """Partitions of a new trades topic: the most workers per group that can share the work.

    Hard to raise later (docs/OPERATIONS.md), so it is higher than the number of workers.
    """
    return _positive_int("KAFKA_PARTITIONS", 8)


def worker_copies() -> int:
    """Consumer processes that run.py starts. Each has one worker of every group."""
    return _positive_int("WORKER_COPIES", 2)


def worker_name() -> str:
    """This process's fixed name in its Kafka groups. Each copy of a worker needs its own.

    Kafka gives a restarted worker its partitions back at once if it knows the name.
    """
    name = os.getenv("WORKER_NAME", "1")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", name):
        raise ValueError(f"WORKER_NAME must be up to 100 letters, digits, dots, dashes or underscores, not {name!r}")
    return name


def supported_exchanges() -> list[str]:
    return csv_env("SUPPORTED_EXCHANGES", "coinbase,kraken,bitstamp,bitfinex,demo")


def supported_products() -> list[str]:
    return csv_env("SUPPORTED_PRODUCTS", ",".join(PRODUCTS))
