"""Shared settings. Explicit process variables win over the repository's .env."""

import os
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


def supported_exchanges() -> list[str]:
    return csv_env("SUPPORTED_EXCHANGES", "coinbase,kraken,bitstamp,bitfinex,demo")


def supported_products() -> list[str]:
    return csv_env("SUPPORTED_PRODUCTS", ",".join(PRODUCTS))
