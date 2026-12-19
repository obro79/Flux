"""Check the same settings from a fresh process, independent of the user's .env."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

from services import config
from services.config import csv_env, kafka_bootstrap_servers


def test_csv_env_ignores_empty_items(monkeypatch) -> None:
    monkeypatch.setenv("SUPPORTED_PRODUCTS", "BTC-USD, ETH-USD,,")

    assert csv_env("SUPPORTED_PRODUCTS", "SOL-USD") == ["BTC-USD", "ETH-USD"]


def test_kafka_bootstrap_servers_uses_env(monkeypatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

    assert kafka_bootstrap_servers() == "kafka:29092"


def test_settings_use_project_dotenv_without_overriding_process(tmp_path):
    package = tmp_path / "services"
    package.mkdir()
    for module in ("__init__.py", "config.py", "products.py"):
        shutil.copyfile(Path(config.__file__).with_name(module), package / module)
    (tmp_path / ".env").write_text("KAFKA_BOOTSTRAP_SERVERS=local:1234\nREDIS_URL=redis://file\n")
    env = {**os.environ, "REDIS_URL": "redis://process"}
    env.pop("KAFKA_BOOTSTRAP_SERVERS", None)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from services import config; print(config.kafka_bootstrap_servers(), config.redis_url())",
        ],
        cwd=tmp_path,
        env=env,
        text=True,
        capture_output=True,
        check=True,
    )
    assert result.stdout.strip() == "local:1234 redis://process"
