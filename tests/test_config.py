"""Check the same settings from a fresh process, independent of the user's .env."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from services import config
from services.config import csv_env, kafka_bootstrap_servers, kafka_partitions, worker_copies, worker_name


def test_csv_env_ignores_empty_items(monkeypatch) -> None:
    monkeypatch.setenv("SUPPORTED_PRODUCTS", "BTC-USD, ETH-USD,,")

    assert csv_env("SUPPORTED_PRODUCTS", "SOL-USD") == ["BTC-USD", "ETH-USD"]


def test_kafka_bootstrap_servers_uses_env(monkeypatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

    assert kafka_bootstrap_servers() == "kafka:29092"


def test_worker_settings_have_defaults_and_can_be_set(monkeypatch):
    for name in ("KAFKA_PARTITIONS", "WORKER_COPIES", "WORKER_NAME"):
        monkeypatch.delenv(name, raising=False)
    assert (kafka_partitions(), worker_copies(), worker_name()) == (8, 2, "1")
    monkeypatch.setenv("KAFKA_PARTITIONS", "12")
    monkeypatch.setenv("WORKER_COPIES", "3")
    monkeypatch.setenv("WORKER_NAME", "rack-2.b_7")
    assert (kafka_partitions(), worker_copies(), worker_name()) == (12, 3, "rack-2.b_7")


@pytest.mark.parametrize(
    "read,name,value",
    [
        *((kafka_partitions, "KAFKA_PARTITIONS", value) for value in ("", "0", "-1", "2.5", "many")),
        (worker_copies, "WORKER_COPIES", "0"),
        *((worker_name, "WORKER_NAME", value) for value in ("", "a b", "a:b", ".", "x" * 101)),
    ],
)
def test_a_wrong_worker_setting_names_itself(monkeypatch, read, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match=name):
        read()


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
