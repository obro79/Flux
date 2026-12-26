import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from uuid import uuid4

from aiokafka import AIOKafkaProducer

from services.market_data.models import MarketTradeMessage, Trade, market_key

ROOT = Path(__file__).resolve().parent.parent
DATABASE_URL = "postgresql://postgres:postgres@localhost:5432/postgres"
REDIS_URL = "redis://localhost:6379"
EXCHANGE = "smoke"
BOOTSTRAP = "localhost:9092"


class SmokeError(RuntimeError):
    pass


def request_json(url: str, timeout: float = 5) -> tuple[int, object]:
    with urlopen(url, timeout=timeout) as response:
        return response.status, json.loads(response.read().decode())


def request_text(url: str, timeout: float = 5) -> tuple[int, str]:
    with urlopen(url, timeout=timeout) as response:
        return response.status, response.read().decode()


def wait_for(description: str, check, timeout: float = 30, interval: float = 1):
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (HTTPError, URLError, OSError, SmokeError) as exc:
            last_error = exc
        time.sleep(interval)
    if last_error:
        raise SmokeError(f"Timed out waiting for {description}: {last_error}")
    raise SmokeError(f"Timed out waiting for {description}")


def require_compose_infra() -> None:
    result = subprocess.run(
        ["docker", "compose", "ps", "--status", "running", "--format", "json"],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=True,
    )
    running = set()
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        service = json.loads(line).get("Service")
        if service:
            running.add(service)

    required = {"postgres", "redis", "kafka", "prometheus"}
    missing = sorted(required - running)
    if missing:
        raise SmokeError(
            "Docker compose infra is not running. Missing: "
            + ", ".join(missing)
            + ". Run `docker compose up -d` first."
        )


def start_process(args: list[str]) -> subprocess.Popen:
    env = {
        **os.environ,
        "DATABASE_URL": DATABASE_URL,
        "REDIS_URL": REDIS_URL,
        "KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP,
        "SUPPORTED_EXCHANGES": EXCHANGE,  # Preserve the smoke label in consumer metrics.
    }
    return subprocess.Popen(
        args,
        cwd=ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )


def stop_process(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return
    os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=5)


async def emit_payload(product: str, payload: bytes) -> None:
    async with AIOKafkaProducer(bootstrap_servers=BOOTSTRAP) as producer:
        await producer.send_and_wait("market_trades", payload, key=market_key(EXCHANGE, product))


def prometheus_targets_up(*jobs: str) -> bool:
    _, payload = request_json("http://127.0.0.1:9090/api/v1/targets")
    active_targets = payload["data"]["activeTargets"]
    # Prometheus also looks for a second copy of the workers, which this test does not start.
    up = {target["labels"].get("job") for target in active_targets if target.get("health") == "up"}
    return up.issuperset(jobs)


def dlq_total() -> float:
    _, metrics = request_text("http://127.0.0.1:8002/metrics")
    total = 0.0
    for line in metrics.splitlines():
        if line.startswith("dlq_messages_total{") and f'exchange="{EXCHANGE}"' in line:
            total += float(line.rsplit(" ", 1)[1])
    return total


def smoke_payload(product: str, minute: datetime) -> bytes:
    trades = [
        Trade(
            exchange=EXCHANGE,
            product_id=product,
            trade_id=tid,
            time=minute.replace(microsecond=us),
            price=price,
            size=size,
            side="BUY",
        )
        for tid, us, price, size in (("a", 0, 100, 1), ("c", 2, 110, 2), ("b", 1, 90, 1))
    ]
    return MarketTradeMessage.from_trades(exchange=EXCHANGE, trades=trades).model_dump_json().encode()


def candle_available(product: str, minute: datetime) -> bool:
    status, payload = request_json(f"http://127.0.0.1:8000/candles/{product}/1m?exchange={EXCHANGE}&limit=2")
    if status != 200 or not isinstance(payload, list) or len(payload) != 1:
        return False
    row = payload[0]
    expected = dict(
        exchange=EXCHANGE, product_id=product, open=100, high=110, low=90, close=110, volume=4, trades=3, vwap=102.5
    )
    return (
        all(row.get(key) == value for key, value in expected.items())
        and datetime.fromisoformat(row["timestamp"]) == minute
    )


def unsupported_resolution_is_400(product: str) -> bool:
    try:
        request_json(
            f"http://127.0.0.1:8000/candles/{product}/7m?exchange={EXCHANGE}",
            timeout=5,
        )
    except HTTPError as exc:
        return exc.code == 400
    return False


async def run_smoke() -> None:
    require_compose_infra()

    consumer = start_process(["uv", "run", "python", "-m", "services.consumer.main"])
    api = start_process(["uv", "run", "uvicorn", "services.api.main:app", "--port", "8000"])
    try:
        wait_for("consumer metrics", lambda: request_text("http://127.0.0.1:8002/metrics"))
        wait_for("API metrics", lambda: request_text("http://127.0.0.1:8000/metrics"))

        product = f"SMOKE-{uuid4().hex}"
        # Use one message in the current minute. Historical minutes may already
        # be settled on a reused partition. No watermark follows, so the clock closes
        # the minute 30 seconds after its end.
        minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
        await emit_payload(product, smoke_payload(product, minute))
        wait_for(
            f"exact candle for {product} at {minute.isoformat()}",
            lambda: candle_available(product, minute),
            timeout=110,
        )

        if not unsupported_resolution_is_400(product):
            raise SmokeError("Unsupported candle resolution did not return HTTP 400")

        baseline_dlq = dlq_total()
        await emit_payload(product, b'{"exchange":"smoke","events":[]}')
        wait_for(
            "DLQ metric increment",
            lambda: dlq_total() > baseline_dlq,
            timeout=30,
        )

        wait_for(
            "Prometheus API and consumer targets up",
            lambda: prometheus_targets_up("api", "consumer"),
            timeout=45,
            interval=2,
        )

        print(
            "local integration smoke passed: "
            f"product={product}, minute={minute.isoformat()}, candles=1, "
            f"dlq_before={baseline_dlq}, dlq_after={dlq_total()}"
        )
    finally:
        stop_process(api)
        stop_process(consumer)


if __name__ == "__main__":
    try:
        asyncio.run(run_smoke())
    except SmokeError as exc:
        print(f"local integration smoke failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
