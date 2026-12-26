import asyncio
import signal
import subprocess
import sys
from unittest.mock import Mock

import pytest

import run
from services.ingestion import main as ingestion


@pytest.mark.parametrize("sig", ["SIGTERM", "SIGINT"])
def test_signal_waits_for_cleanup(sig):
    # Only signal the isolated test interpreter, never pytest or its process group.
    program = f"""
import asyncio, signal
from services.lifecycle import run_service, run_workers

async def worker():
    try:
        signal.raise_signal(signal.{sig})
        await asyncio.Event().wait()
    finally:
        await asyncio.sleep(0)
        print("cleaned")

async def main():
    await run_workers({{"worker": worker()}})

run_service(main)
"""
    result = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, timeout=5, check=True)
    assert result.stdout.strip() == "cleaned"


@pytest.mark.parametrize("failed", [False, True])
def test_worker_exit_cancels_siblings_and_closes_metrics(monkeypatch, failed):
    cleaned = []

    class Waiting:
        async def run(self):
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.append(True)

    class Exiting:
        async def run(self):
            if failed:
                raise ValueError("feed failed")

    server = Mock()
    monkeypatch.setattr(ingestion, "VENUES", {"waiting": Waiting, "exiting": Exiting})
    monkeypatch.setattr(ingestion, "start_http_server", lambda port: (server, None))
    with pytest.raises(ExceptionGroup) as caught:
        asyncio.run(asyncio.wait_for(ingestion.main(), timeout=1))
    (error,) = caught.value.exceptions
    assert str(error) == ("feed failed" if failed else "exiting stopped unexpectedly")
    assert cleaned == [True]
    server.shutdown.assert_called_once()
    server.server_close.assert_called_once()


def test_launcher_stops_siblings_and_escalates_only_after_timeout(monkeypatch):
    processes = {}
    signals = []
    copies = []
    monkeypatch.setenv("WORKER_COPIES", "2")

    async def spawn(*command, env, start_new_session):
        assert start_new_session
        pid = len(processes) + 1
        if "services.consumer.main" in command:
            copies.append((env["WORKER_NAME"], command[-1]))
        result = asyncio.get_running_loop().create_future()
        if pid == 2:
            result.set_result(7)
        processes[pid] = result

        async def wait():
            return await result

        return Mock(pid=pid, wait=wait)

    def send(pid, sig):
        signals.append((pid, sig))
        if processes[pid].done():
            raise ProcessLookupError
        if pid == 1 or sig == signal.SIGKILL:
            processes[pid].set_result(-sig)

    monkeypatch.setattr(run.asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(run.os, "killpg", send)
    monkeypatch.setattr(run, "SHUTDOWN_SECONDS", 0.01)
    with pytest.raises(RuntimeError, match="services.consumer.main exited unexpectedly with status 7"):
        asyncio.run(asyncio.wait_for(run.run_all(), timeout=1))
    assert signals[:4] == [(pid, signal.SIGTERM) for pid in (1, 2, 3, 4)]
    assert sorted(signals[4:]) == [(3, signal.SIGKILL), (4, signal.SIGKILL)]
    assert copies == [("1", "8002"), ("2", "8003")]
    assert all(process.done() for process in processes.values())


@pytest.mark.parametrize("role", ["candles", "quotes", "indicators", "all"])
def test_consumer_constructs_only_selected_roles_before_metrics(monkeypatch, role):
    from services.consumer import main as consumer

    events = []

    class Worker:
        def __init__(self, name):
            events.append(name)
            self.name = name

        async def run(self):
            events.append(f"run {self.name}")

    def indicators():
        return Worker("indicators")

    async def topics():
        events.append("topics")

    def bind(port, addr):
        events.append((addr, port))
        return Mock(), None

    monkeypatch.setattr(consumer, "TickerConsumer", lambda: Worker("candles"))
    monkeypatch.setattr(consumer, "RawConsumer", lambda: Worker("quotes"))
    monkeypatch.setattr(consumer, "IndicatorEngineConsumer", indicators)
    monkeypatch.setattr(consumer, "start_http_server", bind)
    monkeypatch.setattr(consumer, "ensure_topics", topics)
    with pytest.raises(ExceptionGroup, match="TaskGroup"):
        if role == "all":
            asyncio.run(consumer.main())
        else:
            asyncio.run(consumer.main(role, metrics_host="127.0.0.1", metrics_port=18002))

    expected = ["candles", "quotes", "indicators"] if role == "all" else [role]
    address = ("0.0.0.0", 8002) if role == "all" else ("127.0.0.1", 18002)
    assert events == [*expected, address, "topics", *(f"run {name}" for name in expected)]
