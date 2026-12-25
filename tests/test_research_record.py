"""The recorder against a small WebSocket server on this computer. No exchange is contacted."""

import asyncio
import gzip
import io
import json
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

import pytest
from websockets.asyncio.server import serve
from websockets.utils import accept_key

from research import record
from research.record import Feed


def lines_of(path):
    """Each line as (t_ns, venue, asset, kind, payload). The payload stays bytes."""
    lines = []
    with gzip.open(path, "rb") as file:
        for line in file:
            t_ns, venue, asset, kind, payload = line.removesuffix(b"\n").split(b"\t", 4)
            lines.append((int(t_ns), venue.decode(), asset.decode(), kind.decode(), payload))
    return lines


@asynccontextmanager
async def fake_exchange(handler):
    async with serve(handler, "127.0.0.1", 0) as server:
        yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


async def endless_ticks(socket):
    while True:
        await socket.send("tick")
        await asyncio.sleep(0.01)


def run(path, handler, seconds, refresh=60.0, venues=("kraken",)):
    async def session():
        async with fake_exchange(handler) as url:
            feeds = [Feed(venue, "BTC", url, [{"hello": venue}]) for venue in venues]
            with gzip.open(path, "xb") as file:
                return await record.record(feeds, file, seconds, refresh)

    return asyncio.run(session())


def test_stores_messages_as_they_came_in_order_of_time(tmp_path):
    requests = []

    async def handler(socket):
        requests.append(json.loads(await socket.recv()))
        await socket.send('{"price":  0.10000000}')
        await socket.send('{"a":\t1,\n"b": 2}')
        await socket.send("not json, café")
        await socket.wait_closed()

    before = time.time_ns()
    counts = run(tmp_path / "a.gz", handler, 0.4, venues=("kraken", "coinbase"))
    after = time.time_ns()
    lines = lines_of(tmp_path / "a.gz")
    assert {request["hello"] for request in requests} == {"kraken", "coinbase"}
    for venue in ("kraken", "coinbase"):
        assert [(kind, payload) for _, v, _, kind, payload in lines if v == venue] == [
            ("message", b'{"price":  0.10000000}'),
            ("message", b'{"a":\t1, "b": 2}'),  # the line break became a space
            ("message", "not json, café".encode()),
            ("gap", b"CancelledError"),
        ]
    times = [line[0] for line in lines]
    assert times == sorted(times)
    assert before - 10**9 < times[0] and times[-1] < after + 10**9
    assert counts["kraken", "BTC", "message"] == 3


def test_message_larger_than_the_library_default(tmp_path):
    big = '"' + "x" * 3 * 2**20 + '"'

    async def handler(socket):
        await socket.send(big)
        await socket.wait_closed()

    run(tmp_path / "a.gz", handler, 1)
    assert lines_of(tmp_path / "a.gz")[0][4] == big.encode()


def test_reconnects_and_marks_the_gap(tmp_path, capsys):
    connections = []

    async def handler(socket):
        connections.append(socket)
        await socket.recv()
        await socket.send(str(len(connections)))
        if len(connections) == 1:
            await socket.close()
        await socket.wait_closed()

    run(tmp_path / "a.gz", handler, 1.5)
    assert [line[3:] for line in lines_of(tmp_path / "a.gz")] == [
        ("message", b"1"),
        ("gap", b"ConnectionClosedOK"),
        ("message", b"2"),
        ("gap", b"CancelledError"),
    ]
    assert "kraken BTC lost: ConnectionClosedOK" in capsys.readouterr().err


def test_silence_counts_as_a_dead_connection(tmp_path, monkeypatch):
    monkeypatch.setattr(record, "SILENCE", 0.05)

    async def handler(socket):
        await socket.send("only one")
        await socket.wait_closed()

    run(tmp_path / "a.gz", handler, 0.5)
    ends = [line[3:] for line in lines_of(tmp_path / "a.gz")]
    assert ends[:2] == [("message", b"only one"), ("gap", b"TimeoutError")]


def test_refresh_opens_a_new_connection(tmp_path):
    connections = []

    async def handler(socket):
        connections.append(socket)
        while True:
            await socket.send("tick")
            await asyncio.sleep(0.01)

    run(tmp_path / "a.gz", handler, 1.6, refresh=0.2)
    assert len(connections) == 2
    assert [line[4] for line in lines_of(tmp_path / "a.gz") if line[3] == "gap"][0] == b"refresh"


def test_gap_is_marked_before_a_slow_goodbye(tmp_path):
    """Closing can take a second. The gap line must not wait for it, or the last price looks alive."""

    async def silent_server(reader, writer):
        # Accept the WebSocket by hand, send one message and never answer the close frame.
        request = (await reader.readuntil(b"\r\n\r\n")).decode()
        key = next(line.split(": ")[1] for line in request.splitlines() if line.lower().startswith("sec-websocket-key"))
        writer.write(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
            + f"Sec-WebSocket-Accept: {accept_key(key)}\r\n\r\n".encode()
        )
        for _ in range(100):
            writer.write(b"\x81\x01x")
            await asyncio.sleep(0.01)

    async def session():
        server = await asyncio.start_server(silent_server, "127.0.0.1", 0)
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        with gzip.open(tmp_path / "a.gz", "xb") as file:
            await record.record([Feed("kraken", "BTC", url, [])], file, 1.6, 0.2)

    asyncio.run(session())
    lines = lines_of(tmp_path / "a.gz")
    gap = next(i for i, line in enumerate(lines) if line[3] == "gap")
    assert lines[gap][0] - lines[gap - 1][0] < 0.2e9


def test_a_dead_server_does_not_stop_the_other_feed(tmp_path):
    async def handler(socket):
        await socket.send("alive")
        await socket.wait_closed()

    async def session():
        async with fake_exchange(handler) as url:
            feeds = [Feed("kraken", "BTC", "ws://127.0.0.1:1", []), Feed("coinbase", "BTC", url, [])]
            with gzip.open(tmp_path / "a.gz", "xb") as file:
                await record.record(feeds, file, 0.4, 60)

    asyncio.run(session())
    assert ("message", b"alive") in [line[3:] for line in lines_of(tmp_path / "a.gz")]


def test_refuses_to_overwrite(tmp_path, capsys):
    path = tmp_path / "a.gz"
    path.write_bytes(b"precious")
    assert record.main([str(path), "--seconds", "1"]) == 2
    assert path.read_bytes() == b"precious"
    assert "exists already" in capsys.readouterr().err


@pytest.mark.parametrize("seconds", ["0", "-1", "nan", "inf", "soon"])
def test_refuses_a_senseless_time(tmp_path, seconds):
    with pytest.raises(SystemExit):
        record.main([str(tmp_path / "a.gz"), "--seconds", seconds])
    assert not (tmp_path / "a.gz").exists()


class BadDisk(io.BytesIO):
    """The second write fails, after `delay` seconds. All others work."""

    def __init__(self, delay):
        super().__init__()
        self.delay, self.writes = delay, 0

    def write(self, data):
        self.writes += 1
        if self.writes == 2:
            time.sleep(self.delay)
            raise OSError("No space left on device")
        return super().write(data)


@pytest.mark.parametrize("delay", [0, 0.5])  # with 0.5 the recording time ends during the failing write
def test_a_failed_write_never_leaves_a_silent_hole(monkeypatch, delay):
    monkeypatch.setattr(record, "FLUSH", 0.05)

    async def session():
        async with fake_exchange(endless_ticks) as url:
            await record.record([Feed("kraken", "BTC", url, [])], BadDisk(delay), 0.4, 60)

    with pytest.raises(OSError, match="No space left"):
        asyncio.run(session())


def test_a_stop_does_not_lose_the_batch_that_waits_for_the_disk(monkeypatch):
    monkeypatch.setattr(record, "FLUSH", 0.01)

    async def session():
        file = io.BytesIO()
        recording = record.Recording(file)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(time.sleep, 0.1)  # the worker is busy, so the batch has to wait
            recording.add(Feed("kraken", "BTC", "", []), "message", b"hello")
            task = asyncio.create_task(record.write_often(recording, pool))
            await asyncio.sleep(0.05)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        return file.getvalue()

    assert b"hello" in asyncio.run(session())


def test_a_senseless_redirect_does_not_stop_the_other_feed(tmp_path):
    async def redirect(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 302 Found\r\nLocation: ws://127.0.0.1:99999/\r\nContent-Length: 0\r\n\r\n")
        writer.close()

    async def session():
        server = await asyncio.start_server(redirect, "127.0.0.1", 0)
        bad = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        async with fake_exchange(endless_ticks) as good:
            feeds = [Feed("kraken", "BTC", bad, []), Feed("coinbase", "BTC", good, [])]
            return await record.record(feeds, io.BytesIO(), 0.4, 60)

    assert asyncio.run(session())["coinbase", "BTC", "message"] > 10


def test_asks_for_no_compression(tmp_path):
    offers = []

    async def handler(socket):
        offers.append(socket.request.headers.get("Sec-WebSocket-Extensions"))
        await socket.wait_closed()

    run(tmp_path / "a.gz", handler, 0.2)
    assert offers == [None]


def test_a_full_disk_ends_the_recording_with_an_error(tmp_path, monkeypatch, capsys):
    async def fail(*_):
        raise OSError("No space left on device")

    monkeypatch.setattr(record, "record", fail)
    assert record.main([str(tmp_path / "a.gz"), "--seconds", "1"]) == 1
    assert "No space left" in capsys.readouterr().err


# A whole recorder in a process of its own, so that a real signal can hit it. Its disk can be slow.
PROGRAM = """
import sys, time
from research import record
real = record.Recording.write
def slow(self, batch):
    time.sleep(float(sys.argv[3]))
    real(self, batch)
record.Recording.write = slow
record.make_feed = lambda venue, asset: record.Feed(venue, asset, sys.argv[1], [])
sys.exit(record.main([sys.argv[2], "--venue", "kraken"]))
"""


def stop_process(path, signals, disk_delay):
    """Start a recorder, send the signals 0.2 s apart once the file has content, and return the exit code."""

    async def session():
        async with fake_exchange(endless_ticks) as url:
            process = subprocess.Popen([sys.executable, "-c", PROGRAM, url, str(path), str(disk_delay)])
            async with asyncio.timeout(20):
                while not path.exists() or path.stat().st_size < 100:  # until the first batch is written
                    await asyncio.sleep(0.05)
            for number in signals:
                process.send_signal(number)
                await asyncio.sleep(0.2)
            return await asyncio.to_thread(process.wait, 10)

    return asyncio.run(session())


@pytest.mark.parametrize("presses, disk_delay", [(1, 0), (4, 0.7)])  # someone impatient, with a slow disk
def test_ctrl_c_completes_the_file(tmp_path, presses, disk_delay):
    assert stop_process(tmp_path / "a.gz", [signal.SIGINT] * presses, disk_delay) == 0
    lines = lines_of(tmp_path / "a.gz")
    assert lines[-1][3:] == ("gap", b"CancelledError")
    assert len(lines) > 10


def test_a_killed_recorder_leaves_what_was_written(tmp_path):
    stop_process(tmp_path / "a.gz", [signal.SIGKILL], 0)
    lines = []
    with gzip.open(tmp_path / "a.gz", "rb") as file, pytest.raises(EOFError):
        for line in file:
            lines.append(line)
    assert len(lines) > 10 and all(line.endswith(b"\ttick\n") for line in lines)


def test_real_feeds_ask_for_the_right_market():
    feeds = {venue: record.make_feed(venue, "BTC") for venue in record.VENUES}
    assert all(feed.url.startswith("wss://") for feed in feeds.values())
    assert feeds["coinbase"].requests[0] == {"type": "subscribe", "channel": "level2", "product_ids": ["BTC-USD"]}
    assert feeds["kraken"].requests[0]["params"]["symbol"] == ["BTC/USD"]
    assert feeds["bitstamp"].requests[0]["data"] == {"channel": "order_book_btcusd"}
    assert feeds["bitfinex"].requests[1]["symbol"] == "tBTCUSD"
    assert record.make_feed("bitfinex", "DOGE").requests[1]["symbol"] == "tDOGE:USD"
    with pytest.raises(ValueError):
        record.make_feed("nowhere", "BTC")
