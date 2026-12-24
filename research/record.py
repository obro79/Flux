"""Record the public order book feeds of four exchanges, exactly as they arrive.

    uv run python -m research.record books.gz --seconds 3600

The file is gzip text with one line for each message, in order of receive time:

    t_ns <tab> venue <tab> asset <tab> "message" or "gap" <tab> the raw message or the reason

Nothing here parses a message. Parsing takes time, and time spent on one feed would delay
the receive time of the next message on another. research/books.py parses the file later.

Two limits to know when you use the times. A snapshot of many megabytes still holds up the other feeds
for some milliseconds. And a connection that dies without a word is noticed only after SILENCE seconds,
so the last price before such a gap (reason TimeoutError) can be that old.
"""

import argparse
import asyncio
import gzip
import json
import math
import signal
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, BinaryIO, NamedTuple

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from services.products import ASSETS

SILENCE = 30.0  # seconds without a message before a connection counts as dead
MAX_DELAY = 60.0  # longest wait between two connection attempts, in seconds
KRAKEN_DEPTH = 10  # levels a side. The checksum covers ten, so at this depth it covers the whole book
MAX_MESSAGE = 64 * 2**20  # bytes. Coinbase opens with its whole book, far over the library's 1 MiB limit
FLUSH = 1.0  # seconds between writes to the file, so a killed recorder loses about this much


class Feed(NamedTuple):
    """One market of one exchange. Each feed gets a connection of its own."""

    venue: str
    asset: str
    url: str
    requests: list[dict[str, Any]]


def bitfinex_symbol(asset: str) -> str:
    return f"t{asset}:USD" if len(asset) > 3 else f"t{asset}USD"


def make_feed(venue: str, asset: str) -> Feed:
    match venue:
        case "coinbase":
            # Heartbeats share the connection's sequence numbers, so a lost message shows within a second.
            url = "wss://advanced-trade-ws.coinbase.com"
            requests = [
                {"type": "subscribe", "channel": channel, "product_ids": [f"{asset}-USD"]}
                for channel in ("level2", "heartbeats")
            ]
        case "kraken":
            url = "wss://ws.kraken.com/v2"
            params = {"channel": "book", "symbol": [f"{asset}/USD"], "depth": KRAKEN_DEPTH, "snapshot": True}
            requests = [{"method": "subscribe", "params": params}]
        case "bitstamp":
            url = "wss://ws.bitstamp.net"
            requests = [{"event": "bts:subscribe", "data": {"channel": f"order_book_{asset.lower()}usd"}}]
        case "bitfinex":
            url = "wss://api-pub.bitfinex.com/ws/2"
            book = {"channel": "book", "symbol": bitfinex_symbol(asset), "prec": "P0", "freq": "F0", "len": "25"}
            # Flag 65536 adds a sequence number to every message.
            requests = [{"event": "conf", "flags": 65536}, {"event": "subscribe", **book}]
        case _:
            raise ValueError(f"Unknown exchange: {venue}")
    return Feed(venue, asset, url, requests)


VENUES = ("coinbase", "kraken", "bitstamp", "bitfinex")


class Recording:
    """Stamps each line on arrival. A worker thread compresses and writes the lines in batches."""

    def __init__(self, file: BinaryIO) -> None:
        self.file = file
        self.lines: list[bytes] = []
        self.counts: Counter[tuple[str, str, str]] = Counter()
        self.error: OSError | None = None
        # The computer's clock can be set back while we record. The monotonic clock cannot, so we
        # read the first one once and count forward with the second: the file is always in order.
        # On some systems the monotonic clock stops while the computer sleeps, so do not let it sleep.
        self.offset = time.time_ns() - time.monotonic_ns()

    def add(self, feed: Feed, kind: str, payload: bytes) -> None:
        t_ns = self.offset + time.monotonic_ns()
        # JSON allows a line break only between values, where a space means the same.
        payload = payload.replace(b"\n", b" ")
        self.lines.append(f"{t_ns}\t{feed.venue}\t{feed.asset}\t{kind}\t".encode() + payload + b"\n")
        self.counts[feed.venue, feed.asset, kind] += 1

    def take(self) -> bytes:
        """Join the waiting lines and empty the list. Runs on the event loop, so nothing is added meanwhile."""
        batch = b"".join(self.lines)
        self.lines.clear()
        return batch

    def write(self, batch: bytes) -> None:
        """Runs in the worker thread. After a failure nothing more is written, so no file has a silent hole."""
        if self.error:
            raise self.error
        try:
            self.file.write(batch)
            self.file.flush()
        except OSError as error:
            self.error = error
            raise


async def listen(feed: Feed, recording: Recording, refresh: float) -> None:
    """Record one connection for `refresh` seconds, or until it fails. Either end leaves a gap line."""
    # Unpacking a big snapshot would hold up the receive times of the other feeds, so ask for no compression.
    async with connect(feed.url, max_size=MAX_MESSAGE, close_timeout=1, compression=None) as socket:
        # Leaving the `with` says goodbye to the exchange, which can take a second. Mark the gap before that.
        try:
            for request in feed.requests:
                await socket.send(json.dumps(request))
            end = time.monotonic() + refresh
            while time.monotonic() < end:
                message = await asyncio.wait_for(socket.recv(decode=False), SILENCE)
                recording.add(feed, "message", message)
        except BaseException as error:  # also CancelledError, when the recorder stops
            recording.add(feed, "gap", type(error).__name__.encode())
            raise
        recording.add(feed, "gap", b"refresh")


async def follow(feed: Feed, recording: Recording, refresh: float) -> None:
    """Keep one feed connected, and wait longer after each failure in a row."""
    delay = 1.0
    while True:
        started = time.monotonic()
        try:
            await listen(feed, recording, refresh)
            failed = False
        # TimeoutError is an OSError. A redirect to a senseless address is a ValueError.
        except (OSError, ValueError, WebSocketException) as error:
            failed = True
            print(f"{feed.venue} {feed.asset} lost: {type(error).__name__}", file=sys.stderr)
        if not failed or time.monotonic() - started > MAX_DELAY:
            delay = 1.0
        await asyncio.sleep(delay)
        delay = min(delay * 2, MAX_DELAY)


async def write_often(recording: Recording, pool: ThreadPoolExecutor) -> None:
    loop = asyncio.get_running_loop()
    while True:
        await asyncio.sleep(FLUSH)
        # The batch is no longer in the list. Without the shield, a stop could cancel it before it is written.
        await asyncio.shield(loop.run_in_executor(pool, recording.write, recording.take()))


async def record(feeds: list[Feed], file: BinaryIO, seconds: float | None, refresh: float) -> Counter:
    """Record until `seconds` have passed or Ctrl-C. Returns the number of lines of each kind."""
    # Python's own Ctrl-C can interrupt any line of the program. This one waits its turn in the event loop.
    task = asyncio.current_task()
    asyncio.get_running_loop().add_signal_handler(signal.SIGINT, task.cancel)
    recording = Recording(file)
    # One worker keeps the batches in order. Leaving the `with` waits for its last batch.
    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            async with asyncio.timeout(seconds), asyncio.TaskGroup() as group:
                group.create_task(write_often(recording, pool))
                for feed in feeds:
                    group.create_task(follow(feed, recording, refresh))
        except (TimeoutError, asyncio.CancelledError):
            pass  # both are a normal end
        finally:
            pool.submit(recording.write, recording.take()).result()
    return recording.counts


def positive(text: str) -> float:
    value = float(text)
    if not 0 < value < math.inf:
        raise argparse.ArgumentTypeError("must be positive and finite")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Record the order book feeds of four exchanges to a new file.")
    parser.add_argument("output", type=Path, help="new file, for example books.gz")
    parser.add_argument("--seconds", type=positive, help="stop after this time (default: run until Ctrl-C)")
    parser.add_argument("--asset", action="append", choices=ASSETS, help="repeat for more assets (default BTC)")
    parser.add_argument("--venue", action="append", choices=VENUES, help="repeat to select exchanges (default all)")
    parser.add_argument(
        "--refresh",
        type=positive,
        default=1800,
        help="seconds before a connection is replaced. A broken book needs a new snapshot, and this brings one",
    )
    args = parser.parse_args(argv)
    # dict.fromkeys drops repeats and keeps the order.
    feeds = [make_feed(v, a) for v in dict.fromkeys(args.venue or VENUES) for a in dict.fromkeys(args.asset or ["BTC"])]
    try:
        with gzip.open(args.output, "xb", compresslevel=6) as file:
            counts = asyncio.run(record(feeds, file, args.seconds, args.refresh))
    except FileExistsError:
        print(f"{args.output} exists already and was not touched.", file=sys.stderr)
        return 2
    except OSError as error:  # for example a full disk
        print(f"Recording failed: {error}", file=sys.stderr)
        return 1
    for (venue, asset, kind), count in sorted(counts.items()):
        print(f"{venue} {asset} {kind}: {count}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
