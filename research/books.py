"""Turn a recording of order book feeds into the quotes table.

    uv run python -m research.books books.gz quotes.parquet

The table has one row each time the price or size of a market's best bid or ask changes, in order
of receive time. A row with null prices is a gap: from there until the market's next row, its price
is not known. Every gap row is counted, with its reason, in the report.

A book is lost when a message is missing, cannot be read or fails Kraken's checksum. Its levels are
dropped, and only a new snapshot brings it back. A book that is complete but crossed or empty on one
side has no usable price either. It gets a gap row too, but keeps its levels, because the next
message can repair it.
"""

import argparse
import gzip
import json
import math
import sys
import time
import zlib
from bisect import bisect_left, insort
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl
from polars.io.plugins import register_io_source

from research.record import KRAKEN_DEPTH, bitfinex_symbol
from services.products import ASSETS

SCHEMA = {
    "t_ns": pl.Int64,  # receive time
    "sent_ns": pl.Int64,  # the exchange's own time. Bitfinex sends none, and a gap has none
    "asset": pl.String,
    "venue": pl.String,
    "bid": pl.Float64,
    "ask": pl.Float64,
    "bid_qty": pl.Float64,
    "ask_qty": pl.Float64,
}
BATCH = 50_000  # rows kept in memory before they go to the table
MAX_NS = 2**63  # the first integer that does not fit Int64

Level = tuple[float, float, str]  # price, size, and the digits for Kraken's checksum


@dataclass
class Report:
    messages: int = 0
    rows: int = 0
    gaps: Counter[tuple[str, str, str]] = field(default_factory=Counter)  # gap rows by venue, asset, reason
    # What added no row: messages we left out, and further problems while a gap was already open.
    no_row: Counter[tuple[str, str, str]] = field(default_factory=Counter)
    cut: bool = False  # the file ends in the middle, for example because the recorder was killed
    read_ns: int = 0  # reading and decompressing
    parse_ns: int = 0  # JSON
    book_ns: int = 0  # changing the books and finding the best prices
    total_ns: int = 0  # all of it. The rest is building the table and writing Parquet

    def __str__(self) -> str:
        seconds = self.total_ns / 1e9
        rate = self.messages / seconds if seconds else 0
        lines = [f"{self.messages} messages, {self.rows} rows in {seconds:.1f} s: {rate:.0f} messages/s"]
        table_ns = self.total_ns - self.read_ns - self.parse_ns - self.book_ns
        parts = {"read": self.read_ns, "JSON": self.parse_ns, "books": self.book_ns, "table": table_ns}
        lines.append("time: " + ", ".join(f"{name} {ns / max(self.total_ns, 1):.0%}" for name, ns in parts.items()))
        for title, counts in (("gap rows", self.gaps), ("without a row", self.no_row)):
            lines += [f"{title}: {' '.join(key)} {count}" for key, count in sorted(counts.items())]
        if self.cut:
            lines.append("The recording is cut off. Everything before the cut was used.")
        return "\n".join(lines)


class Doubt(Exception):
    """This message shows that the book can no longer be trusted. The text is the reason."""


# What Python raises when a message does not have the form we expect.
UNREADABLE = (ArithmeticError, AttributeError, LookupError, RecursionError, TypeError, ValueError)


def make_level(price: Any, size: Any, digits: str = "") -> Level:
    price, size = float(price), float(size)
    # Also false for NaN. JSON has no NaN, but Python's parser accepts it.
    if not (0 < price < math.inf and 0 <= size < math.inf):
        raise ValueError("Impossible price or size")
    return price, size, digits


def check_ns(ns: int) -> int:
    if not 0 < ns < MAX_NS:
        raise ValueError("Impossible time")
    return ns


def iso_ns(text: str) -> int:
    """Nanoseconds since 1970 of a time such as 2026-01-02T03:04:05.123456789Z. datetime stops at microseconds."""
    if not text.endswith("Z"):
        raise ValueError("Expected a UTC time")
    seconds, _, fraction = text[:-1].partition(".")
    whole = int(datetime.fromisoformat(seconds + "+00:00").timestamp())
    return check_ns(whole * 10**9 + int(fraction[:9].ljust(9, "0")))


class Side:
    """The bids or the asks of one book.

    `keys` is a sorted list with the best price last: the price itself for bids, minus the price
    for asks. Most changes happen near the best price, so an insert there moves few elements.
    """

    def __init__(self, sign: int) -> None:
        self.sign = sign
        self.keys: list[float] = []
        self.levels: dict[float, Level] = {}

    def replace(self, levels: list[Level]) -> None:
        self.levels = {self.sign * level[0]: level for level in levels}
        if len(self.levels) != len(levels):
            raise ValueError("The same price twice in a snapshot")
        self.levels = {key: level for key, level in self.levels.items() if level[1] > 0}
        self.keys = sorted(self.levels)

    def set(self, level: Level) -> None:
        key = self.sign * level[0]
        if level[1] > 0:
            if key not in self.levels:
                insort(self.keys, key)
            self.levels[key] = level
        elif self.levels.pop(key, None):
            del self.keys[bisect_left(self.keys, key)]

    def trim(self, depth: int) -> None:
        for key in self.keys[:-depth]:
            del self.levels[key]
        del self.keys[:-depth]

    def best(self) -> Level:
        return self.levels[self.keys[-1]]


class Book:
    """The order book of one market. A subclass for each exchange reads its messages."""

    decode = staticmethod(json.JSONDecoder().decode)

    def __init__(self, venue: str, asset: str, rows: list[tuple], report: Report) -> None:
        self.venue = venue
        self.asset = asset
        self.rows = rows
        self.report = report
        self.t_ns = 0  # receive time of the current line
        # The last row's prices and sizes: None after a gap row, () before the first row.
        self.last: tuple[float, ...] | None = ()
        self.start()

    def start(self) -> None:
        """Forget everything, as at the start of a connection."""
        self.bids, self.asks = Side(1), Side(-1)
        self.ready = False  # true from a snapshot until the book is lost
        self.sequence: int | None = None  # the number the next message must have
        self.channel: int | None = None  # Bitfinex: the number of our subscription
        self.sent_ns = 0  # Bitstamp: the time of the last snapshot

    def apply(self, message: Any) -> int | None:
        """Change the book. Returns the exchange's own time in ns, if the message has one."""
        raise NotImplementedError

    def receive(self, message: Any) -> None:
        sent_ns = self.apply(message)
        if not self.ready:
            return
        if not self.bids.keys or not self.asks.keys:
            return self.add_gap("empty side")
        bid, bid_qty, _ = self.bids.best()
        ask, ask_qty, _ = self.asks.best()
        if bid >= ask:
            return self.add_gap("crossed")
        quote = (bid, ask, bid_qty, ask_qty)
        if quote != self.last:
            self.rows.append((self.t_ns, sent_ns, self.asset, self.venue, *quote))
            self.last = quote

    def add_gap(self, reason: str) -> None:
        """Add a row with null prices, unless the last row is one already."""
        if self.last is not None:
            self.rows.append((self.t_ns, None, self.asset, self.venue, None, None, None, None))
            self.report.gaps[self.venue, self.asset, reason] += 1
            self.last = None

    def lose(self, reason: str) -> None:
        """Drop the levels and wait for a snapshot."""
        self.bids, self.asks = Side(1), Side(-1)
        self.ready = False
        if self.last is None:
            self.count(reason)
        self.add_gap(reason)

    def disconnect(self, reason: str) -> None:
        self.lose(reason)
        self.start()

    def count(self, reason: str) -> None:
        """Count something that adds no row."""
        self.report.no_row[self.venue, self.asset, reason] += 1

    def check_sequence(self, sequence: int) -> None:
        if self.sequence is not None and sequence != self.sequence:
            # Do not raise: this message can itself be the snapshot that repairs the book.
            self.lose("sequence")
        self.sequence = sequence + 1

    def change(self, kind: str, bids: list[Level], asks: list[Level]) -> None:
        if kind == "snapshot":
            self.bids.replace(bids)
            self.asks.replace(asks)
            self.ready = True
        elif kind != "update":
            raise ValueError("Neither a snapshot nor an update")
        elif self.ready:
            for level in bids:
                self.bids.set(level)
            for level in asks:
                self.asks.set(level)
        else:
            self.count("no snapshot yet")


class Coinbase(Book):
    def apply(self, message: Any) -> int | None:
        if message.get("type") == "error":
            raise Doubt("exchange error")
        self.check_sequence(message["sequence_num"])  # one count for all channels of the connection
        if message["channel"] != "l2_data":
            return None
        for event in message["events"]:
            if event["product_id"] != f"{self.asset}-USD":
                raise ValueError("Another market")
            sides: dict[str, list[Level]] = {"bid": [], "offer": []}
            for row in event["updates"]:
                sides[row["side"]].append(make_level(row["price_level"], row["new_quantity"]))
            self.change(event["type"], sides["bid"], sides["offer"])
        return iso_ns(message["timestamp"])


class Kraken(Book):
    # The checksum needs the digits as they were sent, and the float 0.10000000 has lost its zeros.
    decode = staticmethod(json.JSONDecoder(parse_float=str).decode)

    def apply(self, message: Any) -> int | None:
        if message.get("success") is False:
            raise Doubt("exchange error")
        if message.get("channel") == "status" and message["data"][0]["system"] == "maintenance":
            raise Doubt("exchange error")
        if message.get("channel") != "book":
            return None
        sent_ns = None
        for data in message["data"]:
            if data["symbol"] != f"{self.asset}/USD":
                raise ValueError("Another market")
            self.change(message["type"], self.levels(data["bids"]), self.levels(data["asks"]))
            if self.ready:
                # Kraken does not say when a level falls out of the depth we asked for.
                self.bids.trim(KRAKEN_DEPTH)
                self.asks.trim(KRAKEN_DEPTH)
                if self.checksum() != data["checksum"]:
                    raise Doubt("checksum")
            if "timestamp" in data:
                sent_ns = iso_ns(data["timestamp"])
        return sent_ns

    @staticmethod
    def levels(rows: list[dict[str, Any]]) -> list[Level]:
        levels = []
        for row in rows:
            price, size = str(row["price"]), str(row["qty"])
            digits = price.replace(".", "").lstrip("0") + size.replace(".", "").lstrip("0")
            levels.append(make_level(price, size, digits))
        return levels

    def checksum(self) -> int:
        """CRC-32 of the digits of the ten best asks and then the ten best bids, best first."""
        best = [side.levels[key][2] for side in (self.asks, self.bids) for key in reversed(side.keys[-10:])]
        return zlib.crc32("".join(best).encode())


class Bitstamp(Book):
    def apply(self, message: Any) -> int | None:
        event = message["event"]
        if event in ("bts:error", "bts:request_reconnect", "bts:unsubscription_succeeded"):
            raise Doubt("exchange error")
        if event != "data":
            return None
        if message["channel"] != f"order_book_{self.asset.lower()}usd":
            raise ValueError("Another market")
        data = message["data"]
        sent_ns = check_ns(int(data["microtimestamp"]) * 1000)
        if sent_ns < self.sent_ns:
            # Either this time is wrong or the last one was. Forget both, so the next message can start again.
            self.sent_ns = 0
            raise Doubt("time ran back")
        self.sent_ns = sent_ns
        # Every message is a full snapshot.
        self.change("snapshot", [make_level(*row) for row in data["bids"]], [make_level(*row) for row in data["asks"]])
        return sent_ns


class Bitfinex(Book):
    def apply(self, message: Any) -> int | None:
        if isinstance(message, dict):
            self.control(message)
            return None
        channel, data, sequence = message
        if channel != self.channel:
            self.count("unknown channel")
            return None
        self.check_sequence(sequence)
        if data == "hb":
            return None
        # A snapshot is a list of rows and an update is one row.
        is_snapshot = not data or isinstance(data[0], list)
        bids: list[Level] = []
        asks: list[Level] = []
        for price, count, amount in data if is_snapshot else [data]:
            if not count >= 0 or amount == 0:  # "not >=" also refuses NaN
                raise ValueError("Impossible level")
            # The sign is the side. A count of zero orders deletes the level, whatever the amount.
            (bids if amount > 0 else asks).append(make_level(price, abs(amount) if count else 0))
        self.change("snapshot" if is_snapshot else "update", bids, asks)
        return None

    def control(self, message: dict[str, Any]) -> None:
        # 20051: reconnect please, 20060 and 20061: maintenance begins and ends. Status 0: maintenance.
        down = message.get("code") in (20051, 20060, 20061) or message.get("platform", {}).get("status") == 0
        if down or message.get("event") in ("error", "unsubscribed"):
            raise Doubt("exchange error")
        if message.get("event") == "subscribed":
            if message["symbol"] != bitfinex_symbol(self.asset):
                raise ValueError("Another market")
            self.channel = message["chanId"]


BOOKS: dict[str, type[Book]] = {"coinbase": Coinbase, "kraken": Kraken, "bitstamp": Bitstamp, "bitfinex": Bitfinex}


def read_lines(path: Path, report: Report) -> Iterator[bytes]:
    """The complete lines of a recording. A killed recorder leaves a file without a proper end."""
    line = b""
    with gzip.open(path, "rb") as file:
        try:
            for line in file:
                if not line.endswith(b"\n"):
                    report.cut = True
                    return
                yield line
        except EOFError:
            if not line:
                raise  # not one line could be read
            report.cut = True
        # Damage inside the file raises zlib.error or BadGzipFile. We let it: the lines we have already
        # read can hold wrong prices, because gzip compares its checksum only at the end.


def read_batches(path: Path, report: Report) -> Iterator[pl.DataFrame]:
    """The quotes table in pieces, so that memory does not grow with the file."""
    clock = time.perf_counter_ns
    before = clock()
    rows: list[tuple] = []
    books: dict[tuple[str, str], Book] = {}
    t_ns = 0
    for number, line in enumerate(read_lines(path, report), 1):
        read = clock()
        # A broken byte becomes U+FFFD, and nothing below accepts a name, side or number with one.
        stamp, venue, asset, kind, payload = line.decode(errors="replace").split("\t", 4)
        known = venue in BOOKS and asset in ASSETS and kind in ("message", "gap")
        if not known or int(stamp) < t_ns:
            raise ValueError(f"{path}, line {number}: not a line of a recording")
        t_ns = int(stamp)
        book = books.get((venue, asset))
        if book is None:
            book = books[venue, asset] = BOOKS[venue](venue, asset, rows, report)
        book.t_ns = t_ns
        if kind == "gap":
            book.disconnect(payload.strip())
            parsed = clock()
        else:
            report.messages += 1
            parsed = read
            try:
                message = book.decode(payload)
                parsed = clock()
                book.receive(message)
            except Doubt as doubt:
                book.lose(str(doubt))
            except UNREADABLE:
                book.lose("unreadable")
        done = clock()
        report.read_ns += read - before
        report.parse_ns += parsed - read
        report.book_ns += done - parsed
        before = done
        if len(rows) >= BATCH:
            report.rows += len(rows)
            yield pl.DataFrame(rows, schema=SCHEMA, orient="row")
            rows.clear()
            before = clock()
    # Nothing is known after the last line, so no price may look valid beyond it.
    for book in books.values():
        if book.last:  # it still shows a price
            book.t_ns = t_ns
            book.disconnect("end of file")
    report.rows += len(rows)
    yield pl.DataFrame(rows, schema=SCHEMA, orient="row")


def read_quotes(path: Path) -> tuple[pl.DataFrame, Report]:
    """The whole table in memory."""
    began = time.perf_counter_ns()
    report = Report()
    table = pl.concat(read_batches(path, report))
    report.total_ns = time.perf_counter_ns() - began
    return table, report


def write_quotes(path: Path, output: Path) -> Report:
    """Write the table to a new Parquet file, piece by piece."""
    if output.exists():
        raise FileExistsError(output)
    began = time.perf_counter_ns()
    report = Report()
    # Polars passes a column list, filter, row limit and batch size. This query uses none of them.
    table = register_io_source(lambda *_: read_batches(path, report), schema=SCHEMA)
    # Half a Parquet file cannot be read, so the file gets its real name only when it is complete.
    part = output.with_name(output.name + ".part")
    table.sink_parquet(part)
    part.rename(output)
    report.total_ns = time.perf_counter_ns() - began
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Turn a recording of order book feeds into a Parquet table of quotes.")
    parser.add_argument("recording", type=Path, help="file from research.record")
    parser.add_argument("output", type=Path, help="new Parquet file")
    args = parser.parse_args(argv)
    try:
        report = write_quotes(args.recording, args.output)
    except FileExistsError:
        print(f"{args.output} exists already and was not touched.", file=sys.stderr)
        return 2
    print(report, file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
