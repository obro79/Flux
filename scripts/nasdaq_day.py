"""Replay one public day of Nasdaq trades through the real pipeline and check every candle.

The day is a file in the TotalView-ITCH 5.0 format. Its terms are not known, so neither it nor
the trades file made from it belongs in this repository, and nor does any price. Counts do.
"""

import argparse
import asyncio
import json
import os
import re
import signal
import subprocess
import sys
import time
from array import array
from collections import Counter
from contextlib import closing
from datetime import UTC, datetime, timedelta
from math import isclose
from pathlib import Path
from struct import Struct

import psycopg2
import redis

from scripts import load_test as load
from scripts.snapshot_smoke import create_topic
from services.ingestion.exchanges.base import BaseExchange
from services.market_data.models import MarketTradeMessage, Trade

ROOT = Path(__file__).resolve().parents[1]
CHUNK = 1 << 24
MINUTE = 60_000_000_000
# One printed trade: match number, nanoseconds since midnight, shares, price in 1/10,000 dollar,
# stock number of the day, message type, side of the order that was hit (space for a cross).
TRADE = Struct("<QQQIHcc")
ORDER = Struct(">cI8sI")  # Side, shares left, stock, price: as they stand in an add message.
EXECUTED = Struct(">HHHI8sIQ")  # Stock number, tracking number, time in two parts, order, shares, match.
EXECUTED_AT = Struct(">cI")  # What an execution at another price adds: printable, price.
REPLACED = Struct(">8s8sII")  # Old order, new order, shares, price.
HIDDEN = Struct(">HHHIQcI8sIQ")
CROSS = Struct(">HHHIQ8sIQc")


def extract(stream):
    """Return (trades, stocks, counts) from a stream of length-prefixed ITCH messages.

    An execution against a shown order does not carry a price, so every order in the book is
    followed. Orders are kept as the bytes of their add message and only unpacked when hit.
    """
    orders, stocks, broken = {}, {}, set()
    trades = bytearray()
    seen = [0] * 256
    counts = Counter()
    data = b""
    at = 0
    while chunk := stream.read(CHUNK):
        data = data[at:] + chunk
        at, end = 0, len(data)
        while at + 2 <= end:
            begin = at + 3  # Past the length and the message type.
            after = at + 2 + (data[at] << 8 | data[at + 1])
            if after > end:
                break
            kind = data[at + 2]
            at = after
            seen[kind] += 1
            if kind == 65 or kind == 70:  # A, F: a new order, without and with the firm's name.
                orders[data[begin + 10 : begin + 18]] = data[begin + 18 : begin + 35]
            elif kind == 68:  # D: deleted
                if orders.pop(data[begin + 10 : begin + 18], None) is None:
                    counts["unknown_order"] += 1
            elif kind == 85:  # U: replaced by an order on the same side with a new number
                old, new, shares, price = REPLACED.unpack_from(data, begin + 10)
                if (order := orders.pop(old, None)) is None:
                    counts["unknown_order"] += 1
                    continue
                side, _, stock, _ = ORDER.unpack(order)
                orders[new] = ORDER.pack(side, shares, stock, price)
            elif kind == 69 or kind == 67 or kind == 88:  # E, C, X: executed, at another price, cut
                reference = data[begin + 10 : begin + 18]
                if (order := orders.get(reference)) is None:
                    counts["unknown_order"] += 1
                    continue
                side, left, stock, price = ORDER.unpack(order)
                shares = int.from_bytes(data[begin + 18 : begin + 22])
                # Nasdaq sends no delete for an order that is used up.
                if shares < left:
                    orders[reference] = ORDER.pack(side, left - shares, stock, price)
                else:
                    counts["more_than_the_order_had"] += shares > left
                    del orders[reference]
                if kind == 88:
                    continue
                locate, _, high, low, _, _, match = EXECUTED.unpack_from(data, begin)
                if kind == 67:
                    printable, price = EXECUTED_AT.unpack_from(data, begin + 30)
                    if printable == b"N":  # Its shares come again in the print of the cross.
                        counts["not_printable"] += 1
                        continue
                trades += TRADE.pack(match, high << 32 | low, shares, price, locate, bytes((kind,)), side)
            elif kind == 80:  # P: against a hidden order
                locate, _, high, low, _, side, shares, _, price, match = HIDDEN.unpack_from(data, begin)
                trades += TRADE.pack(match, high << 32 | low, shares, price, locate, b"P", side)
            elif kind == 81:  # Q: a cross. Every stock gets one, most of them empty.
                locate, _, high, low, shares, _, price, match, _ = CROSS.unpack_from(data, begin)
                if shares:
                    trades += TRADE.pack(match, high << 32 | low, shares, price, locate, b"Q", b" ")
                else:
                    counts["empty_crosses"] += 1
            elif kind == 82:  # R: the day's number for a stock
                stocks[int.from_bytes(data[begin : begin + 2])] = data[begin + 10 : begin + 18].decode().strip()
            elif kind == 66:  # B: a trade taken back
                broken.add(int.from_bytes(data[begin + 10 : begin + 18]))
    if at != len(data):
        raise ValueError("The file ends in the middle of a message")
    counts["messages"] = sum(seen)
    counts["orders_left"] = len(orders)
    if broken:
        kept = [row for row in TRADE.iter_unpack(trades) if row[0] not in broken]
        counts["broken"] = len(trades) // TRADE.size - len(kept)
        trades = b"".join(TRADE.pack(*row) for row in kept)
    counts["by_type"] = {chr(kind): count for kind, count in enumerate(seen) if count}
    return trades, stocks, dict(counts)


def save(path, trades, stocks, counts):
    """One line of JSON with the counts and the names of the stocks, then the trades."""
    if ROOT in path.resolve().parents:
        raise ValueError("Keep the trades file outside the repository. The terms of the data are not known")
    with path.open("wb") as file:
        file.write(json.dumps({"counts": counts, "stocks": stocks}).encode() + b"\n")
        file.write(trades)


class Day:
    """The trades file, or a part of it. The file is in time order, and trade n is the same everywhere."""

    def __init__(self, path, begin=0, end=24 * 3600):
        with open(path, "rb") as file:
            header = json.loads(file.readline())
            data = file.read()
        self.counts = header["counts"]
        self.stocks = {int(number): name for number, name in header["stocks"].items()}
        times = memoryview(data)
        first, last = (self.search(times, second * 1_000_000_000) for second in (begin, end))
        self.trades = data[first * TRADE.size : last * TRADE.size]
        self.begin_ns = begin * 1_000_000_000

    @staticmethod
    def search(data, ns):
        """How many trades are earlier."""
        low, high = 0, len(data) // TRADE.size
        while low < high:
            middle = (low + high) // 2
            if TRADE.unpack_from(data, middle * TRADE.size)[1] < ns:
                low = middle + 1
            else:
                high = middle
        return low

    def messages(self):
        """Yield (first trade, one past the last, stock, time).

        A message holds what one incoming order traded at once: trades in one stock with one time.
        """
        first, held = 0, None
        for number, (_, ns, _, _, stock, _, _) in enumerate(TRADE.iter_unpack(self.trades)):
            if held != (stock, ns):
                if held:
                    yield first, number, *held
                first, held = number, (stock, ns)
        if held:
            yield first, len(self.trades) // TRADE.size, *held

    def candles(self, shift_ns):
        """Every minute of every stock in whole numbers. Shares no code with services/.

        The exchange's own order decides which trade is first and last: the order of the file.
        """
        minutes = {}
        for _, ns, shares, price, stock, _, _ in TRADE.iter_unpack(self.trades):
            candle = minutes.get(key := (stock, ns // MINUTE))
            if candle is None:
                minutes[key] = [price, price, price, price, shares, 1, shares * price]
                continue
            candle[1] = max(candle[1], price)
            candle[2] = min(candle[2], price)
            candle[3] = price
            candle[4] += shares
            candle[5] += 1
            candle[6] += shares * price
        return {
            ("nasdaq", self.stocks[stock], moment(minute * MINUTE + shift_ns)): (
                *(price / 10_000 for price in prices),
                float(shares),
                trades,
                notional / (shares * 10_000),
            )
            for (stock, minute), (*prices, shares, trades, notional) in minutes.items()
        }

    def last_values(self):
        """What Redis must hold at the end: the last trade of each stock and the mean of its last five."""
        last = {}
        for _, _, shares, price, stock, _, _ in TRADE.iter_unpack(self.trades):
            last[stock] = [*last.get(stock, []), (price, shares)][-5:]
        values = {}
        for stock, trades in last.items():
            place = f"nasdaq:{self.stocks[stock]}"
            values[f"crypto:{place}:price"] = trades[-1][0] / 10_000
            values[f"crypto:{place}:last_size"] = float(trades[-1][1])
            values[f"indicator:{place}:sma_5"] = sum(price for price, _ in trades) / 10_000 / len(trades)
        return values


def moment(ns):
    return datetime.fromtimestamp(ns // 1_000_000_000, UTC) + timedelta(microseconds=ns % 1_000_000_000 // 1000)


# The publisher, in its own process like services.ingestion.main.


class Nasdaq(BaseExchange):
    """One connection that carries a part of the stocks. Only the source of its messages is not production code."""

    name = "nasdaq"
    websocket_url = "never opened"
    subscriptions = normalize = None

    def __init__(self, server, day, plan, mine, together):
        super().__init__(server)
        self.day, self.plan, self.mine, self.together = day, plan, mine, together
        self.producer = None
        self.done = asyncio.Event()
        self.late = array("d")  # Milliseconds from the due time until publish() returned, per message.

    def build(self, first, last, stock, ns):
        product = self.day.stocks[stock]
        trades = []
        for number in range(first, last):
            match, _, shares, price, _, kind, side = TRADE.unpack_from(self.day.trades, number * TRADE.size)
            # Send the side that took the price. The file has none for a hidden order or a cross.
            taker = "SELL" if kind in b"EC" and side == b"B" else "BUY"
            trades.append(
                Trade(
                    exchange=self.name,
                    # IDs are compared as text when two trades have the same time, so all need the same length.
                    trade_id=f"{match:012d}",
                    product_id=product,
                    price=price / 10_000,
                    size=shares,
                    side=taker,
                    time=moment(ns + self.plan["shift_ns"]),
                )
            )
        return MarketTradeMessage.from_trades(exchange=self.name, trades=trades)

    async def publish(self, producer, message):
        self.producer = producer
        await super().publish(producer, message)

    async def messages(self, *, close_timeout=10):
        minute = self.plan["begin_ns"] // MINUTE
        for first, last, stock, ns in self.mine:
            due = ns + self.plan["shift_ns"]
            if self.plan["live"]:
                while (wait := due - time.time_ns()) > 0:
                    await asyncio.sleep(wait / 1e9)
            while not self.plan["live"] and minute < ns // MINUTE:
                await self.next_minute()
                minute += 1
            yield datetime.now(UTC), self.build(first, last, stock, ns)
            if self.plan["live"]:
                self.late.append((time.time_ns() - due) / 1e6)
        while not self.plan["live"] and minute < self.plan["last_minute"]:
            await self.next_minute()
            minute += 1
        self.done.set()
        await asyncio.Event().wait()  # Returning would look like a lost connection.

    async def next_minute(self):
        """Wait until Kafka has this minute from every connection.

        One that ran ahead would end the minute while others still have trades for it.
        """
        if self.producer:
            await self.producer.flush()
        await self.together.wait()


async def publish(plan):
    day = Day(plan["trades"], *plan["window"])
    shares = [[] for _ in range(plan["connections"])]
    for message in day.messages():
        shares[message[2] % len(shares)].append(message)
    together = asyncio.Barrier(len(shares))
    plan["last_minute"] = max(mine[-1][3] for mine in shares if mine) // MINUTE
    connections = [Nasdaq(plan["server"], day, plan, mine, together) for mine in shares]
    print("ready", flush=True)
    if plan["live"]:
        plan["shift_ns"] = int((await asyncio.to_thread(sys.stdin.readline)).strip())
    began, cpu = time.monotonic(), time.process_time()
    tasks = [asyncio.create_task(connection.run()) for connection in connections]
    waiting = asyncio.gather(*(connection.done.wait() for connection in connections))
    await asyncio.wait([waiting, *tasks], return_when=asyncio.FIRST_COMPLETED)
    if not waiting.done():
        raise RuntimeError("A connection stopped")
    for task in tasks:
        task.cancel()
    await asyncio.wait(tasks)  # Each stops its producer, which sends what is left.
    took = time.monotonic() - began
    late = [value for connection in connections for value in connection.late]
    print(
        json.dumps(
            {"seconds": round(took, 1), "cpu_seconds": round(time.process_time() - cpu, 1), "late": load.summary(late)}
        )
    )


# The replay, from the parent process.


class Replay:
    """Fresh services for one replay, so the real topic, groups and commands can be used unchanged."""

    def __init__(self, args, services):
        self.args, self.services = args, services
        self.server = services["bootstrap_server"]
        self.day = Day(args.trades, *args.window)
        self.sizes = array("I", (last - first for first, last, _, _ in self.day.messages()))
        names = load.worker_names(load.ROLES, args.workers)
        self.ports = dict(zip(names, load.free_ports(len(names)), strict=True))
        self.scraper = load.Scraper(self.ports)
        self.workers = {}
        self.publisher = None

    def start_workers(self):
        environment = dict(
            os.environ,
            DATABASE_URL=self.services["database_url"],
            REDIS_URL=self.services["redis_url"],
            KAFKA_BOOTSTRAP_SERVERS=self.server,
            SUPPORTED_EXCHANGES="nasdaq",
        )
        for name, port in self.ports.items():
            command = [sys.executable, "-m", "services.consumer.main", "--role", load.role_of(name)]
            command += ["--metrics-host", "127.0.0.1", "--metrics-port", str(port)]
            self.workers[name] = subprocess.Popen(command, cwd=ROOT, env=environment)

    def start_publisher(self, shift_ns):
        args = self.args
        plan = {
            "trades": str(args.trades.resolve()),
            "window": args.window,
            "begin_ns": self.day.begin_ns,
            "server": self.server,
            "connections": args.connections,
            "live": args.live,
            "shift_ns": shift_ns,
        }
        code = "import asyncio,json,sys; from scripts import nasdaq_day as t; "
        code += "asyncio.run(t.publish(json.loads(sys.argv[1])))"
        self.publisher = subprocess.Popen(
            [sys.executable, "-c", code, json.dumps(plan)],
            cwd=ROOT,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        if self.publisher.stdout.readline() != "ready\n":
            raise RuntimeError("The publisher did not start")

    def published(self):
        report = self.publisher.communicate()[0]
        if self.publisher.returncode:
            raise RuntimeError("The publisher failed")
        return json.loads(report)

    def check_alive(self):
        for name, process in self.workers.items():
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited with status {process.returncode}")

    def consumed(self, role):
        samples = self.scraper.samples
        return sum(samples[name][-1]["consumed"] for name in load.copies(self.ports, role) if samples[name])

    def run(self):
        asyncio.run(create_topic(self.server, "market_trades", self.args.partitions))
        try:
            with closing(psycopg2.connect(self.services["database_url"])) as connection:
                connection.autocommit = True
                with connection.cursor() as cursor:
                    result = {
                        "window": self.args.window,
                        "live": self.args.live,
                        "partitions": self.args.partitions,
                        "workers_per_group": self.args.workers,
                        "connections": self.args.connections,
                        "stocks": len({stock for *_, stock, _, _ in TRADE.iter_unpack(self.day.trades)}),
                        "trades": len(self.day.trades) // TRADE.size,
                        "messages": len(self.sizes),
                        "started": datetime.now(load.PACIFIC).isoformat(timespec="seconds"),
                        "load_average_at_start": round(os.getloadavg()[0], 1),
                    }
                    result |= self.at_its_own_speed(cursor) if self.args.live else self.as_fast_as_it_goes(cursor)
            pids = {name: process.pid for name, process in self.workers.items()} | self.services["service_pids"]
            used = load.cpu_seconds(pids.values())
            result["cpu_seconds"] = {name: round(used[pid], 1) for name, pid in pids.items()}
            last = {name: self.scraper.read(name) for name in self.ports}
            result["late_trades"] = sum(sample["late"] for sample in last.values())
            result["dead_letters"] = sum(sample["dead_letters"] for sample in last.values())
            return result
        finally:
            self.scraper.stop.set()
            for process in (*self.workers.values(), self.publisher):
                if process and process.poll() is None:
                    process.kill()
                    process.wait()

    def at_its_own_speed(self, cursor):
        """Play a part of the day as if it were happening now, with every worker listening."""
        self.start_workers()
        held = load.wait_for_partitions(self.workers, self.scraper, self.args.partitions)
        self.start_publisher(0)
        # Moved by whole minutes, so that each candle keeps its trades.
        start_ns = (time.time_ns() + 3_000_000_000) // MINUTE * MINUTE + MINUTE
        shift_ns = start_ns - self.day.begin_ns
        expected = self.day.candles(shift_ns)
        wanted = Counter(int(key[2].timestamp()) for key in expected)
        self.publisher.stdin.write(f"{shift_ns}\n")
        self.publisher.stdin.flush()
        self.scraper.start()
        complete, deadline = {}, (self.args.window[1] * 1_000_000_000 + shift_ns) / 1e9 + self.args.drain
        while len(complete) < len(wanted) and time.time() < deadline:
            self.check_alive()
            cursor.execute("SELECT extract(epoch FROM timestamp)::bigint, count(*) FROM candles_1m GROUP BY 1")
            now = time.time()
            for start, count in cursor.fetchall():
                if count == wanted[start]:
                    complete.setdefault(start, round(now - start - 60, 2))
            time.sleep(0.05)
        publisher = self.published()
        self.wait_for_all(deadline)
        time.sleep(2)  # Longer than an idle poll, so a candle too many would show.
        where = self.partitions()
        placed = [(where[stock], ns + shift_ns) for _, _, stock, ns in self.day.messages()]
        return {
            "published_after_due_ms": publisher["late"],
            "publisher_cpu_seconds": publisher["cpu_seconds"],
            "most_seconds_behind": {name: self.behind(name, held[name], placed) for name in self.ports if held[name]},
            "minute_end_to_last_candle_s": [complete.get(start) for start in sorted(wanted)],
            **self.check(cursor, expected),
        }

    def as_fast_as_it_goes(self, cursor):
        """Fill Kafka with the whole part first and only then start the workers.

        A worker that has read all of Kafka ends its minutes by the real clock. For it a day of
        2019 is over, so workers that keep up with the publisher would refuse nearly every trade.
        """
        midnight = datetime.fromisoformat(f"{self.args.date}T00:00-05:00")
        shift_ns = int(midnight.timestamp()) * 1_000_000_000
        self.start_publisher(shift_ns)
        publisher = self.published()
        expected = self.day.candles(shift_ns)
        self.start_workers()
        self.scraper.start()
        load.wait_for_partitions(self.workers, self.scraper, self.args.partitions)
        deadline = time.time() + self.args.drain
        began = min(s["at"] for all_of_it in self.scraper.samples.values() for s in all_of_it if s["consumed"]) / 1e9
        finished = {}
        while len(finished) < len(load.ROLES) and time.time() < deadline:
            self.check_alive()
            for role in load.ROLES.keys() - finished.keys():
                stored = role != "candles" or load.count_candles(cursor) >= len(expected)
                if stored and self.consumed(role) >= len(self.sizes):
                    finished[role] = time.time() - began
            time.sleep(1)
        time.sleep(2)
        trades = sum(self.sizes)
        return {
            "publisher": {
                "seconds": publisher["seconds"],
                "cpu_seconds": publisher["cpu_seconds"],
                "trades_per_second": round(trades / publisher["seconds"]),
                "messages_per_second": round(len(self.sizes) / publisher["seconds"]),
            },
            "workers": {
                role: {"seconds": round(took), "trades_per_second": round(trades / took)}
                for role, took in sorted(finished.items())
            },
            **self.check(cursor, expected),
        }

    def wait_for_all(self, deadline):
        while time.time() < deadline and any(self.consumed(role) < len(self.sizes) for role in load.ROLES):
            self.check_alive()
            time.sleep(0.2)

    def partitions(self):
        """{stock: the partition of its messages}"""
        return {
            stock: load.partition_of(("nasdaq", name), self.args.partitions) for stock, name in self.day.stocks.items()
        }

    def behind(self, name, mine, placed):
        """The most seconds that the next message of this worker was overdue, publisher's delay included."""
        due = array("q", (at for partition, at in placed if partition in mine))
        most = 0
        for sample in self.scraper.samples[name]:
            if sample["consumed"] < len(due):
                most = max(most, sample["at"] - due[sample["consumed"]])
        return round(most / 1e9, 2)

    def check(self, cursor, expected):
        columns = "exchange, product_id, timestamp, open, high, low, close, volume, trades, vwap"
        cursor.execute(f"SELECT {columns} FROM candles_1m")
        candles = load.compare(expected, cursor)
        values = self.day.last_values()
        with redis.Redis.from_url(self.services["redis_url"]) as client:
            found = client.mget(list(values))
        correct = sum(
            value is not None and isclose(float(value), want, rel_tol=1e-12)
            for value, want in zip(found, values.values(), strict=True)
        )
        return {"candles": candles, "final_redis_values": {"expected": len(values), "correct": correct}}


def clock(text):
    """Seconds since midnight in New York."""
    hours, minutes = re.fullmatch(r"(\d\d?):(\d\d)", text).groups()
    return int(hours) * 3600 + int(minutes) * 60


def parse(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    reader = commands.add_parser("extract", help="write every printed trade of the day to a compact file")
    reader.add_argument("itch", type=Path, help="the compressed file in the TotalView-ITCH 5.0 format")
    reader.add_argument("trades", type=Path, help="where to write the trades, outside this repository")
    player = commands.add_parser("replay", help="send the trades through the pipeline and compare every candle")
    player.add_argument("trades", type=Path)
    player.add_argument("--live", action="store_true", help="at the day's own speed, as if it were happening now")
    player.add_argument("--from", dest="begin", type=clock, default=0, metavar="HH:MM", help="New York time")
    player.add_argument("--to", dest="end", type=clock, default=24 * 3600, metavar="HH:MM")
    player.add_argument("--date", default="2019-12-30", help="the day to stamp the trades with when not live")
    player.add_argument("--partitions", type=int, default=1)
    player.add_argument("--workers", type=int, default=1, help="processes in each group")
    player.add_argument("--connections", type=int, default=4, help="of the publisher, which share out the stocks")
    player.add_argument("--drain", type=float, default=1800, help="seconds allowed to finish after the last trade")
    player.add_argument("--native-folder", type=Path, help="where the temporary Kafka and databases go")
    args = parser.parse_args(argv)
    if args.command == "replay":
        args.window = (args.begin, args.end)
    return args


def main(argv=None):
    args = parse(argv)
    if args.command == "extract":
        began = time.monotonic()
        with subprocess.Popen(["gzip", "-dc", str(args.itch)], stdout=subprocess.PIPE) as unpacked:
            trades, stocks, counts = extract(unpacked.stdout)
        if unpacked.returncode:
            raise RuntimeError("gzip could not read the whole file")
        save(args.trades, trades, stocks, counts)
        print(json.dumps({"seconds": round(time.monotonic() - began), "trades": len(trades) // TRADE.size, **counts}))
        return 0
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    with load.native_services(args.native_folder) as services:
        result = Replay(args, services).run()
    print(json.dumps(result))
    candles, final = result["candles"], result["final_redis_values"]
    right = candles["expected"] == candles["stored"] == candles["correct"] and final["expected"] == final["correct"]
    return int(not right)


if __name__ == "__main__":
    sys.exit(main())
