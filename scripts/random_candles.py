"""Try to make the candle worker store a wrong candle that does not say so.

Each run makes up a few minutes of trades and everything that can go wrong with them: lost
connections, a slow publisher, one that dies between two sends, two at once, trades that come late,
repeats, unreadable records, records that Kafka deletes, an exchange without watermarks, clocks
that jump, a topic that gets a second partition. The real worker reads that from a fake Kafka and
is killed, paused and restarted between any two of its steps, and its database fails. After every
batch and every kill, each stored candle that claims to be complete must equal the candle made from
the full list of trades.
"""

import argparse
import asyncio
import json
import os
import random
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from math import isclose
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import psycopg2
from aiokafka import TopicPartition
from psycopg2.extensions import make_dsn
from tenacity import RetryError

from services.consumer import ticker_consumer
from services.consumer.base_consumer import MAX_TRADE_SKEW, BaseConsumer
from services.consumer.offsets import OffsetTracker
from services.consumer.ticker_consumer import TickerConsumer
from services.database.database import ALL_MINUTES, Database
from services.market_data.models import ConnectionLost, MarketTradeMessage, Trade, Watermark

START = datetime(2026, 1, 1, tzinfo=UTC)
GRACE = 5
VALUES = ("open", "high", "low", "close", "volume", "trades", "vwap")


def at(seconds):
    return START + timedelta(seconds=seconds)


class FakeTable:
    """What services.database.database does in SQL, in plain Python. A test compares the two."""

    def __init__(self):
        self.by_key, self.gaps, self.state = {}, {}, {}

    def _new(self, candle):
        row = {"by_clock": False, "kafka_partition": None, "first_offset": None, "next_offset": None, **candle}
        minute = row["timestamp"]
        gap = any(
            exchange == row["exchange"] and start < minute + timedelta(minutes=1) and end >= minute
            for (exchange, start), end in self.gaps.items()
        )
        return {**row, "gap": gap, "late_trades": 0}

    def _judge(self, row):
        never = START - timedelta(days=9999)
        closed_to, settled_to = self.state.get((row["exchange"], row["kafka_partition"]), (never, never))
        doubt = row["gap"] or row["by_clock"] or row["late_trades"] or row["kafka_partition"] is None
        told = row["timestamp"] + timedelta(minutes=2) <= closed_to
        return {**row, "complete": not doubt and told and row["timestamp"] < settled_to}

    @staticmethod
    def _key(candle):
        return candle["exchange"], candle["product_id"], candle["timestamp"]

    def insert_candle(self, candle):
        new, old = self._new(candle), self.by_key.get(self._key(candle))
        if old is None:
            self.by_key[self._key(candle)] = new
            return
        if None in (old["first_offset"], new["first_offset"]):
            return
        same = old["kafka_partition"] == new["kafka_partition"]
        if same and new["first_offset"] <= old["first_offset"] and new["next_offset"] >= old["next_offset"]:
            new["gap"] |= old["gap"]
            new["by_clock"] &= old["by_clock"]
            self.by_key[self._key(candle)] = new
        elif not same or new["first_offset"] < old["first_offset"] or new["next_offset"] > old["next_offset"]:
            self.by_key[self._key(candle)] = {**old, "gap": True}

    def add_late_trades(self, candle, offsets):
        old = self.by_key.get(self._key(candle))
        if old is None:
            self.by_key[self._key(candle)] = self._new(candle)
            return
        if old["next_offset"] is None:
            return
        same = old["kafka_partition"] == candle["kafka_partition"]
        count = sum(1 for offset in offsets if not same or offset >= old["next_offset"])
        if count:
            place = candle["next_offset"] if same else old["next_offset"]
            late = old["late_trades"] + count
            gap = old["gap"] or not same
            self.by_key[self._key(candle)] = {**old, "late_trades": late, "next_offset": place, "gap": gap}

    def insert_gap(self, exchange, lost_from, lost_to):
        self.gaps[exchange, lost_from] = max(lost_to, self.gaps.get((exchange, lost_from), lost_to))
        for key, row in self.by_key.items():
            inside = lost_from - timedelta(minutes=1) < row["timestamp"] <= lost_to
            if row["exchange"] == exchange and inside and row["kafka_partition"] is not None:
                self.by_key[key] = {**row, "gap": True}

    def save_feed_state(self, exchange, partition, closed_to, settled_to):
        old = self.state.get((exchange, partition), (closed_to, settled_to))
        self.state[exchange, partition] = max(closed_to, old[0]), max(settled_to, old[1])

    def load_feed_state(self):
        return dict(self.state)

    def dump(self):
        return {key: self._judge(row) for key, row in self.by_key.items()}

    def disconnect(self):
        pass


# Making up a feed.


class World:
    """The trades of one run, and the Kafka log they led to.

    trades[(exchange, product, minute)][id] = [
        the trade,
        its partition and offset, or None if it was lost or refused,
        its partition and offset if it came only after its minute was settled, else None,
    ]
    """

    def __init__(self, seed):
        self.rng = rng = random.Random(seed)
        self.partitions = rng.choice([1, 1, 1, 2])
        self.trades = defaultdict(dict)
        self.arrives = {}  # When the exchange sent each trade.
        self.trouble = set()
        self.minutes = rng.randint(2, 6)
        # When the topic gets its second partition. docs/OPERATIONS.md stops all publishers for that, or they run on.
        self.grows, self.stops = None, rng.random() < 0.5
        if rng.random() < 0.15:
            self.partitions, self.grows = 2, rng.uniform(0, self.minutes * 60)
            self.trouble.add("grown")
        self.log = [[] for _ in range(self.partitions)]
        self.clocks = {}  # By exchange, how far the publisher's clock is off: [(from when, by how much)].
        self.products = ["BTC-USD", "ETH-USD"][: rng.randint(1, 2)]
        messages = []  # (time sent, order, exchange, what)
        calm = rng.random() < 0.15
        for number in range(rng.randint(1, 3)):
            messages += self.feed(f"x{number}", calm)
        messages.sort(key=lambda message: message[:2])
        told = {}
        for sent, _, exchange, what in messages:
            self.append(sent, exchange, what, told)
        self.grown_at = sum(record.sent <= (self.grows or 0) for record in self.log[0])
        self.end = max(sent for sent, *_ in messages) + 1

    def feed(self, exchange, calm):
        rng, length = self.rng, self.minutes * 60
        chance = (lambda p: False) if calm else (lambda p: rng.random() < p)
        # The exchange's clock is ahead, or the publisher's is behind, which looks the same. Then no outage may come.
        alone = self.grows is None or not self.stops
        ahead = rng.choice([30, 90, 200]) if alone and chance(0.1) else rng.uniform(-1, 1)
        silent = chance(0.08)  # Like the demo publisher: no watermarks at all.
        late_share = rng.choice([0.05, 0.3]) if chance(0.4) else 0
        if ahead > 2:
            self.trouble.add("clock ahead")
        if silent:
            self.trouble.add(f"{exchange} silent")
        self.clocks[exchange] = [] if silent or ahead > 2 or not chance(0.15) else self.jumps(length)
        # A gap says when trades were lost by the publisher's clock, so a clock that is far off cannot have one.
        outages = []
        while ahead < 2 and not silent and chance(0.35) and len(outages) < 3:
            begin = rng.uniform(0, length)
            outages.append((begin, begin + rng.choice([2, 20, 100]) * rng.random(), rng.random() < 0.4))
        if self.grows is not None and self.stops and not silent:
            outages.append((self.grows - rng.uniform(0, 3), self.grows + rng.uniform(0, 100), True))
        outages.sort()
        out = []
        order = iter(range(10**9))
        # A second publisher of the same exchange, as when a new one starts before the old one has stopped.
        twin = None
        if not silent and ahead < 2 and self.grows is None and chance(0.1):
            self.trouble |= {"twin", "repeat"}
            twin = sorted(rng.uniform(0, length + 200) for _ in range(2))
        twins = []
        for number in range(rng.randint(3, 25)):
            made = rng.uniform(2, length)
            delay = rng.uniform(1, GRACE - 1) if rng.random() < 0.5 else rng.uniform(0, 1)
            if late_share and rng.random() < late_share:
                delay = rng.choice([10, 60, 200, 500]) * rng.uniform(0.5, 1)
                self.trouble.add("late")
            trade = Trade(
                exchange=exchange,
                product_id=rng.choice(self.products),
                trade_id=str(number),
                time=at(made + ahead),
                price=rng.randint(1, 50),
                size=rng.randint(1, 9),
                side="BUY",
            )
            arrives = made + delay
            if twin and twin[0] <= arrives <= twin[1]:
                twins.append((arrives, next(order), exchange, trade))
            # Nobody can know of a trade that goes missing after its minute was settled, so that happens only before.
            # If there are two publishers, the other one can have settled it already.
            settles = (made + ahead) // 60 * 60 + 120 + GRACE
            lost = any(
                (begin <= arrives <= end or begin <= made <= end)
                and (delay < GRACE or not twin and max(begin, self.wall(exchange, begin)) < settles)
                for begin, end, _ in outages
            )
            noticed = delay < GRACE or not twin and max(arrives, self.wall(exchange, arrives)) < settles
            unreadable = not lost and not silent and ahead < 2 and noticed and chance(0.01)
            minute = trade.time.replace(second=0, microsecond=0)
            place = self.trades[exchange, trade.product_id, minute]
            place[trade.trade_id] = [trade, None, None]
            self.arrives[exchange, trade.trade_id] = arrives
            if lost or unreadable:
                self.trouble.add("lost" if lost else "unreadable")
            if unreadable:
                out.append((made + delay, next(order), exchange, trade.product_id))
            elif not lost:
                out.append((made + delay, next(order), exchange, trade))
                if chance(0.1):
                    self.trouble.add("repeat")
                    again = made + delay + rng.choice([0, 3, 100]) * rng.random()
                    out.append((again, next(order), exchange, trade))
        if not silent:
            # After the last trade the feed goes on long enough for every minute to settle.
            begin = -rng.uniform(GRACE + 1, 40)
            out += self.words(exchange, outages, begin, self.last_word(exchange, length), order, out)
        out = self.slow_down(out, chance)
        if twin:
            out += self.slow_down(twins + self.words(exchange, [], *twin, order, twins), chance)
        return out

    def jumps(self, length):
        """A clock that is set wrong for a while, or was wrong from the start. It is right again before a minute
        that it has already given a word on: nobody notices a clock that stays wrong."""
        rng = self.rng
        self.trouble.add("clock jump")
        off = rng.choice([20, 90, 400, 1000]) * rng.choice([1, -1])
        begin = rng.choice([-100, rng.uniform(0, length)])
        return [(begin, off), (max(begin, 0) + rng.uniform(0, 1) * min(abs(off), length) * 0.9, 0)]

    def last_word(self, exchange, length):
        return length + 700 + max((off for _, off in self.clocks[exchange]), default=0)

    def wall(self, exchange, now):
        """What the publisher's clock says."""
        return now + next((off for begin, off in reversed(self.clocks[exchange]) if begin <= now), 0)

    def words(self, exchange, outages, now, until, order, trades):
        """The watermarks and lost connections of a publisher that keeps its promises."""
        rng, out = self.rng, []
        step = rng.choice([1, 3, 10])
        last, unknown = None, True
        wall = self.wall(exchange, now)
        out.append((now, next(order), exchange, self.lost(exchange, None, wall)))
        pending = list(outages)
        while now < until:
            now += step
            before, wall = wall, self.wall(exchange, now)
            if pending and now >= pending[0][0]:
                begin, end, restarted = pending.pop(0)
                self.trouble.add("lost")
                unknown = last is None or restarted
                beat = max(now, begin)
                while beat < end and not restarted:
                    said = self.lost(exchange, None if unknown else last, self.wall(exchange, beat))
                    out.append((beat, next(order), exchange, said))
                    beat += rng.choice([1, 15])
                same_clock = abs(self.wall(exchange, begin) - begin - (before - (now - step))) < 1
                if restarted and self.partitions > 1 and rng.random() < 0.5 and begin > now - step and same_clock:
                    # It died between two sends, so only the first partition has its last word.
                    word = Watermark(exchange=exchange, through=at(self.wall(exchange, begin)))
                    out.append((begin, next(order), exchange, (word,)))
                # Every outage that began by the time of the next watermark must be told before it.
                now = max(end, now)
                wall = self.wall(exchange, now)
                out.append((now, next(order), exchange, self.lost(exchange, None if unknown else last, wall)))
                if restarted:
                    last = None
                continue
            if abs(wall - before - step) > 1 or (self.grows is not None and now - step < self.grows <= now):
                # The minutes that could still be corrected will now settle too early, or lie in two partitions.
                start = None if last is None else last - 60
                published = (what.time for sent, _, _, what in trades if sent <= now and isinstance(what, Trade))
                newest = (max(published, default=START) - START).total_seconds()
                end = max(wall, last or wall, newest)
                out.append((now, next(order), exchange, self.lost(exchange, start, end)))
            if last is None or wall > last:
                out.append((now, next(order), exchange, Watermark(exchange=exchange, through=at(wall))))
                last = wall
        return out

    @staticmethod
    def lost(exchange, start, end):
        return ConnectionLost(
            exchange=exchange, start=None if start is None else at(start), end=at(max(end, start or end))
        )

    def slow_down(self, out, chance):
        """Hold the queue back for a while, as a publisher does that waits for Kafka. The order stays."""
        rng = self.rng
        out.sort(key=lambda message: message[:2])
        if not chance(0.25):
            return out
        self.trouble.add("slow")
        begin = rng.uniform(0, self.minutes * 60)
        end = begin + rng.choice([20, 100, 500])
        if self.grows is not None and begin < self.grows:
            end = min(end, self.grows)  # Its last messages from before find one partition.
        return [(end if begin <= sent < end else sent, place, *rest) for place, (sent, _, *rest) in enumerate(out)]

    def append(self, sent, exchange, what, told):
        stamp = int((START.timestamp() + self.wall(exchange, sent)) * 1000)
        partitions = self.partitions if self.grows is None or sent > self.grows else 1
        if isinstance(what, Trade):
            partition = hash_of(exchange, what.product_id) % partitions
            value = MarketTradeMessage.from_trades(exchange=exchange, trades=[what]).model_dump_json().encode()
            minute = what.time.replace(second=0, microsecond=0)
            entry = self.trades[exchange, what.product_id, minute][what.trade_id]
            # A trade too far ahead of its record is refused, as if it was unreadable.
            refused = what.time > at(self.wall(exchange, sent)) + MAX_TRADE_SKEW
            if entry[1] is None and entry[2] is None:
                place = partition, len(self.log[partition])
                entry[1] = None if refused else place
                # Did this trade come only after its minute was settled?
                # In a topic that grows it can go to the other partition, whose worker cannot correct the candle.
                settles = minute + timedelta(seconds=(120 if self.grows is None else 60) + GRACE)
                # Only the exchange can break this promise. If the publisher was slow, it has not promised yet.
                # A second publisher speaks for both, and knows of no late trade that the slow one still holds.
                came = at(self.arrives[exchange, what.trade_id])
                grace = timedelta(seconds=GRACE)
                due = what.time + grace if "twin" in self.trouble else settles - grace
                late = came >= due and told.get(exchange, START) >= settles
                entry[2] = place if late else None
            targets = [partition]
        elif isinstance(what, str):
            targets, value = (
                [hash_of(exchange, what) % partitions],
                self.rng.choice([b"{", exchange_only(exchange)]),
            )
        elif isinstance(what, tuple):
            targets, value = [0], what[0].model_dump_json().encode()
            told[exchange] = max(what[0].through, told.get(exchange, START))
        else:
            targets, value = range(partitions), what.model_dump_json().encode()
            if isinstance(what, Watermark):
                told[exchange] = max(what.through, told.get(exchange, START))
        for partition in targets:
            log = self.log[partition]
            log.append(
                SimpleNamespace(
                    topic="market_trades", partition=partition, offset=len(log), value=value, timestamp=stamp, sent=sent
                )
            )


def exchange_only(exchange):
    return json.dumps({"exchange": exchange}).encode()


def hash_of(exchange, product):
    return sum(map(ord, exchange + product))  # hash() differs between processes.


def candle(trades):
    """The simple reference: sort and add up."""
    ordered = sorted((trade.time, trade.trade_id, trade.price, trade.size) for trade in trades)
    prices = [price for _, _, price, _ in ordered]
    volume = sum(size for *_, size in ordered)
    value = sum(price * size for *_, price, size in ordered)
    return prices[0], max(prices), min(prices), prices[-1], volume, len(ordered), value / volume


# Running the worker.


class Killed(BaseException):
    """Not an Exception, so nothing in the worker can catch it and carry on."""


class Wrong(BaseException):
    pass


class Run:
    def __init__(self, seed, table):
        self.seed = seed
        self.world = World(seed)
        self.rng = random.Random(seed + 10**9)
        self.table = table
        self.committed = {}
        self.first = [0] * self.world.partitions  # The oldest record Kafka still has.
        self.done = [0] * self.world.partitions  # The furthest position of any finished batch.
        self.given = [0] * self.world.partitions  # The furthest position of any batch.
        self.now = 0.0
        self.counted = {}
        self.stats = Counter()
        self.calm = not self.world.trouble
        # aiokafka looks for new partitions every five minutes.
        self.seen = (self.world.grows or 0) + (0 if self.world.stops else self.rng.uniform(0, 300))
        self.asleep = self.replaced = False
        self.plan()

    def plan(self):
        """Choose how many steps from now the worker is killed, or paused while another takes over."""
        self.kill_in = self.pause_in = self.fail_in = None
        dice = self.rng.random()
        if dice < 0.5:
            self.kill_in = int(self.rng.expovariate(1 / 40)) + 1
        elif dice < 0.65:
            self.pause_in = int(self.rng.expovariate(1 / 15)) + 1
        elif dice < 0.75:
            self.fail_in, self.fails = int(self.rng.expovariate(1 / 15)) + 1, self.rng.choice([1, 3, 30])
        # The clock of this worker's machine, which it asks only when it has read everything.
        self.skew = self.rng.choice([-400, 60, 400]) if not self.calm and self.rng.random() < 0.05 else 0

    def step(self, database=False):
        if self.asleep:
            return
        if self.kill_in is not None:
            self.kill_in -= 1
            if self.kill_in <= 0:
                raise Killed
        if database and self.pause_in is not None:
            self.pause_in -= 1
            if self.pause_in <= 0:
                self.take_over()

    def fail(self):
        """The database cannot be reached for a few tries. It may have done what it was asked just before."""
        if self.asleep or self.fail_in is None:
            return
        self.fail_in -= 1
        if self.fail_in <= 0:
            self.fails -= 1
            if self.fails <= 0:
                self.fail_in = None
            self.stats["database errors"] += 1
            raise psycopg2.OperationalError("gone")

    def take_over(self):
        """The worker in hand hangs in the middle of a write. Another one starts, works, and goes. Then it wakes up."""
        self.pause_in, self.asleep = None, True
        self.stats["pauses"] += 1
        other = self.worker()
        asyncio.run(self.work(other, self.rng.randint(1, 6)))
        self.asleep, self.replaced = False, True

    def worker(self):
        with patch.object(BaseConsumer, "__init__", without_kafka):
            worker = TickerConsumer(Steps(self), timedelta(seconds=GRACE))
        worker.dlq_producer = SimpleNamespace(send_and_wait=nothing)
        worker.consumer = Kafka(self)
        worker.places = [
            max(self.committed.get(number, 0), self.first[number]) for number in range(self.world.partitions)
        ]
        return worker

    async def work(self, worker, batches):
        for _ in range(batches):
            hurry = 5 if self.now > self.world.minutes * 60 + 120 else 1  # Only the feeds' last words are left.
            self.now += self.rng.choice([0, 0, 0.5, 5, 40]) * hurry
            batch = {}
            for number, log in enumerate(self.world.log):
                place = max(worker.places[number], self.first[number])
                until = self.now
                if number and self.world.grows is not None:
                    empty = not self.world.stops or self.done[0] >= self.world.grown_at
                    if not empty or self.now < self.seen:
                        until = self.world.grows  # By hand, nobody adds a partition before the first one is empty.
                records = [r for r in log[place : place + self.rng.choice([1, 5, 30, 200])] if r.sent <= until]
                if records:
                    batch[TopicPartition("market_trades", number)] = records
                    worker.places[number] = records[-1].offset + 1
                    self.given[number] = max(self.given[number], worker.places[number])
            await worker._process_batch(batch)
            self.done = [max(pair) for pair in zip(self.done, worker.places, strict=True)]
            self.check()
            if self.rng.random() < 0.002:
                self.expire(running=True)

    def execute(self):
        if self.rng.random() < 0.3:
            self.now = self.world.end * self.rng.random()  # Start with a backlog.
        FakeClock.run = self
        finished = False
        while not finished:
            worker = self.worker()
            try:
                while not finished:
                    asyncio.run(self.work(worker, 8))
                    if self.rng.random() < 0.03:
                        break  # Stopped, or the partition was given to another worker, between two batches.
                    everything = worker.places == [len(log) for log in self.world.log]
                    finished = everything and self.now > self.world.end + 1000
            except (Killed, RetryError, psycopg2.OperationalError):
                self.stats["kills"] += 1
                self.check()
                if hasattr(self.table, "get_candles"):
                    self.check_longer_bars(final=False)
            self.plan()
            if self.rng.random() < 0.1:
                self.expire()
        self.check(final=True)
        if hasattr(self.table, "get_candles"):
            self.check_longer_bars(final=True)
        return self.stats

    def expire(self, running=False):
        """Kafka deletes records that nobody has read. No worker ran for long, or the one that runs is behind."""
        number = self.rng.randrange(self.world.partitions)
        log = self.world.log[number]
        cut = min(self.done[number] + self.rng.randint(1, 60), len(log) - 1)
        pinned = not running and self.rng.random() < 0.3
        if pinned:  # Records that were read, but that the next worker needs again.
            read = min(self.done[number], len(log) - 1)
            cut = self.rng.randint(min(self.committed.get(number, 0), read), read)
        if cut <= max(self.first[number], self.committed.get(number, 0)) or self.given[number] != self.done[number]:
            return
        for trades in self.world.trades.values():
            for tid, (*_, late) in list(trades.items()):
                if late and late[0] == number and self.done[number] <= late[1] < cut:
                    # Late, and then lost: nobody can know that it was ever there, unless it is repeated later.
                    value = log[late[1]].value
                    again = next(((number, record.offset) for record in log[cut:] if record.value == value), None)
                    if again:
                        trades[tid][1:] = again, again
                    else:
                        del trades[tid]
        self.first[number] = cut
        self.now = max(self.now, log[cut].sent)
        self.world.trouble |= {"expired", "overtaken"} if running or pinned else {"expired"}

    # Checking.

    def check(self, final=False):
        rows = self.table.dump()
        self.stats["checks"] += 1
        for key, row in rows.items():
            total = row["trades"] + row["late_trades"]
            # Late trades from a second partition are forgotten when the first one stores its candle again. A worker
            # that lost records within a minute has more trades than its range says, so the next one can have fewer.
            # A repeat that was counted as late is forgotten when a candle from more records takes its place.
            arrived = sum(place is not None for _, place, _ in self.world.trades[key].values())
            if total < min(self.counted.get(key, 0), arrived) and not self.world.trouble & {"grown", "overtaken"}:
                raise Wrong(f"seed {self.seed}: {key} went from {self.counted[key]} trades to {total}")
            self.counted[key] = total
            if row["complete"] and not self.right([key], row, final):
                raise Wrong(f"seed {self.seed}: {key} is wrong and does not say so: {row}")
        if final:
            self.check_final(rows)

    def check_longer_bars(self, final):
        """A five-minute bar must also know of minutes that have no row, and of those still to come."""
        minutes = defaultdict(list)
        for exchange, product, minute in list(self.world.trades):
            bar = minute.replace(minute=minute.minute // 5 * 5)
            minutes[exchange, product, bar].append((exchange, product, minute))
        for exchange, product in {key[:2] for key in minutes}:
            for row in self.table.get_candles(product, 1000, exchange, resolution="5m"):
                self.stats["longer bars"] += 1
                self.stats["complete longer bars"] += row["complete"]
                if row["complete"] and not self.right(minutes[exchange, product, row["timestamp"]], row, final):
                    raise Wrong(f"seed {self.seed}: five minutes are wrong and do not say so: {row}")

    def right(self, keys, row, final):
        """Nobody can know of a trade that comes after its minute is settled. It counts once the worker has read it."""
        known, later = [], []
        for key in keys:
            for trade, _, late in self.world.trades[key].values():
                unread = late and late[1] >= self.done[late[0]] and not final
                (later if unread else known).append((late, trade))
        got = tuple(row[name] for name in VALUES)
        # A killed worker may have stored trades of a batch that it did not finish.
        later = sorted((pair for pair in later if pair[0][1] < self.given[pair[0][0]]), key=lambda pair: pair[0])
        for count in range(len(later) + 1):
            trades = [trade for _, trade in known + later[:count]]
            if trades and all(isclose(a, b, rel_tol=1e-12) for a, b in zip(got, candle(trades), strict=True)):
                return True
        return False

    def check_final(self, rows):
        trouble = self.world.trouble
        for key, trades in self.world.trades.items():
            arrived = [trade for trade, place, _ in trades.values() if place and self.kept(place)]
            row = rows.get(key)
            if row is None:
                if arrived:
                    raise Wrong(f"seed {self.seed}: {key} has trades in Kafka and no candle")
                continue
            self.stats["candles"] += 1
            self.stats["complete"] += row["complete"]
            if not trades:
                continue
            truth = candle([trade for trade, *_ in trades.values()])
            wrong = not all(isclose(row[name], value) for name, value in zip(VALUES, truth, strict=True))
            self.stats["wrong and marked"] += wrong
            if not trouble and not row["complete"]:
                raise Wrong(f"seed {self.seed}: {key} is marked although nothing went wrong: {row}")
            # A minute that is split over two partitions is marked, and keeps the trades of one of them.
            if not trouble & {"expired", "grown"} and row["trades"] + row["late_trades"] < len(arrived):
                raise Wrong(f"seed {self.seed}: {key} does not account for every trade: {row}")
            if not trouble & {"repeat", "expired", "grown"} and row["trades"] + row["late_trades"] != len(arrived):
                raise Wrong(f"seed {self.seed}: {key} counts a late trade twice: {row}")
        self.stats["runs without trouble"] += not trouble
        for name in trouble:
            self.stats[f"runs with {name.split()[-1]}"] += 1

    def kept(self, place):
        return place[1] >= self.first[place[0]]


def without_kafka(worker, group_id):
    worker.group_id = group_id
    worker._offsets = OffsetTracker()


async def nothing(*args, **kwargs):
    pass


class FakeClock(datetime):
    run = None

    @classmethod
    def now(cls, tz=None):
        return at(cls.run.now + cls.run.skew)


class Kafka:
    def __init__(self, run):
        self.run = run

    async def committed(self, partition):
        self.run.step()
        return self.run.committed.get(partition.partition)

    async def end_offsets(self, partitions):
        self.run.step()
        logs = self.run.world.log
        return {tp: sum(record.sent <= self.run.now for record in logs[tp.partition]) for tp in partitions}

    async def commit(self, offsets):
        if self.run.replaced and not self.run.asleep:
            self.run.replaced = False
            raise Killed  # Kafka refuses the commit of a worker that was replaced.
        self.run.step()
        for partition, offset in offsets.items():
            self.run.committed[partition.partition] = offset
        self.run.step()


class Steps:
    """The table, with a chance to die or hang before and after each statement."""

    def __init__(self, run):
        self.run = run

    def __getattr__(self, name):
        method = getattr(self.run.table, name)

        def call(*args):
            self.run.step(database=True)
            self.run.fail()
            result = method(*args)
            self.run.fail()
            self.run.step(database=True)
            return result

        return call


class RealTable(Database):
    """The production SQL in a schema of its own."""

    def __init__(self, url, name):
        self.connection_string = make_dsn(url, options=f"-c search_path={name} -c synchronous_commit=off")
        self._pool = None
        self.connection = self.connect()
        self.ensure_schema()

    def clear(self):
        with self.connection.cursor() as cursor:
            cursor.execute("TRUNCATE candles_1m, feed_gaps, feed_state")

    def dump(self):
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT * FROM candles_1m")
            names = [column.name for column in cursor.description]
            rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
            cursor.execute(f"SELECT exchange, product_id, timestamp FROM ({ALL_MINUTES}) AS candles WHERE complete")
            complete = set(cursor.fetchall())
        keys = [(row["exchange"], row["product_id"], row["timestamp"]) for row in rows]
        return {key: {**row, "complete": key in complete} for key, row in zip(keys, rows, strict=True)}


def try_seed(seed, table):
    """Play one run. Returns its statistics, or raises AssertionError with the seed."""
    try:
        with patch.object(ticker_consumer, "datetime", FakeClock), patch("tenacity.nap.time.sleep"):
            return Run(seed, table).execute()
    except Wrong as wrong:
        raise AssertionError(*wrong.args) from wrong


def try_seeds(seeds, url=None):
    total = Counter()
    if url is None:
        for seed in seeds:
            total += try_seed(seed, FakeTable())
        return total
    name = "flux_random_" + uuid4().hex
    with closing(psycopg2.connect(url)) as owner, owner.cursor() as cursor:
        owner.autocommit = True
        cursor.execute(f"CREATE SCHEMA {name}")
        try:
            table = RealTable(url, name)
            for seed in seeds:
                table.clear()
                total += try_seed(seed, table)
            table.disconnect()
        finally:
            cursor.execute(f"DROP SCHEMA {name} CASCADE")
    return total


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=20_000)
    parser.add_argument("--seed", type=int, default=0, help="the first seed")
    parser.add_argument("--jobs", type=int, default=os.cpu_count())
    parser.add_argument("--database-url", help="use the production SQL in this disposable PostgreSQL")
    args = parser.parse_args()
    seeds = range(args.seed, args.seed + args.runs)
    parts = [seeds[start : start + 100] for start in range(0, len(seeds), 100)]
    total = Counter()
    with ProcessPoolExecutor(args.jobs) as pool:
        for part in pool.map(try_seeds, parts, [args.database_url] * len(parts)):
            total += part
    print(json.dumps({"runs": args.runs, "unmarked wrong candles": 0, **dict(sorted(total.items()))}, indent=1))


if __name__ == "__main__":
    main()
