"""Books from made-up messages in the exchanges' real formats."""

import gzip
import json
import random
import signal
import subprocess
import sys
import zlib

import pytest

pl = pytest.importorskip("polars", reason="needs the research group: uv sync --group research")

from research import books  # noqa: E402
from research.books import SCHEMA, Side, iso_ns, make_level, read_quotes, write_quotes  # noqa: E402

GAP = (None, None, None, None)


# ---- Writing recordings ----


def write_recording(path, lines):
    """`lines` holds (t_ns, venue, message). A message that is a string is stored as it is, None is a gap."""
    with gzip.open(path, "wb") as file:
        for t_ns, venue, message in lines:
            kind = "gap" if message is None else "message"
            payload = "ConnectionClosedError" if message is None else message
            payload = payload if isinstance(payload, str) else json.dumps(payload)
            file.write(f"{t_ns}\t{venue}\tBTC\t{kind}\t{payload}\n".encode())
    return path


def quotes_of(path, venue, messages):
    """Record the messages 1 ns apart, and return the rows without the gap at the end of the file, and the report."""
    table, report = read_quotes(
        write_recording(path / "a.gz", [(t, venue, message) for t, message in enumerate(messages, 1)])
    )
    assert table.schema == SCHEMA
    assert table["t_ns"].is_sorted()
    assert set(table["venue"]) <= {venue} and set(table["asset"]) <= {"BTC"}
    assert table["bid"].null_count() == sum(report.gaps.values())
    assert report.rows == table.height
    rows = table.select("bid", "ask", "bid_qty", "ask_qty").rows()
    if report.gaps.pop((venue, "BTC", "end of file"), 0):
        rows.pop()
    return rows, report


def reasons(report):
    return {reason: count for (_, _, reason), count in report.gaps.items()}


def coinbase(sequence, kind, *updates, timestamp="2026-01-02T03:04:05.123456789Z"):
    rows = [
        {"side": side, "event_time": timestamp, "price_level": price, "new_quantity": size}
        for side, price, size in updates
    ]
    event = {"type": kind, "product_id": "BTC-USD", "updates": rows}
    return {
        "channel": "l2_data",
        "client_id": "",
        "timestamp": timestamp,
        "sequence_num": sequence,
        "events": [event],
    }


def kraken(kind, bids, asks, checksum, timestamp="2026-01-02T03:04:05.123456Z"):
    """Built by hand, because json.dumps would drop the zeros at the end of a number."""

    def side(rows):
        return "[" + ",".join(f'{{"price":{price},"qty":{size}}}' for price, size in rows) + "]"

    return (
        f'{{"channel":"book","type":"{kind}","data":[{{"symbol":"BTC/USD","bids":{side(bids)},"asks":{side(asks)},'
        f'"checksum":{checksum},"timestamp":"{timestamp}"}}]}}'
    )


def crc(bids, asks):
    """Kraken's checksum of two lists of (price, size) texts, best first. Written apart from the code it tests."""
    text = ""
    for price, size in asks[:10] + bids[:10]:
        text += str(int(price.replace(".", ""))) + str(int(size.replace(".", "")))
    return zlib.crc32(text.encode())


def bitstamp(micros, bids, asks):
    data = {"timestamp": str(micros // 10**6), "microtimestamp": str(micros), "bids": bids, "asks": asks}
    return {"event": "data", "channel": "order_book_btcusd", "data": data}


SUBSCRIBED = {"event": "subscribed", "channel": "book", "chanId": 17, "symbol": "tBTCUSD", "prec": "P0", "len": "25"}


# ---- The four formats ----


def test_coinbase(tmp_path):
    rows, report = quotes_of(
        tmp_path,
        "coinbase",
        [
            {"channel": "subscriptions", "sequence_num": 0, "events": [{"subscriptions": {"level2": ["BTC-USD"]}}]},
            coinbase(1, "snapshot", ("bid", "100.00", "1"), ("bid", "99.99", "5"), ("offer", "100.01", "2")),
            {"channel": "heartbeats", "sequence_num": 2, "events": [{"heartbeat_counter": 1}]},
            coinbase(3, "update", ("bid", "99.99", "7")),  # below the best bid: no row
            coinbase(4, "update", ("bid", "100.00", "0"), ("offer", "100.01", "0"), ("offer", "100.02", "3")),
            coinbase(5, "update", ("offer", "100.02", "4")),  # only the size at the best ask
        ],
    )
    assert rows == [(100.0, 100.01, 1.0, 2.0), (99.99, 100.02, 7.0, 3.0), (99.99, 100.02, 7.0, 4.0)]
    assert not report.gaps and not report.no_row and report.messages == 6


# The example book from Kraken's own guide to this checksum, with the value they publish for it.
KRAKEN_ASKS = """45285.2 0.00100000 45286.4 1.54571953 45286.6 1.54571109 45289.6 1.54560911 45290.2 0.15890660
45291.8 1.54553491 45294.7 0.04454749 45296.1 0.35380000 45297.5 0.09945542 45299.5 0.18772827""".split()
KRAKEN_BIDS = """45283.5 0.10000000 45283.4 1.54582015 45282.1 0.10000000 45281.0 0.10000000 45280.3 1.54592586
45279.0 0.07990000 45277.6 0.03310103 45277.5 0.30000000 45277.3 1.54602737 45276.6 0.15445238""".split()
ASKS = list(zip(KRAKEN_ASKS[::2], KRAKEN_ASKS[1::2], strict=True))
BIDS = list(zip(KRAKEN_BIDS[::2], KRAKEN_BIDS[1::2], strict=True))
KRAKEN_CRC = 3310070434


def test_kraken_checksum_of_their_own_example(tmp_path):
    rows, report = quotes_of(tmp_path, "kraken", [kraken("snapshot", BIDS, ASKS, KRAKEN_CRC)])
    assert rows == [(45283.5, 45285.2, 0.1, 0.001)]
    assert not report.gaps


def test_kraken_update_pushes_a_level_out(tmp_path):
    new = ("45285.0", "0.50000000")
    after = crc(BIDS, [new, *ASKS])
    returned = ("45299.5", "0.10000000")
    rows, report = quotes_of(
        tmp_path,
        "kraken",
        [
            '{"channel":"status","type":"update","data":[{"system":"online"}]}',
            '{"method":"subscribe","result":{"channel":"book","symbol":"BTC/USD","depth":10},"success":true}',
            kraken("snapshot", BIDS, ASKS, KRAKEN_CRC),
            '{"channel":"heartbeat"}',
            kraken("update", [], [new], after),
            # 45299.5 is the eleventh ask now, so Kraken has dropped it. When 45285.0 goes, it sends it again.
            kraken("update", [], [("45285.0", "0.00000000"), returned], crc(BIDS, [*ASKS[:9], returned])),
        ],
    )
    assert rows == [(45283.5, 45285.2, 0.1, 0.001), (45283.5, 45285.0, 0.1, 0.5), (45283.5, 45285.2, 0.1, 0.001)]
    assert not report.gaps


def test_kraken_wrong_checksum_is_a_gap_until_a_snapshot(tmp_path):
    good = kraken("snapshot", BIDS, ASKS, KRAKEN_CRC)
    bad = kraken("update", [("45283.5", "0.20000000")], [], 1)
    later = kraken("update", [("45283.5", "0.30000000")], [], 1)
    rows, report = quotes_of(tmp_path, "kraken", [good, bad, later, good])
    assert rows == [(45283.5, 45285.2, 0.1, 0.001), GAP, (45283.5, 45285.2, 0.1, 0.001)]
    assert reasons(report) == {"checksum": 1}
    assert report.no_row["kraken", "BTC", "no snapshot yet"] == 1


def test_bitstamp(tmp_path):
    rows, report = quotes_of(
        tmp_path,
        "bitstamp",
        [
            {"event": "bts:subscription_succeeded", "channel": "order_book_btcusd", "data": {}},
            bitstamp(1_000_000, [["100", "1.5"], ["99", "2"]], [["101", "3"]]),
            bitstamp(2_000_000, [["99", "2"]], [["101", "3"]]),  # 100 is gone without a word
            bitstamp(2_000_000, [["99", "4"]], [["101", "3"]]),  # the same time twice is no contradiction
        ],
    )
    assert rows == [(100.0, 101.0, 1.5, 3.0), (99.0, 101.0, 2.0, 3.0), (99.0, 101.0, 4.0, 3.0)]
    assert not report.gaps


@pytest.mark.parametrize("wrong", [9 * 10**15, 9_900_000_000_000_000])  # the second one does not fit Int64 as ns
def test_one_wrong_bitstamp_time_does_not_freeze_the_price(tmp_path, wrong):
    """The time is too late, so every later message looks old. The market must come back all the same."""
    times = [1_000_000, wrong, 1_100_000, 1_200_000, 1_300_000]
    messages = [bitstamp(t, [[str(100 + i), "1"]], [["200", "1"]]) for i, t in enumerate(times)]
    rows, report = quotes_of(tmp_path, "bitstamp", messages)
    assert GAP in rows and sum(report.gaps.values()) == 1
    assert rows[-1] == (104.0, 200.0, 1.0, 1.0)


def test_bitfinex(tmp_path):
    rows, report = quotes_of(
        tmp_path,
        "bitfinex",
        [
            {"event": "info", "version": 2, "platform": {"status": 1}},
            {"event": "conf", "status": "OK", "flags": 65536},
            SUBSCRIBED,
            [17, [[100, 2, 1.5], [99, 1, 2], [101, 1, -3]], 1],
            [17, "hb", 2],
            [17, [100, 0, 1], 3],  # no orders left at this bid
            [17, [100.5, 1, -0.25], 4],
        ],
    )
    assert rows == [(100.0, 101.0, 1.5, 3.0), (99.0, 101.0, 2.0, 3.0), (99.0, 100.5, 2.0, 0.25)]
    assert not report.gaps and not report.no_row


def test_times_come_from_the_recorder_and_the_exchange(tmp_path):
    path = write_recording(
        tmp_path / "a.gz",
        [
            (10**18 + 1, "coinbase", coinbase(0, "snapshot", ("bid", "1", "1"), ("offer", "2", "1"))),
            (10**18 + 2, "kraken", kraken("snapshot", BIDS, ASKS, KRAKEN_CRC)),
            (10**18 + 3, "bitstamp", bitstamp(1767323045123456, [["1", "1"]], [["2", "1"]])),
            (10**18 + 4, "bitfinex", SUBSCRIBED),
            (10**18 + 5, "bitfinex", [17, [[1, 1, 1], [2, 1, -1]], 1]),
        ],
    )
    table, _ = read_quotes(path)
    second = 1767323045 * 10**9  # 2026-01-02 03:04:05 UTC
    assert table.filter(pl.col("bid").is_not_null()).select("t_ns", "sent_ns", "venue").rows() == [
        (10**18 + 1, second + 123456789, "coinbase"),
        (10**18 + 2, second + 123456000, "kraken"),
        (10**18 + 3, second + 123456000, "bitstamp"),
        (10**18 + 5, None, "bitfinex"),
    ]


@pytest.mark.parametrize(
    "text, fraction", [("", 0), (".1", 100_000_000), (".000000001", 1), (".1234567891", 123_456_789)]
)
def test_iso_ns(text, fraction):
    assert iso_ns(f"1970-01-01T00:00:01{text}Z") == 10**9 + fraction


# ---- Gaps ----

START = coinbase(0, "snapshot", ("bid", "100", "1"), ("offer", "101", "1"))
QUOTE = (100.0, 101.0, 1.0, 1.0)


def test_nothing_is_carried_over_a_reconnect(tmp_path):
    rows, report = quotes_of(
        tmp_path,
        "coinbase",
        [
            START,
            None,
            None,  # a second failed attempt is still the same gap
            coinbase(0, "update", ("bid", "100", "2")),  # no snapshot on this connection yet
            coinbase(1, "snapshot", ("bid", "90", "1"), ("offer", "101", "1")),
        ],
    )
    assert rows == [QUOTE, GAP, (90.0, 101.0, 1.0, 1.0)]
    assert reasons(report) == {"ConnectionClosedError": 1}
    assert report.no_row["coinbase", "BTC", "no snapshot yet"] == 1


def test_the_same_quote_after_a_gap_is_a_new_row(tmp_path):
    rows, _ = quotes_of(tmp_path, "coinbase", [START, None, START])
    assert rows == [QUOTE, GAP, QUOTE]


@pytest.mark.parametrize("sequence", [2, 0, -1])
def test_sequence_gap(tmp_path, sequence):
    rows, report = quotes_of(tmp_path, "coinbase", [START, coinbase(sequence, "update", ("bid", "100", "2"))])
    assert rows == [QUOTE, GAP]
    assert reasons(report) == {"sequence": 1}


def test_snapshot_after_a_lost_message_repairs_the_book_but_shows_the_gap(tmp_path):
    rows, report = quotes_of(tmp_path, "coinbase", [START, {**START, "sequence_num": 5}])
    assert rows == [QUOTE, GAP, QUOTE]
    assert reasons(report) == {"sequence": 1}


def test_lost_heartbeat_is_a_sequence_gap(tmp_path):
    messages = [SUBSCRIBED, [17, [[100, 1, 1], [101, 1, -1]], 1], [17, "hb", 3]]
    rows, report = quotes_of(tmp_path, "bitfinex", messages)
    assert rows == [QUOTE, GAP]
    assert reasons(report) == {"sequence": 1}


def test_crossed_book_is_a_gap_that_the_next_message_can_end(tmp_path):
    messages = [
        SUBSCRIBED,
        [17, [[100, 1, 1], [101, 1, -1], [102, 1, -1]], 1],
        [17, [101, 1, 5], 2],  # the bid arrives before the ask it traded with is deleted
        [17, [101, 0, -1], 3],
    ]
    rows, report = quotes_of(tmp_path, "bitfinex", messages)
    assert rows == [QUOTE, GAP, (101.0, 102.0, 5.0, 1.0)]
    assert reasons(report) == {"crossed": 1}


def test_failures_inside_a_gap_are_counted_too(tmp_path):
    """A book that is crossed for a moment and then lost for an hour must not look like a short problem."""
    messages = [START, coinbase(1, "update", ("bid", "101", "1")), "{", "{", coinbase(2, "update", ("bid", "101", "0"))]
    rows, report = quotes_of(tmp_path, "coinbase", messages)
    assert rows == [QUOTE, GAP]
    assert reasons(report) == {"crossed": 1}
    assert report.no_row["coinbase", "BTC", "unreadable"] == 2
    assert report.no_row["coinbase", "BTC", "no snapshot yet"] == 1


def test_empty_side_is_a_gap(tmp_path):
    messages = [
        START,
        coinbase(1, "update", ("offer", "101", "0")),
        coinbase(2, "update", ("bid", "100", "0")),
        coinbase(3, "update", ("bid", "100", "1"), ("offer", "101", "1")),
    ]
    rows, report = quotes_of(tmp_path, "coinbase", messages)
    assert rows == [QUOTE, GAP, QUOTE]
    assert reasons(report) == {"empty side": 1}


BROKEN = {
    "not JSON": "{",
    "empty": "",
    "a list": "[]",
    "a number": "1",
    "null": "null",
    "no channel": {"sequence_num": 1},
    "unknown side": coinbase(1, "update", ("ask", "101", "1")),
    "unknown type": coinbase(1, "patch", ("bid", "100", "1")),
    "zero price": coinbase(1, "update", ("bid", "0", "1")),
    "negative price": coinbase(1, "update", ("bid", "-1", "1")),
    "negative size": coinbase(1, "update", ("bid", "100", "-1")),
    "NaN": coinbase(1, "update", ("bid", "nan", "1")),
    "infinite": coinbase(1, "update", ("bid", "1e999", "1")),
    "price twice": coinbase(1, "snapshot", ("bid", "100", "1"), ("bid", "100.0", "2"), ("offer", "101", "1")),
    "no time": coinbase(1, "update", ("bid", "100", "2"), timestamp="yesterday"),
    "time without zone": coinbase(1, "update", ("bid", "100", "2"), timestamp="2026-01-02T03:04:05"),
    "time beyond Int64": coinbase(1, "update", ("bid", "100", "2"), timestamp="9999-01-02T03:04:05Z"),
    "another market": json.dumps(coinbase(1, "update", ("bid", "100", "2"))).replace("BTC-USD", "ETH-USD"),
    "deep nesting": "[" * 200_000,
}


@pytest.mark.parametrize("message", BROKEN.values(), ids=BROKEN.keys())
def test_message_that_cannot_be_read_is_a_gap_at_its_own_time(tmp_path, message):
    rows, report = quotes_of(tmp_path, "coinbase", [START, message, START])
    assert rows == [QUOTE, GAP, QUOTE]
    assert reasons(report) == {"unreadable": 1}
    table, _ = read_quotes(tmp_path / "a.gz")
    assert table["t_ns"].to_list() == [1, 2, 3, 3]


KRAKEN_START = kraken("snapshot", BIDS, ASKS, KRAKEN_CRC)
KRAKEN_QUOTE = (45283.5, 45285.2, 0.1, 0.001)


def kraken_update(**changes):
    """An update as text. A key with the value `...` is left out."""
    data = {"symbol": "BTC/USD", "bids": [{"price": 45283.5, "qty": 0.2}], "asks": [], "checksum": 1}
    data["timestamp"] = "2026-01-02T03:04:05.123456Z"
    data.update(changes)
    return {"channel": "book", "type": "update", "data": [{k: v for k, v in data.items() if v is not ...}]}


def kraken_bid(price, qty):
    return kraken_update(bids=[{"price": price, "qty": qty}])


KRAKEN_BROKEN = {
    "not JSON": "{",
    "a list": "[]",
    "no data": {"channel": "book", "type": "update"},
    "null data": {"channel": "book", "type": "update", "data": None},
    "no type": {"channel": "book", "data": kraken_update()["data"]},
    "unknown type": {**kraken_update(), "type": "patch"},
    "no symbol": kraken_update(symbol=...),
    "another market": kraken_update(symbol="ETH/USD"),
    "no bids": kraken_update(bids=...),
    "null bids": kraken_update(bids=None),
    "null asks": kraken_update(asks=None),
    "bids is a number": kraken_update(bids=1),
    "row is a list": kraken_update(bids=[[45283.5, 0.2]]),
    "no price": kraken_update(bids=[{"qty": 0.2}]),
    "null price": kraken_bid(None, 0.2),
    "zero price": kraken_bid(0, 0.2),
    "negative price": kraken_bid(-1.5, 0.2),
    "NaN price": kraken_bid(float("nan"), 0.2),
    "negative size": kraken_bid(45283.5, -0.2),
    "NaN size": kraken_bid(45283.5, float("nan")),
    "no checksum": kraken_update(checksum=...),
    "null time": kraken_update(timestamp=None),
}


def bitstamp_data(**changes):
    """A snapshot newer than START. A key with the value `...` is left out."""
    message = bitstamp(2_000_000, [["100", "2"]], [["101", "1"]])
    message["data"].update(changes)
    message["data"] = {k: v for k, v in message["data"].items() if v is not ...}
    return message


BITSTAMP_START = bitstamp(1_000_000, [["100", "1"]], [["101", "1"]])
BITSTAMP_FRESH = bitstamp(3_000_000, [["100", "1"]], [["101", "1"]])
BITSTAMP_BROKEN = {
    "not JSON": "{",
    "a list": "[]",
    "no event": {"channel": "order_book_btcusd", "data": {}},
    "no data": {"event": "data", "channel": "order_book_btcusd"},
    "null data": {"event": "data", "channel": "order_book_btcusd", "data": None},
    "another market": {**bitstamp_data(), "channel": "order_book_ethusd"},
    "no time": bitstamp_data(microtimestamp=...),
    "null time": bitstamp_data(microtimestamp=None),
    "time is words": bitstamp_data(microtimestamp="soon"),
    "zero time": bitstamp_data(microtimestamp="0"),
    "negative time": bitstamp_data(microtimestamp="-5"),
    "time beyond Int64": bitstamp_data(microtimestamp=str(10**18)),
    "no bids": bitstamp_data(bids=...),
    "null bids": bitstamp_data(bids=None),
    "bids is a number": bitstamp_data(bids=5),
    "row of one": bitstamp_data(bids=[["100"]]),
    "row is a number": bitstamp_data(bids=[100]),
    "null size": bitstamp_data(bids=[["100", None]]),
    "zero price": bitstamp_data(bids=[["0", "1"]]),
    "negative price": bitstamp_data(bids=[["-100", "1"]]),
    "negative size": bitstamp_data(bids=[["100", "-1"]]),
    "NaN price": bitstamp_data(bids=[["nan", "1"]]),
    "infinite size": bitstamp_data(bids=[["100", "inf"]]),
    "price twice": bitstamp_data(bids=[["100", "1"], ["100.0", "2"]]),
}

BITFINEX_SNAPSHOT = [[100, 1, 1], [101, 1, -1]]
BITFINEX_BROKEN = {
    "not JSON": "{",
    "a number": 1,
    "null": "null",
    "empty list": [],
    "two items": [17, [100, 1, 2]],
    "four items": [17, [100, 1, 2], 2, 3],
    "null data": [17, None, 2],
    "data is a number": [17, 5, 2],
    "data is words": [17, "cs", 2],
    "null sequence": [17, [100, 1, 2], None],
    "sequence is words": [17, [100, 1, 2], "2"],
    "row of two": [17, [100, 1], 2],
    "row of four": [17, [100, 1, 2, 3], 2],
    "null price": [17, [None, 1, 2], 2],
    "null count": [17, [100, None, 2], 2],
    "null amount": [17, [100, 1, None], 2],
    "zero price": [17, [0, 1, 2], 2],
    "negative price": [17, [-100, 1, 2], 2],
    "negative count": [17, [100, -1, 2], 2],
    "NaN count": "[17,[100,NaN,2],2]",
    "zero amount": [17, [100, 1, 0], 2],
    "NaN price": "[17,[NaN,1,2],2]",
    "NaN amount": "[17,[100,1,NaN],2]",
    "infinite amount": "[17,[100,1,1e999],2]",
    "another market": {**SUBSCRIBED, "symbol": "tETHUSD"},
    "no chanId": {"event": "subscribed", "channel": "book", "symbol": "tBTCUSD"},
}


def check_one_gap(tmp_path, venue, messages, quote):
    """`messages` ends with the broken one and a fresh snapshot."""
    rows, report = quotes_of(tmp_path, venue, messages)
    assert rows == [quote, GAP, quote]
    assert sum(report.gaps.values()) == 1
    table, _ = read_quotes(tmp_path / "a.gz")
    assert table["t_ns"].to_list()[1] == len(messages) - 1


@pytest.mark.parametrize("message", KRAKEN_BROKEN.values(), ids=KRAKEN_BROKEN.keys())
def test_broken_kraken_message(tmp_path, message):
    check_one_gap(tmp_path, "kraken", [KRAKEN_START, message, KRAKEN_START], KRAKEN_QUOTE)


@pytest.mark.parametrize("message", BITSTAMP_BROKEN.values(), ids=BITSTAMP_BROKEN.keys())
def test_broken_bitstamp_message(tmp_path, message):
    check_one_gap(tmp_path, "bitstamp", [BITSTAMP_START, message, BITSTAMP_FRESH], QUOTE)


@pytest.mark.parametrize("message", BITFINEX_BROKEN.values(), ids=BITFINEX_BROKEN.keys())
def test_broken_bitfinex_message(tmp_path, message):
    # The fresh snapshot has sequence 3: right if the broken message was counted, and harmless if not.
    messages = [SUBSCRIBED, [17, BITFINEX_SNAPSHOT, 1], message, [17, BITFINEX_SNAPSHOT, 3]]
    check_one_gap(tmp_path, "bitfinex", messages, QUOTE)


@pytest.mark.parametrize(
    "venue, message",
    [
        ("coinbase", {"type": "error", "message": "rate limit"}),
        ("kraken", {"error": "Subscription depth not supported", "method": "subscribe", "success": False}),
        ("kraken", {"channel": "status", "type": "update", "data": [{"system": "maintenance"}]}),
        ("bitstamp", {"event": "bts:request_reconnect", "channel": "", "data": ""}),
        ("bitfinex", {"event": "info", "code": 20051, "msg": "Stopping. Please try to reconnect"}),
        ("bitfinex", {"event": "info", "version": 2, "platform": {"status": 0}}),
        ("bitfinex", {"event": "error", "msg": "symbol: invalid", "code": 10300}),
    ],
)
def test_bad_news_from_the_exchange_is_a_gap(tmp_path, venue, message):
    rows, report = quotes_of(tmp_path, venue, [message])
    assert rows == [GAP]
    assert reasons(report) == {"exchange error": 1}


# ---- Files ----


def test_equal_times_keep_the_order_of_the_file(tmp_path):
    lines = [
        (5, "coinbase", START),
        (5, "bitstamp", bitstamp(1, [["1", "1"]], [["2", "1"]])),
        (5, "coinbase", coinbase(1, "update", ("bid", "100", "2"))),
    ]
    table, _ = read_quotes(write_recording(tmp_path / "a.gz", lines))
    assert table["bid"].to_list() == [100.0, 1.0, 100.0, None, None]
    assert table["bid_qty"].to_list()[2] == 2.0


def test_every_cut_of_a_file_gives_the_rows_before_the_cut(tmp_path):
    rng = random.Random(1)
    messages = [START] + [coinbase(i, "update", ("bid", "100", str(rng.random()))) for i in range(1, 40)]
    path = write_recording(tmp_path / "a.gz", [(t, "coinbase", m) for t, m in enumerate(messages, 1)])
    whole = read_quotes(path)[0].rows()
    data = path.read_bytes()
    seen = set()
    for length in range(len(data)):
        cut = tmp_path / "cut.gz"
        cut.write_bytes(data[:length])
        try:
            table, report = read_quotes(cut)
        except (EOFError, gzip.BadGzipFile):  # not even one line
            continue
        rows = table.rows()
        seen.add(len(rows))
        if rows:
            assert report.cut
            assert rows[:-1] == whole[: len(rows) - 1]
            assert rows[-1][4] is None  # no price looks valid after the cut
    assert len(seen) > 10


@pytest.mark.parametrize(
    "line",
    [
        "1\tcoinbase\n",
        "x\tcoinbase\tBTC\tgap\t\n",
        "1\tnyse\tBTC\tgap\t\n",
        "1\tkraken\tBTC\t?\t\n",
        "1\tkraken\tB?C\tgap\t\n",
    ],
)
def test_refuses_a_file_that_is_no_recording(tmp_path, line):
    path = tmp_path / "a.gz"
    path.write_bytes(gzip.compress(line.encode()))
    with pytest.raises(ValueError):
        read_quotes(path)
    path.write_bytes(b"plain text")
    with pytest.raises(gzip.BadGzipFile):
        read_quotes(path)


def test_a_damaged_file_is_not_a_cut_file(tmp_path):
    """After a flipped bit the lines can hold wrong prices, so nothing in the file can be used."""
    path = write_recording(tmp_path / "a.gz", [(1, "coinbase", START)])
    data = bytearray(path.read_bytes())
    data[-6] ^= 1  # inside the checksum of the gzip file
    path.write_bytes(data)
    with pytest.raises(gzip.BadGzipFile):
        read_quotes(path)


def test_refuses_time_that_runs_backwards(tmp_path):
    path = write_recording(tmp_path / "a.gz", [(2, "coinbase", START), (1, "coinbase", None)])
    with pytest.raises(ValueError, match="line 2"):
        read_quotes(path)


def test_parquet_in_small_pieces_equals_the_table(tmp_path, monkeypatch):
    messages = [START] + [coinbase(i, "update", ("bid", "100", str(i + 1))) for i in range(1, 100)]
    path = write_recording(tmp_path / "a.gz", [(t, "coinbase", m) for t, m in enumerate(messages, 1)])
    table, _ = read_quotes(path)
    monkeypatch.setattr(books, "BATCH", 7)
    report = write_quotes(path, tmp_path / "q.parquet")
    stored = pl.read_parquet(tmp_path / "q.parquet")
    assert stored.equals(table) and stored.schema == SCHEMA
    assert report.rows == 101 and report.messages == 100
    assert report.total_ns > report.read_ns + report.parse_ns + report.book_ns > 0


def test_program_refuses_to_overwrite_and_leaves_no_half_file(tmp_path, capsys):
    path = write_recording(tmp_path / "a.gz", [(1, "coinbase", START)])
    output = tmp_path / "q.parquet"
    assert books.main([str(path), str(output)]) == 0
    assert "gap rows: coinbase BTC end of file 1" in capsys.readouterr().err
    before = output.read_bytes()
    assert books.main([str(path), str(output)]) == 2
    assert output.read_bytes() == before

    write_recording(path, [(2, "coinbase", START), (1, "coinbase", None)])
    with pytest.raises(Exception, match="line 2"):
        write_quotes(path, tmp_path / "half.parquet")
    assert not (tmp_path / "half.parquet").exists()


# A conversion that does not end, in a process of its own so that a real Ctrl-C can hit it.
ENDLESS = """
import sys, time
from pathlib import Path
from research import books
real = books.read_batches
def endless(*args):
    yield from real(*args)
    print("running", flush=True)
    while True:
        time.sleep(0.01)
        yield books.pl.DataFrame(schema=books.SCHEMA)
books.read_batches = endless
books.main(sys.argv[1:])
"""


def test_ctrl_c_leaves_no_half_table_under_the_real_name(tmp_path):
    path = write_recording(tmp_path / "a.gz", [(1, "coinbase", START)])
    command = [sys.executable, "-c", ENDLESS, str(path), str(tmp_path / "q.parquet")]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as process:
        assert process.stdout.readline() == b"running\n"
        process.send_signal(signal.SIGINT)
        assert process.wait(10) != 0
    assert not (tmp_path / "q.parquet").exists()
    assert books.main([str(path), str(tmp_path / "q.parquet")]) == 0  # and it can be run again


# ---- Random changes against a dictionary ----


@pytest.mark.parametrize("sign", [1, -1])
def test_side_equals_a_dictionary(sign):
    rng = random.Random(sign)
    side, simple = Side(sign), {}
    for _ in range(20_000):
        price, size = rng.randint(1, 60) / 10, rng.choice([0, 0, 1e-8, 1.5, 1e12])
        side.set(make_level(price, size))
        if size:
            simple[price] = size
        else:
            simple.pop(price, None)
        assert side.keys == sorted(sign * p for p in simple)
        if simple:
            best = max(simple) if sign == 1 else min(simple)
            assert side.best()[:2] == (best, simple[best])


def best_of(book):
    """The quote of a pair of dictionaries, or a gap."""
    bids, asks = book["bid"], book["offer"]
    if not bids or not asks or max(bids) >= min(asks):
        return GAP
    return (max(bids), min(asks), bids[max(bids)], asks[min(asks)])


@pytest.mark.parametrize("seed", range(20))
def test_random_coinbase_messages_equal_a_dictionary(tmp_path, seed):
    """Snapshots, changes, lost messages and reconnects, in any order, checked after every message."""
    rng = random.Random(seed)
    book, sequence = None, 0  # book is None while no snapshot has come
    lines, expected = [], []
    for t in range(1, 400):
        event = rng.choices(["update", "snapshot", "lost", "reconnect"], [90, 4, 3, 3])[0]
        if event == "reconnect":
            book, sequence = None, 0
            lines.append((t, "coinbase", None))
            states = [GAP]
        else:
            states = []
            if event == "lost" and sequence:  # the first message of a connection has nothing before it
                sequence += rng.randint(1, 3)
                book = None
                states.append(GAP)
            kind = "snapshot" if event == "snapshot" else "update"
            changes = {}  # one size for each side and price
            for _ in range(rng.randint(1, 12)):
                side = rng.choice(["bid", "offer"])
                price = rng.randint(90, 101) if side == "bid" else rng.randint(100, 111)
                changes[side, price] = rng.choice([0, 0, 1, 2])
            updates = [(side, str(price), str(size)) for (side, price), size in changes.items()]
            lines.append((t, "coinbase", coinbase(sequence, kind, *updates)))
            sequence += 1
            if kind == "snapshot":
                book = {"bid": {}, "offer": {}}
            if book is not None:
                for (side, price), size in changes.items():
                    book[side].pop(price, None)
                    if size:
                        book[side][price] = size
                states.append(best_of(book))
        for state in states:
            if not expected or expected[-1][1] != state:
                expected.append((t, state))
    table, report = read_quotes(write_recording(tmp_path / "a.gz", lines))
    rows = [(row[0], row[1:]) for row in table.select("t_ns", "bid", "ask", "bid_qty", "ask_qty").rows()]
    if report.gaps["coinbase", "BTC", "end of file"]:
        rows.pop()
    assert rows == expected


@pytest.mark.parametrize("seed", range(10))
def test_random_kraken_messages_equal_a_dictionary(tmp_path, seed):
    """The simple exchange below keeps every level and sends the changes of its ten best."""
    rng = random.Random(seed)
    full = {"bids": {}, "asks": {}}

    def top(side):
        prices = sorted(full[side], key=float, reverse=side == "bids")[:10]
        return [(price, full[side][price]) for price in prices]

    def random_change():
        side = rng.choice(["bids", "asks"])
        price = f"{rng.randint(970, 999) / 10 if side == 'bids' else rng.randint(1000, 1029) / 10:.1f}"
        if rng.random() < 0.4:
            full[side].pop(price, None)
        else:
            full[side][price] = f"{max(1e-8, rng.random() * 10 ** rng.randint(-7, 4)):.8f}"

    for _ in range(100):
        random_change()
    messages = [kraken("snapshot", top("bids"), top("asks"), crc(top("bids"), top("asks")))]
    expected = [tuple(float(top(side)[0][i]) for i in (0, 1) for side in ("bids", "asks"))]
    for _ in range(300):
        before = {side: dict(top(side)) for side in full}
        random_change()
        after = {side: dict(top(side)) for side in full}
        changes = {side: [] for side in full}
        for side in full:
            changes[side] += [(p, q) for p, q in after[side].items() if before[side].get(p) != q]
            # A level that only fell out of the ten is not mentioned, as on the real feed.
            changes[side] += [(p, "0.00000000") for p in before[side] if p not in full[side]]
        if changes["bids"] or changes["asks"]:
            messages.append(kraken("update", changes["bids"], changes["asks"], crc(top("bids"), top("asks"))))
        quote = tuple(float(top(side)[0][i]) for i in (0, 1) for side in ("bids", "asks"))
        if quote != expected[-1]:
            expected.append(quote)
    rows, report = quotes_of(tmp_path, "kraken", messages)
    assert rows == expected and len(rows) > 5
    assert not report.gaps


def random_bitfinex(seed):
    """The messages, and (time, quote) for every expected row. A message None is a reconnect."""
    rng = random.Random(seed)
    messages, expected = [SUBSCRIBED], []

    def expect(quote):
        if not expected or expected[-1][1] != quote:
            expected.append((len(messages) + 1, quote))

    book, sequence = None, 1

    def price(is_bid):
        return rng.randint(90, 101) if is_bid else rng.randint(100, 111)

    for _ in range(400):
        event = rng.choices(["update", "snapshot", "heartbeat", "lost", "reconnect"], [80, 4, 10, 3, 3])[0]
        if event == "reconnect":
            expect(GAP)
            messages += [None, SUBSCRIBED]
            book, sequence = None, 1
            continue
        if event == "lost":
            if sequence == 1:  # nothing before the first message can be missed
                continue
            sequence += rng.randint(1, 3)
            book = None
            expect(GAP)
            event = rng.choice(["update", "snapshot", "heartbeat"])
        if event == "heartbeat":
            data = "hb"
        elif event == "snapshot":
            book, data = ({}, {}), []
            for is_bid in (True, False):
                for p in {price(is_bid) for _ in range(rng.randint(0, 6))}:
                    size = rng.choice([0.5, 1, 2])
                    book[not is_bid][p] = size
                    data.append([p, rng.randint(1, 3), size if is_bid else -size])
            rng.shuffle(data)
        else:
            is_bid = rng.random() < 0.5
            p, count, size = price(is_bid), rng.choice([0, 0, 1, 2]), rng.choice([0.5, 1, 2])
            data = [p, count, size if is_bid else -size]
            if book is not None:
                book[not is_bid].pop(p, None)
                if count:
                    book[not is_bid][p] = size
        if book is not None:
            expect(best_of({"bid": book[0], "offer": book[1]}))
        messages.append([17, data, sequence])
        sequence += 1
    return messages, expected


@pytest.mark.parametrize("seed", range(20))
def test_random_bitfinex_messages_equal_a_dictionary(tmp_path, seed):
    messages, expected = random_bitfinex(seed)
    quotes_of(tmp_path, "bitfinex", messages)
    table, report = read_quotes(tmp_path / "a.gz")
    rows = [(row[0], row[1:]) for row in table.select("t_ns", "bid", "ask", "bid_qty", "ask_qty").rows()]
    if report.gaps["bitfinex", "BTC", "end of file"]:
        rows.pop()
    assert rows == expected and len(rows) > 5
