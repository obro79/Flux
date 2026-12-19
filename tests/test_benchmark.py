import json
import sys

import pytest

from scripts import benchmark


def test_benchmark_json(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["benchmark", "--events", "10000", "--runs", "2", "--json"])
    benchmark.main()
    report = json.loads(capsys.readouterr().out)
    assert report["counts"] == {"accepted": 9702, "duplicate": 198, "late": 100}
    assert report["candles_verified_per_run"] == 6
    assert 0 < report["out_of_order_accepted"] < report["counts"]["accepted"]
    assert report["oracle_sha256"] == benchmark.benchmark(10000, 1, 42)["oracle_sha256"]
    assert len(report["events_per_second"]) == 2
    assert report["median_events_per_second"] > 0
    assert report["latency_samples"] == 100
    latency = report["add_trade_us"]
    assert 0 <= latency["p50"] <= latency["p95"] <= latency["p99"]


@pytest.mark.parametrize("field", [*benchmark.FIELDS, "trades"])
def test_rejects_corrupt_output(monkeypatch, field):
    original = benchmark.CandleAggregator.flush_ready

    def corrupt(engine, now):
        rows = original(engine, now)
        rows[0][field] += 1
        return rows

    monkeypatch.setattr(benchmark.CandleAggregator, "flush_ready", corrupt)
    with pytest.raises(ValueError, match=field):
        benchmark.benchmark(100, 1, 42)


def test_rejects_wrong_classification(monkeypatch):
    monkeypatch.setattr(benchmark.CandleAggregator, "add_trade", lambda self, trade: "accepted")
    with pytest.raises(ValueError, match="accepted != duplicate"):
        benchmark.benchmark(100, 1, 42)


def test_missing_or_repeated_candle():
    minute, arrivals, delayed = next(benchmark.workload(1, 42))
    _, expected, _ = benchmark.oracle(minute, arrivals, delayed)
    trade = arrivals[0]
    row = dict(exchange=trade.exchange, product_id=trade.product_id, timestamp=minute, **next(iter(expected.values())))
    with pytest.raises(ValueError, match="missing"):
        benchmark.verify(expected, [])
    with pytest.raises(ValueError, match="repeated"):
        benchmark.verify(expected, [row, row])
