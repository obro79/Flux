"""Check the recorded quote-cache counts offline, without assuming a market update rate."""

import json
import math
from datetime import UTC, datetime
from pathlib import Path

import pytest

from services.products import ASSETS

RESULTS = Path(__file__).parents[1] / "docs/results"
VENUES = {"coinbase", "kraken", "bitstamp", "bitfinex"}


@pytest.fixture(scope="module", params=[("live", 280), ("fast", 125)])
def report(request):
    name, interval = request.param
    data = json.loads((RESULTS / f"router-quote-{name}.json").read_text(encoding="utf-8"))
    assert data["cadenceMs"] == interval
    return data


def timestamp(value):
    stamp = datetime.fromisoformat(value)
    assert stamp.tzinfo == UTC
    return stamp


def counts(*values):
    for value in values:
        assert type(value) is int and value >= 0


def test_quote_study_settings(report):
    assert report["version"] == 1
    assert report["chrome"]
    assert set(report["assets"]) == set(ASSETS)
    assert report["seconds"] == 90
    assert report["usd"] == 10_000
    assert report["volumeUsd"] == 1_000_000


@pytest.mark.parametrize("asset", ASSETS)
def test_quote_study_counts(report, asset):
    row = report["assets"][asset]
    start, stop = timestamp(row["startedAt"]), timestamp(row["stoppedAt"])
    assert timestamp(report["startedAt"]) <= start < stop <= timestamp(report["stoppedAt"])

    missing = row["missingByVenue"]
    assert set(missing) == VENUES
    ticks, skips = row["ticks"], row["skips"]
    unchanged = row["unchangedBoth"]
    counts(ticks, skips, *missing.values(), unchanged, row["unchangedWithNewReceipt"])
    # A skipped tick can lack several venues, but must lack at least one.
    assert max(missing.values()) <= skips <= sum(missing.values())
    assert row["unchangedWithNewReceipt"] <= unchanged
    buy, sell = row["buy"], row["sell"]
    full = ticks - skips
    assert buy["full"] == sell["full"] == full
    quantity = row["quantity"]
    if full:
        assert type(quantity) in (int, float) and math.isfinite(quantity) and quantity > 0
    else:
        assert quantity is None

    cold = buy["cold"]
    assert cold == sell["cold"]
    assert int(full > 0) <= cold <= min(full, skips + 1)
    # Unchanged, bid-only and ask-only changes are mutually exclusive.
    assert unchanged + buy["oppositeOnly"] + sell["oppositeOnly"] <= full - cold
    for side in (buy, sell):
        counts(*side.values())
        assert side["hits"] + side["misses"] == full
        assert cold <= side["misses"]
        assert side["oppositeOnlyHits"] == side["oppositeOnly"]
        assert side["hits"] == unchanged + side["oppositeOnlyHits"]
