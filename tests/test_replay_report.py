import io
import json
from pathlib import Path

import pytest

from scripts.replay_report import main, report
from services.market_data.indicator_catalog import INDICATORS

SAMPLE = Path(__file__).parents[1] / "examples" / "trades.csv"


def embedded(page):
    return json.loads(page.split('id="data">', 1)[1].split("</script>", 1)[0])


def test_sample_is_reproducible_and_self_contained():
    html = report()
    assert html == report()
    assert "<script src=" not in html
    assert all(token not in html for token in ["/* STYLE */", "/* DATA */", "/* APP */"])
    data = embedded(html)
    assert data["sample"]
    assert set(data["evidence"]["native"]["median_ns"]) == {"python", "rust"}
    cache = data["evidence"]["quoteCache"]
    assert cache == json.loads((SAMPLE.parents[1] / "docs/results/router-quote-cache.json").read_text())
    assert set(cache["results"]) == {"mixed", "resize", "receipt", "update", "opposite"}
    study = data["evidence"]["quoteStudy"]
    assert study == json.loads((SAMPLE.parents[1] / "docs/results/router-quote-live.json").read_text())
    assert "reuseByMarket" in html
    assert {m["exchange"] for m in data["markets"]} == {"coinbase", "kraken", "bitstamp", "bitfinex"}
    for market in data["markets"]:
        events = market["events"]
        assert {e["status"] for e in events} == {"accepted", "invalid", "late", "duplicate"}
        assert set(events[-1]["indicators"]) == set(INDICATORS)
        assert None not in events[-1]["indicators"].values()


def test_csv_trace_uses_actual_grace_and_indicator_rules():
    data = embedded(report(io.StringIO(SAMPLE.read_text()), 6))
    assert not data["sample"] and data["grace"] == 6
    (market,) = data["markets"]
    events = market["events"]
    assert events[4]["candle"]["volume"] == 4
    assert events[1]["status"] == "duplicate"
    assert events[1]["projection"] == "duplicate"
    assert events[2]["indicators"]["sma_5"] == pytest.approx((102 + 110) / 2)
    assert "indicators" not in events[-1]


def test_untrusted_fields_never_escape_embedded_json():
    attack = "</script><script>alert(1)</script>"
    page = report(io.StringIO(SAMPLE.read_text().replace("BTC-USD", attack)))
    assert attack not in page
    assert embedded(page)["markets"][0]["product"] == attack


def test_report_never_overwrites_existing_files(tmp_path):
    dst = tmp_path / "trades.html"
    dst.write_text("keep")
    with pytest.raises(SystemExit, match="2"):
        main([str(SAMPLE), "-o", str(dst)])
    assert dst.read_text() == "keep"


def test_empty_csv_rejected():
    with pytest.raises(ValueError, match="No trade rows"):
        report(io.StringIO(SAMPLE.read_text().splitlines()[0]))
