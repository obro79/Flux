"""Generate a self-contained, offline market replay from a CSV or the synthetic demo."""

import argparse
import csv
import io
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TextIO

from services.market_data.trace import build_trace

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ROOT / "services" / "replay"


def sample_csv() -> io.StringIO:
    """Seeded synthetic tape with overlapping minutes, bad rows and repeated IDs."""
    rng = random.Random(79)
    start = datetime(2026, 3, 18, 13, 0, tzinfo=UTC)
    rows = []
    for exchange, product, base in (
        ("coinbase", "BTC-USD", 94100),
        ("kraken", "ETH-USD", 3480),
        ("bitstamp", "SOL-USD", 167),
        ("bitfinex", "ETH-USD", 3478),
    ):
        price = base
        seq = 580042
        for minute in range(100):
            direction = (1.0, -1.4, 2.4, 0.3, -0.85, 2.6, -1.35, 1.5, -0.4, 1.1)[minute // 10]
            for tick in range(10):
                seq += 1
                event = start + timedelta(minutes=minute, seconds=tick * 6, milliseconds=rng.randrange(980))
                delay = rng.uniform(0.01, 0.32)
                if (minute * 10 + tick) % 57 == 14:
                    delay += 8
                if minute % 12 == 7 and tick == 9:
                    delay = 13
                arrival = event + timedelta(seconds=delay)
                change = rng.gauss(direction * 0.000042, 0.00035)
                price += base * change
                size = round(rng.lognormvariate(-2, 1.1) * 94000 / base, 5)
                value = 0 if minute % 24 == 16 and tick == 3 else round(price, 2 if base > 500 else 3)
                row = (
                    exchange,
                    product,
                    str(seq),
                    event.isoformat(timespec="milliseconds"),
                    value,
                    size,
                    "BUY" if change > 0 else "SELL",
                )
                rows.append((arrival, row))
                if minute % 7 == 3 and tick == 6:
                    rows.append((arrival + timedelta(milliseconds=575), row))
    source = io.StringIO(newline="")
    writer = csv.writer(source)
    writer.writerow(("exchange", "product_id", "trade_id", "time", "price", "size", "side", "received_at"))
    for arrival, row in sorted(rows):
        writer.writerow((*row, arrival.isoformat(timespec="milliseconds")))
    source.seek(0)
    return source


def report(source: TextIO | None = None, grace_seconds: int = 5) -> str:
    markets = build_trace(
        source if source is not None else sample_csv(), grace_seconds=grace_seconds, with_indicators=True
    )
    if not markets:
        raise ValueError("No trade rows found")
    if source is None:
        markets.sort(key=lambda m: m["product"])
    evidence = {
        name: json.loads((ROOT / "docs" / "results" / f"{name}.json").read_text())
        for name in ("engine", "websocket", "recovery", "indicators", "native", "readiness", "snapshots", "isolation")
    }
    for key, file in (("quoteCache", "router-quote-cache"), ("quoteStudy", "router-quote-live")):
        evidence[key] = json.loads((ROOT / "docs" / "results" / f"{file}.json").read_text())
    payload = dict(markets=markets, sample=source is None, grace=grace_seconds, evidence=evidence)
    payload["example"] = (ROOT / "examples" / "trades.csv").read_text()
    payload["check"] = {
        name: (ROOT / "examples" / "check" / f"{name}.csv").read_text() for name in ("trades", "reference")
    }
    # Escape HTML delimiters even in inert script data. User-defined fields render as text.
    data = json.dumps(payload, allow_nan=False, separators=(",", ":")).replace("<", r"\u003c")
    # Keep each component independently testable and ship one offline file.
    scripts = (
        "csv",
        "tape",
        "indicators",
        "compare",
        "deadline",
        "quality",
        "series",
        "precision",
        "chart",
        "replay",
        "deadline-view",
        "audit",
        "quote-runtime",
        "evidence",
        "workspace",
        "import",
    )
    styles = ("replay", "audit", "import", "deadline", "quote-runtime")
    return (
        (ASSETS / "index.html")
        .read_text()
        .replace("<!-- IMPORT -->", (ASSETS / "import.html").read_text())
        .replace("<!-- DEADLINE -->", (ASSETS / "deadline.html").read_text())
        .replace("<!-- AUDIT -->", (ASSETS / "audit.html").read_text())
        .replace("/* STYLE */", "\n".join((ASSETS / f"{name}.css").read_text() for name in styles))
        .replace("/* APP */", "\n".join((ASSETS / f"{name}.js").read_text() for name in scripts))
        .replace("/* DATA */", data)
    )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, nargs="?", help="CSV in Flux format. Omit for synthetic markets.")
    parser.add_argument("-o", "--output", type=Path, default=Path("flux-replay.html"))
    parser.add_argument("--grace-seconds", type=int, default=5)
    args = parser.parse_args(argv)
    try:
        if args.input:
            with args.input.open(encoding="utf-8-sig", newline="") as source:
                page = report(source, args.grace_seconds)
        else:
            page = report(grace_seconds=args.grace_seconds)
        with args.output.open("x", encoding="utf-8") as output:
            output.write(page)
    except (ValueError, OSError, OverflowError) as exc:
        parser.error(str(exc))
    print(args.output.resolve().as_uri())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
