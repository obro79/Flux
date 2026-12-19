"""Capture public WebSocket trades to a new replay CSV, without a running Kafka broker."""

import argparse
import asyncio
import csv
import math
import sys
from collections import Counter
from contextlib import aclosing
from datetime import UTC
from pathlib import Path

from websockets.exceptions import WebSocketException

from services.ingestion.exchanges import VENUES
from services.ingestion.exchanges.base import BaseExchange, live_trades
from services.market_data.csv_replay import REQUIRED
from services.products import PRODUCTS


async def _updates(venue: BaseExchange, errors: Counter):
    delay = 1
    while True:
        try:
            async with aclosing(venue.messages(close_timeout=1)) as messages:
                async for received, message in messages:
                    for trade in live_trades(message):
                        delay = 1
                        yield received, trade
        except (OSError, WebSocketException) as exc:
            errors[venue.name] += 1
            print(f"{venue.name} connection failed ({type(exc).__name__}: {exc}), retry in {delay}s", file=sys.stderr)
            await asyncio.sleep(delay)
            delay = min(30, delay * 2)


async def capture(names, seconds, output):
    writer = csv.writer(output)
    writer.writerow((*REQUIRED, "received_at"))
    counts = {name: Counter() for name in names}
    errors = Counter()
    adjusted = Counter()

    async def record(name):
        async with aclosing(_updates(VENUES[name](), errors)) as updates:
            async for received, trade in updates:
                event = trade.time.astimezone(UTC)
                arrival = max(event, received)
                writer.writerow(
                    (
                        name,
                        trade.product_id,
                        trade.trade_id,
                        event.isoformat(),
                        trade.price,
                        trade.size,
                        trade.side,
                        arrival.isoformat(),
                    )
                )
                counts[name][trade.product_id] += 1
                adjusted[name] += event > received

    try:
        async with asyncio.timeout(seconds):
            await asyncio.gather(*(record(name) for name in counts))
    except TimeoutError:
        pass
    finally:
        for name, markets in counts.items():
            coverage = " ".join(f"{product}={markets[product]}" for product in PRODUCTS)
            print(
                f"{name} rows={markets.total()} {coverage} connection_errors={errors[name]} "
                f"clock_adjustments={adjusted[name]}",
                file=sys.stderr,
            )
    return sum(c.total() for c in counts.values())


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="new CSV path")
    parser.add_argument("--seconds", type=float, default=60, help="duration including connection setup (default 60)")
    parser.add_argument("--exchange", action="append", choices=VENUES, help="repeat to select venues (default all)")
    args = parser.parse_args(argv)
    if not math.isfinite(args.seconds) or args.seconds <= 0:
        parser.error("--seconds must be positive and finite")
    try:
        with args.output.open("x", encoding="utf-8", newline="") as output:
            rows = asyncio.run(capture(args.exchange or VENUES, args.seconds, output))
    except KeyboardInterrupt:
        print("Capture stopped. Partial CSV retained.", file=sys.stderr)
        return 130
    except (OSError, csv.Error) as exc:
        print(f"Capture failed: {exc}", file=sys.stderr)
        return 2
    if not rows:
        print("No updates received. CSV contains only the header.", file=sys.stderr)
        return 1
    print(f"Captured {rows} trades to {args.output}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
