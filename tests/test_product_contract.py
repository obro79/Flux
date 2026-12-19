"""Compare real browser subscriptions, ingestion and the observer without opening sockets."""

import asyncio
import json
import shutil
import subprocess
from itertools import product
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from services.config import supported_products
from services.ingestion.exchanges import VENUES
from services.observatory import outputs
from services.products import ASSETS, PRODUCTS

NODE = shutil.which("node")


@pytest.mark.skipif(NODE is None, reason="Node.js is unavailable")
def test_market_catalog_contract(monkeypatch):
    script = """
        import { symbols, krakenPair } from './catalog.mjs';
        import { subscribeTrades } from './feeds.mjs';
        import { venues } from './marks.mjs';
        const sockets = {};
        globalThis.WebSocket = class {
            constructor(url) { sockets[url] = this; this.requests = []; }
            send(message) { this.requests.push(JSON.parse(message)); }
            close() {}
        };
        const stop = subscribeTrades({onTrade() {}});
        for (const socket of Object.values(sockets)) socket.onopen();
        stop();
        const requests = Object.fromEntries(Object.entries(sockets).map(([url, s]) => [url, s.requests]));
        console.log(JSON.stringify({symbols, venues: Object.keys(venues), requests, doge: krakenPair('DOGE')}));
    """
    result = subprocess.run(
        [NODE, "--input-type=module", "-e", script],
        cwd=Path(__file__).resolve().parents[1] / "web",
        text=True,
        capture_output=True,
        timeout=10,
        check=True,
    )
    browser = json.loads(result.stdout)
    monkeypatch.delenv("SUPPORTED_PRODUCTS", raising=False)
    assert browser["symbols"] == list(ASSETS)
    assert [f"{symbol}-USD" for symbol in browser["symbols"]] == supported_products() == list(PRODUCTS)
    assert set(browser["venues"]) == set(VENUES)
    # Compare the actual wire names, including DOGE/USD and Bitfinex's tDOGE:USD.
    assert browser["requests"] == {adapter.websocket_url: adapter().subscriptions() for adapter in VENUES.values()}
    assert browser["doge"] == {"query": "XDGUSD", "key": "XDGUSD"}  # Kraken REST uses a different alias.

    # Real captures can be sparse. Supply a price for every key the hosted observer requests.
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1")
    cache = MagicMock()
    cache.return_value.__aenter__.return_value.mget.side_effect = lambda keys: [b"1"] * len(keys)
    monkeypatch.setattr(outputs.redis, "Redis", cache)
    markets = asyncio.run(outputs.outputs())["markets"]
    assert len(markets) == 48
    assert {(row["venue"], row["asset"]) for row in markets} == set(product(VENUES, PRODUCTS))
