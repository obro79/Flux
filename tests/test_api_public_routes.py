import asyncio
from types import SimpleNamespace

from services.api.routes.health import health
from services.api.routes.markets import markets


def test_health_returns_ok() -> None:
    assert asyncio.run(health()) == {"status": "ok"}


def test_markets_returns_supported_public_surface(monkeypatch) -> None:
    monkeypatch.setenv("SUPPORTED_EXCHANGES", "coinbase,kraken,demo")
    monkeypatch.setenv("SUPPORTED_PRODUCTS", "BTC-USD,ETH-USD")
    request = SimpleNamespace(base_url="https://api.example.com/")

    response = asyncio.run(markets(request))

    assert response["exchanges"] == ["coinbase", "kraken", "demo"]
    assert response["products"] == ["BTC-USD", "ETH-USD"]
    assert response["resolutions"] == ["1m", "5m", "15m", "1h"]
    assert response["examples"]["candles"] == ("https://api.example.com/candles/BTC-USD/1m?exchange=demo&limit=3")
    assert response["examples"]["crypto_websocket"] == ("wss://api.example.com/crypto/BTC-USD?exchange=demo")


def test_default_market_coverage(monkeypatch) -> None:
    monkeypatch.delenv("SUPPORTED_EXCHANGES", raising=False)
    monkeypatch.delenv("SUPPORTED_PRODUCTS", raising=False)
    response = asyncio.run(markets(SimpleNamespace(base_url="http://localhost/")))
    assert response["exchanges"] == ["coinbase", "kraken", "bitstamp", "bitfinex", "demo"]
    assert response["products"] == [
        f"{asset}-USD" for asset in "BTC ETH SOL XRP DOGE ADA LINK AVAX LTC SUI XLM DOT".split()
    ]
    assert len(response["indicators"]) == 10
    monkeypatch.setenv("SUPPORTED_EXCHANGES", "bitstamp")
    limited = asyncio.run(markets(SimpleNamespace(base_url="http://localhost/")))
    assert all("exchange=bitstamp" in url for url in limited["examples"].values())
