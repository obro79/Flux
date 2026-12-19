from fastapi import APIRouter, Request

from services.config import supported_exchanges, supported_products
from services.database.database import RESOLUTIONS
from services.market_data.indicator_catalog import INDICATORS

router = APIRouter()


@router.get("/markets")
async def markets(request: Request) -> dict[str, object]:
    base_url = str(request.base_url).rstrip("/")
    socket_url = base_url.replace("http", "ws", 1)
    products = supported_products()
    example_product = products[0] if products else "BTC-USD"
    exchanges = supported_exchanges()
    example_exchange = "demo" if "demo" in exchanges else next(iter(exchanges), "coinbase")
    return {
        "exchanges": exchanges,
        "indicators": list(INDICATORS),
        "products": products,
        "resolutions": list(RESOLUTIONS),
        "examples": {
            "candles": f"{base_url}/candles/{example_product}/1m?exchange={example_exchange}&limit=3",
            "crypto_websocket": f"{socket_url}/crypto/{example_product}?exchange={example_exchange}",
            "indicators_websocket": f"{socket_url}/indicators/{example_product}?exchange={example_exchange}",
        },
    }
