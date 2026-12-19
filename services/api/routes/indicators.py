from fastapi import APIRouter, WebSocket

from services.api.fanout import stream_market

router = APIRouter()


@router.websocket("/{product_id}")
async def stream_product_indicators(websocket: WebSocket, product_id: str):
    await stream_market(websocket, product_id, indicators_only=True)
