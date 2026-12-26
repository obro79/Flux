from datetime import UTC, datetime
from typing import Annotated, Literal

import psycopg2
from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import AwareDatetime, BaseModel, Field
from starlette.concurrency import run_in_threadpool

from services.database.database import MAX_CANDLES, RESOLUTIONS
from services.market_data.models import Identifier

router = APIRouter()


class Candle(BaseModel):
    exchange: str
    product_id: str
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    trades: int | None = None
    vwap: float | None = None
    complete: bool = Field(description="False if a trade of this time is missing or could be. Then reasons says why.")
    reasons: list[Literal["gap", "late", "clock", "unchecked", "unfinished"]] = Field(
        description="gap: the connection to the exchange, or records after it, were lost for part of this time. "
        "late: late_trades trades came too late to be counted. "
        "clock: the exchange's feed never confirmed the end of the minute. "
        "unchecked: stored by a version that did not keep track. "
        "unfinished: a longer bar that is not over yet."
    )
    late_trades: int = Field(description="Trades of this time that came too late and are not in the candle.")


@router.get(
    "/{product_id}/{resolution}",
    response_model=list[Candle],
    responses={503: {"description": "Candle storage unavailable"}},
)
async def get_candles(
    request: Request,
    product_id: Identifier,
    resolution: str,
    exchange: Identifier = "coinbase",
    limit: Annotated[int, Query(ge=1, le=MAX_CANDLES)] = 100,
    before: Annotated[
        AwareDatetime | None,
        Query(description="Exclusive cursor with timezone. Pass the oldest timestamp from the previous page."),
    ] = None,
):
    """Newest first. Rollups (5m, 15m, 1h) use available 1m candles before the cursor's UTC bucket."""
    if resolution not in RESOLUTIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported candle resolution. Choose from {', '.join(RESOLUTIONS)}.",
        )

    if before is not None:
        try:
            before = before.astimezone(UTC).replace(second=0, microsecond=0)
        except OverflowError as exc:
            raise HTTPException(status_code=422, detail="Cursor outside the UTC datetime range.") from exc

    try:
        return await run_in_threadpool(
            request.app.state.db.get_candles,
            product_id,
            limit,
            exchange=exchange,
            resolution=resolution,
            before=before,
        )
    except psycopg2.Error as exc:
        raise HTTPException(
            status_code=503,
            detail="Candle storage unavailable",
            headers={"Retry-After": "1"},
        ) from exc
