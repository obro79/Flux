import asyncio
from collections import defaultdict
from typing import Protocol

from tenacity import RetryCallState

from services.consumer.indicators import MOMENTS_BACKEND, IndicatorSet
from services.consumer.metrics import indicator_moments
from services.consumer.snapshot_consumer import Snapshot, SnapshotConsumer
from services.market_data.models import Trade
from services.utils import retry_policy


class Indicator(Protocol):
    def add(self, price: float) -> float | None: ...


def _check_before_backoff(state: RetryCallState) -> None:
    # Tenacity passes the bound consumer as the first argument of each attempt.
    consumer = state.args[0]
    consumer._check_assignment()


class IndicatorEngineConsumer(SnapshotConsumer):
    def __init__(self, *, use_catalog: bool = False, group_id: str = "indicator_engine") -> None:
        super().__init__(group_id=group_id, keyspace="indicator")
        self.catalogs = defaultdict(IndicatorSet) if use_catalog else None
        if use_catalog:
            indicator_moments.info({"backend": MOMENTS_BACKEND})
        self.indicator_templates: dict[str, type] = {}
        self.indicator_kwargs: dict[str, dict] = {}
        self.product_indicators: dict[str, dict[str, Indicator]] = {}

    def add_indicator(self, name: str, indicator_cls: type, **kwargs):
        self.indicator_templates[name] = indicator_cls
        self.indicator_kwargs[name] = kwargs

    def get_indicators(self, product_id: str) -> dict[str, Indicator]:
        if product_id not in self.product_indicators:
            self.product_indicators[product_id] = {
                name: cls(**self.indicator_kwargs[name]) for name, cls in self.indicator_templates.items()
            }
        return self.product_indicators[product_id]

    def snapshot(self, trade: Trade) -> Snapshot:
        # Advance every window in Kafka order. Only the latest snapshot is observable in Redis.
        market = (trade.exchange, trade.product_id)
        results = self.catalogs[market].add(trade.price) if self.catalogs is not None else {}
        if self.indicator_templates:
            for name, indicator in self.get_indicators(f"{trade.exchange}:{trade.product_id}").items():
                results[name] = indicator.add(trade.price)
        return results

    # Skip backoff after revocation. The shared writer also checks ownership
    # on every attempt in case the assignment changed during the wait.
    publish_to_redis = retry_policy(SnapshotConsumer.publish_to_redis).retry_with(before_sleep=_check_before_backoff)

    def on_revoke(self) -> None:
        super().on_revoke()
        self.product_indicators.clear()
        if self.catalogs is not None:
            self.catalogs.clear()


async def main() -> None:
    await IndicatorEngineConsumer(use_catalog=True).run()


if __name__ == "__main__":
    asyncio.run(main())
