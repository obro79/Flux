from collections import defaultdict

from tenacity import RetryCallState

from services.consumer.indicators import MOMENTS_BACKEND, IndicatorSet
from services.consumer.metrics import indicator_moments
from services.consumer.snapshot_consumer import Snapshot, SnapshotConsumer
from services.market_data.models import Trade
from services.utils import retry_policy


def _check_before_backoff(state: RetryCallState) -> None:
    # Tenacity passes the bound consumer as the first argument of each attempt.
    consumer = state.args[0]
    consumer._check_assignment()


class IndicatorEngineConsumer(SnapshotConsumer):
    def __init__(self, *, group_id: str = "indicator_engine") -> None:
        super().__init__(group_id=group_id, keyspace="indicator")
        self.indicators: dict[tuple[str, str], IndicatorSet] = defaultdict(IndicatorSet)
        indicator_moments.info({"backend": MOMENTS_BACKEND})

    def snapshot(self, trade: Trade) -> Snapshot:
        # Advance every window in Kafka order. Only the latest snapshot is observable in Redis.
        return self.indicators[trade.exchange, trade.product_id].add(trade.price)

    # Skip backoff after revocation. The shared writer also checks ownership
    # on every attempt in case the assignment changed during the wait.
    publish_to_redis = retry_policy(SnapshotConsumer.publish_to_redis).retry_with(before_sleep=_check_before_backoff)

    def on_revoke(self) -> None:
        super().on_revoke()
        self.indicators.clear()
