"""Send to Kafka without waiting for each confirmation, and lose track of none."""

import asyncio
from time import perf_counter, time

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import Counter

from services.ingestion import metrics
from services.topics import TRADES as TOPIC

MAX_UNCONFIRMED = 1000


class Sends:
    """The messages of one producer that Kafka has not confirmed yet, at most `limit`.

    Kafka gets them in the order of the calls. aiokafka has one batch per partition on its
    way at a time, and when that fails it sends the same batch again before the next one.
    """

    def __init__(self, exchange: str, limit: int = MAX_UNCONFIRMED) -> None:
        self.limit = limit
        self.last_ack = metrics.last_ack.labels(exchange)
        self.pending_since = metrics.pending_since.labels(exchange)
        self.publish_wait = metrics.publish_wait.labels(exchange)
        self.error: Exception | None = None
        # Oldest first: a future that is done once the send has ended, and when the send began.
        self._pending: dict[asyncio.Future, tuple[float, float]] = {}

    def __len__(self) -> int:
        return len(self._pending)

    async def send(
        self, producer: AIOKafkaProducer, payload: bytes, *, counter: Counter | None = None, **where: object
    ) -> None:
        """Return once the message is on its way. An earlier send that failed for good is raised here."""
        while len(self._pending) >= self.limit:
            await asyncio.wait([next(iter(self._pending))])
        self._raise_error()
        ended = asyncio.get_running_loop().create_future()
        self._pending[ended] = time(), perf_counter()
        self._show_oldest()
        try:
            confirmation = await producer.send(TOPIC, payload, **where)
        except BaseException as error:
            self._end(ended, error)
            raise

        def confirmed(confirmation: asyncio.Future) -> None:
            error = KafkaError("Cancelled") if confirmation.cancelled() else confirmation.exception()
            if error is None:
                self.last_ack.set_to_current_time()
                if counter is not None:
                    counter.inc()
            self._end(ended, error)

        confirmation.add_done_callback(confirmed)

    def _end(self, ended: asyncio.Future, error: BaseException | None) -> None:
        _, began = self._pending.pop(ended)
        self.publish_wait.observe(perf_counter() - began)
        self._show_oldest()
        if isinstance(error, Exception) and self.error is None:
            self.error = error
        ended.set_result(None)

    def _show_oldest(self) -> None:
        self.pending_since.set(next(iter(self._pending.values()))[0] if self._pending else 0)

    def _raise_error(self) -> None:
        if self.error is not None:
            raise self.error

    async def ended(self) -> None:
        """Wait until everything sent so far is confirmed or has failed."""
        if self._pending:
            await asyncio.wait(list(self._pending))

    async def confirmed(self) -> None:
        """Wait until everything sent so far is in Kafka. Raises if any of it failed."""
        await self.ended()
        self._raise_error()
