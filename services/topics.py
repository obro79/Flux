"""Create the Kafka topics. Ingestion and the workers both do this, because either can start first."""

import logging

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError, for_code

from services.config import kafka_bootstrap_servers, kafka_partitions

logger = logging.getLogger(__name__)
TRADES = "market_trades"
DEAD_LETTERS = "market_trades.dlq"


async def create_missing_topics(admin: AIOKafkaAdminClient, topics: list[str]) -> None:
    """Never change a topic that exists.

    A market's partition follows from its key and the number of partitions. More partitions
    would send some markets to another worker in the middle of a minute, and split the candle.
    """
    # Dead letters are few and nobody needs them in order.
    wanted = {topic: 1 if topic == DEAD_LETTERS else kafka_partitions() for topic in topics}
    existing = await admin.list_topics()
    new = [NewTopic(name=t, num_partitions=n, replication_factor=1) for t, n in wanted.items() if t not in existing]
    if new:
        response = await admin.create_topics(new)
        for topic, code, *detail in response.topic_errors:
            # Another process can create the topic after list_topics().
            if code and code != TopicAlreadyExistsError.errno:
                error = for_code(code)
                reason = detail[0] if detail and detail[0] else error.message
                raise error(f"Cannot create {topic}: {reason}")
    for found in await admin.describe_topics(topics):
        topic, count = found["topic"], len(found["partitions"])
        if 0 < count < wanted[topic]:
            logger.warning(
                "%s keeps its %d partition(s) although KAFKA_PARTITIONS is %d. "
                "At most %d worker(s) of each group have work. To add partitions without splitting a minute, see docs/OPERATIONS.md",
                topic,
                count,
                wanted[topic],
                count,
            )


async def ensure_topics() -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka_bootstrap_servers())
    try:
        await admin.start()
        await create_missing_topics(admin, [TRADES, DEAD_LETTERS])
    finally:
        await admin.close()
