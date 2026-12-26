import asyncio
import logging
from unittest.mock import AsyncMock

import pytest

from services.topics import DEAD_LETTERS, TRADES, create_missing_topics


def admin(partitions):
    """A broker that holds these topics."""
    described = [{"topic": t, "partitions": [{"partition": n} for n in range(c)]} for t, c in partitions.items()]
    broker = AsyncMock()
    broker.list_topics.return_value = list(partitions)
    broker.describe_topics.return_value = described
    broker.create_topics.return_value.topic_errors = []
    return broker


def test_new_topics_get_the_configured_partitions(monkeypatch):
    monkeypatch.setenv("KAFKA_PARTITIONS", "5")
    broker = admin({})
    asyncio.run(create_missing_topics(broker, [TRADES, DEAD_LETTERS]))
    [topics] = broker.create_topics.await_args.args
    assert {topic.name: topic.num_partitions for topic in topics} == {TRADES: 5, DEAD_LETTERS: 1}


@pytest.mark.parametrize("count,warned", [(1, True), (4, True), (5, False), (9, False)])
def test_an_existing_topic_is_never_changed_and_too_few_partitions_are_reported(monkeypatch, caplog, count, warned):
    monkeypatch.setenv("KAFKA_PARTITIONS", "5")
    broker = admin({TRADES: count, DEAD_LETTERS: 1})
    with caplog.at_level(logging.WARNING):
        asyncio.run(create_missing_topics(broker, [TRADES, DEAD_LETTERS]))
    broker.create_topics.assert_not_awaited()
    broker.create_partitions.assert_not_awaited()
    assert [f"{TRADES} keeps its {count} partition(s)" in line for line in caplog.messages] == [True] * warned
