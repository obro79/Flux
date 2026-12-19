from aiokafka import TopicPartition

from services.consumer.offsets import OffsetTracker


def test_overlapping_minutes_hold_first_record_even_if_newer_minute_flushes_first():
    offsets = OffsetTracker()
    tp = TopicPartition("market_trades", 0)
    for offset in range(10, 100):
        offsets.defer("one", tp, offset)
    offsets.defer("two", tp, 10)
    offsets.processed[tp] = 100
    assert offsets.pending == {"one": {tp: 10}, "two": {tp: 10}}
    offsets.durable("two")
    assert offsets.committable() == {tp: 10}
    offsets.committed.update(offsets.committable())
    assert offsets.committable() == {}
    offsets.durable("one")
    assert offsets.committable() == {tp: 100}
