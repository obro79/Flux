from collections.abc import Hashable

from aiokafka import TopicPartition


class OffsetTracker:
    """Hold the first offset contributing to each unpersisted key, per partition."""

    def __init__(self) -> None:
        self.processed: dict[TopicPartition, int] = {}
        self.committed: dict[TopicPartition, int] = {}
        self.pending: dict[Hashable, dict[TopicPartition, int]] = {}

    def defer(self, key: Hashable, partition: TopicPartition, offset: int) -> None:
        self.pending.setdefault(key, {}).setdefault(partition, offset)

    def durable(self, key: Hashable) -> None:
        self.pending.pop(key, None)

    def committable(self) -> dict[TopicPartition, int]:
        safe = self.processed.copy()
        for offsets in self.pending.values():
            for partition, offset in offsets.items():
                safe[partition] = min(safe[partition], offset)
        return {tp: offset for tp, offset in safe.items() if self.committed.get(tp) != offset}
