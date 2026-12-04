"""A partitioned, append-only event log with Kafka-style semantics (in memory).

Messages with the same key always go to the same partition, so ordering per contractor is preserved.
Offsets are per partition; consumers track their own position.
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass


@dataclass(frozen=True)
class Message:
    partition: int
    offset: int
    key: str
    value: dict
    ingest_ts: int


class Topic:
    def __init__(self, name: str, partitions: int = 4) -> None:
        if partitions < 1:
            raise ValueError("a topic needs at least one partition")
        self.name = name
        self.parts: list[list[Message]] = [[] for _ in range(partitions)]
        self.base: list[int] = [0] * partitions  # first retained offset per partition

    def partition_for(self, key: str) -> int:
        return zlib.crc32(key.encode()) % len(self.parts)  # stable across runs and machines

    def send(self, key: str, value: dict, ingest_ts: int) -> Message:
        p = self.partition_for(key)
        msg = Message(p, self.base[p] + len(self.parts[p]), key, value, ingest_ts)
        self.parts[p].append(msg)
        return msg

    def read(self, partition: int, offset: int, limit: int = 100) -> list[Message]:
        if offset < self.base[partition]:
            raise ValueError(f"offset {offset} was trimmed; earliest is {self.base[partition]}")
        start = offset - self.base[partition]
        return self.parts[partition][start : start + limit]

    def end_offsets(self) -> list[int]:
        return [self.base[p] + len(self.parts[p]) for p in range(len(self.parts))]

    def trim(self, before_ts: int) -> int:
        """Retention: drop messages ingested before ``before_ts``. Returns how many were removed."""
        removed = 0
        for p, msgs in enumerate(self.parts):
            keep = next((i for i, m in enumerate(msgs) if m.ingest_ts >= before_ts), len(msgs))
            self.parts[p] = msgs[keep:]
            self.base[p] += keep
            removed += keep
        return removed

    def merged(self) -> list[Message]:
        """All retained messages in arrival order (ties broken by partition and offset)."""
        return sorted(
            (m for part in self.parts for m in part),
            key=lambda m: (m.ingest_ts, m.partition, m.offset),
        )
