"""Run the pipeline: producer -> partitioned log -> processor -> store, with checkpoints and crash recovery."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from .events import Event
from .log import Topic
from .processor import Processor
from .tsdb import TimeSeriesStore


@dataclass
class RunResult:
    store: TimeSeriesStore
    processor: Processor
    topic: Topic
    messages: int
    replayed: int = 0
    crashed: bool = False

    def fingerprint(self) -> str:
        """A hash of everything stored. Equal fingerprints mean identical results."""
        return hashlib.sha256(
            json.dumps(self.store.dump(), sort_keys=True, default=str).encode()
        ).hexdigest()


def build_topic(events: list[Event], partitions: int = 4) -> Topic:
    topic = Topic("site-telemetry", partitions)
    for e in sorted(events, key=lambda e: (e.arrival_ts, e.event_id)):
        topic.send(e.contractor, e.to_dict(), e.arrival_ts)
    return topic


def run(
    events: list[Event],
    checkpoint_every: int = 100,
    crash_after: int | None = None,
    late_policy: str = "revise",
) -> RunResult:
    topic = build_topic(events)
    msgs = topic.merged()
    store = TimeSeriesStore()
    proc = Processor(store, late_policy=late_policy)
    checkpoint: tuple[int, dict] | None = None  # (position, state) as if persisted durably
    i, replayed, crashed = 0, 0, False
    while i < len(msgs):
        proc.process(Event(**msgs[i].value))
        i += 1
        if i % checkpoint_every == 0:
            checkpoint = (i, json.loads(json.dumps(proc.snapshot())))
        if crash_after is not None and i == crash_after and not crashed:
            crashed = (
                True  # the process dies: in-memory state is lost, the store and the log survive
            )
            proc = Processor(store, late_policy=late_policy)
            position = 0
            if checkpoint:
                position = checkpoint[0]
                proc.restore(json.loads(json.dumps(checkpoint[1])))
            replayed, i = i - position, position
    proc.flush()
    return RunResult(store, proc, topic, len(msgs), replayed, crashed)
