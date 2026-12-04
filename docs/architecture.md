# Architecture and method

```mermaid
flowchart LR
  S[Sensors] --> L[Partitioned log]
  L --> P[Processor]
  P --> T[Store]
  P --> A[Alerts]
  P --> C[Checkpoints]
```

## Processing a reading

1. Drop it if its event id was seen (the id set is pruned 48 hours behind the watermark).
2. Find its hourly window by event time.
3. If that hour already closed, **revise** the stored result (within 24 hours) or record it as late.
   Otherwise add it to the open window.
4. Advance the watermark to `max(watermark, event_ts - 30 min)`. Close every hour the watermark has
   passed, for every known contractor. An in-shift hour with no readings is emitted as an empty window,
   which is how silence becomes visible.
5. Run the detectors on each newly closed hour.

## Recovery

`snapshot()` captures the watermark, open and closed window aggregates, de-duplication ids, detector
state, open alerts, and counters. The runner stores `(position, snapshot)` every N messages. After a crash
it restores the last snapshot and replays from that position. Replayed readings update the same keyed rows
and alerts, so the outcome is identical. If no checkpoint exists yet, it replays from the start.

## Verification built into the tests

- **Stream equals batch:** after late data is applied, every hourly window equals a batch aggregation of
  the de-duplicated events.
- **Crash anywhere:** identical result fingerprints for crashes at seven positions, including just before
  and after a checkpoint.
- **Disorder tolerance:** shuffled arrival within the lateness budget gives the same stored results.

## Design decisions

- **Event time with an explicit lateness budget** rather than arrival time, so results do not depend on
  network behaviour.
- **Keyed upserts everywhere**, so recovery needs no transactions.
- **Detectors read first emissions**, so alerts behave the same live and on replay.

## Known limitations

See the README.
