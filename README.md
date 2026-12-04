# Real-Time Contractor Performance Pipeline

![CI](https://github.com/Aishamdawood/contractor-performance-stream/actions/workflows/ci.yml/badge.svg)
**[Live demo](https://aishamdawood.github.io/contractor-performance-stream/)** · Python 3.10+ · zero runtime dependencies · MIT

Monthly contractor reports tell you what went wrong weeks ago. This pipeline turns site readings into
**live productivity tracking**: event streaming, stream processing with event-time windows, a time-series
store, and alerting, built to survive what real site data does: **arrive late, arrive twice, and stop
arriving**.

> **Scope note:** all telemetry is **simulated**. The log and the processor run in **one process** to show the
> semantics (partitions, offsets, watermarks, checkpoints) in code you can read and test. This is not a
> replacement for a broker such as Kafka; it is the design you would deploy on one.

## What it does

1. **Partitioned event log.** Kafka-style: messages are keyed by contractor, so a contractor's readings stay in
   order; offsets per partition; retention that trims old messages without changing offsets.
2. **Event-time processing.** Readings are grouped into hourly windows by *when they happened on site*, not
   when they arrived. A **watermark** (newest event time minus 30 minutes) decides when an hour is final.
3. **Messy delivery.** Retransmitted duplicates are dropped by event id. A reading for an hour that already
   closed **revises** that hour in the store (within 24 hours); older ones go to a late-events table.
4. **Detectors** on each closed hour: **CUSUM** drift (a small, sustained decline), low productivity (below
   0.85 for two hours), **headcount drop**, and **silence** (no readings from a contractor that was reporting).
   Alerts are de-duplicated while open and resolve themselves.
5. **Time-series store.** Hourly windows with an alert table and a late-events table, daily rollups that are
   recomputed from sums (never an average of averages), and a retention purge.
6. **Crash recovery.** The processor snapshots its whole state with its position in the stream. Kill it at
   any point, restore, and replay: **the stored results are byte-for-byte identical** (verified at seven
   different crash points).

## Architecture

```mermaid
flowchart LR
  S[Crews and sensors<br/>readings every 15 min] --> L[Partitioned log<br/>keyed by contractor]
  L --> P[Stream processor<br/>dedupe, watermark, hourly windows]
  P --> T[Time-series store<br/>hourly and daily rollups]
  P --> A[Alert engine<br/>CUSUM, low, silence, headcount]
  P --> C[Checkpoints<br/>state and position]
  T --> D[Dashboard]
  A --> D
```

## Technology

| Technology | Used for |
|---|---|
| **Python 3.10+ (standard library only)** | The whole pipeline, with nothing to install |
| **Partitioned append-only log** | Per-key ordering, offsets, retention, and merged arrival-order reads (stable CRC32 partitioning) |
| **Event-time windows and watermarks** | Correct hourly results from out-of-order data, with an explicit lateness budget |
| **SQLite** | The time-series store: keyed upserts, rollups with SQL `GROUP BY`, retention |
| **Idempotent sinks (keyed upserts)** | Replays and retries cannot double count |
| **State checkpoints** | JSON snapshots of windows, de-duplication state, detector state, and open alerts |
| **CUSUM (statistical process control)** | Early detection of a small sustained decline, with a stated slack and threshold |
| **pytest and ruff** | 34 tests, including a stream-equals-batch proof and crash recovery at seven points |
| **GitHub Actions** | Lint and tests on Python 3.10 to 3.12 for every push |
| **Vanilla JS** | A replay dashboard with a real-time versus corrected view |

## Quickstart

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

perfstream simulate                                  # 991 readings with duplicates, lateness and an outage
perfstream run                                       # process, store, alert
perfstream compare --crash-after 450                 # kill the processor mid-stream, recover, compare
perfstream query --contractor C                      # hourly series for one contractor
perfstream query --contractor B --bucket day         # daily rollup
```

### Run with planted problems

```text
messages 991 | duplicates dropped 31 | late readings revised 29 | late dropped 0 | windows 120 | alerts 5

Contractor Alert               Level     Raised at     Resolved at
B          PF_DRIFT            warning   day 0 15:00   open
B          PF_LOW              critical  day 1 07:00   open
C          SILENCE             warning   day 1 09:00   day 1 12:00
C          SILENCE_PROLONGED   critical  day 1 10:00   day 1 12:00
D          HEADCOUNT_DROP      warning   day 1 14:00   open
```

Contractor B's productivity declines steadily, C loses its connection for four hours on day 1 and then
delivers a burst of buffered readings, and D loses half its crew. A and E stay quiet, even though their
data also arrives late and duplicated. **CUSUM flags B about 16 hours before the low-productivity
threshold does**, because it reacts to the trend while every individual hour is still above 0.85.

### Crash recovery

```text
uninterrupted run:   b196477f323deba1
crash at  450:       b196477f323deba1  (replayed 50 messages after recovery)
identical results: YES
```

### Late data revises the stored hours

```text
day 0 13:00  PF 0.9706  headcount 20.5  readings 8
day 0 14:00  PF 0.9742  headcount 20.5  readings 8
day 0 15:00  PF 0.9724  headcount 20.5  readings 8
day 0 16:00  PF 0.9682  headcount 20.5  readings 8
day 0 17:00  PF 0.9669  headcount 20.5  readings 8
day 1 06:00  PF 0.9716  headcount 20.5  readings 8
```

C's hours 09:00 to 11:00 on day 1 arrived after the outage, long after their windows closed, and were
applied by revision.

### Daily rollup for the declining contractor

```text
day 0 00:00  PF 0.9564  readings 96
day 1 00:00  PF 0.7503  readings 96
```

## Design trade-offs (the part worth discussing)

- **Latency versus completeness.** An hour is final when the watermark passes it, so the earliest alert
  for an hour comes about 90 minutes after the hour starts (60 minutes of window plus 30 minutes of
  allowed lateness). A shorter lateness is faster but sends more readings down the revision path.
- **Real time versus corrected.** Alerts use the first emission of each hour. Late readings correct the
  stored series but do not re-run alerts. The dashboard shows both views so the difference is visible.
- **Silence is detected after the fact.** A contractor that stops reporting is noticed when an empty hour
  closes, not when the readings stop. A processing-time heartbeat would be faster.
- **Exactly-once effect, not exactly-once delivery.** Messages are replayed after a crash; correctness
  comes from restoring state and making every write a keyed upsert.

## Project layout

```text
src/perfstream/  events.py, log.py, simulator.py, processor.py, tsdb.py, runner.py, cli.py
tests/           log and store, processor behaviours, full pipeline, CLI
docs/            index.html (front page + replay dashboard), architecture.md
```

## Live demo (GitHub Pages)

In the repository settings choose **Pages**, then **Deploy from a branch**, branch `main`, folder
`/docs`. The page appears at `https://aishamdawood.github.io/contractor-performance-stream/`.

## Limitations and roadmap

- Single process and in-memory log. A deployment would use a real broker, a durable checkpoint store, and
  a time-series database; the processor logic maps onto stream-processing frameworks.
- One global watermark. Per-partition watermarks and idle-source handling matter at scale.
- Fixed thresholds and a one-hour window. Planned: configurable windows, per-contractor baselines from
  history, and feeding the alerts into the contractor claims tracker in this portfolio.

## License

MIT
