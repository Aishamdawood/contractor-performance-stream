import json
import random

import pytest
from conftest import ev, run_events, stream

from perfstream.events import HOUR
from perfstream.processor import Processor
from perfstream.tsdb import TimeSeriesStore


def codes(store, c=None):
    return [
        (a["contractor"], a["code"]) for a in store.alerts() if c is None or a["contractor"] == c
    ]


def test_window_aggregates_event_time_readings():
    store, _ = run_events(
        [ev(1, "A", 6 * HOUR + 60, 9, 10, 10), ev(2, "A", 6 * HOUR + 900, 11, 10, 30)]
    )
    (w,) = store.windows("A")
    assert (
        w["pf"] == 1.0 and w["n_events"] == 2 and w["headcount_avg"] == 20.0 and w["earned"] == 20.0
    )


def test_duplicates_are_ignored():
    store, proc = run_events([ev(1, "A", 6 * HOUR), ev(1, "A", 6 * HOUR, arrival=6 * HOUR + 300)])
    assert store.windows("A")[0]["n_events"] == 1 and proc.stats["duplicates"] == 1


def test_readings_within_the_lateness_are_part_of_the_first_result():
    first, late_but_ok, closer = (
        ev(1, "A", 6 * HOUR + 600),
        ev(2, "A", 6 * HOUR + 2400, arrival=7 * HOUR + 1200),
        ev(3, "A", 7 * HOUR + 2400),
    )
    arrivals = [
        ev(1, "A", 6 * HOUR + 600),
        ev(5, "A", 7 * HOUR + 1200),
        ev(2, "A", 6 * HOUR + 2400, arrival=7 * HOUR + 1300),
        closer,
    ]
    store, proc = run_events(arrivals)
    assert store.windows("A", 6 * HOUR, 7 * HOUR)[0]["n_events"] == 2
    assert proc.stats["late_revised"] == 0 and first and late_but_ok


def test_readings_after_the_window_closed_revise_the_result():
    events = [
        ev(1, "A", 6 * HOUR + 600),
        ev(2, "A", 7 * HOUR + 3000),
        ev(3, "A", 6 * HOUR + 1800, arrival=7 * HOUR + 3100),
    ]
    store, proc = run_events(events)
    w = store.windows("A", 6 * HOUR, 7 * HOUR)[0]
    assert w["n_events"] == 2 and w["revised"] == 1 and proc.stats["late_revised"] == 1


def test_drop_policy_records_the_late_reading_instead():
    events = [
        ev(1, "A", 6 * HOUR + 600),
        ev(2, "A", 7 * HOUR + 3000),
        ev(3, "A", 6 * HOUR + 1800, arrival=7 * HOUR + 3100),
    ]
    store, proc = run_events(events, late_policy="drop")
    assert (
        store.windows("A", 6 * HOUR, 7 * HOUR)[0]["n_events"] == 1
        and proc.stats["late_dropped"] == 1
    )
    assert [r[0] for r in store.dump()["late"]] == ["e3"]
    with pytest.raises(ValueError):
        Processor(TimeSeriesStore(), late_policy="maybe")


def test_mild_disorder_does_not_change_the_result():
    events = stream("A", range(6)) + stream("B", range(6), pf=0.9, first_id=500)
    ordered = run_events(events)[0].dump()
    rng = random.Random(4)
    shuffled = [
        Event_with_delay(e, rng.randint(0, 1200)) for e in events
    ]  # delays well inside the 30-minute lateness
    assert run_events(shuffled)[0].dump() == ordered


def Event_with_delay(e, delay):  # noqa: N802
    from perfstream.events import Event

    return Event(**{**e.to_dict(), "arrival_ts": e.event_ts + delay})


def test_steady_streams_raise_no_alerts():
    store, _ = run_events(stream("A", range(10)) + stream("B", range(10), pf=1.02, first_id=500))
    assert store.alerts() == []


def test_silence_then_prolonged_silence_then_recovery():
    a = stream("A", range(12))
    b = stream("B", range(3), first_id=500) + stream("B", range(7, 10), first_id=700)
    store, _ = run_events(a + b)
    alerts: dict = {}
    for x in store.alerts():  # sorted by time: keep the first alert of each kind
        if x["contractor"] == "B":
            alerts.setdefault(x["code"], x)
    assert (
        alerts["SILENCE"]["window_start"] == 9 * HOUR
        and alerts["SILENCE_PROLONGED"]["window_start"] == 10 * HOUR
    )
    assert (
        alerts["SILENCE"]["level"] == "warning"
        and alerts["SILENCE_PROLONGED"]["level"] == "critical"
    )
    assert alerts["SILENCE"]["resolved_window"] == 13 * HOUR  # resolved when readings resume
    assert not [x for x in store.alerts() if x["contractor"] == "A"]


def test_low_productivity_alert_needs_two_hours_and_does_not_refire():
    events = (
        stream("A", range(4))
        + stream("A", range(4, 9), pf=0.7, first_id=100)
        + stream("A", range(9, 13), pf=0.95, first_id=300)
    )
    store, _ = run_events(events)
    low = [a for a in store.alerts() if a["code"] == "PF_LOW"]
    assert (
        len(low) == 1
        and low[0]["window_start"] == 11 * HOUR
        and low[0]["resolved_window"] is not None
    )


def test_cusum_notices_a_small_sustained_decline_before_the_low_threshold():
    events = stream("A", range(4)) + stream("A", range(4, 12), pf=0.93, first_id=100)
    store, _ = run_events(events)
    got = codes(store)
    assert ("A", "PF_DRIFT") in got and ("A", "PF_LOW") not in got  # 0.93 never breaches 0.85


def test_headcount_drop_is_flagged():
    events = stream("A", range(6), hc=24) + stream("A", range(6, 9), hc=10, first_id=200)
    store, _ = run_events(events)
    assert ("A", "HEADCOUNT_DROP") in codes(store)


def test_checkpoint_and_restore_gives_identical_results():
    events = sorted(
        stream("A", range(8)) + stream("B", range(8), pf=0.8, first_id=500),
        key=lambda e: (e.arrival_ts, e.event_id),
    )
    full = run_events(events)[0].dump()
    store = TimeSeriesStore()
    p1 = Processor(store)
    for e in events[:37]:
        p1.process(e)
    snap = json.loads(json.dumps(p1.snapshot()))
    p2 = Processor(store)
    p2.restore(snap)
    for e in events[37:]:
        p2.process(e)
    p2.flush()
    assert store.dump() == full
