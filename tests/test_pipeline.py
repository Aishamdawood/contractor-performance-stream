import json
from collections import defaultdict

import pytest

from perfstream.cli import main
from perfstream.events import HOUR, Event, window_start
from perfstream.runner import run


def by_contractor(store):
    out = defaultdict(set)
    for a in store.alerts():
        out[a["contractor"]].add(a["code"])
    return out


def test_the_simulation_is_deterministic_and_contains_the_planted_problems(chaos, clean):
    assert len(chaos) > len(clean) == 960
    ids = [e.event_id for e in chaos]
    assert len(ids) - len(set(ids)) > 10  # retransmitted duplicates
    assert [e.arrival_ts for e in chaos] == sorted(e.arrival_ts for e in chaos)
    burst = [
        e
        for e in chaos
        if e.contractor == "C" and 9 * HOUR + 86400 <= e.event_ts < 13 * HOUR + 86400
    ]
    assert burst and all(e.arrival_ts >= 13 * HOUR + 86400 for e in burst)


def test_each_planted_problem_is_detected_and_nothing_else(chaos):
    r = run(chaos)
    got = by_contractor(r.store)
    assert (
        got["B"] == {"PF_DRIFT", "PF_LOW"}
        and got["C"] == {"SILENCE", "SILENCE_PROLONGED"}
        and got["D"] == {"HEADCOUNT_DROP"}
    )
    assert (
        "A" not in got and "E" not in got
    )  # healthy contractors stay quiet despite duplicates and late data


def test_drift_is_flagged_hours_before_the_low_threshold(chaos):
    alerts = {(a["contractor"], a["code"]): a["window_start"] for a in run(chaos).store.alerts()}
    assert alerts[("B", "PF_DRIFT")] < alerts[("B", "PF_LOW")] - 12 * HOUR


def test_duplicates_are_dropped_exactly(chaos):
    r = run(chaos)
    assert r.processor.stats["duplicates"] == len(chaos) - len({e.event_id for e in chaos})


def test_stream_result_equals_batch_recomputation(chaos):
    """After late data is applied, every hourly window equals what a batch job over deduplicated events would give."""
    store = run(chaos).store
    truth = defaultdict(lambda: [0.0, 0.0, 0])
    for e in {e.event_id: e for e in chaos}.values():
        t = truth[(e.contractor, window_start(e.event_ts))]
        t[0] += e.earned_hours
        t[1] += e.actual_hours
        t[2] += 1
    rows = store.windows()
    assert all(r["n_events"] > 0 for r in rows)  # silent windows were filled in by the late burst
    assert {(r["contractor"], r["window_start"]) for r in rows} == set(truth)
    for r in rows:
        earned, actual, n = truth[(r["contractor"], r["window_start"])]
        assert (r["n_events"], r["pf"]) == (n, round(earned / actual, 4)), r


def test_late_data_is_revised_not_lost(chaos):
    r = run(chaos)
    assert r.processor.stats["late_revised"] > 20 and r.processor.stats["late_dropped"] == 0
    assert any(w["revised"] for w in r.store.windows("C"))
    dropped = run(chaos, late_policy="drop")
    assert dropped.processor.stats["late_dropped"] == r.processor.stats["late_revised"]
    assert sum(w["n_events"] for w in dropped.store.windows()) < sum(
        w["n_events"] for w in r.store.windows()
    )


@pytest.mark.parametrize("crash_at", [1, 99, 100, 101, 450, 700, 960])
def test_a_crash_at_any_point_gives_identical_results(chaos, crash_at):
    clean_run, crashed = run(chaos), run(chaos, crash_after=crash_at)
    assert crashed.crashed and crashed.fingerprint() == clean_run.fingerprint()


def test_replay_after_recovery_starts_from_the_last_checkpoint(chaos):
    r = run(chaos, checkpoint_every=100, crash_after=450)
    assert r.replayed == 50
    assert (
        run(chaos, checkpoint_every=1000, crash_after=450).replayed == 450
    )  # no checkpoint yet: replay from the start


def test_rollups_match_hourly_data(chaos):
    store = run(chaos).store
    day = store.downsample("B", 86400)
    hourly = store.windows("B", 0, 86400)
    assert day[0]["pf"] == round(
        sum(w["earned"] for w in hourly) / sum(w["actual"] for w in hourly), 4
    )
    assert day[1]["pf"] < day[0]["pf"]  # the decline is visible at the daily level too


def test_cli_end_to_end(tmp_path, capsys):
    path = tmp_path / "e.jsonl"
    assert main(["simulate", "--out", str(path)]) == 0
    assert all(Event(**json.loads(line)) for line in path.read_text().splitlines())
    capsys.readouterr()
    assert main(["run", "--events", str(path)]) == 0
    out = capsys.readouterr().out
    assert "PF_DRIFT" in out and "SILENCE_PROLONGED" in out and "HEADCOUNT_DROP" in out
    assert main(["compare", "--events", str(path), "--crash-after", "300"]) == 0
    assert "identical results: YES" in capsys.readouterr().out
    assert main(["query", "--events", str(path), "--contractor", "C", "--bucket", "day"]) == 0
    assert "PF" in capsys.readouterr().out
