import pytest

from perfstream.log import Topic
from perfstream.tsdb import TimeSeriesStore


def test_same_key_same_partition_and_ordered():
    t = Topic("x", 4)
    for i in range(30):
        t.send(f"k{i % 5}", {"i": i}, ingest_ts=i)
    for key in ("k0", "k1", "k2"):
        p = t.partition_for(key)
        assert [m.value["i"] for m in t.read(p, 0, 100) if m.key == key] == [
            i for i in range(30) if i % 5 == int(key[1])
        ]
    assert t.partition_for("k1") == Topic("y", 4).partition_for(
        "k1"
    )  # stable across topics and runs
    assert sum(t.end_offsets()) == 30


def test_retention_keeps_offsets_stable():
    t = Topic("x", 1)
    for i in range(10):
        t.send("k", {"i": i}, ingest_ts=i)
    assert t.trim(before_ts=4) == 4
    assert t.base == [4] and t.end_offsets() == [10]
    assert t.read(0, 4)[0].value["i"] == 4 and t.read(0, 4)[0].offset == 4
    with pytest.raises(ValueError, match="trimmed"):
        t.read(0, 2)
    with pytest.raises(ValueError):
        Topic("bad", 0)


def test_merged_order_is_arrival_order_not_send_order():
    t = Topic("y", 2)
    for i in range(10):
        t.send(f"k{i}", {"i": i}, ingest_ts=100 - i)
    assert [m.value["i"] for m in t.merged()] == list(range(9, -1, -1))


def test_store_upserts_are_idempotent_and_compute_pf():
    s = TimeSeriesStore()
    for _ in range(3):
        s.upsert_window("A", 0, 90.0, 100.0, 20.0, 4)
    rows = s.windows("A")
    assert len(rows) == 1 and rows[0]["pf"] == 0.9
    s.upsert_window("A", 0, 180.0, 200.0, 20.0, 8, revised=True)
    assert s.windows("A")[0]["n_events"] == 8 and s.windows("A")[0]["revised"] == 1
    s.upsert_window("A", 3600, 0.0, 0.0, 0.0, 0)
    assert s.windows("A", 3600)[0]["pf"] is None


def test_downsample_recomputes_from_sums_not_averages():
    s = TimeSeriesStore()
    s.upsert_window("A", 0, 50.0, 100.0, 20, 4)  # pf 0.5 on a big window
    s.upsert_window("A", 3600, 10.0, 10.0, 20, 4)  # pf 1.0 on a small window
    (day,) = s.downsample("A", 86400)
    assert (
        day["pf"] == round(60 / 110, 4) and day["n_events"] == 8
    )  # an average of averages would say 0.75


def test_alerts_are_unique_per_trigger_and_resolvable_and_retention_purges():
    s = TimeSeriesStore()
    s.fire_alert("A", "X", "warning", 0, "m")
    s.fire_alert("A", "X", "warning", 0, "m")  # replay after a crash
    assert len(s.alerts()) == 1
    s.resolve_alert("A", "X", 7200)
    assert s.alerts()[0]["resolved_window"] == 7200
    s.upsert_window("A", 0, 1, 1, 1, 1)
    s.upsert_window("A", 86400, 1, 1, 1, 1)
    assert s.purge_before(3600) == 1 and len(s.windows()) == 1
