import pytest

from perfstream.events import HOUR, Event
from perfstream.processor import Processor
from perfstream.simulator import simulate
from perfstream.tsdb import TimeSeriesStore


def ev(i, c, ts, earned=10.0, actual=10.0, hc=20, arrival=None):
    return Event(
        f"e{i}", c, "north", ts, earned, actual, hc, ts + 5 if arrival is None else arrival
    )


def stream(contractor, hours, pf=1.0, hc=20, start_hour=6, day=0, per_hour=4, first_id=0):
    """Readings every 15 minutes for the given hours."""
    out, n = [], first_id
    for h in hours:
        for q in range(per_hour):
            n += 1
            ts = day * 86400 + (start_hour + h) * HOUR + q * 900
            out.append(
                ev(
                    f"{contractor}{n}",
                    contractor,
                    ts,
                    earned=round(hc * 0.25 * pf, 4),
                    actual=hc * 0.25,
                    hc=hc,
                )
            )
    return out


def run_events(events, **kw):
    store = TimeSeriesStore()
    proc = Processor(store, **kw)
    for e in sorted(events, key=lambda e: (e.arrival_ts, e.event_id)):
        proc.process(e)
    proc.flush()
    return store, proc


@pytest.fixture(scope="session")
def chaos():
    return simulate("chaos")


@pytest.fixture(scope="session")
def clean():
    return simulate("clean")
