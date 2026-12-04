"""Synthetic site telemetry with realistic delivery problems. ILLUSTRATIVE ONLY.

Five contractors, two crews each, one reading every 15 minutes during 06:00-18:00, for two days.

- Contractor A and E: steady.
- Contractor B: productivity declines steadily from 08:00 on day 0.
- Contractor C: a communications outage on day 2, 09:00-13:00. Readings are buffered and arrive in a
  burst at 13:00, long after the window they belong to has closed.
- Contractor D: headcount drops by half on day 2 afternoon.

Scenario ``chaos`` also adds duplicate retransmissions and randomly delayed readings.
"""

from __future__ import annotations

import random

from .events import DAY, HOUR, Event

CONTRACTORS = ("A", "B", "C", "D", "E")
INTERVAL = 900


def _pf(contractor: str, ts: int) -> float:
    if contractor == "B":
        t = (ts - 8 * HOUR) / DAY  # decline starts at 08:00 on day 0
        return 1.0 - 0.25 * max(0.0, min(1.0, t))
    return {"A": 1.0, "C": 0.97, "D": 0.98, "E": 1.02}[contractor]


def simulate(scenario: str = "chaos", seed: int = 11) -> list[Event]:
    if scenario not in ("clean", "chaos"):
        raise ValueError("scenario must be 'clean' or 'chaos'")
    rng = random.Random(seed)
    events: list[Event] = []
    n = 0
    for day in range(2):
        for t in range(6 * HOUR, 18 * HOUR, INTERVAL):
            ts = day * DAY + t
            for c in CONTRACTORS:
                for area in ("north", "south"):
                    hc = {"A": 24, "B": 18, "C": 20, "D": 16, "E": 22}[c] + (
                        1 if area == "south" else 0
                    )
                    if c == "D" and day == 1 and ts % DAY >= 14 * HOUR:
                        hc = hc // 2
                    actual = hc * INTERVAL / 3600
                    earned = round(actual * _pf(c, ts) * rng.uniform(0.97, 1.03), 3)
                    n += 1
                    arrival = ts + rng.randint(1, 20)
                    if c == "C" and day == 1 and 9 * HOUR <= ts % DAY < 13 * HOUR:
                        arrival = (
                            day * DAY + 13 * HOUR + rng.randint(0, 120)
                        )  # buffered during the outage
                    events.append(
                        Event(f"E{n:05d}", c, area, ts, earned, round(actual, 3), hc, arrival)
                    )
    if scenario == "chaos":
        extra = []
        for e in events:
            r = rng.random()
            if r < 0.03:  # upstream retry: same event delivered again a little later
                extra.append(
                    Event(**{**e.to_dict(), "arrival_ts": e.arrival_ts + rng.randint(60, 600)})
                )
        for i, e in enumerate(events):
            if (
                rng.random() < 0.02 and e.contractor != "C"
            ):  # random lateness, sometimes beyond the watermark
                events[i] = Event(
                    **{**e.to_dict(), "arrival_ts": e.arrival_ts + rng.randint(2400, 5400)}
                )
        events += extra
    return sorted(events, key=lambda e: (e.arrival_ts, e.event_id))
