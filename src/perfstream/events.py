"""Site telemetry events. Times are integer seconds since the start of the simulation (day 0, 00:00)."""

from __future__ import annotations

from dataclasses import asdict, dataclass

HOUR = 3600
DAY = 24 * HOUR
SHIFT_START, SHIFT_END = 6 * HOUR, 18 * HOUR  # expected working hours within a day


@dataclass(frozen=True)
class Event:
    event_id: str
    contractor: str
    area: str
    event_ts: int  # when it happened on site (event time)
    earned_hours: float
    actual_hours: float
    headcount: int
    arrival_ts: int = 0  # when the pipeline received it (processing time)

    def to_dict(self) -> dict:
        return asdict(self)


def window_start(ts: int, size: int = HOUR) -> int:
    return ts - ts % size


def in_shift(ts: int) -> bool:
    return SHIFT_START <= ts % DAY < SHIFT_END
