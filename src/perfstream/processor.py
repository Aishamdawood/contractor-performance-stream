"""The stream processor: event-time windows, watermark, de-duplication, late data, detectors, checkpoints.

Design points:
- **Event time, not arrival time.** Readings are grouped into hourly windows by when they happened on site.
- **Watermark.** The watermark trails the newest event time by ``lateness``. An hour closes when the watermark passes
  its end, so readings up to ``lateness`` late are still included in the first result.
- **Late data.** A reading for an hour that already closed is added to that hour's stored result (marked revised)
  within ``max_revision``; beyond that it is recorded in a late-events table and not applied.
- **Duplicates.** Event ids are remembered, so a retransmission is ignored.
- **Idempotent sinks and checkpoints.** All writes are keyed upserts, and the whole processor state can be
  snapshotted and restored, so a crash and replay produces exactly the same stored results.
- **Alerts use first-emission data** (real time). Revisions correct the stored series but do not re-run alerts.
"""

from __future__ import annotations

import statistics
from collections import Counter

from .events import HOUR, Event, in_shift, window_start
from .tsdb import TimeSeriesStore

LATENESS = 1800
MAX_REVISION = 24 * HOUR
DEDUPE_TTL = 48 * HOUR
PF_LOW, PF_OK = 0.85, 0.90
CUSUM_K, CUSUM_H, SIGMA_FLOOR, BASELINE_WINDOWS = 0.5, 4.0, 0.03, 4
HEADCOUNT_DROP = 0.6


def _zero() -> dict:
    return {"earned": 0.0, "actual": 0.0, "hc": 0, "n": 0}


class Processor:
    def __init__(
        self, store: TimeSeriesStore, lateness: int = LATENESS, late_policy: str = "revise"
    ) -> None:
        if late_policy not in ("revise", "drop"):
            raise ValueError("late_policy must be 'revise' or 'drop'")
        self.store, self.lateness, self.late_policy = store, lateness, late_policy
        self.watermark = -(10**9)
        self.closed_until: int | None = None
        self.any_closed = False
        self.open: dict[str, dict] = {}
        self.closed: dict[str, dict] = {}
        self.seen: dict[str, int] = {}
        self.contractors: list[str] = []
        self.det: dict[str, dict] = {}
        self.open_alerts: dict[str, int] = {}
        self.stats: Counter = Counter()
        self.emitted: list[dict] = []
        self.clock = 0

    # ---- ingestion -------------------------------------------------------------------------------------------
    def process(self, e: Event) -> None:
        self.clock = e.arrival_ts
        self.stats["events_in"] += 1
        if e.event_id in self.seen:
            self.stats["duplicates"] += 1
            return
        self.seen[e.event_id] = e.event_ts
        if e.contractor not in self.contractors:
            self.contractors = sorted([*self.contractors, e.contractor])
        w = window_start(e.event_ts)
        if self.closed_until is None or (not self.any_closed and w < self.closed_until):
            self.closed_until = w
        if w < self.closed_until:
            self._late(e, w)
        else:
            agg = self.open.setdefault(f"{e.contractor}|{w}", _zero())
            agg["earned"] += e.earned_hours
            agg["actual"] += e.actual_hours
            agg["hc"] += e.headcount
            agg["n"] += 1
        self._advance(e.event_ts)

    def _advance(self, ts: int) -> None:
        self.watermark = max(self.watermark, ts - self.lateness)
        while self.closed_until is not None and self.closed_until + HOUR <= self.watermark:
            self._close_hour(self.closed_until)
            self.closed_until += HOUR
        cutoff = self.watermark - DEDUPE_TTL
        for k in [k for k, t in self.seen.items() if t < cutoff]:
            del self.seen[k]

    def flush(self) -> None:
        """End of stream: close every remaining window."""
        if self.closed_until is None:
            return
        last = max([int(k.split("|")[1]) for k in self.open] + [self.closed_until])
        while self.closed_until <= last:
            self._close_hour(self.closed_until)
            self.closed_until += HOUR

    # ---- windows ---------------------------------------------------------------------------------------------
    def _close_hour(self, h: int) -> None:
        self.any_closed = True
        for c in self.contractors:
            agg = self.open.pop(f"{c}|{h}", None)
            if agg is None and not in_shift(h):
                continue
            self._emit(c, h, agg or _zero())

    def _emit(self, c: str, h: int, agg: dict) -> None:
        self.closed[f"{c}|{h}"] = dict(agg)
        hc_avg = agg["hc"] / agg["n"] if agg["n"] else 0.0
        self.store.upsert_window(c, h, agg["earned"], agg["actual"], hc_avg, agg["n"])
        self.stats["windows"] += 1
        pf = round(agg["earned"] / agg["actual"], 4) if agg["actual"] > 0 else None
        self.emitted.append(
            {
                "clock": self.clock,
                "contractor": c,
                "window_start": h,
                "pf": pf,
                "n": agg["n"],
                "revised": False,
            }
        )
        self._detect(c, h, agg)

    def _late(self, e: Event, w: int) -> None:
        key = f"{e.contractor}|{w}"
        if self.late_policy == "revise" and self.watermark - w <= MAX_REVISION:
            agg = self.closed.setdefault(key, _zero())
            agg["earned"] += e.earned_hours
            agg["actual"] += e.actual_hours
            agg["hc"] += e.headcount
            agg["n"] += 1
            self.store.upsert_window(
                e.contractor,
                w,
                agg["earned"],
                agg["actual"],
                agg["hc"] / agg["n"],
                agg["n"],
                revised=True,
            )
            self.stats["late_revised"] += 1
            pf = round(agg["earned"] / agg["actual"], 4) if agg["actual"] > 0 else None
            self.emitted.append(
                {
                    "clock": self.clock,
                    "contractor": e.contractor,
                    "window_start": w,
                    "pf": pf,
                    "n": agg["n"],
                    "revised": True,
                }
            )
        else:
            self.store.record_late(
                e.event_id,
                e.contractor,
                e.event_ts,
                "drop policy" if self.late_policy == "drop" else "beyond max revision",
            )
            self.stats["late_dropped"] += 1

    # ---- detectors -------------------------------------------------------------------------------------------
    def _fire(self, c: str, code: str, level: str, h: int, message: str) -> None:
        if f"{c}|{code}" in self.open_alerts:
            return
        self.open_alerts[f"{c}|{code}"] = h
        self.store.fire_alert(c, code, level, h, message)
        self.stats["alerts"] += 1

    def _resolve(self, c: str, code: str, h: int) -> None:
        if self.open_alerts.pop(f"{c}|{code}", None) is not None:
            self.store.resolve_alert(c, code, h)

    def _detect(self, c: str, h: int, agg: dict) -> None:
        d = self.det.setdefault(
            c,
            {
                "base": [],
                "mu": 1.0,
                "sigma": SIGMA_FLOOR,
                "cusum": 0.0,
                "low": 0,
                "ok": 0,
                "hc": [],
                "prev_n": None,
                "silent": 0,
            },
        )
        if agg["n"] == 0:
            if d["prev_n"] is not None:
                if d["silent"] == 0 and d["prev_n"] > 0:
                    self._fire(
                        c,
                        "SILENCE",
                        "warning",
                        h,
                        f"No readings from contractor {c} for the hour starting {h}",
                    )
                d["silent"] += 1
                if d["silent"] >= 2:
                    self._fire(
                        c,
                        "SILENCE_PROLONGED",
                        "critical",
                        h,
                        f"Contractor {c} has been silent for {d['silent']} hours",
                    )
            return
        if d["silent"]:
            self._resolve(c, "SILENCE", h)
            self._resolve(c, "SILENCE_PROLONGED", h)
            d["silent"] = 0
        d["prev_n"] = agg["n"]
        pf, hc_avg = agg["earned"] / agg["actual"], agg["hc"] / agg["n"]

        if len(d["base"]) < BASELINE_WINDOWS:
            d["base"].append(pf)
            if len(d["base"]) == BASELINE_WINDOWS:
                d["mu"], d["sigma"] = (
                    statistics.mean(d["base"]),
                    max(statistics.stdev(d["base"]), SIGMA_FLOOR),
                )
        else:
            d["cusum"] = max(0.0, d["cusum"] + (d["mu"] - pf) / d["sigma"] - CUSUM_K)
            if d["cusum"] > CUSUM_H:
                self._fire(
                    c,
                    "PF_DRIFT",
                    "warning",
                    h,
                    f"Productivity of {c} is drifting below its baseline ({d['mu']:.2f})",
                )
            elif d["cusum"] == 0.0:
                self._resolve(c, "PF_DRIFT", h)

        if pf < PF_LOW:
            d["low"], d["ok"] = d["low"] + 1, 0
            if d["low"] >= 2:
                self._fire(
                    c,
                    "PF_LOW",
                    "critical",
                    h,
                    f"Productivity of {c} has been below {PF_LOW} for {d['low']} hours (now {pf:.2f})",
                )
        else:
            d["low"] = 0
            d["ok"] = d["ok"] + 1 if pf >= PF_OK else 0
            if d["ok"] >= 2:
                self._resolve(c, "PF_LOW", h)

        if len(d["hc"]) >= 4:
            base = statistics.mean(d["hc"][-4:])
            if hc_avg < HEADCOUNT_DROP * base:
                self._fire(
                    c,
                    "HEADCOUNT_DROP",
                    "warning",
                    h,
                    f"Headcount of {c} fell to {hc_avg:.0f} from about {base:.0f}",
                )
            elif hc_avg >= 0.8 * base:
                self._resolve(c, "HEADCOUNT_DROP", h)
        d["hc"] = (d["hc"] + [hc_avg])[-8:]

    # ---- checkpoints -----------------------------------------------------------------------------------------
    def snapshot(self) -> dict:
        return {"watermark": self.watermark, "closed_until": self.closed_until, "any_closed": self.any_closed, "open": self.open,
                "closed": self.closed, "seen": self.seen, "contractors": self.contractors, "det": self.det,
                "open_alerts": self.open_alerts, "stats": dict(self.stats)}  # fmt: skip

    def restore(self, s: dict) -> None:
        self.watermark, self.closed_until, self.any_closed = (
            s["watermark"],
            s["closed_until"],
            s["any_closed"],
        )
        self.open, self.closed, self.seen, self.contractors = (
            s["open"],
            s["closed"],
            s["seen"],
            s["contractors"],
        )
        self.det, self.open_alerts, self.stats = s["det"], s["open_alerts"], Counter(s["stats"])
