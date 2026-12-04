"""Time-series store on SQLite: hourly performance windows, alerts, late events, rollups, retention."""

from __future__ import annotations

import sqlite3

from .events import DAY


class TimeSeriesStore:
    def __init__(self, path: str = ":memory:") -> None:
        self.db = sqlite3.connect(path)
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS pf_1h (contractor TEXT, window_start INTEGER, earned REAL, actual REAL, pf REAL,
                headcount_avg REAL, n_events INTEGER, revised INTEGER DEFAULT 0, PRIMARY KEY (contractor, window_start));
            CREATE TABLE IF NOT EXISTS alerts (contractor TEXT, code TEXT, level TEXT, window_start INTEGER, message TEXT,
                resolved_window INTEGER, PRIMARY KEY (contractor, code, window_start));
            CREATE TABLE IF NOT EXISTS late_events (event_id TEXT PRIMARY KEY, contractor TEXT, event_ts INTEGER, reason TEXT);
            """
        )

    def upsert_window(
        self,
        contractor: str,
        start: int,
        earned: float,
        actual: float,
        hc_avg: float,
        n: int,
        revised: bool = False,
    ) -> None:
        pf = round(earned / actual, 4) if actual > 0 else None
        self.db.execute(
            "INSERT INTO pf_1h VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(contractor, window_start) DO UPDATE SET "
            "earned=excluded.earned, actual=excluded.actual, pf=excluded.pf, headcount_avg=excluded.headcount_avg, "
            "n_events=excluded.n_events, revised=excluded.revised",
            (
                contractor,
                start,
                round(earned, 4),
                round(actual, 4),
                pf,
                round(hc_avg, 2),
                n,
                int(revised),
            ),
        )

    def fire_alert(self, contractor: str, code: str, level: str, start: int, message: str) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO alerts VALUES (?,?,?,?,?,NULL)",
            (contractor, code, level, start, message),
        )

    def resolve_alert(self, contractor: str, code: str, window: int) -> None:
        self.db.execute(
            "UPDATE alerts SET resolved_window=? WHERE contractor=? AND code=? AND resolved_window IS NULL",
            (window, contractor, code),
        )

    def record_late(self, event_id: str, contractor: str, event_ts: int, reason: str) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO late_events VALUES (?,?,?,?)",
            (event_id, contractor, event_ts, reason),
        )

    def windows(
        self, contractor: str | None = None, start: int = 0, end: int = 10**12
    ) -> list[dict]:
        sql = (
            "SELECT * FROM pf_1h WHERE window_start >= ? AND window_start < ?"
            + (" AND contractor = ?" if contractor else "")
            + " ORDER BY contractor, window_start"
        )
        cur = self.db.execute(sql, [start, end] + ([contractor] if contractor else []))
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

    def alerts(self) -> list[dict]:
        cur = self.db.execute("SELECT * FROM alerts ORDER BY window_start, contractor, code")
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

    def downsample(self, contractor: str, bucket_seconds: int = DAY) -> list[dict]:
        """Roll hourly windows up to a coarser bucket. Productivity is recomputed from sums, not averaged."""
        cur = self.db.execute(
            "SELECT (window_start / ?) * ? AS bucket, SUM(earned), SUM(actual), SUM(n_events) FROM pf_1h WHERE contractor = ? GROUP BY bucket ORDER BY bucket",
            (bucket_seconds, bucket_seconds, contractor),
        )
        return [
            {
                "bucket": b,
                "earned": e,
                "actual": a,
                "pf": round(e / a, 4) if a else None,
                "n_events": n,
            }
            for b, e, a, n in cur.fetchall()
        ]

    def purge_before(self, ts: int) -> int:
        return self.db.execute("DELETE FROM pf_1h WHERE window_start < ?", (ts,)).rowcount

    def dump(self) -> dict:
        """A canonical copy of everything stored, for comparing runs."""
        return {"windows": self.windows(), "alerts": self.alerts(),
                "late": [list(r) for r in self.db.execute("SELECT * FROM late_events ORDER BY event_id")]}  # fmt: skip
