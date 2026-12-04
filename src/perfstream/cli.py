"""Command line: simulate, run, query, compare."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .events import HOUR, Event
from .runner import run
from .simulator import simulate


def _hm(ts: int) -> str:
    return f"day {ts // 86400} {ts % 86400 // HOUR:02d}:00"


def load(path: Path) -> list[Event]:
    return [Event(**json.loads(line)) for line in path.read_text().splitlines() if line.strip()]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="perfstream", description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    s = sub.add_parser("simulate", help="Write simulated site telemetry as JSON lines")
    s.add_argument("--scenario", default="chaos", choices=["clean", "chaos"])
    s.add_argument("--out", type=Path, default=Path("data/events.jsonl"))
    for name in ("run", "compare", "query"):
        r = sub.add_parser(name)
        r.add_argument("--events", type=Path, default=Path("data/events.jsonl"))
        if name == "run":
            r.add_argument(
                "--crash-after",
                type=int,
                default=None,
                help="Kill the processor after N messages and recover",
            )
            r.add_argument("--late-policy", default="revise", choices=["revise", "drop"])
        if name == "compare":
            r.add_argument("--crash-after", type=int, default=450)
        if name == "query":
            r.add_argument("--contractor", required=True)
            r.add_argument("--bucket", default="hour", choices=["hour", "day"])
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "simulate":
        args.out.parent.mkdir(parents=True, exist_ok=True)
        events = simulate(args.scenario)
        args.out.write_text("\n".join(json.dumps(e.to_dict()) for e in events) + "\n")
        print(f"Wrote {len(events)} events ({args.scenario}) to {args.out}")
        return 0
    events = load(args.events)
    if args.command == "compare":
        clean, crashed = run(events), run(events, crash_after=args.crash_after)
        print(f"uninterrupted run:   {clean.fingerprint()[:16]}")
        print(
            f"crash at {args.crash_after:>4}:       {crashed.fingerprint()[:16]}  (replayed {crashed.replayed} messages after recovery)"
        )
        same = clean.fingerprint() == crashed.fingerprint()
        print("identical results: " + ("YES" if same else "NO"))
        return 0 if same else 1
    result = run(
        events,
        crash_after=getattr(args, "crash_after", None),
        late_policy=getattr(args, "late_policy", "revise"),
    )
    if args.command == "query":
        if args.bucket == "day":
            for r in result.store.downsample(args.contractor):
                print(f"{_hm(r['bucket'])}  PF {r['pf']}  readings {r['n_events']}")
        else:
            for r in result.store.windows(args.contractor):
                flag = " (revised by late data)" if r["revised"] else ""
                print(
                    f"{_hm(r['window_start'])}  PF {r['pf']}  headcount {r['headcount_avg']}  readings {r['n_events']}{flag}"
                )
        return 0
    s = result.processor.stats
    print(f"messages {result.messages} | duplicates dropped {s['duplicates']} | late readings revised {s['late_revised']} | "
          f"late dropped {s['late_dropped']} | windows {s['windows']} | alerts {s['alerts']}" + (f" | crashed and replayed {result.replayed}" if result.crashed else ""))  # fmt: skip
    print(f"\n{'Contractor':<11}{'Alert':<20}{'Level':<10}{'Raised at':<14}{'Resolved at'}")
    for a in result.store.alerts():
        res = _hm(a["resolved_window"]) if a["resolved_window"] is not None else "open"
        print(
            f"{a['contractor']:<11}{a['code']:<20}{a['level']:<10}{_hm(a['window_start']):<14}{res}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
