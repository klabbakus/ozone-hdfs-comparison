"""Inspect saved timings without starting Docker or changing a run."""
import argparse
import csv
import json
import math
import statistics
from pathlib import Path

RESULTS = Path(__file__).resolve().parent / "results"


def check_events(member, phase, threshold):
    events = member / (phase["label"] + "-events")
    values = []
    slowest = None
    flagged = 0
    for path in sorted(events.glob("*.csv")):
        with path.open() as stream:
            for line, row in enumerate(csv.DictReader(stream), 2):
                elapsed = int(row["end_ns"]) - int(row["start_ns"])
                latency = int(row["latency_ns"])
                if row["success"] != "true" or not 0 <= latency <= elapsed:
                    raise ValueError(f"invalid recorded operation in {path}:{line}")
                if slowest is None or latency > slowest[0]:
                    slowest = (latency, path, line, row["index"])
                values.append(latency / 1e6)
                flagged += latency >= threshold * 1e9
    if len(values) != phase["count"] or not values:
        raise ValueError(f"expected {phase['count']} timed operations in {events}, found {len(values)}")
    values.sort()
    p95 = values[math.ceil(.95 * len(values)) - 1]
    median = statistics.median(values)
    if not all(math.isclose(a,b,abs_tol=1e-6) for a,b in
               ((median,phase["p50_ms"]),(p95,phase["p95_ms"]))):
        raise ValueError(f"percentiles disagree with status.json for {events}")
    print(f"  {phase['label']:12} {len(values):7} ops  median {median:9.2f} ms  "
          f"p95 {p95:9.2f} ms  max {values[-1]:9.2f} ms  "
          f"active {phase['seconds']:.2f}s  command {phase['wall']:.2f}s  "
          f"concurrency {phase['observed']}/{phase['target']}")
    if flagged:
        _, path, line, index = slowest
        print(f"    REVIEW: {flagged} at or above {threshold:g}s; slowest index {index} in {path}:{line}")
    return flagged


def main():
    parser = argparse.ArgumentParser(prog="./run sanity", description=__doc__)
    parser.add_argument("mode",choices=["smoke","pilot","main"])
    parser.add_argument("run_id",nargs="?",help="defaults to latest run for this mode")
    parser.add_argument("--slow-seconds",type=float,default=30,help="flag individual client operations at this duration (default 30)")
    args = parser.parse_args()
    if not math.isfinite(args.slow_seconds) or args.slow_seconds <= 0:
        parser.error("--slow-seconds must be a positive finite duration")
    parent = RESULTS / args.mode
    choices = sorted(p.parent for p in parent.glob("20*/workload.json"))
    runs = [p for p in choices if not args.run_id or p.name == args.run_id]
    if not runs:
        parser.exit(1, f"No matching {args.mode} run in {parent}\n")
    out = runs[-1]
    print(f"{out}\nMeasured phases from validated members. Individual-operation review threshold {args.slow_seconds:g}s.")
    validated = flagged = 0
    for path in sorted(out.glob("*/status.json")):
        record = json.loads(path.read_text())
        if record["status"] != "validated":
            print(f"{path.parent.name}  {record['status']} (excluded)")
            continue
        validated += 1
        print(f"{path.parent.name}  setup and warmup {record['setup_seconds']:.1f}s  total {record['elapsed']:.1f}s")
        for phase in record["stats"]:
            if "p95_ms" in phase:
                flagged += check_events(path.parent, phase, args.slow_seconds)
            else:
                print(f"  {phase['label']:12} job {phase['seconds']:.2f}s  command {phase['wall']:.2f}s  "
                      f"map concurrency {phase['observed']}/{phase['target']} (job-level timing)")
    print(f"{validated} validated members inspected; {flagged} individual operations at or above threshold.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError) as exc:
        raise SystemExit(f"Could not verify recorded timings: {exc}")
