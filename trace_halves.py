"""Align create completions and Linux counters using complete samples in each half."""
import csv
import json
import sys
from pathlib import Path


def summarize(member):
    events = []
    for path in (member / "create-events").glob("*.csv"):
        with path.open() as stream:
            events.extend(csv.DictReader(stream))
    assert len(events) == 2048 and all(row["success"] == "true" for row in events)
    ends = sorted(int(row["end_ns"]) for row in events)
    boundaries = [min(int(row["start_ns"]) for row in events), ends[1023], ends[-1]]
    with (member / "samples.jsonl").open() as stream:
        samples = [s for line in stream if (s := json.loads(line))["phase"] == "create"]
    for half, (start, end) in enumerate(zip(boundaries, boundaries[1:]), 1):
        inside = [s for s in samples if start <= s["ns"] <= end]
        if len(inside) < 2:
            raise ValueError(f"{member} half {half} has insufficient samples")
        first, last = inside[0], inside[-1]
        seconds = (last["ns"] - first["ns"]) / 1e9
        cpu = [s["roles"]["client"]["cpu"] for s in (first, last)]
        throttle = (cpu[1]["throttled_usec"] - cpu[0]["throttled_usec"]) / 1e6
        # Linux diskstats field 10 is device I/O time in milliseconds.
        busy = int(last["disk"][9]) - int(first["disk"][9])
        yield [member.name, half, (end-start)/1e9, seconds, throttle/seconds, busy/1000/seconds]


if __name__ == "__main__":
    writer = csv.writer(sys.stdout)
    writer.writerow(["member", "half", "event_seconds", "sampled_seconds",
                     "client_throttled_s_per_s", "device_io_s_per_s"])
    for member in sorted(Path(sys.argv[1]).glob("03-A-*-*")):
        writer.writerows(summarize(member))
