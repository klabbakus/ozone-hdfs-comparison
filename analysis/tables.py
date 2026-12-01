"""Recompute descriptive tables from validated blocks. Each block has equal weight."""
import csv
import json
from statistics import median

from paths import MAIN, FOLLOWUP, BATCH, RESULTS


def read_csv(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def write_csv(name, header, rows):
    destination = RESULTS.parent / "tables"
    destination.mkdir(exist_ok=True)
    with (destination / name).open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


def throughput_by_point():
    groups = {}
    for run in (MAIN, FOLLOWUP):
        for row in read_csv(run / "paired.csv"):
            metric = "mib_s" if row["case"] == "D" else "files_s"
            group = (row["case"], int(row["point"]), row["phase"], metric)
            hdfs = float(row["hdfs_" + metric])
            ozone = float(row["ozone_" + metric])
            for scope in (run.name, "combined") if row["point"] == "4" else (run.name,):
                groups.setdefault((scope, *group), []).append((hdfs, ozone))
    for group, values in sorted(groups.items()):
        ratios = [ozone/hdfs for hdfs, ozone in values]
        yield (*group, len(values), median(h for h, _ in values), median(o for _, o in values),
               median(ratios), min(ratios), max(ratios), sum(r < 1 for r in ratios))


def layout_costs():
    rows = read_csv(BATCH / "layout-results.csv")
    for system in ("hdfs", "ozone"):
        for metric in rows[0]:
            if not metric.endswith(("_seconds", "_ms")):
                continue
            blocks = {}
            for row in rows:
                if row["system"] == system:
                    blocks.setdefault(int(row["pair"]), {})[row["layout"]] = float(row[metric])
            individual = [b["individual"] for b in blocks.values()]
            indexed = [b["indexed"] for b in blocks.values()]
            yield (system, metric, median(individual), median(indexed),
                   median(a/b for a, b in zip(individual, indexed)),
                   median(b/a for a, b in zip(individual, indexed)))


def disk_usage():
    members = json.loads((MAIN / "runs.json").read_text())
    for case in "ABCD":
        for system in ("hdfs", "ozone"):
            group = [r for r in members if r["full"][0] == case and r["system"] == system]
            allocated = [sum(r["state_allocated_KiB"].values())/1024 for r in group]
            yield case, system, len(group), min(allocated), max(allocated)


if __name__ == "__main__":
    write_csv("throughput.csv", ["campaign", "case", "point", "phase", "unit", "pairs",
              "hdfs_median", "ozone_median", "median_ozone_over_hdfs", "min_ratio", "max_ratio",
              "hdfs_faster_pairs"], throughput_by_point())
    write_csv("layout-costs.csv", ["system", "metric", "individual_median", "indexed_median",
              "median_individual_over_indexed", "median_indexed_over_individual"], layout_costs())
    write_csv("allocated-storage.csv", ["case", "system", "members", "min_MiB", "max_MiB"], disk_usage())
