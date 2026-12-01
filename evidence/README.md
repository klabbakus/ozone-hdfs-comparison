# Measurement archives

Archives preserve the run and member directory structure. Container builds are reproducible from the Dockerfiles and Java sources. The archive checksums cover the published, anonymized files. Host account paths, personal identifiers and local network addresses in diagnostics have been removed or replaced. Numeric event streams, resource-counter samples and throughput tables retain their measured values. Generated JARs, original plot binaries and the runner lock are excluded.

| Archive | Contents |
|---|---|
| [main.zip](main.zip) | Main experiment and targeted repetition; per-worker CSVs, phase bounds, cgroup samples, history/attempt records, Docker and Hadoop configuration snapshots, command logs, checkpoints and aggregates |
| [batch.zip](batch.zip) | Individual and indexed layouts; raw lookup/scan/ingest timings, validated member state and campaign summary |
| [startup.zip](startup.zip), [smoke.zip](smoke.zip) | Readiness check, failed first smoke attempt and successful functional run |
| [pilot.zip](pilot.zip) | Partial sizing pilot, including available checkpoints and terminal output; excluded from main measurements |
| [batch-smoke.zip](batch-smoke.zip) | Initial client-export failure and successful resumed smoke check |
| [preflight.zip](preflight.zip) | CPU/RAM, kernel, storage and Docker preflight logs |

## Reading a run

In the main experiment, `03-A-01-hdfs` is the HDFS member of **point 4, pair 2**. Directory indices start at zero; the paired CSV uses one-based point and pair numbers. Join on run ID as well when using both campaigns. A fresh cluster supplies multiple phases, so their rows share an experimental unit.

- `status.json` records validation, order, workload, runtime, disk usage and phase metrics.
- `create-events/*.csv` records each client operation. `samples.jsonl` contains per-role host counters on a monotonic timebase. `*-bounds.json` gives the phase boundaries.
- `*-history.json`, `*-attempts.json` and `*-job.log` distinguish MapReduce job time from active map time.
- In the batch experiment, each cluster member contains both `individual.csv` and `indexed.csv`. The first lookup per shard has a separate timing category. Scan timings include validation and follow the random lookup pass.

Use [analysis/reproduce.py](../analysis/reproduce.py) to verify and unpack all archives. New experiments write into a separate local results tree.

The pilot was interrupted in its last Ozone member (`12-D-00-ozone`). Its three write-history JSON files (attempts, history and maps) could not be decoded in the original capture. They are retained for diagnosis. The completed main campaigns and event-layout measurements were verified separately.
