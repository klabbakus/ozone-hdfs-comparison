# HDFS and Ozone on one Linux host

A paired benchmark of Hadoop HDFS 3.4.2 and Apache Ozone 2.0.0. Both clusters use three DataNodes, three replicas and the same Hadoop client. Each cluster runs on fresh volumes. The experiments cover file creation and lookup, namespace size, sequential transfers and indexed event batches.

## Explore the measurements

The [result tables](evidence/tables/) open directly in GitHub or a spreadsheet. Each row of a paired CSV represents one phase in one HDFS/Ozone block. For example, filter on point 4 and `create` to compare creation of 2,048 individual 4 KiB files with four clients. Across the two campaigns, HDFS completed this workload faster in five of six pairs. The median within-pair Ozone/HDFS throughput ratio was 0.596.

| Measurement | Scope | Data |
|---|---|---|
| A–D main experiment | 9 workload points, 18 pairs, 36 cluster runs | [Paired results](evidence/tables/20261130-105039-a225fed9_paired.csv) |
| Focused repetition | 4 additional pairs at the 4 KiB, four-client point | [Paired results](evidence/tables/20261201-112602-3b0e965b_paired.csv) · [Linux counters by half](evidence/tables/20261201-112602-3b0e965b_create-linux-halves.csv) |
| Event layouts | 2,048 individual events versus four indexed MapFiles, 4 paired blocks | [Layout results](evidence/tables/20261201-132930-25022d31_layout-results.csv) |

The chart shows the time spent with indexed batches divided by the time spent with individual files. Each marker represents one paired block on the same storage system. Values below one favor batching.

![Indexed versus individual event storage for ingest, scan and random lookup](analysis/figures/layout-cost.png)

### Reproduce the analysis

From the repository root, use Python 3.10+ and allow about 550 MiB for unpacked evidence. The following commands work in Windows PowerShell. On Linux, replace `py -3` with `python3` and `.venv/Scripts/python` with `.venv/bin/python`.

```powershell
py -3 -m venv .venv
.venv/Scripts/python -m pip install -r analysis/requirements.txt
.venv/Scripts/python analysis/reproduce.py
```

This checks the archive hashes, extracts logs into `replay/results/`, verifies the main and follow-up measurements, and generates English charts and tables in `replay/figures/` and `replay/tables/`. To inspect just the raw data, run `py -3 analysis/reproduce.py --data-only` using the standard library. See the [evidence inventory](evidence/README.md) for what each archive contains.

## Run a new benchmark

Use native Linux with Bash, Python 3.10+, Docker Engine and the Compose plugin. The runner reads the local Docker daemon’s container PIDs, cgroup v2 CPU/memory/I/O counters, and the block device backing Docker’s data root. A local block-backed filesystem and permission to inspect containers and read these counters are required. The recorded host used six physical cores, about 31 GiB RAM and an NVMe-backed Btrfs filesystem. Windows users can analyze the archives directly; live benchmarking was validated on native Linux.

```bash
./preflight.sh
./run startup
./run main --preset small --list
```

The preflight prints the actual Docker data root and free space. The startup check writes and reads back 4 KiB on Ozone. Use `./run smoke` for both systems and `./run pilot` for a sizing pass. Choose a measurement after checking the available space:

| Command | Experiment |
|---|---|
| `./run main --preset small` | All nine points with two pairs each |
| `./run main --preset small --focus-points 4 --repetitions 4` | Four fresh pairs at point 4 |
| `./run batch-smoke && ./run batch` | Verify both event layouts, then measure four pairs |

Results and terminal logs are written under `results/<mode>/`. Pause at the next cluster boundary with `./run pause main` from another terminal. Continue with `./run main --resume RUN_ID`; substitute `batch` for layout measurements. The runner retains completed members and retries interrupted members on fresh volumes. Each new run has its own ID. `./run --help` lists individual point and pair selections.

## Project layout

- [bench.py](bench.py), [config.py](config.py), [monitor.py](monitor.py) — scheduling, per-run Compose/Hadoop configuration, host counters.
- [client/](client/) and [batch/](batch/) — Java workload and readback clients, including the MapFile comparison.
- [paired_report.py](paired_report.py), [sanity.py](sanity.py), [trace_halves.py](trace_halves.py) — paired summaries, latency checks and Linux trace alignment.
- [analysis/](analysis/) — offline validation, tables and figures.
- [workload-12h.json](workload-12h.json) — the measured small preset. [workload.json](workload.json) holds the larger planned workload.
