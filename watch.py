"""Follow a benchmark across terminal sessions using its on-disk checkpoints."""
import argparse
import datetime
import fcntl
import json
import os
from pathlib import Path
import time

RESULTS = Path(__file__).resolve().parent / "results"


def latest(mode):
    return max((RESULTS/mode).glob("20*/workload.json"),default=None)


def status(mode, out):
    states = []
    for filename in sorted(out.glob("*/status.json")):
        try:
            states.append((filename.parent.name,json.loads(filename.read_text())["status"]))
        except (FileNotFoundError, json.JSONDecodeError):
            pass
    complete = (out/"aggregate.json").is_file() or (mode=="startup" and any(s=="validated" for _,s in states))
    if mode=="pilot": complete=(out/"sizing.json").is_file()
    lock=RESULTS/".run.lock"
    with lock.open("a") as f:
        try:
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            active=False
        except BlockingIOError:
            active=True
    counts={state:sum(s==state for _,s in states) for state in ("validated","failed")}
    running=[n for n,s in states if s=="started"]
    logs=sorted((RESULTS/mode).glob("terminal-*.log"),key=lambda p:p.stat().st_mtime)
    line=""
    if logs and active:
        with logs[-1].open("rb") as f:
            f.seek(max(0,logs[-1].stat().st_size-4096))
            tail=f.read().decode(errors="replace").splitlines()
        line=tail[-1] if tail else ""
    rootfile=out/"disk.json"
    free="unknown"
    if rootfile.is_file():
        st=os.statvfs(json.loads(rootfile.read_text())["root"])
        free=f"{st.f_bavail*st.f_frsize/2**30:.1f} GiB"
    state="complete" if complete else "running" if active else "stopped"
    return state,f"{mode} {out.name} {state}, {counts['validated']} validated, {counts['failed']} failed, {free} free. {' '.join(running)} {line}"


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("modes",nargs="+",choices=["startup","smoke","pilot","main"])
    parser.add_argument("--once",action="store_true")
    args=parser.parse_args()
    started=time.time()
    for i,mode in enumerate(args.modes):
        deadline=time.monotonic()+120
        while True:
            path=latest(mode)
            if path and (not i or path.stat().st_mtime>=started): break
            if args.once or time.monotonic()>=deadline: raise SystemExit(f"No new {mode} run found.")
            time.sleep(2)
        while True:
            state,message=status(mode,path.parent)
            print(datetime.datetime.now().isoformat(timespec="seconds"),message,flush=True)
            if args.once or state=="complete": break
            if state=="stopped": raise SystemExit(1)
            time.sleep(30)

if __name__=="__main__":
    main()
