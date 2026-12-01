import json
import os
import threading
import time
from pathlib import Path


def fields(path):
    return {k:int(v) for k,v in (line.split() for line in path.read_text().splitlines())}


def counters(group):
    cpu = fields(group/"cpu.stat")
    mem = fields(group/"memory.stat")
    io = {}
    for line in (group/"io.stat").read_text().splitlines():
        dev,*values = line.split()
        io[dev] = {k:int(v) for k,v in (item.split("=") for item in values)}
    return dict(cpu=cpu, memory=int((group/"memory.current").read_text()),anon=mem["anon"],
                file=mem["file"],io=io,cpu_limit=(group/"cpu.max").read_text().strip(),
                memory_limit=(group/"memory.max").read_text().strip())


class Monitor:
    def __init__(self, out, root, containers, device):
        self.out, self.root, self.device = out, root, device
        self.groups = {}
        for item in containers:
            pid = item["State"]["Pid"]
            line = next(s for s in Path(f"/proc/{pid}/cgroup").read_text().splitlines() if s.startswith("0::"))
            self.groups[item["Config"]["Hostname"]] = Path("/sys/fs/cgroup") / line[3:].lstrip("/")
        self.stop = threading.Event()
        self.error = None
        self.phase = "startup"
        self.sample()
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def sample(self):
        st = os.statvfs(self.root)
        return dict(ns=time.monotonic_ns(),phase=self.phase,free=st.f_bavail*st.f_frsize,
                    disk=self.device.read_text().split(),roles={k:counters(v) for k,v in self.groups.items()})

    def run(self):
        try:
            with (self.out/"samples.jsonl").open("w",1) as f:
                while not self.stop.is_set():
                    begin=time.monotonic()
                    f.write(json.dumps(self.sample())+"\n")
                    self.stop.wait(max(0,1-time.monotonic()+begin))
        except Exception as exc:
            self.error = repr(exc)

    def close(self):
        self.stop.set()
        self.thread.join()
        if self.error:
            raise RuntimeError("Monitoring interrupted: "+self.error)
