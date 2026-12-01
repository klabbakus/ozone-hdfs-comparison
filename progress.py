import re
import threading
import time


def duration(seconds):
    return f"{int(seconds)//3600:d}h {int(seconds)%3600//60:02d}m {int(seconds)%60:02d}s"


class Progress:
    def __init__(self):
        self.started = time.monotonic()
        self.member = ""
        self.stage = None
        self.stop = threading.Event()

    def say(self, message):
        print(f"[{duration(time.monotonic()-self.started)}] {self.member} {message}", flush=True)

    def begin(self, name, joblog=None):
        self.stage = (name, time.monotonic(), joblog)
        self.say(name)

    def heartbeat(self):
        stage = self.stage
        if stage is None:
            return
        name, start, joblog = stage
        detail = ""
        if joblog and joblog.is_dir():
            written = sum(f.stat().st_size for f in joblog.glob("*.csv"))
            detail = f" | {written:,} event bytes flushed"
        elif joblog and joblog.is_file():
            with joblog.open("rb") as f:
                f.seek(max(0, joblog.stat().st_size-8192))
                matches = re.findall(rb'map \d+% reduce \d+%', f.read())
            detail = f" | {joblog.stat().st_size:,} log bytes"
            if matches:
                detail = " | " + matches[-1].decode()
        self.say(f"{name} | {duration(time.monotonic()-start)} in this step{detail}")

    def run(self):
        while not self.stop.wait(15):
            self.heartbeat()
