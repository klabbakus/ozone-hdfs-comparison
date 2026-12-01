"""Verify the published archives and regenerate the experimental figures."""
import argparse
import hashlib
from pathlib import Path
import subprocess
import sys
import zipfile

from paths import ROOT, RESULTS, FIGURES


def unpack():
    evidence = ROOT / "evidence"
    for line in (evidence / "SHA256SUMS").read_text().splitlines():
        checksum, filename = line.split()
        archive = evidence / filename
        if hashlib.sha256(archive.read_bytes()).hexdigest() != checksum:
            raise ValueError(f"Checksum mismatch: {filename}")
        with zipfile.ZipFile(archive) as contents:
            for entry in contents.infolist():
                target = (RESULTS / entry.filename).resolve()
                if not target.is_relative_to(RESULTS.resolve()):
                    raise ValueError(f"Invalid archive path: {entry.filename}")
            contents.extractall(RESULTS)
        print(f"Verified and unpacked {filename}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-only", action="store_true", help="unpack evidence without plotting")
    args = parser.parse_args()
    unpack()
    if not args.data_only:
        FIGURES.mkdir(parents=True, exist_ok=True)
        for script in ("audit_main", "tables", "main_figures", "creation_trace", "followup", "batch_layouts"):
            subprocess.run([sys.executable, Path(__file__).with_name(script + ".py")], check=True)
        print(f"Figures: {FIGURES}")
