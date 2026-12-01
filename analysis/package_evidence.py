"""Package an explicitly selected local results tree for publication review."""
import argparse
import hashlib
from pathlib import Path
import re
import zipfile

TEXT_FORMATS = {".csv", ".json", ".jsonl", ".log", ".txt", ".xml"}
TABLES = {"paired.csv", "layout-results.csv", "create-linux-halves.csv"}
EMAIL = re.compile(rb"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
MAC = re.compile(rb"(?i)(?<![\da-f:])(?:[\da-f]{2}:){5}[\da-f]{2}(?![\da-f:])")
IMAGE_AUTHOR = re.compile(rb'(?i)("(?:org.opencontainers.image.authors|maintainer|Author)"\s*:\s*")[^"]*')
PRIVATE_IP = re.compile(rb"(?<![\w.])(?:10|192\.168|172\.(?:1[6-9]|2\d|3[01]))\.(?:\d{1,3}\.){1,2}\d{1,3}(?![\w.])")


def package(source, destination, replacements, names):
    destination.mkdir(parents=True, exist_ok=False)
    tables = destination / "tables"
    tables.mkdir()
    checksums = []
    for mode in sorted(p for p in source.iterdir() if p.is_dir()):
        archive = destination / (mode.name + ".zip")
        with zipfile.ZipFile(archive, "w") as stream:
            files = list(mode.rglob("*"))
            for run in mode.glob("20*"):
                watch_log = source / f"watch-{run.name}.log"
                if watch_log.is_file():
                    files.append(watch_log)
            for path in sorted(files):
                if path.is_symlink() or not path.is_file() or path.suffix not in TEXT_FORMATS:
                    continue
                data = path.read_bytes()
                if path.suffix not in {".jsonl", ".csv"}:
                    for original, replacement in replacements:
                        data = data.replace(original, replacement)
                    data = names.sub(b"local-user", data)
                    data = IMAGE_AUTHOR.sub(rb'\1[redacted]', data)
                    data = PRIVATE_IP.sub(b"192.0.2.1", MAC.sub(b"02:00:00:00:00:00", EMAIL.sub(b"contact-redacted", data)))
                if names.search(data) or names.search(str(path.relative_to(source)).encode()):
                    raise ValueError(f"Unredacted identity in {path.name}")
                entry = zipfile.ZipInfo(path.relative_to(source).as_posix())
                entry.compress_type = zipfile.ZIP_DEFLATED
                entry.external_attr = 0o100644 << 16
                stream.writestr(entry, data, compresslevel=5)
                if path.name in TABLES and mode.name in {"main", "batch"}:
                    (tables / f"{path.parent.name}_{path.name}").write_bytes(data)
        checksums.append(f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}\n")
    (destination / "SHA256SUMS").write_text("".join(checksums), encoding="ascii")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="local results directory")
    parser.add_argument("destination", type=Path, help="new directory outside the results tree")
    parser.add_argument("--redact", required=True, action="append", help="identity to remove (repeatable)")
    args = parser.parse_args()
    source = args.source.resolve()
    if args.destination.resolve().is_relative_to(source):
        parser.error("Choose a destination outside the source tree.")
    names = re.compile(rb"\b(?:" + b"|".join(re.escape(s.encode()) for s in args.redact) + rb")\b", re.I)
    package(source, args.destination, [(str(source.parent).encode(), b"/workspace/benchmark"),
            (str(Path.home()).encode(), b"/workspace"), (b"nobody nobody", b"worker worker")], names)
