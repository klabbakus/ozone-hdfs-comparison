"""Locations for the archived experiments, independent of the current directory."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "replay" / "results"
FIGURES = ROOT / "replay" / "figures"
MAIN = RESULTS / "main" / "20261130-105039-a225fed9"
FOLLOWUP = RESULTS / "main" / "20261201-112602-3b0e965b"
BATCH = RESULTS / "batch" / "20261201-132930-25022d31"
