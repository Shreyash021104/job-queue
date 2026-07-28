"""Run the whole system locally: API + monitor + two worker pools. Ctrl+C stops
all. Two separate worker processes make it easy to demo crash-recovery — kill one
mid-job and watch the monitor requeue its work to the other.

    python scripts/devrun.py
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable

COMPONENTS = [
    ["-m", "app", "api"],
    ["-m", "app", "monitor"],
    ["-m", "app", "worker"],
    ["-m", "app", "worker"],
]


def main() -> None:
    procs = []
    print("starting job queue…  dashboard → http://localhost:8090  (Ctrl+C to stop)\n")
    for args in COMPONENTS:
        procs.append(subprocess.Popen([PY, *args], cwd=ROOT))
        time.sleep(0.5)

    def shutdown(*_):
        print("\nstopping…")
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    for p in procs:
        p.wait()


if __name__ == "__main__":
    main()
