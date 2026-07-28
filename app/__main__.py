"""Entrypoint for each component:

    python -m app api        # HTTP API + dashboard
    python -m app worker     # a worker pool (run several for concurrency)
    python -m app monitor    # heartbeat monitor (requeues crashed-worker jobs)
"""
from __future__ import annotations

import sys

from .config import cfg


def main() -> None:
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    cmd = sys.argv[1]
    if cmd == "api":
        import uvicorn
        uvicorn.run("app.api:app", host=cfg.api_host, port=cfg.api_port, log_level="warning")
    elif cmd == "worker":
        from .worker import run
        run()
    elif cmd == "monitor":
        from .monitor import run
        run()
    else:
        print(f"unknown command: {cmd}")
        print(__doc__)
        sys.exit(1)


if __name__ == "__main__":
    main()
