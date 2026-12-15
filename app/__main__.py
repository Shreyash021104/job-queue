"""Entrypoint for each component:

    python -m app api        # HTTP API + dashboard
    python -m app worker     # a worker pool (run several for concurrency)
        [--tasks myapp.jobs] [--queues default,emails] [--concurrency 8]
    python -m app monitor    # heartbeat monitor (requeues crashed-worker jobs)
    python -m app token      # print a new random API token (for API_TOKEN / API_READ_TOKEN)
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

        from .auth import AuthConfigError, check_startup
        from .api import AUTH
        try:
            print(check_startup(AUTH, cfg.api_host, cfg.allow_no_auth), flush=True)
        except AuthConfigError as e:
            print(f"error: {e}", file=sys.stderr)
            sys.exit(2)
        uvicorn.run("app.api:app", host=cfg.api_host, port=cfg.api_port, log_level="warning")
    elif cmd == "worker":
        from .worker import run
        run(sys.argv[2:])
    elif cmd == "token":
        from .auth import generate_token
        print(generate_token())
    elif cmd == "monitor":
        from .monitor import run
        run()
    else:
        print(f"unknown command: {cmd}")
        print(__doc__)
        sys.exit(1)


if __name__ == "__main__":
    main()
