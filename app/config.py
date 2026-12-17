"""Environment-driven configuration with local-dev defaults."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    database_url: str = os.getenv("DATABASE_URL", "postgres://localhost:5432/jobqueue")
    api_host: str = os.getenv("API_HOST", "127.0.0.1")
    api_port: int = int(os.getenv("API_PORT", "8090"))
    # API auth (see app/auth.py). Comma-separated lists so tokens can be rotated.
    # Admin tokens can do everything; read tokens can only view (GET + read-only dashboard).
    api_token: str = os.getenv("API_TOKEN", "")
    api_read_token: str = os.getenv("API_READ_TOKEN", "")
    # Allow open mode (no tokens) on a non-loopback API_HOST, e.g. inside a container
    # whose port is published on 127.0.0.1 only. Off by default.
    allow_no_auth: bool = os.getenv("ALLOW_NO_AUTH", "0").lower() in ("1", "true", "yes")

    # Worker
    worker_concurrency: int = int(os.getenv("WORKER_CONCURRENCY", "4"))
    heartbeat_seconds: float = float(os.getenv("HEARTBEAT_SECONDS", "2"))
    poll_seconds: float = float(os.getenv("POLL_SECONDS", "0.5"))
    # Wake idle workers instantly via Postgres LISTEN/NOTIFY. Polling every
    # POLL_SECONDS stays on as the fallback (and picks up delayed jobs/retries).
    listen_notify: bool = os.getenv("LISTEN_NOTIFY", "1").lower() not in ("0", "false", "no")
    # Comma-separated queues a worker claims from, and your own task modules to
    # import (each uses @task from app.tasks). CLI flags override these.
    worker_queues: str = os.getenv("WORKER_QUEUES", "default")
    task_modules: str = os.getenv("TASK_MODULES", "")

    # Monitor: a job whose heartbeat is older than this is assumed crashed.
    stale_seconds: int = int(os.getenv("STALE_SECONDS", "10"))

    # Scheduler (runs inside the monitor): a cron run that is later than this
    # (e.g. the monitor was down) is skipped instead of fired late.
    schedule_max_lateness_seconds: float = float(os.getenv("SCHEDULE_MAX_LATENESS_SECONDS", "600"))

    # Retention (runs inside the monitor): how often to delete finished jobs older
    # than the policy (set the policy itself from the dashboard or PUT /retention),
    # and how many rows one batch deletes. 0 turns the automatic purge off here.
    retention_interval_seconds: float = float(os.getenv("RETENTION_INTERVAL_SECONDS", "60"))
    retention_batch_size: int = int(os.getenv("RETENTION_BATCH_SIZE", "1000"))

    # Metrics (runs inside the monitor): how often to fold new job history into the
    # Prometheus counters. Every /metrics scrape also does a pass, so this only keeps
    # them fresh between scrapes. 0 turns the monitor's pass off.
    metrics_interval_seconds: float = float(os.getenv("METRICS_INTERVAL_SECONDS", "5"))

    # Retry backoff: delay = min(base * 2**retry_count, cap)
    backoff_base_seconds: float = float(os.getenv("BACKOFF_BASE_SECONDS", "2"))
    backoff_cap_seconds: float = float(os.getenv("BACKOFF_CAP_SECONDS", "60"))


cfg = Config()
