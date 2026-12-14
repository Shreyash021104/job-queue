"""Example of YOUR OWN task module, including one recurring (cron) task. Nothing in
QForge needs to change to run it:

    python -m app worker --tasks examples.email_tasks --queues default,emails

A handler gets the job's JSON payload and the full job row, returns any
JSON-serialisable result, and raises to signal failure (which triggers retry
with backoff, then dead-letter)."""
from __future__ import annotations

from app.tasks import task


@task("send_welcome_email")
def send_welcome_email(payload: dict, job: dict) -> dict:
    email = payload.get("email")
    if not email or "@" not in email:
        # Raising marks this attempt failed. A bad address won't fix itself, but
        # the retry budget still bounds how long we try before dead-lettering.
        raise ValueError(f"invalid email address: {email!r}")
    # A real app would call its mail provider here. We just log it.
    print(f"  -> would send welcome email to {email} (attempt {job['attempts']})", flush=True)
    return {"sent_to": email}


@task("send_daily_digest", cron="0 8 * * *", queue="emails", payload={"list": "all-users"})
def send_daily_digest(payload: dict, job: dict) -> dict:
    """A recurring job: the worker registers this schedule when it starts, and the
    monitor enqueues it every day at 08:00 UTC. Click "Run now" on the dashboard's
    Schedules panel to try it without waiting."""
    print(f"  -> would send the daily digest to list {payload.get('list')!r}", flush=True)
    return {"digest_for": payload.get("list")}
