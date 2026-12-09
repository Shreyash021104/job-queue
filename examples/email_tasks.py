"""Example of YOUR OWN task module. Nothing in QForge needs to change to run it:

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
