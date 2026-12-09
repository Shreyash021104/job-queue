"""Transactional enqueue demo: create a user AND enqueue their welcome email in
one Postgres transaction. Run with a worker that loads examples.email_tasks:

    python -m app worker --tasks examples.email_tasks --queues emails &
    python examples/signup_app.py alice@example.com
    python examples/signup_app.py --fail bob@example.com   # rolls back: no user, no job
"""
from __future__ import annotations

import os
import sys

import psycopg

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.client import enqueue  # noqa: E402
from app.config import cfg  # noqa: E402


def signup(conn: psycopg.Connection, email: str, *, fail_after_enqueue: bool = False) -> int:
    conn.execute("CREATE TABLE IF NOT EXISTS demo_users (id serial PRIMARY KEY, email text UNIQUE)")
    user_id = conn.execute("INSERT INTO demo_users (email) VALUES (%s) RETURNING id",
                           (email,)).fetchone()[0]
    job = enqueue(conn, "send_welcome_email", {"email": email, "user_id": user_id}, queue="emails")
    if fail_after_enqueue:
        raise RuntimeError("simulated crash after enqueue, before commit")
    return job["id"]


def main() -> None:
    args = [a for a in sys.argv[1:] if a != "--fail"]
    email = args[0] if args else "alice@example.com"
    conninfo = cfg.database_url.replace("postgres://", "postgresql://", 1)
    try:
        with psycopg.connect(conninfo) as conn:      # commits on success, rolls back on error
            job_id = signup(conn, email, fail_after_enqueue="--fail" in sys.argv)
        print(f"committed: user {email} created and job {job_id} enqueued on queue 'emails'")
    except RuntimeError as e:
        print(f"rolled back ({e}): neither the user nor the job exists")


if __name__ == "__main__":
    main()
