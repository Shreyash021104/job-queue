"""Django example: create a user and enqueue a job in one transaction.

Run from the repository root:

    python -m pip install "Django>=5.2,<6.1"
    python examples/django_transactional_enqueue.py alice@example.com
    python examples/django_transactional_enqueue.py --fail bob@example.com

The Django PostgreSQL backend must use psycopg 3. Django owns the transaction;
do not commit, roll back, or close the raw connection yourself.
"""
from __future__ import annotations

import argparse
import os
import sys

import django
import psycopg
from psycopg.conninfo import conninfo_to_dict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import cfg  # noqa: E402


class SimulatedRollback(Exception):
    """Intentional failure used to demonstrate transaction rollback."""


def configure_django() -> None:
    """Configure a minimal standalone Django project using the queue's DB URL."""
    from django.conf import settings

    conninfo = conninfo_to_dict(
        cfg.database_url.replace("postgres://", "postgresql://", 1)
    )

    database = {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": conninfo.pop("dbname", ""),
        "USER": conninfo.pop("user", ""),
        "PASSWORD": conninfo.pop("password", ""),
        "HOST": conninfo.pop("host", ""),
        "PORT": conninfo.pop("port", ""),
    }
    if conninfo:
        database["OPTIONS"] = conninfo

    settings.configure(
        SECRET_KEY="django-transactional-enqueue-example",
        INSTALLED_APPS=[],
        DATABASES={"default": database},
    )
    django.setup()


def signup(email: str, *, fail_after_enqueue: bool = False) -> tuple[int, int]:
    from django.db import connections, transaction

    from app.client import enqueue

    using = "default"

    with transaction.atomic(using=using):
        django_connection = connections[using]
        django_connection.ensure_connection()

        raw_connection = django_connection.connection
        if not isinstance(raw_connection, psycopg.Connection):
            raise RuntimeError(
                "Django must use psycopg 3 for this example. "
                "Check your Django PostgreSQL backend and installed drivers."
            )

        with django_connection.cursor() as cursor:
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS demo_users (
                    id serial PRIMARY KEY,
                    email text UNIQUE
                )
                """
            )
            cursor.execute(
                "INSERT INTO demo_users (email) VALUES (%s) RETURNING id",
                [email],
            )
            user_id = cursor.fetchone()[0]

        job = enqueue(
            raw_connection,
            "send_welcome_email",
            {"email": email, "user_id": user_id},
            queue="emails",
        )

        if fail_after_enqueue:
            raise SimulatedRollback("simulated failure after enqueue, before commit")

    return user_id, job["id"]


def main() -> None:
    parser = argparse.ArgumentParser(description="Django transactional enqueue demo")
    parser.add_argument("email", help="Email address for the demo user")
    parser.add_argument(
        "--fail",
        action="store_true",
        help="Raise after enqueue to demonstrate transaction rollback",
    )
    args = parser.parse_args()

    configure_django()

    try:
        user_id, job_id = signup(
            args.email,
            fail_after_enqueue=args.fail,
        )
    except SimulatedRollback as exc:
        print(f"rolled back: {exc}")
        return

    print(
        f"committed with Django {django.get_version()}: "
        f"user {user_id} and job {job_id} created"
    )


if __name__ == "__main__":
    main()
