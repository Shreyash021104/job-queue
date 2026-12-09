"""Transactional enqueue from user code: the job exists only if the caller's
transaction commits, and workers cannot see it before the commit."""
import psycopg
import pytest

from app.client import Client, enqueue
from app.config import cfg

CONNINFO = cfg.database_url.replace("postgres://", "postgresql://", 1)


def test_enqueue_commits_with_caller_transaction(store, q):
    with psycopg.connect(CONNINFO) as conn:
        job = enqueue(conn, "echo", {"x": 1}, queue=q, priority=3)
        # Not committed yet: a worker on another connection sees nothing.
        assert store.claim("w", [q]) is None
    claimed = store.claim("w", [q])
    assert claimed["id"] == job["id"] and claimed["priority"] == 3
    store.complete(claimed["id"], {})


def test_enqueue_rolls_back_with_caller_transaction(store, q):
    with pytest.raises(RuntimeError):
        with psycopg.connect(CONNINFO) as conn:
            job = enqueue(conn, "echo", {}, queue=q)
            raise RuntimeError("app error after enqueue")
    assert store.get_job(job["id"]) is None
    assert store.claim("w", [q]) is None


def test_enqueue_validates_arguments():
    with psycopg.connect(CONNINFO) as conn:
        with pytest.raises(ValueError):
            enqueue(conn, "", {})
        with pytest.raises(ValueError):
            enqueue(conn, "echo", {}, delay_seconds=-1)


def test_standalone_client(store, q):
    with Client(cfg.database_url) as qc:
        job = qc.enqueue("echo", {"y": 2}, queue=q, delay_seconds=0)
    assert store.get_job(job["id"])["payload"] == {"y": 2}
    store.complete(store.claim("w", [q])["id"], {})
