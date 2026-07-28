"""Retry with exponential backoff, then dead-letter after max_retries."""
from app.db import backoff_delay


def test_backoff_is_exponential_and_capped():
    assert backoff_delay(0, base=2, cap=60) == 2      # 2 * 2^0
    assert backoff_delay(1, base=2, cap=60) == 4      # 2 * 2^1
    assert backoff_delay(3, base=2, cap=60) == 16     # 2 * 2^3
    assert backoff_delay(10, base=2, cap=60) == 60    # capped


def test_fail_retries_then_dead_letters(store, q):
    job = store.enqueue("fail_always", {}, queue=q, max_retries=2)
    jid = job["id"]

    # 1st failure → retry (retry_count 1), back to pending, scheduled in future
    r1 = store.fail(jid, "boom", backoff_seconds=5)
    assert r1["status"] == "pending" and r1["retry_count"] == 1

    # 2nd failure → retry (retry_count 2)
    r2 = store.fail(jid, "boom", backoff_seconds=5)
    assert r2["status"] == "pending" and r2["retry_count"] == 2

    # 3rd failure → exceeds max_retries=2 → dead-letter
    r3 = store.fail(jid, "boom", backoff_seconds=5)
    assert r3["status"] == "dead" and r3["retry_count"] == 3
    assert "boom" in r3["last_error"]
