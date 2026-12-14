"""The cron parser: field syntax, next fire times, and bad input."""
from datetime import datetime, timezone

import pytest

from app.cron import CronError, next_run, parse


def T(*a):
    return datetime(*a, tzinfo=timezone.utc)


@pytest.mark.parametrize("expr,after,expected", [
    ("* * * * *", T(2026, 1, 1, 10, 0, 30), T(2026, 1, 1, 10, 1)),
    ("*/15 * * * *", T(2026, 1, 1, 10, 7), T(2026, 1, 1, 10, 15)),
    ("*/15 * * * *", T(2026, 1, 1, 10, 45), T(2026, 1, 1, 11, 0)),
    ("0 3 * * *", T(2026, 1, 1, 3, 0), T(2026, 1, 2, 3, 0)),        # strictly after
    ("30 9 * * mon-fri", T(2026, 12, 12, 12, 0), T(2026, 12, 14, 9, 30)),  # Sat -> Mon
    ("0 0 1 jan *", T(2026, 6, 1), T(2027, 1, 1)),
    ("0 12 29 2 *", T(2026, 3, 1), T(2028, 2, 29, 12, 0)),          # leap day
    ("0 0 * * 7", T(2026, 12, 14), T(2026, 12, 20)),                 # 7 == Sunday
    ("5/20 * * * *", T(2026, 1, 1, 10, 6), T(2026, 1, 1, 10, 25)),
    ("0 0 1,15 * *", T(2026, 1, 2), T(2026, 1, 15)),
    ("@hourly", T(2026, 1, 1, 10, 59), T(2026, 1, 1, 11, 0)),
    ("@daily", T(2026, 1, 1, 10), T(2026, 1, 2)),
    ("@weekly", T(2026, 12, 14), T(2026, 12, 20)),
    ("0 0 31 12 *", T(2026, 12, 31, 0, 0), T(2027, 12, 31)),
])
def test_next_run(expr, after, expected):
    assert next_run(expr, after) == expected


def test_dom_and_dow_both_restricted_use_or():
    # Classic cron: "the 13th OR any Friday".
    c = parse("0 0 13 * fri")
    assert c.next_after(T(2026, 12, 1)) == T(2026, 12, 4)     # a Friday
    assert c.next_after(T(2026, 12, 12)) == T(2026, 12, 13)   # the 13th (a Sunday)


def test_naive_datetime_is_treated_as_utc():
    assert next_run("0 * * * *", datetime(2026, 1, 1, 10, 30)) == T(2026, 1, 1, 11)


@pytest.mark.parametrize("bad", [
    "", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *", "* * 0 * *",
    "* * * 13 *", "* * * * 8", "*/0 * * * *", "5-1 * * * *", "a * * * *",
    "1,,2 * * * *", "@sometimes", "0 0 31 2 *",               # Feb 31 never fires
])
def test_bad_expressions_raise(bad):
    with pytest.raises(CronError):
        parse(bad)
