"""A small, dependency-free 5-field cron parser.

    ┌───────── minute        0-59
    │ ┌─────── hour          0-23
    │ │ ┌───── day of month  1-31
    │ │ │ ┌─── month         1-12 or jan-dec
    │ │ │ │ ┌─ day of week   0-7 or sun-sat (0 and 7 are both Sunday)
    * * * * *

Supports `*`, lists (`1,15`), ranges (`1-5`), steps (`*/15`, `0-30/10`), month and
weekday names, and the aliases @yearly @annually @monthly @weekly @daily @midnight
@hourly. Like classic (Vixie) cron, when BOTH day-of-month and day-of-week are
restricted a day matches if EITHER field matches.

All times are UTC. We wrote this instead of pulling in a library so the whole
scheduling path stays readable and adds no third-party dependency."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

ALIASES = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}
MONTHS = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}
DAYS = {d: i for i, d in enumerate(["sun", "mon", "tue", "wed", "thu", "fri", "sat"])}

# (name, low, high, names)
_FIELDS = [
    ("minute", 0, 59, {}),
    ("hour", 0, 23, {}),
    ("day of month", 1, 31, {}),
    ("month", 1, 12, MONTHS),
    ("day of week", 0, 7, DAYS),
]

# Search horizon for next_after: long enough for "Feb 29 on a Monday" style rules.
_MAX_YEARS = 30


class CronError(ValueError):
    """The cron expression is malformed."""


def _value(tok: str, name: str, lo: int, hi: int, names: dict) -> int:
    t = tok.lower()
    if t in names:
        return names[t]
    if not t.isdigit():
        raise CronError(f"bad {name} value {tok!r}")
    v = int(t)
    if not lo <= v <= hi:
        raise CronError(f"{name} value {v} out of range {lo}-{hi}")
    return v


def _parse_field(spec: str, name: str, lo: int, hi: int, names: dict) -> tuple[frozenset[int], bool]:
    """Return (allowed values, is_wildcard)."""
    out: set[int] = set()
    wildcard = spec in ("*", "?")
    for part in spec.split(","):
        if not part:
            raise CronError(f"empty item in {name} field {spec!r}")
        base, _, step_s = part.partition("/")
        step = 1
        if step_s:
            if not step_s.isdigit() or int(step_s) == 0:
                raise CronError(f"bad step {step_s!r} in {name} field")
            step = int(step_s)
        if base in ("*", "?"):
            start, end = lo, hi
        elif "-" in base:
            a, _, b = base.partition("-")
            start, end = _value(a, name, lo, hi, names), _value(b, name, lo, hi, names)
            if start > end:
                raise CronError(f"bad range {base!r} in {name} field")
        else:
            start = _value(base, name, lo, hi, names)
            end = hi if step_s else start      # "5/15" means 5,20,35,50
        out.update(range(start, end + 1, step))
    return frozenset(out), wildcard


@dataclass(frozen=True)
class Cron:
    expr: str
    minutes: frozenset[int]
    hours: frozenset[int]
    days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]     # 0 = Sunday ... 6 = Saturday
    dom_any: bool
    dow_any: bool

    def _day_ok(self, d: datetime) -> bool:
        dom = d.day in self.days
        dow = (d.isoweekday() % 7) in self.weekdays
        if self.dom_any and self.dow_any:
            return True
        if self.dom_any:
            return dow
        if self.dow_any:
            return dom
        return dom or dow           # both restricted: classic cron OR rule

    def matches(self, t: datetime) -> bool:
        return (t.minute in self.minutes and t.hour in self.hours
                and t.month in self.months and self._day_ok(t))

    def next_after(self, after: datetime) -> datetime:
        """The first fire time strictly after `after` (UTC, whole minutes)."""
        if after.tzinfo is None:
            after = after.replace(tzinfo=timezone.utc)
        t = after.astimezone(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=1)
        limit = t.year + _MAX_YEARS
        while t.year <= limit:
            if t.month not in self.months:
                # jump to the 1st of the next month
                t = (t.replace(day=1, hour=0, minute=0) + timedelta(days=32)).replace(day=1)
                continue
            if not self._day_ok(t):
                t = (t + timedelta(days=1)).replace(hour=0, minute=0)
                continue
            if t.hour not in self.hours:
                t = (t + timedelta(hours=1)).replace(minute=0)
                continue
            if t.minute not in self.minutes:
                t += timedelta(minutes=1)
                continue
            return t
        raise CronError(f"{self.expr!r} never fires")


def parse(expr: str) -> Cron:
    if not isinstance(expr, str) or not expr.strip():
        raise CronError("cron expression must be a non-empty string")
    raw = expr.strip()
    spec = ALIASES.get(raw.lower(), raw)
    if spec.startswith("@"):
        raise CronError(f"unknown alias {raw!r} (known: {', '.join(sorted(ALIASES))})")
    parts = spec.split()
    if len(parts) != 5:
        raise CronError(f"expected 5 fields (minute hour day month weekday), got {len(parts)}: {raw!r}")
    parsed = [_parse_field(p, *f) for p, f in zip(parts, _FIELDS)]
    (mi, _), (hr, _), (dom, dom_any), (mon, _), (dow, dow_any) = parsed
    dow = frozenset(d % 7 for d in dow)     # 7 -> 0 (Sunday)
    cron = Cron(raw, mi, hr, dom, mon, dow, dom_any, dow_any)
    # Reject rules that can never fire, e.g. "0 0 31 2 *" (Feb 31st).
    cron.next_after(datetime(2000, 1, 1, tzinfo=timezone.utc))
    return cron


def next_run(expr: str, after: datetime) -> datetime:
    return parse(expr).next_after(after)
