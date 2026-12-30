"""Date range + granularity for the app's time controls.

Every view with a date picker sends ``start_date`` / ``end_date`` (YYYY-MM-DD) and a
``grain`` (day / week / month). This module turns those into a clamped window and
the SQL that buckets a date column by the grain, so each service applies the same
rules: the end never passes today, the start never goes back further than the data
the app keeps, and a missing start falls back to ``days`` before the end.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Optional

GRAINS = ("day", "week", "month")
MAX_HISTORY_DAYS = 365  # billing and gateway detail the workflows keep


@dataclass(frozen=True)
class TimeWindow:
    start: date
    end: date
    grain: str = "day"

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1

    def as_dict(self) -> dict:
        return {"start_date": self.start.isoformat(), "end_date": self.end.isoformat(),
                "grain": self.grain, "days": self.days}


def _parse(v: Optional[str]) -> Optional[date]:
    if not v:
        return None
    try:
        return date.fromisoformat(str(v)[:10])
    except ValueError:
        return None


def resolve_window(start_date: Optional[str] = None, end_date: Optional[str] = None,
                   days: Optional[int] = 30, grain: Optional[str] = "day",
                   max_days: int = MAX_HISTORY_DAYS, today: Optional[date] = None) -> TimeWindow:
    """Clamp a requested range: end ≤ today, start ≥ today − max_days, start ≤ end.
    Without a start, the window is the ``days`` days ending at ``end``."""
    today = today or date.today()
    end = min(_parse(end_date) or today, today)
    start = _parse(start_date) or end - timedelta(days=max(int(days or 30), 1) - 1)
    start = max(start, today - timedelta(days=max_days - 1))
    if start > end:
        start = end
    g = grain if grain in GRAINS else "day"
    return TimeWindow(start, end, g)


def window_meta(w: TimeWindow, start_date: Optional[str], max_days: int) -> dict:
    """The ``window`` object range-aware endpoints return: the range actually used, the
    history the endpoint keeps, and whether the requested start fell before it."""
    requested = _parse(start_date)
    return {"start": w.start.isoformat(), "end": w.end.isoformat(), "days": w.days,
            "max_days": max_days, "clamped": bool(requested and requested < w.start)}


def bucket_sql(col: str, grain: str) -> str:
    """Postgres expression bucketing a DATE column by grain (weeks start on Monday)."""
    if grain not in GRAINS or grain == "day":
        return f"{col}"
    return f"date_trunc('{grain}', {col})::date"
