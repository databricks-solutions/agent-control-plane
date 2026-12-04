from datetime import date

from backend.utils.time_window import bucket_sql, resolve_window

TODAY = date(2026, 12, 3)


def test_defaults_to_days_ending_today():
    w = resolve_window(days=30, today=TODAY)
    assert (w.start, w.end, w.grain, w.days) == (date(2026, 11, 4), TODAY, "day", 30)


def test_clamps_future_end_and_old_start():
    w = resolve_window("2020-01-01", "2030-01-01", grain="month", today=TODAY)
    assert w.end == TODAY and w.days == 365 and w.grain == "month"


def test_start_after_end_collapses_and_bad_input_falls_back():
    w = resolve_window("2026-12-01", "2026-11-01", today=TODAY)
    assert w.start == w.end == date(2026, 11, 1)
    w2 = resolve_window("nonsense", None, days=7, grain="hour", today=TODAY)
    assert (w2.days, w2.grain) == (7, "day")


def test_bucket_sql():
    assert bucket_sql("usage_date", "day") == "usage_date"
    assert bucket_sql("usage_date", "week") == "date_trunc('week', usage_date)::date"
    assert bucket_sql("d", "bogus") == "d"
