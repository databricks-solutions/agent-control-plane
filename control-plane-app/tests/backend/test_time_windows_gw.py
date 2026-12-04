"""Date windows on the Unity Gateway (coding sessions, daily activity) and Admin
(user analytics) reads: an explicit start / end reaches every usage_date filter."""
from datetime import date, timedelta
from unittest.mock import patch

SVC = "backend.services.gateway_insights_service"


def _recorder():
    calls = []

    def run(sql, params=None):
        calls.append((sql, params))
        return []
    return calls, run


def test_coding_sessions_filters_daily_and_top_by_range():
    calls, run = _recorder()
    today = date.today()
    lo = today - timedelta(days=6)
    with patch(f"{SVC}.execute_query", run):
        from backend.services.gateway_insights_service import get_coding_sessions
        out = get_coding_sessions(start_date=str(lo), end_date=str(today))
    daily_sql, daily_p = calls[0]
    top_sql, top_p = calls[1]
    assert "usage_date BETWEEN %(lo)s AND %(hi)s" in daily_sql and daily_p["lo"] == lo
    assert "LEFT(COALESCE(last_seen, ''), 10) >= %(lo_s)s" in top_sql and top_p["lo_s"] == str(lo)
    assert out["window"] == {"start": str(lo), "end": str(today), "days": 7}


def test_coding_sessions_clamps_to_30_day_cache():
    calls, run = _recorder()
    with patch(f"{SVC}.execute_query", run):
        from backend.services.gateway_insights_service import get_coding_sessions
        out = get_coding_sessions(start_date="2020-01-01")
    assert out["window"]["days"] == 30


def test_daily_activity_uses_range():
    calls, run = _recorder()
    with patch(f"{SVC}.execute_query", run):
        from backend.services.gateway_insights_service import get_daily_activity
        get_daily_activity(start_date=str(date.today() - timedelta(days=2)))
    assert "BETWEEN %(lo)s AND %(hi)s" in calls[0][0]


def test_user_analytics_window_reaches_queries():
    from backend.api import user_analytics as ua
    ua._WINDOW.set(("2026-11-01", "2026-11-07"))
    try:
        assert ua._lohi(30) == (date(2026, 11, 1), date(2026, 11, 7))
    finally:
        ua._WINDOW.set(None)
    lo, hi = ua._lohi(7)
    assert hi == date.today() and (hi - lo).days == 6


def test_smart_routing_empty_payload_has_cost_daily():
    with patch(f"{SVC}.execute_query", return_value=[]):
        from backend.services.gateway_insights_service import get_smart_routing
        out = get_smart_routing(days=30)
    assert out.get("cost_daily") == []
