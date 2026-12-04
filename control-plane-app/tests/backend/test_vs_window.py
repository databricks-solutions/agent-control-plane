"""Retrieval & Memory: start_date / end_date reach every usage_date filter."""
from datetime import date
from unittest.mock import patch


def test_window_defaults_to_days_and_honours_explicit_range():
    from backend.services import vector_search_service as v
    v.set_window(None, None)
    w = v._win(7)
    assert w["days"] == 7 and w["hi"] == date.today()
    v.set_window("2026-11-01", "2026-11-14")
    w = v._win(30)
    assert (w["lo"], w["hi"], w["days"]) == (date(2026, 11, 1), date(2026, 11, 14), 14)
    v.set_window(None, None)


def test_route_passes_range_into_sync_handler(app_client):
    seen = {}

    def fake(sql, params=None):
        if params and "lo" in params:
            seen.setdefault("lo", params["lo"]); seen.setdefault("hi", params["hi"])
        return []
    with patch("backend.services.vector_search_service.execute_query", fake), \
         patch("backend.api.vector_search.get_allowed_workspace_ids", return_value=None):
        r = app_client.get("/api/v1/vector-search/lakebase/cost/trend",
                           params={"start_date": "2026-10-01", "end_date": "2026-10-31"})
    assert r.status_code == 200
    assert seen == {"lo": date(2026, 10, 1), "hi": date(2026, 10, 31)}
