"""Daily cost-per-workspace charts: plot the caller's chosen workspaces (kept to
their access scope, capped), or the top N by cost when none are chosen."""
from unittest.mock import patch


def _run(fn, **kw):
    calls = []
    def fake(sql, params=None):
        calls.append((" ".join(sql.split()), params))
        return [{"usage_date": "2026-12-01", "workspace_id": "w1", "total_cost_usd": 1}]
    with patch("backend.services.vector_search_service.execute_query", fake):
        out = fn(**kw)
    return out, calls


def test_default_is_top_n_by_cost():
    from backend.services import vector_search_service as v
    _, calls = _run(v.get_lb_top_workspaces_daily, days=30, allowed_workspace_ids=None)
    sql, params = calls[0]
    assert "LIMIT %(limit)s" in sql and params["limit"] == 5
    assert "product IN ('LAKEBASE', 'DATABASE')" in sql and "b.product IN ('LAKEBASE', 'DATABASE')" in sql


def test_chosen_workspaces_are_plotted_and_scoped():
    from backend.services import vector_search_service as v
    _, calls = _run(v.get_vs_top_workspaces_daily, days=30, allowed_workspace_ids=["w1", "w2"],
                    workspace_ids=["w2", "w9", "w2"])
    sql, params = calls[0]
    assert "LIMIT" not in sql and params["ws"] == ["w2"]  # w9 is outside the caller's scope; dupes dropped


def test_chosen_outside_scope_returns_nothing_without_query():
    from backend.services import vector_search_service as v
    out, calls = _run(v.get_top_workspaces_daily_trend, days=30, allowed_workspace_ids=["w1"], workspace_ids=["w9"])
    assert out == [] and calls == []


def test_chosen_list_is_capped():
    from backend.services import vector_search_service as v
    ids = [f"w{i}" for i in range(50)]
    _, calls = _run(v.get_top_workspaces_daily_trend, days=30, allowed_workspace_ids=None, workspace_ids=ids)
    assert len(calls[0][1]["ws"]) == v._MAX_PLOTTED_WORKSPACES


def test_route_parses_comma_separated_ids(app_client):
    with patch("backend.services.vector_search_service.get_vs_top_workspaces_daily", return_value=[]) as fn:
        r = app_client.get("/api/v1/vector-search/cost/top-workspaces-daily", params={"days": 7, "workspace_ids": "a, b,,"})
    assert r.status_code == 200 and fn.call_args.kwargs["workspace_ids"] == ["a", "b"]


def test_workspaces_cost_trend_scoped_and_route(app_client):
    from backend.services import workspace_service as w
    with patch("backend.database.execute_query", return_value=[{"day": "2026-12-01", "workspace_id": "a", "cost": 1}]) as q:
        assert w.get_workspace_cost_trend(30, ["a", "z"], allowed_workspace_ids=["a"])[0]["workspace_id"] == "a"
    lo, hi, ids = q.call_args.args[1]
    assert ids == ["a"] and (hi - lo).days == 29
    with patch("backend.database.execute_query") as q:
        assert w.get_workspace_cost_trend(30, ["z"], allowed_workspace_ids=["a"]) == []
    q.assert_not_called()
    with patch("backend.api.workspaces.get_workspace_cost_trend", return_value=[]) as fn:
        assert app_client.get("/api/v1/workspaces/cost-trend",
                              params={"workspace_ids": "a,b", "grain": "week", "start_date": "2026-11-01"}).status_code == 200
    assert fn.call_args.args[1] == ["a", "b"]
    assert fn.call_args.kwargs["grain"] == "week" and fn.call_args.kwargs["start_date"] == "2026-11-01"
