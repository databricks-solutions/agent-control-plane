"""One experiment's runs: from the per-experiment Lakebase cache, live when that has none."""
from unittest.mock import patch

SVC = "backend.services.mlflow_service"


def test_live_read_is_validated_scoped_and_parsed():
    from backend.services import mlflow_service as m
    rows = [{"run_id": "r1", "experiment_id": "42", "workspace_id": "1", "status": "FINISHED", "start_time": "1700",
             "end_time": None, "tags": '{"a": "b"}', "params": "{}", "metrics": '[{"key": "acc"}]'}]
    with patch(f"{SVC}._cached_experiment_runs", return_value=[]), \
         patch(f"{SVC}._execute_system_sql", return_value=rows) as q:
        out = m.get_experiment_runs("42", allowed_workspace_ids=["1", "2"])
    sql = q.call_args.args[0]
    assert "experiment_id AS STRING) = '42'" in sql and "IN ('1', '2')" in sql
    assert out[0]["tags"] == {"a": "b"} and out[0]["metrics"] == [{"key": "acc"}] and out[0]["start_time"] == 1700


def test_rejects_non_numeric_ids_without_querying():
    from backend.services import mlflow_service as m
    with patch(f"{SVC}._execute_system_sql") as q:
        assert m.get_experiment_runs("1; DROP TABLE x") == []
        assert m.get_experiment_runs("42", allowed_workspace_ids=[]) == []
    q.assert_not_called()


def test_falls_back_to_cache_for_that_experiment():
    from backend.services import mlflow_service as m
    with patch(f"{SVC}._cached_experiment_runs", return_value=[]), \
         patch(f"{SVC}._execute_system_sql", side_effect=Exception("no warehouse")), \
         patch(f"{SVC}.execute_query", return_value=[{"run_id": "r9"}]) as eq:
        out = m.get_experiment_runs("42", allowed_workspace_ids=["1"])
    sql, params = eq.call_args.args
    assert "experiment_id = %s" in sql and params == ("42", ["1"], 1000) and out == [{"run_id": "r9"}]


def test_route_uses_live_read_for_one_experiment(app_client):
    with patch("backend.services.mlflow_service.get_experiment_runs", return_value=[{"run_id": "r1"}]) as fn:
        r = app_client.get("/api/v1/mlflow/runs", params={"experiment_ids": "42", "workspace_id": "all"})
    assert r.status_code == 200 and r.json() == [{"run_id": "r1"}] and fn.call_args.args[0] == "42"


def test_traces_summary_counts_and_scope():
    from backend.services import mlflow_service as m
    calls = []
    def fake(sql, params=None):
        calls.append((" ".join(sql.split()), params))
        if "COUNT(*) AS total" in sql:
            return [{"total": 41078, "ok": 40000, "errors": 78, "dur_sum": 1234.56 * 1000, "dur_n": 1000}]
        return [{"data_source": "uc_otel", "n": 41078}]
    with patch(f"{SVC}._uc_trace_daily_available", return_value=False), patch(f"{SVC}.execute_query", fake):
        out = m.get_traces_summary(None, 30, allowed_workspace_ids=["1"])
    assert out == {"total": 41078, "ok": 40000, "errors": 78, "avg_duration_ms": 1234.6, "by_source": {"uc_otel": 41078}}
    assert all("workspace_id = ANY(%s)" in c[0] and c[1][0] == ["1"] for c in calls)


def test_traces_summary_takes_uc_counts_from_the_daily_rollup():
    from backend.services import mlflow_service as m
    calls = []
    def fake(sql, params=None):
        sql = " ".join(sql.split())
        calls.append((sql, params))
        if "FROM observability_trace_daily_uc" in sql:
            return [{"data_source": "uc_otel", "n": 500000, "errors": 1000, "dur_sum": 500000 * 20.0, "dur_n": 500000}]
        if "COUNT(*) AS total" in sql:
            return [{"total": 100, "ok": 90, "errors": 10, "dur_sum": 100 * 40.0, "dur_n": 100}]
        return [{"data_source": "rest_api", "n": 100}]
    with patch(f"{SVC}._uc_trace_daily_available", return_value=True), patch(f"{SVC}.execute_query", fake):
        out = m.get_traces_summary(["7"], 14, allowed_workspace_ids=None)
    assert out["total"] == 500100 and out["errors"] == 1010 and out["ok"] == 90 + 499000
    assert out["by_source"] == {"rest_api": 100, "uc_otel": 500000}
    assert out["avg_duration_ms"] == round((100 * 40.0 + 500000 * 20.0) / 500100, 1)
    rows_sql = [c for c in calls if "FROM observability_traces" in c[0]]
    assert all("NOT IN ('uc_otel', 'uc_trace_logs')" in c[0] for c in rows_sql)   # no double count
    daily = next(c for c in calls if "FROM observability_trace_daily_uc" in c[0])
    assert "workspace_id = ANY(%s)" in daily[0] and "usage_date >= CURRENT_DATE - %s" in daily[0]
    assert daily[1] == (["7"], 14)


def test_traces_summary_route(app_client):
    with patch("backend.services.mlflow_service.get_traces_summary", return_value={"total": 1}) as fn:
        r = app_client.get("/api/v1/mlflow/traces-summary", params={"workspace_id": "all", "window_days": 7})
    assert r.status_code == 200 and fn.call_args.args[1] == 7


def test_ai_audit_activity_stacks_top_services_and_scopes():
    from backend.services import mlflow_service as m
    rows = [{"period": "2026-11-30", "service_name": f"svc{i}", "events": 100 - i, "errors": 1} for i in range(10)]
    calls = []
    def fake(sql, params=None):
        calls.append((" ".join(sql.split()), params))
        if "FROM ai_audit_daily_service" in sql and "GROUP BY 1, 2" in sql:
            return rows
        if "FROM ai_audit_daily_action" in sql:
            return [{"service_name": "svc0", "action_name": "query", "events": 50, "errors": 0, "peak_actors": 3, "peak_workspaces": 2}]
        return [{"service_name": "svc0", "action_name": "", "events": 100, "errors": 1, "peak_actors": 3, "peak_workspaces": 1}]
    with patch(f"{SVC}.execute_query", fake):
        out = m.get_ai_audit_activity(grain="week", allowed_workspace_ids=None)
    assert out["services"][-1] == "__other" and len(out["services"]) == 9
    assert out["trend"][0]["__other"] == (100 - 8) + (100 - 9)
    assert out["kpis"]["events"] == sum(100 - i for i in range(10)) and out["kpis"]["errors"] == 10
    assert out["actions"][0]["action_name"] == "query" and out["actions_by_workspace"] is False
    assert "date_trunc('week', usage_date)::date" in calls[0][0]
    calls.clear()
    with patch(f"{SVC}.execute_query", fake):
        scoped = m.get_ai_audit_activity(workspace_ids=["all"], allowed_workspace_ids=["w1"])
    assert scoped["actions_by_workspace"] is True and all("ai_audit_daily_action" not in c[0] for c in calls)
    assert all(c[1][2] == ["w1"] for c in calls)


def test_ai_audit_activity_route(app_client):
    with patch("backend.services.mlflow_service.get_ai_audit_activity", return_value={"ok": 1}) as fn:
        r = app_client.get("/api/v1/mlflow/ai-audit/activity", params={"grain": "month"})
    assert r.status_code == 200 and fn.call_args.args[2] == "month"


def test_reads_the_per_experiment_cache_and_skips_the_live_read():
    from backend.services import mlflow_service as m
    rows = [{"run_id": "r1", "experiment_id": "42", "workspace_id": "1", "status": "FINISHED", "start_time": 1700,
             "end_time": 1800, "user_id": "a", "run_name": "x", "tags": {"a": "b"}, "params": {}, "metrics": []}]
    with patch(f"{SVC}._experiment_runs_cache_fresh", return_value=True), \
         patch(f"{SVC}.execute_query", return_value=rows) as eq, patch(f"{SVC}._execute_system_sql") as live:
        out = m.get_experiment_runs("42", allowed_workspace_ids=["1"])
    live.assert_not_called()
    sql, params = eq.call_args.args
    assert "FROM observability_experiment_runs" in sql and "workspace_id = ANY(%s)" in sql
    assert params == ("42", ["1"], 1000)
    assert out[0]["tags"] == {"a": "b"} and out[0]["end_time"] == 1800 and out[0]["data_source"] == "system_table"


def test_reads_live_when_the_cache_has_nothing_for_the_experiment():
    from backend.services import mlflow_service as m
    live_rows = [{"run_id": "new", "start_time": "5", "end_time": None, "tags": "{}", "params": "{}", "metrics": "[]"}]
    with patch(f"{SVC}._experiment_runs_cache_fresh", return_value=True), \
         patch(f"{SVC}.execute_query", side_effect=[[]]), \
         patch(f"{SVC}._execute_system_sql", return_value=live_rows) as live:
        out = m.get_experiment_runs("42")
    live.assert_called_once()
    assert out[0]["run_id"] == "new"


def test_missing_cache_table_reads_live():
    from backend.services import mlflow_service as m
    with patch(f"{SVC}._experiment_runs_cache_fresh", return_value=True), \
         patch(f"{SVC}.execute_query", side_effect=Exception('relation "observability_experiment_runs" does not exist')), \
         patch(f"{SVC}._execute_system_sql", return_value=[{"run_id": "r", "start_time": "1"}]) as live:
        assert m.get_experiment_runs("42")[0]["run_id"] == "r"
    live.assert_called_once()


def test_a_stale_cache_is_skipped_for_the_live_read():
    from backend.services import mlflow_service as m
    with patch(f"{SVC}._experiment_runs_cache_fresh", return_value=False), \
         patch(f"{SVC}.execute_query") as eq, \
         patch(f"{SVC}._execute_system_sql", return_value=[{"run_id": "live", "start_time": "1"}]):
        assert m.get_experiment_runs("42")[0]["run_id"] == "live"
    assert not any("observability_experiment_runs" in c.args[0] for c in eq.call_args_list)


def test_more_runs_than_the_cache_keeps_reads_live():
    from backend.services import mlflow_service as m
    with patch(f"{SVC}._experiment_runs_cache_fresh", return_value=True), \
         patch(f"{SVC}.execute_query") as eq, \
         patch(f"{SVC}._execute_system_sql", return_value=[{"run_id": "live", "start_time": "1"}]) as live:
        m.get_experiment_runs("42", limit=5000)
    live.assert_called_once()
    assert "LIMIT 5000" in live.call_args.args[0]


def test_freshness_comes_from_the_sync_stamp_and_is_cached():
    from backend.services import mlflow_service as m
    m._exp_runs_fresh.update(at=0.0, ok=False)
    with patch(f"{SVC}.execute_query", return_value=[{"age_s": 1800.0}]) as eq:
        assert m._experiment_runs_cache_fresh() is True
        assert m._experiment_runs_cache_fresh() is True
    eq.assert_called_once()
    assert "sync:observability_experiment_runs" in eq.call_args.args[0]
    m._exp_runs_fresh.update(at=0.0, ok=False)
    with patch(f"{SVC}.execute_query", return_value=[{"age_s": 3 * 3600.0}]):
        assert m._experiment_runs_cache_fresh() is False
    m._exp_runs_fresh.update(at=0.0, ok=False)
