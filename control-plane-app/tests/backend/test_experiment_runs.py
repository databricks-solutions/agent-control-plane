"""One experiment's runs are read live (all of them), scoped, with a cache fallback."""
from unittest.mock import patch

SVC = "backend.services.mlflow_service"


def test_live_read_is_validated_scoped_and_parsed():
    from backend.services import mlflow_service as m
    rows = [{"run_id": "r1", "experiment_id": "42", "workspace_id": "1", "status": "FINISHED", "start_time": "1700",
             "end_time": None, "tags": '{"a": "b"}', "params": "{}", "metrics": '[{"key": "acc"}]'}]
    with patch(f"{SVC}._execute_system_sql", return_value=rows) as q:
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
    with patch(f"{SVC}._execute_system_sql", side_effect=Exception("no warehouse")), \
         patch(f"{SVC}.execute_query", return_value=[{"run_id": "r9"}]) as eq:
        out = m.get_experiment_runs("42", allowed_workspace_ids=["1"])
    sql, params = eq.call_args.args
    assert "experiment_id = %s" in sql and params == ("42", ["1"], 1000) and out == [{"run_id": "r9"}]


def test_route_uses_live_read_for_one_experiment(app_client):
    with patch("backend.services.mlflow_service.get_experiment_runs", return_value=[{"run_id": "r1"}]) as fn:
        r = app_client.get("/api/v1/mlflow/runs", params={"experiment_ids": "42", "workspace_id": "all"})
    assert r.status_code == 200 and r.json() == [{"run_id": "r1"}] and fn.call_args.args[0] == "42"
