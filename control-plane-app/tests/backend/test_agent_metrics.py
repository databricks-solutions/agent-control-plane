"""agent_service.get_agent_metrics — Unity Gateway (v3) metrics for an agent.

The agent's serving endpoint is resolved to a UC service inside the agent's own
workspace (serving_endpoints_inventory -> uag_endpoint_service_map). Counts come from
uag_usage_daily_fact filtered to that workspace; latency only when the service's
traffic is single-workspace. An endpoint with no mapping is not on Unity Gateway.
"""
from types import SimpleNamespace
from unittest.mock import patch


def _agent(endpoint="ep1"):
    return SimpleNamespace(endpoint_name=endpoint)


def _run(answers, endpoint="ep1", hours=168, agent_id="a1"):
    from backend.services import agent_service as svc
    with patch.object(svc, "get_agent_by_id", return_value=_agent(endpoint)), \
         patch.object(svc, "execute_one", side_effect=answers) as q:
        return svc.get_agent_metrics(agent_id, hours=hours), q


# Answer sequence for a fully mapped agent, in the order the service asks:
#  1 discovered_agents -> workspace      2 serving_endpoints_inventory -> endpoint_id
#  3 uag_endpoint_service_map -> service 4 uag_usage_daily_fact (ws-scoped totals)
#  5 uag_usage_daily_fact (owner check)  6 uag_service_usage (latency)
MAPPED = [
    {"workspace_id": "ws1"},
    {"endpoint_id": "ep-uuid"},
    {"service_name": "c.s.m", "service_type": "MODEL_SERVICE"},
    {"req": 200, "err": 10, "inp": 1000, "outp": 300},
    {"n": 1, "w": "ws1"},
    {"p50_latency_ms": 120, "p95_latency_ms": 900},
]


def test_mapped_agent_reads_v3_metrics_scoped_to_workspace():
    m, q = _run(MAPPED)
    assert m["on_unity_gateway"] is True
    assert (m["workspace_id"], m["service_name"], m["service_type"]) == ("ws1", "c.s.m", "MODEL_SERVICE")
    assert m["window_days"] == 7
    assert m["request_count"] == 200 and m["error_count"] == 10 and m["error_rate"] == 5.0
    assert (m["input_tokens"], m["output_tokens"]) == (1000, 300)
    assert (m["p50_latency"], m["p95_latency"], m["latency_window_days"]) == (120.0, 900.0, 7)
    # the endpoint-name -> id step is workspace-scoped
    inv_sql, inv_params = q.call_args_list[1].args
    assert "serving_endpoints_inventory" in inv_sql and inv_params == ("ws1", "ep1")
    # map lookup by endpoint_id, usage by workspace AND service
    assert q.call_args_list[2].args[1] == ("ep-uuid",)
    usage_sql, usage_params = q.call_args_list[3].args
    assert "uag_usage_daily_fact" in usage_sql and "workspace_id = %s" in usage_sql
    assert usage_params == ("ws1", "c.s.m", 7)


def test_unmapped_endpoint_is_not_on_unity_gateway_and_has_no_numbers():
    m, q = _run([{"workspace_id": "ws1"}, {"endpoint_id": "ep-uuid"}, {}])
    assert m["on_unity_gateway"] is False
    assert m["service_name"] is None
    for k in ("request_count", "error_count", "error_rate", "input_tokens", "output_tokens", "p95_latency"):
        assert m[k] is None
    assert q.call_count == 3  # never queried usage for a legacy-only endpoint


def test_endpoint_missing_from_workspace_inventory_is_legacy():
    m, q = _run([{"workspace_id": "ws1"}, {}])
    assert m["on_unity_gateway"] is False and m["workspace_id"] == "ws1"
    assert q.call_count == 2


def test_colliding_service_traffic_skips_latency_but_keeps_counts():
    """A service that also served another workspace: counts stay scoped, latency doesn't blend."""
    answers = MAPPED[:4] + [{"n": 2, "w": "ws1"}]
    m, q = _run(answers)
    assert m["request_count"] == 200 and m["error_rate"] == 5.0
    assert m["p50_latency"] is None and m["p95_latency"] is None and m["latency_window_days"] is None
    assert q.call_count == 5  # latency table never read


def test_owner_check_failure_fails_closed_for_latency():
    answers = MAPPED[:4] + [Exception("table missing")]
    m, q = _run(answers)
    assert m["on_unity_gateway"] is True and m["request_count"] == 200
    assert m["p95_latency"] is None and q.call_count == 5


def test_zero_traffic_in_window_is_zero_not_none():
    """SUM over no rows returns one NULL row: the table was readable, so 0 requests is real."""
    answers = MAPPED[:3] + [{"req": None, "err": None, "inp": None, "outp": None}, {"n": 0, "w": None}]
    m, _ = _run(answers)
    assert m["on_unity_gateway"] is True
    assert m["request_count"] == 0 and m["error_count"] == 0
    assert m["error_rate"] is None  # no requests -> no rate
    assert m["p95_latency"] is None


def test_unreadable_usage_table_leaves_numbers_none_not_zero():
    answers = MAPPED[:3] + [Exception("no table"), {"n": 0, "w": None}]
    m, _ = _run(answers, hours=24)
    assert m["on_unity_gateway"] is True and m["window_days"] == 1
    for k in ("request_count", "error_count", "error_rate", "input_tokens", "output_tokens", "p95_latency"):
        assert m[k] is None


def test_window_is_clamped_to_fact_retention():
    m, _ = _run([{"workspace_id": "ws1"}, {}], hours=24 * 90)  # stops at the endpoint lookup
    assert m["window_days"] == 30


def test_agent_without_endpoint_makes_no_queries():
    m, q = _run([], endpoint=None)
    q.assert_not_called()
    assert m["endpoint_name"] is None and m["on_unity_gateway"] is False and m["request_count"] is None


def test_unknown_agent_returns_empty():
    from backend.services import agent_service as svc
    with patch.object(svc, "get_agent_by_id", return_value=None):
        assert svc.get_agent_metrics("nope") == {}


def test_registry_agent_falls_back_to_deploy_workspace():
    answers = [None] + MAPPED[1:]
    with patch("backend.services.billing_service.get_current_workspace_id", return_value="ws9"):
        m, q = _run(answers)
    assert m["workspace_id"] == "ws9"
    assert q.call_args_list[1].args[1] == ("ws9", "ep1")


def test_unresolvable_workspace_skips_all_scoped_queries():
    with patch("backend.services.billing_service.get_current_workspace_id", side_effect=Exception("no ws")):
        m, q = _run([None])
    assert m["workspace_id"] is None and m["on_unity_gateway"] is False
    assert q.call_count == 1  # only the discovered_agents lookup


def test_agent_metrics_route_returns_data_envelope(app_client):
    from unittest.mock import patch as p
    fake = {"endpoint_name": "ep1", "on_unity_gateway": False, "window_days": 7, "request_count": None}
    with p("backend.api.agents.agent_service.get_agent_metrics", return_value=fake):
        r = app_client.get("/api/v1/agents/a1/metrics", params={"hours": 168})
    assert r.status_code == 200
    body = r.json()
    assert body["data"]["on_unity_gateway"] is False
    assert body["meta"] == {"agent_id": "a1", "hours": 168}
