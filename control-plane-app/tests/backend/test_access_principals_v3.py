"""access_service — RBAC principals and permissions for Unity Gateway services.

The RBAC matrix is built from UC grants on Unity Gateway services (model / MCP /
provider, via grants_service) plus live requesters of gateway-routed traffic. Legacy
serving-endpoint ACLs and the system.serving.endpoint_usage requesters are gone from it.
"""
from unittest.mock import MagicMock, patch

SVC = "backend.services.access_service"


def test_principals_combine_service_grants_and_gateway_requesters():
    from backend.services import access_service as svc
    grants = {"grants": [
        {"principal": "data-team", "privileges": ["EXECUTE"], "inherited": []},
        {"principal": "ana@example.com", "privileges": ["EXECUTE", "MANAGE"], "inherited": []},
        {"principal": "", "privileges": ["EXECUTE"], "inherited": []},  # nameless grant skipped
    ]}
    requesters = [
        {"requester": "ana@example.com", "services_used": 2, "request_count": 15,
         "last_active": "2026-11-30T10:00:00"},
    ]
    legacy_acl = MagicMock(name="serving_acl")
    with patch.object(svc, "_ug_service_targets", return_value=[("c.s.m", "model_service")]), \
         patch.object(svc, "_ug_requesters", return_value=requesters), \
         patch("backend.services.grants_service.get_grants", return_value=grants) as gg, \
         patch.object(svc, "_list_serving_endpoint_permissions", legacy_acl), \
         patch.object(svc, "_get_workspace_client", legacy_acl):
        rows = {r["principal"]: r for r in svc.get_all_principals(days=14)}

    gg.assert_called_once_with("model_service", "c.s.m", "")
    legacy_acl.assert_not_called()  # serving endpoints are not part of the matrix any more

    ana = rows["ana@example.com"]
    assert ana["principal_type"] == "user"
    assert ana["request_count"] == 15 and ana["last_active"] == "2026-11-30T10:00:00"
    assert {(r["resource_type"], r["resource_name"], r["permission"]) for r in ana["resources"]} == {
        ("model_service", "c.s.m", "EXECUTE"),
        ("model_service", "c.s.m", "MANAGE"),
        ("usage", "2 service(s)", "15 requests"),
    }
    assert rows["data-team"]["principal_type"] == "group"
    assert len(rows) == 2


def test_requesters_query_is_gateway_only_and_windowed():
    from backend.services import access_service as svc
    with patch("backend.services.gateway_service._execute_system_sql", return_value=[]) as sql:
        assert svc._ug_requesters(14) == []
    text = sql.call_args.args[0]
    assert "system.ai_gateway.usage" in text
    assert "system.serving" not in text
    assert "date_sub(current_date(), 14)" in text


def test_requester_failure_degrades_to_grants_only():
    from backend.services import access_service as svc
    with patch.object(svc, "_ug_service_targets", return_value=[]), \
         patch("backend.services.gateway_service._execute_system_sql", side_effect=Exception("no access")):
        assert svc.get_all_principals() == []


def test_service_targets_busiest_first_and_map_kinds():
    from backend.services import access_service as svc
    rows = [
        {"full_name": "c.s.m", "service_type": "MODEL_SERVICE"},
        {"full_name": "c.s.mcp", "service_type": "MCP_SERVICE"},
        {"full_name": "c.s.p", "service_type": "MODEL_PROVIDER_SERVICE"},
        {"full_name": "c.s.agent", "service_type": "AGENT_SERVICE"},  # not a grantable kind
    ]
    with patch("backend.database.execute_query", return_value=rows) as q:
        out = svc._ug_service_targets(limit=10)
    assert out == [("c.s.m", "model_service"), ("c.s.mcp", "mcp_service"), ("c.s.p", "model_provider_service")]
    sql, params = q.call_args.args
    assert "gateway_services_inventory" in sql and "uag_service_usage" in sql
    assert "ORDER BY COALESCE(u.request_count, 0) DESC" in sql
    assert params == (10,)


def test_service_targets_empty_when_inventory_missing():
    from backend.services import access_service as svc
    with patch("backend.database.execute_query", side_effect=Exception("relation missing")):
        assert svc._ug_service_targets() == []


def test_resource_permissions_for_service_kind_read_as_caller():
    from backend.services import access_service as svc
    body = {"grants": [{"principal": "ana@example.com", "privileges": ["EXECUTE"], "inherited": []}]}
    with patch("backend.services.grants_service.get_grants", return_value=body) as gg:
        out = svc.get_resource_permissions("mcp_service", "c.s.mcp", user_token="tok")
    gg.assert_called_once_with("mcp_service", "c.s.mcp", "tok")
    assert out == [{"principal": "ana@example.com", "principal_type": "user",
                    "permission": "EXECUTE", "inherited": False}]


def test_resource_permissions_service_kind_error_is_empty_not_raised():
    from backend.services import access_service as svc
    with patch("backend.services.grants_service.get_grants", return_value={"grants": [], "error": "no warehouse"}):
        assert svc.get_resource_permissions("model_service", "c.s.m") == []


def test_permissions_route_passes_callers_token(app_client, mock_user_info):
    mock_user_info.token = "caller-obo"
    with patch("backend.utils.access_scope.sees_deploy_workspace", return_value=True), \
         patch("backend.api.access.get_resource_permissions", return_value=[]) as grp:
        r = app_client.get("/api/v1/admin/permissions",
                           params={"resource_type": "model_service", "resource_name": "c.s.m"})
    assert r.status_code == 200
    grp.assert_called_once_with("model_service", "c.s.m", user_token="caller-obo")
