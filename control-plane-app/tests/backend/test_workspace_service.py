"""Tests for backend.services.workspace_service.get_workspaces_page_data.

Per-workspace cost is Unity Gateway-attributed (billing_gateway_cost_daily); requests and
tokens come from uag_usage_daily_fact; services join uag_endpoint_service_map. No v1
serving tables may be read here.
"""
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

from tests.backend.test_billing_service import _FakeCursor

V1_TABLES = ("billing_serving_daily", "billing_token_daily", "billing_user_endpoint_daily", "top_endpoints")
SCOPED = ["ws1", "ws2"]
TREND_SQL = "AS day, workspace_id"


def _routes():
    return [
        ("JOIN uag_endpoint_service_map", [{"workspace_id": "ws1", "service_name": "svc-a", "service_type": "MODEL_SERVICE",
                                            "total_cost": 10.0, "total_dbus": 2}]),
        ("AS gateway_cost", [
            {"workspace_id": "ws1", "gateway_cost": 10.0, "gateway_dbus": 2, "gateway_endpoint_count": 2},
            {"workspace_id": "ws2", "gateway_cost": 5.0, "gateway_dbus": 1, "gateway_endpoint_count": 1},
        ]),
        ("AS prev_gateway_cost", [{"workspace_id": "ws1", "prev_gateway_cost": 5.0}]),
        ("AS total_requests", [
            {"workspace_id": "ws1", "total_requests": 100, "total_input_tokens": 1000, "total_output_tokens": 200},
            {"workspace_id": "ws3", "total_requests": 7, "total_input_tokens": 1, "total_output_tokens": 1},
        ]),
        ("AS agent_count", [{"workspace_id": "ws1", "agent_count": 3, "agent_type_count": 2}]),
        ("AS day, workspace_id", [{"day": "2026-12-01", "workspace_id": "ws1", "cost": 10.0}]),
        ("AS agent_type", [{"workspace_id": "ws1", "agent_type": "KA", "count": 3}]),
        ("AS requests", [{"workspace_id": "ws1", "service_name": "svc-a", "requests": 100}]),
        # GROUPING SETS ((workspace_id), (billing_origin_product)): per-workspace and per-product rows
        ("AS total_cost FROM billing_product_daily", [
            {"workspace_id": "ws1", "billing_origin_product": None, "total_cost": 50.0},
            {"workspace_id": None, "billing_origin_product": "MODEL_SERVING", "total_cost": 40.0},
            {"workspace_id": None, "billing_origin_product": "SQL", "total_cost": 10.0},
        ]),
        ("endpoint_status, model_name", [{"workspace_id": "ws1", "name": "a", "type": "KA"}]),
    ]


def _run(cur, allowed=None, days=30):
    from backend.services import workspace_service as w

    conn = MagicMock()
    conn.cursor.return_value = cur

    @contextmanager
    def _conn():
        yield conn

    with patch.object(w.DatabasePool, "get_connection", _conn), \
         patch.object(w, "maybe_refresh_async", lambda *a, **k: None), \
         patch.object(w, "get_current_workspace_id", lambda: "ws-home"):
        return w.get_workspaces_page_data(days=days, allowed_workspace_ids=allowed)


class TestEmptyScope:
    def test_no_access_short_circuits_without_db(self):
        from backend.services import workspace_service as w

        @contextmanager
        def _boom():
            raise AssertionError("must not touch Lakebase")
            yield  # pragma: no cover

        with patch.object(w.DatabasePool, "get_connection", _boom), \
             patch.object(w, "maybe_refresh_async", lambda *a, **k: None), \
             patch.object(w, "get_current_workspace_id", lambda: "ws-home"):
            out = w.get_workspaces_page_data(days=30, allowed_workspace_ids=[])
        assert out["workspace_summaries"] == [] and out["top_services"] == []
        assert out["kpis"]["total_gateway_cost"] == 0.0
        assert out["kpis"]["total_gateway_endpoints"] == 0
        assert out["current_workspace_id"] == "ws-home"


class TestPageShape:
    def test_response_keys_are_gateway_only(self):
        out = _run(_FakeCursor(_routes()))
        assert set(out) == {
            "current_workspace_id", "kpis", "workspace_summaries", "cost_trend", "cost_trend_totals", "window",
            "top_services", "product_totals",
        }
        assert set(out["kpis"]) == {
            "total_workspaces", "total_gateway_cost", "total_all_product_cost", "total_agents",
            "total_requests", "total_gateway_endpoints", "cost_change_pct",
        }

    def test_summaries_merge_sources_and_sort_by_gateway_cost(self):
        out = _run(_FakeCursor(_routes()))
        ids = [s["workspace_id"] for s in out["workspace_summaries"]]
        # ws3 has only fact rows (requests); still a workspace in the picker
        assert ids == ["ws1", "ws2", "ws3"]
        ws1 = out["workspace_summaries"][0]
        assert ws1["gateway_cost"] == 10.0
        assert ws1["gateway_endpoint_count"] == 2
        assert ws1["total_requests"] == 100
        assert ws1["agent_count"] == 3
        assert ws1["total_all_product_cost"] == 50.0
        assert ws1["prev_gateway_cost"] == 5.0
        ws3 = out["workspace_summaries"][2]
        assert ws3["gateway_cost"] == 0 and ws3["total_requests"] == 7

    def test_kpis_roll_up(self):
        k = _run(_FakeCursor(_routes()))["kpis"]
        assert k["total_workspaces"] == 3
        assert k["total_gateway_cost"] == 15.0
        assert k["total_requests"] == 107
        assert k["total_gateway_endpoints"] == 3
        assert k["total_agents"] == 3
        # 15 vs prior-window 5 => +200%
        assert k["cost_change_pct"] == 200.0

    def test_top_services_join_cost_and_requests(self):
        out = _run(_FakeCursor(_routes()))
        assert out["top_services"] == [{
            "workspace_id": "ws1", "service_name": "svc-a", "service_type": "MODEL_SERVICE",
            "total_cost": 10.0, "total_dbus": 2, "requests": 100,
        }]

    def test_no_v1_table_is_read(self):
        cur = _FakeCursor(_routes())
        _run(cur)
        for sql in cur.sqls:
            for table in V1_TABLES:
                assert table not in sql, sql[:120]


class TestScoping:
    def test_scoped_caller_filters_every_workspace_keyed_read(self):
        cur = _FakeCursor(_routes())
        _run(cur, allowed=SCOPED)
        reads = [(s, p) for s, p in cur.log
                 if any(t in s for t in ("billing_gateway_cost_daily", "uag_usage_daily_fact", "billing_product_daily",
                                         "discovered_agents"))
                 and s.split()[0] not in ("SAVEPOINT", "RELEASE", "ROLLBACK")]
        assert len(reads) >= 8
        for sql, params in reads:
            assert "workspace_id = ANY(%s)" in sql, sql[:120]
            if TREND_SQL in sql:
                # the top-5 trend is keyed by the already-scoped top workspace ids
                continue
            assert params is not None and SCOPED in list(params), (sql[:80], params)

    def test_account_admin_is_unfiltered(self):
        cur = _FakeCursor(_routes())
        _run(cur, allowed=None)
        keyed = [s for s in cur.sqls if "workspace_id = ANY" in s]
        assert keyed and all(TREND_SQL in s for s in keyed)


class TestMissingTables:
    def test_missing_fact_table_keeps_cost_and_zeroes_requests(self):
        cur = _FakeCursor(_routes(), fail=["FROM uag_usage_daily_fact"])
        out = _run(cur)
        assert [s["workspace_id"] for s in out["workspace_summaries"]] == ["ws1", "ws2"]
        assert all(s["total_requests"] == 0 for s in out["workspace_summaries"])
        assert out["kpis"]["total_gateway_cost"] == 15.0
        assert out["top_services"][0]["requests"] == 0 and out["top_services"][0]["total_cost"] == 10.0
        assert "ROLLBACK TO SAVEPOINT sp_ws_tok" in cur.sqls

    def test_missing_service_map_keeps_requests_with_zero_cost(self):
        cur = _FakeCursor(_routes(), fail=["uag_endpoint_service_map"])
        out = _run(cur)
        assert out["top_services"] == [{
            "workspace_id": "ws1", "service_name": "svc-a", "service_type": None,
            "total_cost": 0, "total_dbus": 0, "requests": 100,
        }]
        assert out["kpis"]["total_gateway_cost"] == 15.0
        assert "ROLLBACK TO SAVEPOINT sp_ws_svc" in cur.sqls

    def test_missing_cost_table_keeps_agents_and_products(self):
        cur = _FakeCursor(_routes(), fail=["FROM billing_gateway_cost_daily"])
        out = _run(cur)
        assert out["kpis"]["total_gateway_cost"] == 0.0
        assert out["cost_trend"] == []
        assert out["product_totals"] and out["workspace_summaries"][0]["agent_count"] == 3


def test_range_grain_and_prior_window():
    """Every dated read uses the chosen range; the prior window is the same length just
    before it; the trend and its per-period totals bucket by grain."""
    from datetime import date
    from unittest.mock import MagicMock, patch
    from contextlib import contextmanager
    from backend.services import workspace_service as w

    log = []

    class Cur:
        def execute(self, sql, params=None):
            log.append((" ".join(sql.split()), params))
        def fetchall(self):
            flat = log[-1][0]
            if "GROUP BY workspace_id" in flat and "AS gateway_cost" in flat:
                return [{"workspace_id": "ws1", "gateway_cost": 5, "gateway_dbus": 1, "gateway_endpoint_count": 1}]
            return []
        def fetchone(self):
            return None
        def close(self):
            pass

    conn = MagicMock(); conn.cursor.return_value = Cur()

    @contextmanager
    def _conn():
        yield conn
    with patch.object(w.DatabasePool, "get_connection", _conn), \
         patch.object(w, "maybe_refresh_async", lambda *a, **k: None), \
         patch.object(w, "get_current_workspace_id", lambda: "ws1"):
        out = w.get_workspaces_page_data(allowed_workspace_ids=None, start_date="2026-11-01",
                                         end_date="2026-11-14", grain="week")
    assert out["window"]["days"] == 14
    dated = [(s, p) for s, p in log if "BETWEEN %s AND %s" in s]
    prior = [p for s, p in dated if "prev_gateway_cost" in s][0]
    assert prior[:2] == (date(2026, 10, 18), date(2026, 10, 31))
    assert any("date_trunc('week', usage_date)::date" in s for s, _ in dated if "AS day" in s)
    assert not any("CURRENT_DATE" in s for s, _ in log)


def test_product_trend_groups_tail_as_other_and_scopes():
    from unittest.mock import patch
    from backend.services import workspace_service as w
    rows = [{"day": "2026-11-02", "product": f"P{i}", "cost": 100 - i} for i in range(12)]
    with patch("backend.database.execute_query", return_value=rows) as q:
        out = w.get_workspace_product_trend(["ws1", "ws9"], allowed_workspace_ids=["ws1", "ws2"],
                                            start_date="2026-11-01", end_date="2026-11-30", grain="week")
    sql, params = q.call_args.args
    assert "date_trunc('week', usage_date)::date" in sql and params[2] == ["ws1"]
    assert out["products"][:2] == ["P0", "P1"] and out["products"][-1] == "OTHER" and len(out["products"]) == 11
    other = [r for r in out["rows"] if r["product"] == "OTHER"][0]
    assert other["cost"] == (100 - 10) + (100 - 11)
    assert out["total_cost"] == sum(100 - i for i in range(12))
    with patch("backend.database.execute_query") as q2:
        empty = w.get_workspace_product_trend(["ws9"], allowed_workspace_ids=["ws1"])
    q2.assert_not_called() and None
    assert empty["rows"] == []
    with patch("backend.database.execute_query", return_value=[]) as q3:
        w.get_workspace_product_trend([], allowed_workspace_ids=None)
    assert "workspace_id = ANY" not in q3.call_args.args[0]       # all workspaces by default


def test_page_no_longer_ships_drill_down_rows_and_scans_products_once():
    cur = _FakeCursor(_routes())
    out = _run(cur)
    assert "all_agents" not in out and "products_by_workspace" not in out
    assert out["product_totals"] == [{"billing_origin_product": "MODEL_SERVING", "total_cost": 40.0},
                                     {"billing_origin_product": "SQL", "total_cost": 10.0}]
    assert sum("FROM billing_product_daily" in q for q in cur.sqls) == 1
    assert not any("endpoint_status, model_name" in q for q in cur.sqls)   # agents list → detail


def _detail(cur, ws, allowed=None):
    from backend.services import workspace_service as w
    conn = MagicMock()
    conn.cursor.return_value = cur

    @contextmanager
    def _conn():
        yield conn

    with patch.object(w.DatabasePool, "get_connection", _conn):
        return w.get_workspace_detail(ws, 30, allowed_workspace_ids=allowed)


def test_detail_reads_only_the_opened_workspace():
    cur = _FakeCursor(_routes())
    out = _detail(cur, "ws1")
    assert out["agents"] and out["agent_types"] and out["products"]
    reads = [(q, p) for q, p in cur.log if q.split()[0] not in ("SAVEPOINT", "RELEASE", "ROLLBACK")]
    assert len(reads) == 3 and all("workspace_id = %s" in q and p[0] == "ws1" for q, p in reads)


def test_detail_outside_the_callers_scope_is_empty_without_db():
    cur = _FakeCursor(_routes())
    out = _detail(cur, "ws9", allowed=SCOPED)
    assert out == {"workspace_id": "ws9", "agents": [], "agent_types": [], "products": []}
    assert cur.log == []
