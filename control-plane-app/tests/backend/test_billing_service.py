"""Tests for backend.services.billing_service.

The billing data refresh runs in workflows/09_discover_billing.py + 02_sync_to_lakebase.py;
the app-side service is read-only.

Governance page data is Unity Gateway-only: cost comes from billing_gateway_cost_daily
and token/request figures from uag_usage_daily_fact. The v1 tables (billing_serving_daily,
billing_token_daily, billing_user_endpoint_daily, billing_cost_by_tag) are read only by the
Legacy serving summary, never by get_all_page_data.
"""
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

V1_TABLES = (
    "billing_serving_daily",
    "billing_token_daily",
    "billing_user_endpoint_daily",
    "billing_cost_by_tag",
)
SCOPED = ["ws1", "ws2"]


class _FakeCursor:
    """Minimal psycopg2 cursor stand-in.

    ``routes``: ordered (substring, rows) pairs; the first substring found in the
    normalised SQL decides the rows returned by fetchall(). ``fail``: substrings whose
    statement raises, the way a missing relation does. Every statement is recorded in
    ``log`` as (normalised_sql, params).
    """

    def __init__(self, routes=(), fail=()):
        self.routes = list(routes)
        self.fail = tuple(fail)
        self.log: list = []
        self._rows: list = []

    def execute(self, sql, params=None):
        flat = " ".join(sql.split())
        self.log.append((flat, params))
        self._rows = []
        if flat.split()[0] in ("SAVEPOINT", "RELEASE", "ROLLBACK"):
            return
        for key in self.fail:
            if key in flat:
                raise Exception(f'relation "{key}" does not exist')
        for key, rows in self.routes:
            if key in flat:
                self._rows = list(rows)
                return

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self):
        pass

    @property
    def sqls(self):
        return [s for s, _ in self.log]


def _happy_routes():
    return [
        ("JOIN uag_endpoint_service_map", [{"service_name": "system.ai.claude-opus-4-8", "service_type": "MODEL_SERVICE",
                                            "total_dbus": 1, "total_cost_usd": 3061.85, "users": 7,
                                            "request_count": 0}]),
        ("GROUP BY workspace_id ORDER BY SUM(total_dbus) DESC", [{"workspace_id": "ws1", "total_dbus": 10, "endpoint_count": 2}]),
        ("AS endpoint_count, SUM(total_dbus)", [{"endpoint_count": 3, "total_dbus": 12.5, "total_cost_usd": 40.25}]),
        ("GROUP BY sku_name", [{"sku_name": "SERVERLESS_REAL_TIME_INFERENCE", "total_dbus": 12.5, "total_cost_usd": 40.25}]),
        # AI products: distinct (product, workspace) pairs, then the per-period series
        ("SELECT DISTINCT billing_origin_product", [{"product": "MODEL_SERVING", "workspaces": 1},
                                                    {"product": "VECTOR_SEARCH", "workspaces": 1}]),
        ("AS total_cost_usd FROM billing_product_daily", [
            {"day": "2026-12-01", "product": "MODEL_SERVING", "total_dbus": 1, "total_cost_usd": 20},
            {"day": "2026-12-02", "product": "VECTOR_SEARCH", "total_dbus": 1, "total_cost_usd": 5},
        ]),
        # one scan of billing_ai_user_daily: the top users' split + an attribution row
        ("WITH agg AS MATERIALIZED", [
            {"principal": "alice@x", "product": "MODEL_SERVING", "basis": "invoked", "bases": 1, "total_cost_usd": 9},
            {"principal": "alice@x", "product": "GENIE", "basis": "run_as", "bases": 1, "total_cost_usd": 1},
            {"principal": "bob@x", "product": "VECTOR_SEARCH", "basis": "owner", "bases": 1, "total_cost_usd": 4},
            {"principal": None, "product": None, "basis": None, "bases": None, "total_cost_usd": None,
             "attributed": 14, "unattributed": 6, "users": 2},
        ]),
        ("GROUP BY u.run_by, m.service_name", [{"user_identity": "alice@x", "service_name": "svc-a", "total_cost_usd": 9}]),
        ("to_regclass", [{"ok": False}]),   # daily table not synced: the window aggregate
        ("billing_external_model_spend", [{"provider": "OpenAI", "model": "gpt", "endpoint_name": "e", "call_count": 1,
                                           "total_cost_usd": 0.5, "last_seen": "2026-12-01"}]),
        ("billing_cache_meta", []),
    ]


def _run_page(cur, allowed=None, workspace_id=None, days=30, **kw):
    from backend.services import billing_service as b

    conn = MagicMock()
    conn.cursor.return_value = cur

    @contextmanager
    def _conn():
        yield conn

    with patch.object(b.DatabasePool, "get_connection", _conn), \
         patch.object(b, "maybe_refresh_async", lambda *a, **k: None), \
         patch.object(b, "get_current_workspace_id", lambda: "ws-home"):
        return b.get_all_page_data(days=days, workspace_id=workspace_id, allowed_workspace_ids=allowed, **kw)


class TestRefreshIsNowANoOp:
    """The old in-app refresh path has been removed in favor of the workflow."""

    def test_maybe_refresh_async_is_noop(self):
        from backend.services import billing_service
        before = billing_service._refresh_in_progress
        assert billing_service.maybe_refresh_async() is None
        assert billing_service._refresh_in_progress is before
        assert billing_service._refresh_in_progress is False

    def test_refresh_functions_no_longer_exported(self):
        """The refresh helpers must not exist on the module — they live in the workflow."""
        from backend.services import billing_service
        for name in (
            "force_refresh_async",
            "refresh_serving_daily",
            "refresh_token_daily",
            "refresh_product_daily",
            "refresh_user_endpoint_daily",
            "refresh_all",
            "_start_background_refresh",
            "_any_stale",
            "_is_stale",
            "_update_meta",
        ):
            assert not hasattr(billing_service, name), \
                f"{name} should have been removed (refresh now lives in workflows/09_discover_billing)"


class TestSharedSqlHelpersPreserved:
    """`_execute_system_sql` and `_find_warehouse_id` are general-purpose
    utilities reused by discovery_service. They must stay importable."""

    def test_shared_helpers_still_exported(self):
        from backend.services.billing_service import _execute_system_sql, _find_warehouse_id
        assert callable(_execute_system_sql)
        assert callable(_find_warehouse_id)


class TestReadFunctionsStillPresent:
    """Read-side functions still importable; removed v1 per-user functions are gone."""

    @pytest.mark.parametrize("name", [
        "ensure_billing_tables",
        "get_serving_cost_summary",
        "get_serving_cost_trend",
        "get_serving_cost_by_sku",
        "get_serving_token_usage",
        "get_serving_daily_tokens",
        "get_cost_by_user",
        "get_all_product_costs",
        "get_cache_status",
        "get_all_page_data",
        "get_available_workspaces",
        "get_current_workspace_id",
    ])
    def test_function_exported(self, name):
        from backend.services import billing_service
        assert hasattr(billing_service, name), f"{name} missing from billing_service"
        assert callable(getattr(billing_service, name))

    @pytest.mark.parametrize("name", [
        "get_serving_cost_by_user",   # v1 token-share estimate — removed
        "get_actual_cost_by_user",    # folded into get_cost_by_user
        "get_token_usage_by_user",    # billing_user_endpoint_daily — removed
    ])
    def test_v1_user_functions_removed(self, name):
        from backend.services import billing_service
        assert not hasattr(billing_service, name)


class TestGetAllPageDataShape:
    def test_response_keys_are_gateway_only(self):
        out = _run_page(_FakeCursor(_happy_routes()))
        assert set(out) == {
            "current_workspace_id", "window", "cache_status", "workspaces", "summary", "by_sku",
            "ai_products", "ai_daily", "ai_users",
            "cost_by_service", "cost_by_user_service", "external_model_spend",
        }
        # Token Usage / All Products tabs are gone, and with them their blocks
        for gone in ("cost_by_user_source", "tokens_by_user", "cost_by_tag", "tokens", "daily_tokens",
                     "tokens_by_requester", "products", "cost_by_user", "trend"):
            assert gone not in out

    def test_summary_and_trend_values(self):
        out = _run_page(_FakeCursor(_happy_routes()))
        assert out["summary"] == {"total_cost_usd": 40.25, "total_dbus": 12.5, "endpoint_count": 3}
        assert out["by_sku"][0]["sku_name"] == "SERVERLESS_REAL_TIME_INFERENCE"
        assert [p["product"] for p in out["ai_products"]] == ["MODEL_SERVING", "VECTOR_SEARCH"]
        assert out["ai_daily"][0]["product"] == "MODEL_SERVING"

    def test_ai_users_are_stacked_by_product(self):
        out = _run_page(_FakeCursor(_happy_routes()), days=30)
        u = out["ai_users"]
        assert u["window_days"] == 30 and u["attributed_usd"] == 14.0 and u["unattributed_usd"] == 6.0
        assert [x["principal"] for x in u["users"]] == ["alice@x", "bob@x"]
        assert u["users"][0]["products"] == {"MODEL_SERVING": 9.0, "GENIE": 1.0} and u["users"][0]["total_cost_usd"] == 10.0
        assert u["users"][0]["basis"] == "mixed" and u["users"][1]["basis"] == "owner"

    def test_explicit_range_and_grain_drive_every_dated_read(self):
        from datetime import date
        cur = _FakeCursor(_happy_routes())
        out = _run_page(cur, start_date="2026-11-01", end_date="2026-11-14", grain="week")
        assert out["window"]["start_date"] == "2026-11-01" and out["window"]["days"] == 14
        assert out["ai_users"]["window_days"] == 14
        dated = [(s, p) for s, p in cur.log if "BETWEEN %s AND %s" in s]
        assert len(dated) >= 7   # products and user reads are one scan each
        assert all(date(2026, 11, 1) in p and date(2026, 11, 14) in p for s, p in dated)
        assert not any("CURRENT_DATE" in s for s, _ in cur.log if "billing_" in s and "cache_meta" not in s)
        daily = [s for s, _ in cur.log if "AS total_cost_usd FROM billing_product_daily" in s][0]
        assert "date_trunc('week', usage_date)::date" in daily
        assert any("FROM billing_ai_user_daily" in s for s, _ in cur.log)

    def test_basis_mixed_when_one_product_has_several(self):
        routes = [r for r in _happy_routes() if r[0] != "WITH agg AS MATERIALIZED"]
        routes.insert(0, ("WITH agg AS MATERIALIZED", [
            {"principal": "carol@x", "product": "MODEL_SERVING", "basis": "invoked", "bases": 2, "total_cost_usd": 3}]))
        out = _run_page(_FakeCursor(routes))
        assert out["ai_users"]["users"][0]["basis"] == "mixed"

    def test_ai_products_filter_to_ai_set(self):
        from backend.services import billing_service as b
        cur = _FakeCursor(_happy_routes())
        _run_page(cur)
        q = [(s, p) for s, p in cur.log if "billing_origin_product = ANY(%s)" in s]
        assert q and all(list(p)[2] == list(b.AI_PRODUCTS) for _, p in q)
        assert "APPS" not in b.AI_PRODUCTS and "SQL" not in b.AI_PRODUCTS

    def test_no_v1_table_is_read_by_governance_page(self):
        cur = _FakeCursor(_happy_routes())
        _run_page(cur, allowed=None)
        for sql in cur.sqls:
            for table in V1_TABLES:
                assert table not in sql, f"Governance page-data must not read {table}: {sql[:120]}"

    def test_gateway_cost_is_read_from_gateway_table(self):
        cur = _FakeCursor(_happy_routes())
        _run_page(cur, allowed=None)
        assert any("FROM billing_gateway_cost_daily" in s for s in cur.sqls)


class TestPageDataScoping:
    """Workspace scoping: every workspace-keyed read is filtered; account-wide-only data is suppressed."""

    def _scoped_reads(self, cur):
        return [(s, p) for s, p in cur.log
                if any(t in s for t in ("billing_gateway_cost_daily", "billing_ai_user_daily", "billing_product_daily"))
                and s.split()[0] not in ("SAVEPOINT", "RELEASE", "ROLLBACK")]

    def test_scoped_caller_filters_every_workspace_keyed_read(self):
        cur = _FakeCursor(_happy_routes())
        _run_page(cur, allowed=SCOPED)
        reads = self._scoped_reads(cur)
        assert len(reads) >= 7
        for sql, params in reads:
            assert "workspace_id = ANY(%s)" in sql, sql[:120]
            assert params is not None and SCOPED in list(params), (sql[:80], params)

    def test_scoped_caller_gets_no_account_wide_external_spend(self):
        cur = _FakeCursor(_happy_routes())
        out = _run_page(cur, allowed=SCOPED)
        assert out["external_model_spend"] == []
        assert not any("FROM billing_external_model_spend" in s for s in cur.sqls)

    def test_account_admin_is_unfiltered_and_gets_external_spend(self):
        cur = _FakeCursor(_happy_routes())
        out = _run_page(cur, allowed=None)
        assert not any("workspace_id = ANY" in s for s in cur.sqls)
        assert out["external_model_spend"][0]["provider"] == "OpenAI"

    def test_requested_workspace_is_intersected_with_scope(self):
        cur = _FakeCursor(_happy_routes())
        _run_page(cur, allowed=SCOPED, workspace_id="ws1")
        reads = self._scoped_reads(cur)
        assert reads and all(p[-1] == ["ws1"] for _, p in reads)

    def test_requested_workspace_outside_scope_returns_empty_without_db(self):
        from backend.services import billing_service as b

        @contextmanager
        def _boom():
            raise AssertionError("must not touch Lakebase")
            yield  # pragma: no cover

        with patch.object(b.DatabasePool, "get_connection", _boom), \
             patch.object(b, "maybe_refresh_async", lambda *a, **k: None), \
             patch.object(b, "get_current_workspace_id", lambda: "ws-home"):
            out = b.get_all_page_data(days=30, workspace_id="ws-other", allowed_workspace_ids=SCOPED)
        assert out["workspaces"] == [] and out["summary"]["total_cost_usd"] == 0.0

    def test_empty_scope_short_circuits_without_db(self):
        from backend.services import billing_service as b

        @contextmanager
        def _boom():
            raise AssertionError("must not touch Lakebase")
            yield  # pragma: no cover

        with patch.object(b.DatabasePool, "get_connection", _boom), \
             patch.object(b, "maybe_refresh_async", lambda *a, **k: None), \
             patch.object(b, "get_current_workspace_id", lambda: "ws-home"):
            out = b.get_all_page_data(days=30, allowed_workspace_ids=[])
        assert out["summary"] == {"total_cost_usd": 0.0, "total_dbus": 0.0, "endpoint_count": 0}
        assert out["ai_products"] == [] and out["ai_users"]["users"] == [] and out["external_model_spend"] == []


class TestMissingGatewayTables:
    """Optional gateway tables may not be synced yet. A missing one must empty only its own
    block, roll back only its SAVEPOINT, and leave the rest of the page-data read intact."""

    def test_missing_ai_user_table_empties_only_the_user_block(self):
        cur = _FakeCursor(_happy_routes(), fail=["FROM billing_ai_user_daily"])
        out = _run_page(cur, allowed=None)
        assert out["ai_users"]["users"] == [] and out["ai_users"]["attributed_usd"] == 0.0
        # the rest of the page still populated
        assert out["ai_products"] and out["by_sku"] and out["cost_by_service"]
        assert "ROLLBACK TO SAVEPOINT sp_ai_users" in cur.sqls
        # the transaction kept going: cache meta read happened after the failures
        assert any("billing_cache_meta" in s for s in cur.sqls)

    def test_missing_service_map_empties_service_blocks_only(self):
        cur = _FakeCursor(_happy_routes(), fail=["uag_endpoint_service_map"])
        out = _run_page(cur, allowed=None)
        assert out["cost_by_service"] == [] and out["cost_by_user_service"] == []
        assert out["by_sku"] and out["ai_products"]
        assert "SAVEPOINT sp_gw_svc" in cur.sqls and "ROLLBACK TO SAVEPOINT sp_gw_svc" in cur.sqls
        assert "ROLLBACK TO SAVEPOINT sp_gw_usvc" in cur.sqls

    def test_service_rows_returned_when_map_present(self):
        cur = _FakeCursor(_happy_routes())
        out = _run_page(cur, allowed=None)
        assert out["cost_by_service"][0]["service_name"] == "system.ai.claude-opus-4-8"
        assert "RELEASE SAVEPOINT sp_gw_svc" in cur.sqls
        assert "ROLLBACK TO SAVEPOINT sp_gw_svc" not in cur.sqls

    def test_missing_external_spend_table_is_tolerated(self):
        out = _run_page(_FakeCursor(_happy_routes(), fail=["FROM billing_external_model_spend"]), allowed=None)
        assert out["external_model_spend"] == []
        assert out["summary"]["total_cost_usd"] == 40.25


class TestStandaloneReads:
    def test_get_cost_by_user_is_scoped_and_returns_list(self):
        from backend.services import billing_service as b
        with patch.object(b, "execute_query", return_value=[{"user_identity": "a", "total_cost_usd": 1}]) as eq:
            out = b.get_cost_by_user(30, allowed_workspace_ids=SCOPED)
        assert out == [{"user_identity": "a", "total_cost_usd": 1}]
        sql, params = eq.call_args[0]
        assert "FROM billing_gateway_cost_daily" in sql and "workspace_id = ANY(%s)" in sql
        assert params == (30, SCOPED)

    def test_get_cost_by_user_missing_table_returns_empty(self):
        from backend.services import billing_service as b
        with patch.object(b, "execute_query", side_effect=Exception("relation does not exist")):
            assert b.get_cost_by_user(30) == []

    def test_get_cost_by_user_empty_scope_returns_empty_without_query(self):
        from backend.services import billing_service as b
        with patch.object(b, "execute_query", side_effect=AssertionError("no query")):
            assert b.get_cost_by_user(30, allowed_workspace_ids=[]) == []

    def test_get_available_workspaces_missing_table_returns_empty(self):
        from backend.services import billing_service as b
        with patch.object(b, "execute_query", side_effect=Exception("missing")), \
             patch.object(b, "maybe_refresh_async", lambda *a, **k: None):
            assert b.get_available_workspaces(30) == []

    def test_get_available_workspaces_scoped_passes_list(self):
        from backend.services import billing_service as b
        with patch.object(b, "execute_query", return_value=[]) as eq, \
             patch.object(b, "maybe_refresh_async", lambda *a, **k: None):
            b.get_available_workspaces(30, allowed_workspace_ids=SCOPED)
        sql, params = eq.call_args[0]
        assert "FROM billing_gateway_cost_daily" in sql and params == (30, SCOPED)

    def test_multi_select_is_intersected_with_allow_list_for_v1_summary(self):
        """Legacy /serving/summary takes a multi-select; it must never widen the caller's scope."""
        from backend.services import billing_service as b
        with patch.object(b, "execute_query", return_value=[]) as eq, \
             patch.object(b, "maybe_refresh_async", lambda *a, **k: None):
            b.get_serving_cost_summary(30, workspace_id=["ws1", "ws9"], allowed_workspace_ids=["ws1"])
        _, params = eq.call_args[0]
        assert params == (30, ["ws1"])

    def test_multi_select_with_no_overlap_returns_zero_summary(self):
        from backend.services import billing_service as b
        with patch.object(b, "execute_query", side_effect=AssertionError("no query")), \
             patch.object(b, "maybe_refresh_async", lambda *a, **k: None):
            out = b.get_serving_cost_summary(30, workspace_id=["ws9"], allowed_workspace_ids=["ws1"])
        assert out["total_cost_usd"] == 0.0 and out["endpoint_count"] == 0


class TestCostByServiceSavepoint:
    """Kept as a focused regression: the service join must not abort the shared transaction."""

    def test_scoped_service_queries_filter_by_workspace(self):
        cur = _FakeCursor(_happy_routes())
        _run_page(cur, allowed=["ws1"])
        svc = [(s, p) for s, p in cur.log if "uag_endpoint_service_map" in s]
        assert len(svc) == 2
        for sql, params in svc:
            assert "u.workspace_id = ANY(%s)" in sql
            assert len(params) == 3 and params[2] == ["ws1"]  # (start, end, workspaces)


class TestExternalSpendDaily:
    def _routes(self):
        r = [x for x in _happy_routes() if x[0] not in ("to_regclass", "billing_external_model_spend")]
        return [("to_regclass", [{"ok": True}]),
                ("FROM billing_external_model_spend_daily", [{"provider": "OpenAI", "model": "gpt", "endpoint_name": "e",
                                                              "call_count": 3, "total_cost_usd": 1.5, "last_seen": "x"}])] + r

    def test_follows_the_range_and_the_scope(self):
        cur = _FakeCursor(self._routes())
        out = _run_page(cur, allowed=["ws1"], start_date="2026-11-01", end_date="2026-11-14")
        assert out["external_model_spend"][0]["total_cost_usd"] == 1.5     # scoped callers get it now
        sql, params = next((q, p) for q, p in cur.log if "FROM billing_external_model_spend_daily" in q)
        assert "usage_date BETWEEN %s AND %s" in sql and "workspace_id = ANY(%s)" in sql
        assert str(params[0]) == "2026-11-01" and params[-1] == ["ws1"]
        assert not any("FROM billing_external_model_spend " in q or q.endswith("FROM billing_external_model_spend")
                       for q in cur.sqls)


def test_overview_reads_each_big_table_once():
    cur = _FakeCursor(_happy_routes())
    out = _run_page(cur)
    prod = [q for q in cur.sqls if "FROM billing_product_daily" in q]
    assert len(prod) == 2 and not any("COUNT(DISTINCT" in q or "GROUPING SETS" in q for q in prod)
    assert sum("FROM billing_ai_user_daily" in q for q in cur.sqls) == 1
    assert [(p["product"], float(p["total_cost_usd"]), p["workspaces"]) for p in out["ai_products"]] == [
        ("MODEL_SERVING", 20.0, 1), ("VECTOR_SEARCH", 5.0, 1)]                              # by cost
    assert [(d["day"], d["product"], float(d["total_cost_usd"])) for d in out["ai_daily"]] == [
        ("2026-12-01", "MODEL_SERVING", 20.0), ("2026-12-02", "VECTOR_SEARCH", 5.0)]
    assert out["ai_users"]["attributed_usd"] == 14 and out["ai_users"]["user_count"] == 2
    assert [u["principal"] for u in out["ai_users"]["users"]] == ["alice@x", "bob@x"]
