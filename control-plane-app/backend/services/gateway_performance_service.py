"""AI Gateway › Performance: latency / error trends, HTTP status codes and MCP health.

All three views follow the page's date range over the 30 days workflow 11 keeps in the
daily tables, bucketed by the page's grain. They are account-wide (no workspace column
in the source tables), so scoped callers get ``restricted``; before a daily table is
synced they say so (``available: False``) instead of showing zero traffic.

Percentiles are per day in the source tables; over a range they are the daily values
averaged weighted by requests (``percentile_method``), TTFB by streaming requests.
Queries go through ``gateway_insights_service`` helpers (``_try``, ``daily_synced``) so a
test patching that module's ``execute_query`` covers these too.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from backend.services import gateway_insights_service as gi

HISTORY_DAYS = gi.GATEWAY_DETAIL_DAYS  # 30: history of the uag_*_daily tables (workflow 11)

# HTTP status classes, in display order. error_rate counts every status >= 400.
STATUS_CLASSES: List[Dict[str, str]] = [
    {"key": "ok", "label": "2xx OK"},
    {"key": "bad_request", "label": "400 Bad request"},
    {"key": "auth", "label": "401 / 403 Auth"},
    {"key": "not_found", "label": "404 Not found"},
    {"key": "rate_limited", "label": "429 Rate limited"},
    {"key": "client_other", "label": "Other 4xx"},
    {"key": "server", "label": "5xx Server error"},
    {"key": "other", "label": "Other"},
]
CLASS_KEYS = [c["key"] for c in STATUS_CLASSES]

SERVICE_TYPES = ("MODEL_SERVICE", "MCP_SERVICE", "MODEL_PROVIDER_SERVICE")
OTHER_SERVICE_TYPE = "Other"  # rows with no service_type (e.g. endpoint traffic not tied to a UC service)


def status_class(code: Any) -> str:
    """The STATUS_CLASSES key for an HTTP status code (0 / unknown → ``other``)."""
    try:
        c = int(code)
    except (TypeError, ValueError):
        return "other"
    if 200 <= c <= 299:
        return "ok"
    if c == 400:
        return "bad_request"
    if c in (401, 403):
        return "auth"
    if c == 404:
        return "not_found"
    if c == 429:
        return "rate_limited"
    if 400 <= c <= 499:
        return "client_other"
    if 500 <= c <= 599:
        return "server"
    return "other"


def _is_error(code: Any) -> bool:
    try:
        return int(code) >= 400
    except (TypeError, ValueError):
        return False


def _ms(v: Any) -> Optional[int]:
    return int(round(float(v))) if v is not None else None


def _rate(part: Any, whole: Any) -> Optional[float]:
    return gi._pct(gi._int(part), gi._int(whole), 2)


def _window(start_date: Optional[str], end_date: Optional[str], grain: Optional[str]):
    from backend.utils.time_window import resolve_window, window_meta
    w = resolve_window(start_date, end_date, days=HISTORY_DAYS, grain=grain, max_days=HISTORY_DAYS)
    return w, window_meta(w, start_date, HISTORY_DAYS)


def _bucket(grain: str) -> str:
    from backend.utils.time_window import bucket_sql
    return f"({bucket_sql('usage_date', grain)})::TEXT"


def _unavailable(base: Dict[str, Any], table: str) -> Dict[str, Any]:
    return {**base, "available": False,
            "note": f"{table} isn't synced yet. It fills in after the next discovery run."}


def _failed(base: Dict[str, Any], what: str) -> Dict[str, Any]:
    """A query failed (``_try`` returned None): say so rather than show zero traffic."""
    return {**base, "available": False,
            "note": f"{what} couldn't be read just now. Reload in a moment; if it persists, check the app logs."}


# ── Latency / error trend ─────────────────────────────────────────────────────

def get_performance_trend(allowed_workspace_ids: Optional[List[str]] = None,
                          start_date: Optional[str] = None, end_date: Optional[str] = None,
                          grain: Optional[str] = "day", model: Optional[str] = None) -> Dict[str, Any]:
    """Requests, error / 429 rate and latency / TTFB p50 / p95 per bucket, for every model
    or one ``model``, from ``uag_model_performance_daily``; plus the top 15 models in the
    range for a picker."""
    w, window = _window(start_date, end_date, grain)
    base: Dict[str, Any] = {"available": True, "restricted": False, "window": window, "grain": w.grain,
                            "percentile_method": gi.PERCENTILE_METHOD, "model": model or None,
                            "models": [], "trend": []}
    if allowed_workspace_ids is not None:
        return {**base, "restricted": True}
    if not gi.daily_synced("uag_model_performance_daily"):
        return _unavailable(base, "Model performance history")
    params: Dict[str, Any] = {"lo": w.start, "hi": w.end}
    models = gi._try("""SELECT destination_model AS model, SUM(requests) AS requests
                        FROM uag_model_performance_daily WHERE usage_date BETWEEN %(lo)s AND %(hi)s
                        GROUP BY destination_model ORDER BY requests DESC LIMIT 15""",
                     params, "performance trend models") or []
    model_and = ""
    if model:
        model_and, params["model"] = "AND destination_model = %(model)s", model
    rows = gi._try(f"""SELECT {_bucket(w.grain)} AS period, SUM(requests) AS requests,
                              SUM(error_count) AS error_count, SUM(throttled_count) AS throttled_count,
                              {gi._wavg('p50_latency_ms', 'requests')} AS p50_latency_ms,
                              {gi._wavg('p95_latency_ms', 'requests')} AS p95_latency_ms,
                              {gi._wavg('p50_ttfb_ms', 'streaming_requests')} AS p50_ttfb_ms,
                              {gi._wavg('p95_ttfb_ms', 'streaming_requests')} AS p95_ttfb_ms
                       FROM uag_model_performance_daily
                       WHERE usage_date BETWEEN %(lo)s AND %(hi)s {model_and}
                       GROUP BY 1 ORDER BY 1""", params, "performance trend")
    if rows is None:
        return _failed(base, "Model performance history")
    base["models"] = [{"model": r.get("model"), "requests": gi._int(r.get("requests"))} for r in models]
    base["trend"] = [{
        "period": str(r.get("period")),
        "requests": gi._int(r.get("requests")),
        "error_rate": _rate(r.get("error_count"), r.get("requests")),
        "throttle_rate": _rate(r.get("throttled_count"), r.get("requests")),
        **{k: _ms(r.get(k)) for k in ("p50_latency_ms", "p95_latency_ms", "p50_ttfb_ms", "p95_ttfb_ms")},
    } for r in rows]
    return base


# ── HTTP status codes ─────────────────────────────────────────────────────────

def _empty_classes() -> Dict[str, int]:
    return {k: 0 for k in CLASS_KEYS}


def _rollup(rows: List[Dict[str, Any]], key: str) -> Dict[str, Dict[str, Any]]:
    """Group (key, status_code, requests) rows into {key: {requests, errors, by_class}}."""
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        k = r.get(key) or ""
        n = gi._int(r.get("requests"))
        g = out.setdefault(k, {"requests": 0, "errors": 0, "by_class": _empty_classes(), "_row": r})
        g["requests"] += n
        g["by_class"][status_class(r.get("status_code"))] += n
        if _is_error(r.get("status_code")):
            g["errors"] += n
    return out


def get_status_codes(allowed_workspace_ids: Optional[List[str]] = None,
                     start_date: Optional[str] = None, end_date: Optional[str] = None,
                     grain: Optional[str] = "day", service_type: Optional[str] = None) -> Dict[str, Any]:
    """Requests by HTTP status class over time and by service type / model / service, and
    every status code's share, from ``uag_status_code_daily``. ``service_type`` narrows
    to one type (``Other`` = rows without one)."""
    w, window = _window(start_date, end_date, grain)
    st = service_type if service_type in SERVICE_TYPES or service_type == OTHER_SERVICE_TYPE else None
    base: Dict[str, Any] = {
        "available": True, "restricted": False, "window": window, "grain": w.grain, "service_type": st,
        "classes": STATUS_CLASSES, "totals": {"requests": 0, "errors": 0, "error_rate": None,
                                              "by_class": _empty_classes()},
        "trend": [], "by_service_type": [], "by_model": [], "by_service": [], "top_codes": []}
    if allowed_workspace_ids is not None:
        return {**base, "restricted": True}
    if not gi.daily_synced("uag_status_code_daily"):
        return _unavailable(base, "Status-code history")
    params: Dict[str, Any] = {"lo": w.start, "hi": w.end}
    where = "usage_date BETWEEN %(lo)s AND %(hi)s"
    if st:
        params["st"] = "" if st == OTHER_SERVICE_TYPE else st
        where += " AND service_type = %(st)s"

    trend_rows = gi._try(f"""SELECT {_bucket(w.grain)} AS period, status_code, SUM(requests) AS requests
                             FROM uag_status_code_daily WHERE {where}
                             GROUP BY 1, 2 ORDER BY 1""", params, "status codes trend")
    type_rows = gi._try(f"""SELECT service_type, status_code, SUM(requests) AS requests
                            FROM uag_status_code_daily WHERE {where}
                            GROUP BY 1, 2""", params, "status codes by service type")
    model_rows = gi._try(f"""SELECT destination_model AS model, status_code, SUM(requests) AS requests
                             FROM uag_status_code_daily WHERE {where} AND destination_model <> ''
                             GROUP BY 1, 2""", params, "status codes by model")
    service_rows = gi._try(f"""SELECT service_name, service_type, status_code, SUM(requests) AS requests
                               FROM uag_status_code_daily WHERE {where} AND service_name <> ''
                               GROUP BY 1, 2, 3""", params, "status codes by service")
    if trend_rows is None or type_rows is None or model_rows is None or service_rows is None:
        return _failed(base, "Status-code history")   # never mix real and zero figures on one card
    # A service's type: the one carrying most of its requests (one service can appear under
    # several, e.g. '' for some rows), so the type chip doesn't depend on row order.
    type_req: Dict[str, Dict[str, int]] = {}
    for r in service_rows:
        t = type_req.setdefault(r.get("service_name") or "", {})
        t[r.get("service_type") or ""] = t.get(r.get("service_type") or "", 0) + gi._int(r.get("requests"))
    svc_type = {s: max(t.items(), key=lambda kv: (kv[1], kv[0]))[0] for s, t in type_req.items()}

    # Trend: one row per bucket with a count per class.
    trend: Dict[str, Dict[str, Any]] = {}
    for r in trend_rows:
        p = str(r.get("period"))
        t = trend.setdefault(p, {"period": p, **_empty_classes()})
        t[status_class(r.get("status_code"))] += gi._int(r.get("requests"))
    base["trend"] = [trend[p] for p in sorted(trend)]

    # Totals and every code's share come from the service-type rows (they cover every row).
    codes: Dict[int, int] = {}
    totals = base["totals"]
    for r in type_rows:
        n = gi._int(r.get("requests"))
        try:
            code = int(r.get("status_code"))
        except (TypeError, ValueError):
            code = 0
        codes[code] = codes.get(code, 0) + n
        totals["requests"] += n
        totals["by_class"][status_class(code)] += n
        if code >= 400:
            totals["errors"] += n
    totals["error_rate"] = gi._pct(totals["errors"], totals["requests"], 2)
    base["top_codes"] = [{"status_code": c, "requests": n, "share": gi._pct(n, totals["requests"], 2)}
                         for c, n in sorted(codes.items(), key=lambda kv: -kv[1])]

    def _rows(groups: Dict[str, Dict[str, Any]], name: str, limit: Optional[int] = None,
              extra=None) -> List[Dict[str, Any]]:
        out = [{name: k, "requests": g["requests"], "error_rate": gi._pct(g["errors"], g["requests"], 2),
                "by_class": g["by_class"], **(extra(g["_row"]) if extra else {})}
               for k, g in groups.items()]
        out.sort(key=lambda x: -x["requests"])
        return out[:limit] if limit else out

    by_type = _rollup(type_rows, "service_type")
    if "" in by_type:   # no service_type → "Other"
        other = by_type.pop("")
        by_type[OTHER_SERVICE_TYPE] = other
    base["by_service_type"] = _rows(by_type, "service_type")
    base["by_model"] = _rows(_rollup(model_rows, "model"), "model", 200)
    base["by_service"] = _rows(_rollup(service_rows, "service_name"), "service_name", 200,
                               lambda r: {"service_type": svc_type.get(r.get("service_name") or "") or OTHER_SERVICE_TYPE})
    return base


# ── MCP health ────────────────────────────────────────────────────────────────

def get_mcp_health(allowed_workspace_ids: Optional[List[str]] = None,
                   start_date: Optional[str] = None, end_date: Optional[str] = None,
                   grain: Optional[str] = "day") -> Dict[str, Any]:
    """MCP services over the range from ``uag_service_usage_daily`` (service_type
    MCP_SERVICE): requests, error / 429 rate, latency p50 / p95, last seen, the top
    failing status codes per service (``uag_status_code_daily``), and trends overall and
    for the top 5 services."""
    w, window = _window(start_date, end_date, grain)
    base: Dict[str, Any] = {
        "available": True, "restricted": False, "window": window, "grain": w.grain,
        "percentile_method": gi.PERCENTILE_METHOD,
        "kpis": {"services": 0, "requests": 0, "error_rate": None, "throttle_rate": None,
                 "p50_latency_ms": None, "p95_latency_ms": None},
        "services": [], "trend": [], "service_trend": []}
    if allowed_workspace_ids is not None:
        return {**base, "restricted": True}
    if not gi.daily_synced("uag_service_usage_daily"):
        return _unavailable(base, "Service usage history")
    params: Dict[str, Any] = {"lo": w.start, "hi": w.end}
    where = "usage_date BETWEEN %(lo)s AND %(hi)s AND service_type = 'MCP_SERVICE'"
    p50, p95 = gi._wavg("p50_latency_ms", "request_count"), gi._wavg("p95_latency_ms", "request_count")

    services = gi._try(f"""SELECT service_name, SUM(request_count) AS requests, SUM(error_count) AS error_count,
                                  SUM(throttled_count) AS throttled_count, {p50} AS p50_latency_ms,
                                  {p95} AS p95_latency_ms, MAX(max_event_time) AS last_seen
                           FROM uag_service_usage_daily WHERE {where}
                           GROUP BY service_name ORDER BY requests DESC""", params, "mcp health services")
    kpi_rows = gi._try(f"""SELECT COUNT(DISTINCT service_name) AS services, SUM(request_count) AS requests,
                                  SUM(error_count) AS error_count, SUM(throttled_count) AS throttled_count,
                                  {p50} AS p50_latency_ms, {p95} AS p95_latency_ms
                           FROM uag_service_usage_daily WHERE {where}""", params, "mcp health kpis")
    if services is None or kpi_rows is None:
        return _failed(base, "MCP service history")
    k = (kpi_rows or [{}])[0]
    base["kpis"] = {"services": gi._int(k.get("services")), "requests": gi._int(k.get("requests")),
                    "error_rate": _rate(k.get("error_count"), k.get("requests")),
                    "throttle_rate": _rate(k.get("throttled_count"), k.get("requests")),
                    "p50_latency_ms": _ms(k.get("p50_latency_ms")), "p95_latency_ms": _ms(k.get("p95_latency_ms"))}

    # Top failing codes per service; optional (status table may not be synced yet). When
    # unavailable, top_errors is None (not []) so the UI doesn't claim "no error responses".
    errors: Dict[str, List[Dict[str, int]]] = {}
    err_rows = (gi._try("""SELECT service_name, status_code, SUM(requests) AS requests
                           FROM uag_status_code_daily
                           WHERE usage_date BETWEEN %(lo)s AND %(hi)s AND service_type = 'MCP_SERVICE'
                             AND status_code >= 400
                           GROUP BY service_name, status_code ORDER BY requests DESC""",
                        params, "mcp health errors")
                if gi.daily_synced("uag_status_code_daily") else None)
    base["top_errors_available"] = err_rows is not None
    for r in err_rows or []:
        lst = errors.setdefault(r.get("service_name") or "", [])
        if len(lst) < 3:
            lst.append({"status_code": gi._int(r.get("status_code")), "requests": gi._int(r.get("requests"))})

    base["services"] = [{
        "service_name": r.get("service_name"),
        "requests": gi._int(r.get("requests")),
        "error_count": gi._int(r.get("error_count")),
        "error_rate": _rate(r.get("error_count"), r.get("requests")),
        "throttled_count": gi._int(r.get("throttled_count")),
        "p50_latency_ms": _ms(r.get("p50_latency_ms")),
        "p95_latency_ms": _ms(r.get("p95_latency_ms")),
        "last_seen": str(r["last_seen"]) if r.get("last_seen") else None,
        "top_errors": errors.get(r.get("service_name") or "", []) if err_rows is not None else None,
    } for r in services]

    bucket = _bucket(w.grain)
    base["trend"] = [{
        "period": str(r.get("period")), "requests": gi._int(r.get("requests")),
        "error_rate": _rate(r.get("error_count"), r.get("requests")), "p95_latency_ms": _ms(r.get("p95_latency_ms")),
    } for r in gi._try(f"""SELECT {bucket} AS period, SUM(request_count) AS requests,
                                  SUM(error_count) AS error_count, {p95} AS p95_latency_ms
                           FROM uag_service_usage_daily WHERE {where}
                           GROUP BY 1 ORDER BY 1""", params, "mcp health trend") or []]

    top = [s["service_name"] for s in base["services"][:5] if s["service_name"]]
    if top:
        base["service_trend"] = [{
            "period": str(r.get("period")), "service_name": r.get("service_name"),
            "requests": gi._int(r.get("requests")),
            "error_rate": _rate(r.get("error_count"), r.get("requests")),
            "p95_latency_ms": _ms(r.get("p95_latency_ms")),
        } for r in gi._try(f"""SELECT {bucket} AS period, service_name, SUM(request_count) AS requests,
                                      SUM(error_count) AS error_count, {p95} AS p95_latency_ms
                               FROM uag_service_usage_daily WHERE {where} AND service_name = ANY(%(top)s)
                               GROUP BY 1, 2 ORDER BY 1, 2""", {**params, "top": top},
                           "mcp health service trend") or []]
    return base
