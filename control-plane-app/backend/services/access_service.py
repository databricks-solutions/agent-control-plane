"""Service for UC-based access management — read/write grants on AI resources.

Uses WorkspaceClient to interact with the UC Grants API for:
  • Serving endpoints (CAN_QUERY, CAN_MANAGE)
  • UC functions (EXECUTE, ALL_PRIVILEGES)
  • Models (SELECT, ALL_PRIVILEGES)
"""
from __future__ import annotations

import re
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from backend.config import _get_workspace_client

import logging

logger = logging.getLogger(__name__)

# UUID pattern for service principal application IDs
_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE
)
# Numeric ID (also common for service principals)
_NUMERIC_ID_RE = re.compile(r"^\d{10,}$")


def _classify_principal_type(name: str) -> str:
    """Infer principal type from name pattern.

    - Contains '@'           → user  (email address)
    - UUID or long numeric   → service_principal  (application/object ID)
    - Everything else        → group  (e.g. 'account users', 'admins')
    """
    if not name:
        return "unknown"
    if "@" in name:
        return "user"
    if _UUID_RE.match(name) or _NUMERIC_ID_RE.match(name):
        return "service_principal"
    return "group"


# =====================================================================
# Helpers
# =====================================================================

def _is_system_endpoint(name: str) -> bool:
    """Return True for FMAPI / system endpoints that don't support permissions."""
    return name.startswith("databricks-")


def _list_serving_endpoint_permissions(endpoint_name: str) -> List[Dict[str, Any]]:
    """Get permissions on a serving endpoint."""
    if _is_system_endpoint(endpoint_name):
        return []
    w = _get_workspace_client()
    if not w:
        return []
    try:
        perms = w.serving_endpoints.get_permissions(serving_endpoint_id=endpoint_name)
        result = []
        for acl in (perms.access_control_list or []):
            principal = ""
            principal_type = ""
            if acl.user_name:
                principal = acl.user_name
                principal_type = "user"
            elif acl.group_name:
                principal = acl.group_name
                principal_type = "group"
            elif acl.service_principal_name:
                principal = acl.service_principal_name
                principal_type = "service_principal"

            for perm in (acl.all_permissions or []):
                result.append({
                    "principal": principal,
                    "principal_type": principal_type,
                    "permission": perm.permission_level.value if perm.permission_level else "",
                    "inherited": bool(perm.inherited),
                    "inherited_from": (
                        perm.inherited_from_object[0].value
                        if perm.inherited_from_object
                        else None
                    ) if perm.inherited else None,
                })
        return result
    except Exception as exc:
        logger.warning("Could not get endpoint permissions for %s: %s", endpoint_name, exc)
        return []


def _set_serving_endpoint_permissions(
    endpoint_name: str,
    principal: str,
    permission_level: str,
    principal_type: str = "user",
) -> bool:
    """Grant a permission on a serving endpoint."""
    w = _get_workspace_client()
    if not w:
        return False
    try:
        from databricks.sdk.service.serving import ServingEndpointAccessControlRequest

        acr = ServingEndpointAccessControlRequest(
            permission_level=permission_level,
        )
        if principal_type == "user":
            acr.user_name = principal
        elif principal_type == "group":
            acr.group_name = principal
        elif principal_type == "service_principal":
            acr.service_principal_name = principal

        w.serving_endpoints.set_permissions(
            serving_endpoint_id=endpoint_name,
            access_control_list=[acr],
        )
        return True
    except Exception as exc:
        logger.warning("Could not set permissions on %s: %s", endpoint_name, exc)
        return False


def _list_uc_grants_rest(securable_type: str, full_name: str) -> List[Dict[str, Any]]:
    """Get UC grants via REST API (needed for 'function' type which SDK doesn't support)."""
    from backend.config import get_databricks_host, get_databricks_headers
    import httpx

    base = get_databricks_host()
    if not base:
        return []
    try:
        resp = httpx.get(
            f"{base}/api/2.1/unity-catalog/permissions/{securable_type}/{full_name}",
            headers=get_databricks_headers(),
            timeout=30.0,
        )
        resp.raise_for_status()
        data = resp.json()
        result = []
        for g in (data.get("privilege_assignments") or []):
            for p in (g.get("privileges") or []):
                priv = p.get("privilege", str(p)) if isinstance(p, dict) else str(p)
                result.append({
                    "principal": g.get("principal", ""),
                    "privilege": priv,
                    "inherited": False,
                })
        return result
    except Exception as exc:
        logger.warning("REST UC grants GET failed for %s/%s: %s", securable_type, full_name, exc)
        return []


def _list_uc_grants(securable_type: str, full_name: str) -> List[Dict[str, Any]]:
    """Get UC grants on a securable (table, function, etc.)."""
    # The SDK doesn't support SecurableType.FUNCTION — use REST API directly
    if securable_type.lower() == "function":
        return _list_uc_grants_rest(securable_type, full_name)

    w = _get_workspace_client()
    if not w:
        return []
    try:
        from databricks.sdk.service.catalog import SecurableType

        type_map = {
            "table": SecurableType.TABLE,
            "schema": SecurableType.SCHEMA,
            "catalog": SecurableType.CATALOG,
            "volume": SecurableType.VOLUME,
            "registered_model": SecurableType.REGISTERED_MODEL,
        }
        st = type_map.get(securable_type.lower())
        if not st:
            return []

        grants = w.grants.get(securable_type=st, full_name=full_name)
        result = []
        for g in (grants.privilege_assignments or []):
            for p in (g.privileges or []):
                result.append({
                    "principal": g.principal,
                    "privilege": p.privilege.value if hasattr(p, "privilege") and p.privilege else str(p),
                    "inherited": False,
                })
        return result
    except Exception as exc:
        logger.warning("Could not get UC grants for %s: %s", full_name, exc)
        return []


def _mutate_uc_grants_rest(
    securable_type: str, full_name: str, principal: str,
    add: Optional[List[str]] = None, remove: Optional[List[str]] = None,
) -> bool:
    """Grant or revoke UC privileges via REST API (needed for 'function' type)."""
    from backend.config import get_databricks_host, get_databricks_headers
    import httpx

    base = get_databricks_host()
    if not base:
        return False
    change: Dict[str, Any] = {"principal": principal}
    if add:
        change["add"] = [p.upper() for p in add]
    if remove:
        change["remove"] = [p.upper() for p in remove]
    try:
        resp = httpx.patch(
            f"{base}/api/2.1/unity-catalog/permissions/{securable_type}/{full_name}",
            headers=get_databricks_headers(),
            json={"changes": [change]},
            timeout=30.0,
        )
        resp.raise_for_status()
        return True
    except httpx.HTTPStatusError as exc:
        body = exc.response.text
        logger.warning("REST UC grant/revoke failed for %s/%s: %s — %s", securable_type, full_name, exc, body)
        return False
    except Exception as exc:
        logger.warning("REST UC grant/revoke failed for %s/%s: %s", securable_type, full_name, exc)
        return False


def _grant_uc(securable_type: str, full_name: str, principal: str, privileges: List[str]) -> bool:
    """Grant UC privileges."""
    # The SDK doesn't support SecurableType.FUNCTION — use REST API directly
    if securable_type.lower() == "function":
        return _mutate_uc_grants_rest(securable_type, full_name, principal, add=privileges)

    w = _get_workspace_client()
    if not w:
        return False
    try:
        from databricks.sdk.service.catalog import SecurableType, PermissionsChange, Privilege

        type_map = {
            "table": SecurableType.TABLE,
            "schema": SecurableType.SCHEMA,
            "catalog": SecurableType.CATALOG,
            "volume": SecurableType.VOLUME,
            "registered_model": SecurableType.REGISTERED_MODEL,
        }
        st = type_map.get(securable_type.lower())
        if not st:
            return False

        priv_objs = []
        for p in privileges:
            try:
                priv_objs.append(Privilege(p))
            except Exception:
                priv_objs.append(Privilege(p.upper()))

        w.grants.update(
            securable_type=st,
            full_name=full_name,
            changes=[
                PermissionsChange(
                    add=priv_objs,
                    principal=principal,
                )
            ],
        )
        return True
    except Exception as exc:
        logger.warning("UC grant failed: %s", exc)
        return False


def _revoke_uc(securable_type: str, full_name: str, principal: str, privileges: List[str]) -> bool:
    """Revoke UC privileges."""
    # The SDK doesn't support SecurableType.FUNCTION — use REST API directly
    if securable_type.lower() == "function":
        return _mutate_uc_grants_rest(securable_type, full_name, principal, remove=privileges)

    w = _get_workspace_client()
    if not w:
        return False
    try:
        from databricks.sdk.service.catalog import SecurableType, PermissionsChange, Privilege

        type_map = {
            "table": SecurableType.TABLE,
            "schema": SecurableType.SCHEMA,
            "catalog": SecurableType.CATALOG,
            "volume": SecurableType.VOLUME,
            "registered_model": SecurableType.REGISTERED_MODEL,
        }
        st = type_map.get(securable_type.lower())
        if not st:
            return False

        priv_objs = []
        for p in privileges:
            try:
                priv_objs.append(Privilege(p))
            except Exception:
                priv_objs.append(Privilege(p.upper()))

        w.grants.update(
            securable_type=st,
            full_name=full_name,
            changes=[
                PermissionsChange(
                    remove=priv_objs,
                    principal=principal,
                )
            ],
        )
        return True
    except Exception as exc:
        logger.warning("UC revoke failed: %s", exc)
        return False


# =====================================================================
# Principal search cache (in-memory with TTL)
# =====================================================================
_principal_cache: Dict[Tuple[str, Optional[str]], Tuple[float, List[Dict[str, Any]]]] = {}
_PRINCIPAL_CACHE_TTL = 60  # seconds


def search_principals(
    query: str,
    principal_type: Optional[str] = None,
    limit: int = 20,
) -> List[Dict[str, Any]]:
    """Search for users, groups, and service principals via SCIM API (cached 60s)."""
    cache_key = (query, principal_type)
    cached = _principal_cache.get(cache_key)
    if cached and (time.time() - cached[0]) < _PRINCIPAL_CACHE_TTL:
        return cached[1][:limit]

    w = _get_workspace_client()
    if not w:
        return []

    results: List[Dict[str, Any]] = []
    try:
        types_to_search = (
            [principal_type] if principal_type else ["user", "group", "service_principal"]
        )

        for pt in types_to_search:
            if len(results) >= limit:
                break
            try:
                if pt == "user":
                    for u in w.users.list(filter=f'displayName co "{query}" or userName co "{query}"'):
                        results.append({
                            "display_name": u.display_name or "",
                            "id": u.id or "",
                            "type": "user",
                            "email": u.user_name or "",
                        })
                        if len(results) >= limit:
                            break
                elif pt == "group":
                    for g in w.groups.list(filter=f'displayName co "{query}"'):
                        results.append({
                            "display_name": g.display_name or "",
                            "id": g.id or "",
                            "type": "group",
                            "email": None,
                        })
                        if len(results) >= limit:
                            break
                elif pt == "service_principal":
                    for sp in w.service_principals.list(filter=f'displayName co "{query}"'):
                        results.append({
                            "display_name": sp.display_name or "",
                            "id": sp.id or "",
                            "type": "service_principal",
                            "email": None,
                            # UC grants and workspace ACLs address SPs by application id.
                            "application_id": sp.application_id or "",
                        })
                        if len(results) >= limit:
                            break
            except Exception as exc:
                logger.warning("Warning: Could not search %ss: %s", pt, exc)

    except Exception as exc:
        logger.warning("Warning: Principal search failed: %s", exc)

    results = results[:limit]
    _principal_cache[cache_key] = (time.time(), results)
    return results


def list_foundation_model_grants() -> Dict[str, Any]:
    """Get schema-level grants on system.ai (model grants fetched on-demand)."""
    schema_grants = _list_uc_grants("schema", "system.ai")
    return {"schema_grants": schema_grants, "model_grants": {}}


def get_uc_model_name(endpoint_name: str) -> str:
    """Resolve a serving endpoint name to its UC registered model name."""
    from backend.services import gateway_service

    endpoints = gateway_service.get_all_endpoints()
    for ep in endpoints:
        if ep.get("name") == endpoint_name:
            served = ep.get("served_entities") or []
            if served:
                entity_name = served[0].get("entity_name", "")
                if "system.ai" in entity_name:
                    return entity_name
            break

    # Fallback: derive from endpoint name
    base = endpoint_name.removeprefix("databricks-")
    return f"system.ai.{base}"


# =====================================================================
# PUBLIC API
# =====================================================================

def get_resource_permissions(
    resource_type: str,
    resource_name: str,
    user_token: str = "",
) -> List[Dict[str, Any]]:
    """Get permissions on a resource: a Unity Gateway service (model / MCP / provider),
    a UC securable, or (legacy) a serving endpoint.

    UC kinds are read through ``grants_service`` with the caller's token when given
    (the same path that changes them), so the list matches what can be edited.
    """
    from backend.services import grants_service
    if resource_type in grants_service.UC_KINDS:
        body = grants_service.get_grants(resource_type, resource_name, user_token)
        rows: List[Dict[str, Any]] = []
        for g in body.get("grants") or []:
            who = g.get("principal", "")
            ptype = _classify_principal_type(who)
            for priv in g.get("privileges") or []:
                rows.append({"principal": who, "principal_type": ptype,
                             "permission": str(priv), "inherited": False})
            # Access that comes from a catalog / schema grant still counts as access.
            for inh in g.get("inherited") or []:
                rows.append({"principal": who, "principal_type": ptype,
                             "permission": str(inh.get("privilege", "")), "inherited": True,
                             "inherited_from": inh.get("from", "")})
        return rows
    if resource_type == "serving_endpoint":
        return _list_serving_endpoint_permissions(resource_name)
    return _list_uc_grants(resource_type, resource_name)


def grant_permission(
    resource_type: str,
    resource_name: str,
    principal: str,
    privileges: List[str],
    principal_type: str = "user",
) -> bool:
    """Grant permissions on a resource."""
    if resource_type == "serving_endpoint":
        # For serving endpoints, use the first privilege as permission level
        level = privileges[0] if privileges else "CAN_QUERY"
        return _set_serving_endpoint_permissions(resource_name, principal, level, principal_type)
    else:
        return _grant_uc(resource_type, resource_name, principal, privileges)


def revoke_permission(
    resource_type: str,
    resource_name: str,
    principal: str,
    privileges: List[str],
) -> bool:
    """Revoke permissions on a resource."""
    if resource_type == "serving_endpoint":
        # For serving endpoints we can't selectively revoke — set to CAN_VIEW or remove entirely
        return False  # not supported via SDK easily
    else:
        return _revoke_uc(resource_type, resource_name, principal, privileges)



# Unity Gateway services whose UC grants are scanned for the RBAC matrix (busiest first).
_PRINCIPAL_SERVICE_LIMIT = 50
_UG_KIND_BY_SERVICE_TYPE = {
    "MODEL_SERVICE": "model_service",
    "MCP_SERVICE": "mcp_service",
    "MODEL_PROVIDER_SERVICE": "model_provider_service",
}


def _ug_service_targets(limit: int = _PRINCIPAL_SERVICE_LIMIT) -> List[Tuple[str, str]]:
    """(full_name, grants kind) for model / MCP / provider services, busiest first.

    Read from ``gateway_services_inventory`` (every UC service) ordered by
    ``uag_service_usage`` traffic. Empty when the tables aren't synced yet.
    """
    from backend.database import execute_query
    try:
        rows = execute_query(
            """SELECT i.full_name, i.service_type FROM gateway_services_inventory i
               LEFT JOIN uag_service_usage u ON u.service_name = i.full_name
               WHERE i.service_type IN ('MODEL_SERVICE', 'MCP_SERVICE', 'MODEL_PROVIDER_SERVICE')
               ORDER BY COALESCE(u.request_count, 0) DESC, i.full_name
               LIMIT %s""",
            (limit,),
        )
    except Exception as exc:
        logger.warning("Unity Gateway service list unavailable for principals: %s", exc)
        return []
    return [
        (r["full_name"], _UG_KIND_BY_SERVICE_TYPE[r["service_type"]])
        for r in rows
        if r.get("full_name") and r.get("service_type") in _UG_KIND_BY_SERVICE_TYPE
    ]


# Days the discovery job keeps in uag_requester_service_daily (workflow 11).
_REQUESTER_TABLE_DAYS = 90


def _ug_requesters_from_lakebase(days: int) -> Optional[List[Dict[str, Any]]]:
    """Requesters over ``days`` summed from ``uag_requester_service_daily`` (one row per
    day, requester and service, written by the discovery job). None when the table is
    missing or not synced yet, so the caller reads the system table instead."""
    from backend.database import execute_query
    if days > _REQUESTER_TABLE_DAYS:
        return None
    try:
        rows = execute_query(
            """SELECT requester,
                      COUNT(DISTINCT service_name) AS services_used,
                      SUM(requests)                AS request_count,
                      MAX(last_active)             AS last_active
               FROM uag_requester_service_daily
               WHERE usage_date >= CURRENT_DATE - %s
               GROUP BY requester""",
            (int(days),),
        )
        if not rows and not execute_query("SELECT 1 FROM uag_requester_service_daily LIMIT 1"):
            return None  # not synced yet (an empty window on a synced table is a real answer)
    except Exception as exc:
        logger.info("uag_requester_service_daily unavailable, reading system.ai_gateway.usage: %s", exc)
        return None
    for r in rows:
        la = r.get("last_active")
        r["last_active"] = la.isoformat() if hasattr(la, "isoformat") else (la or "")
    return rows


def _ug_requesters(days: int) -> List[Dict[str, Any]]:
    """Distinct requesters of Unity Gateway traffic (gateway-routed only), with how many
    services they used. From the job's daily table in Lakebase; a live
    ``system.ai_gateway.usage`` scan (~7 s) only when that table isn't there. [] on failure."""
    rows = _ug_requesters_from_lakebase(days)
    if rows is not None:
        return rows
    from backend.services.gateway_service import _execute_system_sql
    try:
        return _execute_system_sql(f"""
            SELECT requester,
                   COUNT(DISTINCT service_name) AS services_used,
                   COUNT(*) AS request_count,
                   MAX(event_time) AS last_active
            FROM system.ai_gateway.usage
            WHERE event_time >= date_sub(current_date(), {int(days)})
              AND requester IS NOT NULL
              AND service_name IS NOT NULL AND service_name != ''
            GROUP BY requester
        """)
    except Exception as exc:
        logger.warning("Could not query system.ai_gateway.usage for principals: %s", exc)
        return []


# Grants on the busiest services take one SHOW GRANTS each (~2 s, 50 of them), so they
# are read off the request path: at app start, then again in the background whenever a
# page finds them older than the TTL (that page still gets the previous read at once).
# Only the very first read after a start, if a page beats the warm-up, waits for it.
_GRANTS_TTL_S = 600
_GRANTS_WORKERS = 8
_grants_lock = threading.Lock()          # one read at a time
_grants_cache: Optional[Tuple[float, List[Tuple[str, str, Dict[str, Any]]]]] = None
# Requesters: from Lakebase (fast) or, before the first sync, a live scan, so cache briefly.
_REQUESTERS_TTL_S = 300
_requesters_cache: Dict[int, Tuple[float, List[Dict[str, Any]]]] = {}


def _read_service_grants() -> List[Tuple[str, str, Dict[str, Any]]]:
    """UC grants on the busiest Unity Gateway services, read concurrently as the app SP."""
    from concurrent.futures import ThreadPoolExecutor
    from backend.services import grants_service

    def _read(target: Tuple[str, str]) -> Tuple[str, str, Dict[str, Any]]:
        full_name, kind = target
        try:
            return full_name, kind, grants_service.get_grants(kind, full_name, "")
        except Exception as exc:
            logger.warning("Could not read grants for %s %s: %s", kind, full_name, exc)
            return full_name, kind, {}

    targets = _ug_service_targets()
    if not targets:
        return []
    with ThreadPoolExecutor(max_workers=_GRANTS_WORKERS) as pool:
        return list(pool.map(_read, targets))


def refresh_service_grants() -> List[Tuple[str, str, Dict[str, Any]]]:
    """Read the grants now and cache them. Concurrent callers wait for the read in
    progress instead of starting another."""
    global _grants_cache
    started = time.time()
    with _grants_lock:
        if _grants_cache and _grants_cache[0] >= started:
            return _grants_cache[1]  # another caller finished a read while we waited
        t0 = time.time()
        results = _read_service_grants()
        # An empty read (Lakebase not reachable yet, say) is not cached over a good one.
        if results or not _grants_cache:
            _grants_cache = (time.time(), results)
        logger.info("principals: grants for %d services read in %.1fs", len(results), time.time() - t0)
        return _grants_cache[1]


def _service_grants() -> List[Tuple[str, str, Dict[str, Any]]]:
    cached = _grants_cache
    if cached is None:
        return refresh_service_grants()
    ttl = _GRANTS_TTL_S if cached[1] else 60  # retry an empty read sooner
    if time.time() - cached[0] >= ttl and not _grants_lock.locked():
        threading.Thread(target=refresh_service_grants, daemon=True, name="principal-grants").start()
    return cached[1]


def prewarm_principal_grants() -> None:
    """Read the grants at app start, so the first Admin visit doesn't wait for them."""
    try:
        refresh_service_grants()
    except Exception as exc:
        logger.warning("principals: grants warm-up failed: %s", exc)


def _requesters(days: int) -> List[Dict[str, Any]]:
    cached = _requesters_cache.get(days)
    if cached and time.time() - cached[0] < _REQUESTERS_TTL_S:
        return cached[1]
    rows = _ug_requesters(days)
    _requesters_cache[days] = (time.time(), rows)
    return rows


def get_all_principals(days: int = 30) -> List[Dict[str, Any]]:
    """Principals with access to, or usage of, Unity Gateway resources.

    Combines two sources (both v3; legacy serving-endpoint ACLs are shown on the
    Agent Permissions card and the Legacy tab, not here):
      1. UC grants on Unity Gateway services (model / MCP / provider), read as the
         app SP through ``grants_service`` for the busiest services (kept warm, above).
      2. Distinct requesters of gateway-routed traffic over ``days``, account-wide
         across workspaces (the job's daily table; see ``_ug_requesters``).
    """
    principals: Dict[str, Dict[str, Any]] = {}

    def _entry(name: str) -> Dict[str, Any]:
        return principals.setdefault(name, {
            "principal": name,
            "principal_type": _classify_principal_type(name),
            "resources": [],
        })

    # 1. UC grants on Unity Gateway services.
    results = _service_grants()
    for full_name, kind, body in results:
        for g in body.get("grants") or []:
            name = g.get("principal") or ""
            if not name:
                continue
            for priv in g.get("privileges") or []:
                _entry(name)["resources"].append({
                    "resource_type": kind,
                    "resource_name": full_name,
                    "permission": str(priv),
                })
            # Inherited (catalog / schema) grants are access too — label them so.
            for inh in g.get("inherited") or []:
                _entry(name)["resources"].append({
                    "resource_type": kind,
                    "resource_name": full_name,
                    "permission": f"{inh.get('privilege', '')} (inherited from {inh.get('from', 'parent')})",
                    "inherited": True,
                })

    # 2. Requesters of gateway-routed traffic.
    for r in _requesters(days):
        name = r.get("requester", "")
        if not name:
            continue
        services_used = int(r.get("services_used") or 0)
        request_count = int(r.get("request_count") or 0)
        entry = _entry(name)
        entry["resources"].append({
            "resource_type": "usage",
            "resource_name": f"{services_used} service(s)",
            "permission": f"{request_count} requests",
        })
        entry["last_active"] = r.get("last_active", "")
        entry["request_count"] = request_count

    return list(principals.values())
