"""Service for agent operations."""
from typing import List, Optional, Dict, Any
from backend.database import execute_query, execute_one, execute_update
from backend.models.agent import AgentOut, AgentListOut, AgentUpdate
from backend.utils.access_scope import sees_deploy_workspace, workspace_is_allowed
import json


def get_all_agents(
    active_only: bool = False,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[AgentListOut]:
    """Get all agents from the local registry (deploy workspace)."""
    if allowed_workspace_ids is not None and not sees_deploy_workspace(allowed_workspace_ids):
        return []
    query = "SELECT agent_id, name, type, endpoint_type, endpoint_status, app_url, is_active FROM agent_registry"
    if active_only:
        query += " WHERE is_active = TRUE"
    query += " ORDER BY name"
    
    results = execute_query(query)
    return [AgentListOut(**dict(row)) for row in results]


def get_all_agents_full(
    active_only: bool = False,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Get all agents with full detail (tags, config, description, etc.)."""
    if allowed_workspace_ids is not None and not sees_deploy_workspace(allowed_workspace_ids):
        return []
    query = """
        SELECT agent_id, name, type, description, endpoint_name, endpoint_type,
               endpoint_status, app_id, app_url, version, created_at, updated_at,
               created_by, tags, config, is_active
        FROM agent_registry
    """
    if active_only:
        query += " WHERE is_active = TRUE"
    query += " ORDER BY name"

    results = execute_query(query)
    agents = []
    for row in results:
        d = dict(row)
        if d.get('tags') and isinstance(d['tags'], str):
            d['tags'] = json.loads(d['tags'])
        if d.get('config') and isinstance(d['config'], str):
            d['config'] = json.loads(d['config'])
        agents.append(d)
    return agents


def get_agent_by_id(
    agent_id: str,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Optional[AgentOut]:
    """Get a single agent by ID — checks agent_registry first, then discovered_agents."""
    query = """
        SELECT agent_id, name, type, description, endpoint_name, endpoint_type,
               endpoint_status, app_id, app_url, version, created_at, updated_at,
               created_by, tags, config, is_active
        FROM agent_registry
        WHERE agent_id = %s
    """
    result = execute_one(query, (agent_id,))
    if result:
        if allowed_workspace_ids is not None and not sees_deploy_workspace(allowed_workspace_ids):
            return None
        agent_dict = dict(result)
        if agent_dict.get('tags') and isinstance(agent_dict['tags'], str):
            agent_dict['tags'] = json.loads(agent_dict['tags'])
        if agent_dict.get('config') and isinstance(agent_dict['config'], str):
            agent_dict['config'] = json.loads(agent_dict['config'])
        return AgentOut(**agent_dict)

    # Fall back to discovered_agents (auto-discovered, not manually registered)
    discovered = execute_one(
        "SELECT * FROM discovered_agents WHERE agent_id = %s", (agent_id,)
    )
    if discovered:
        d = dict(discovered)
        if not workspace_is_allowed(d.get("workspace_id"), allowed_workspace_ids):
            return None
        if d.get('config') and isinstance(d['config'], str):
            d['config'] = json.loads(d['config'])
        return AgentOut(
            agent_id=d['agent_id'],
            name=d.get('name', ''),
            type=d.get('type', ''),
            description=d.get('description'),
            endpoint_name=d.get('endpoint_name'),
            endpoint_type=None,
            endpoint_status=d.get('endpoint_status'),
            app_id=None,
            app_url=None,
            version=None,
            created_at=d.get('last_synced'),
            updated_at=d.get('last_synced'),
            created_by=d.get('creator'),
            tags={},
            config=d.get('config'),
            is_active=True,
        )
    return None


def update_agent(agent_id: str, update_data: AgentUpdate) -> bool:
    """Update an agent."""
    updates = []
    params = []
    
    if update_data.name is not None:
        updates.append("name = %s")
        params.append(update_data.name)
    if update_data.description is not None:
        updates.append("description = %s")
        params.append(update_data.description)
    if update_data.endpoint_status is not None:
        updates.append("endpoint_status = %s")
        params.append(update_data.endpoint_status)
    if update_data.is_active is not None:
        updates.append("is_active = %s")
        params.append(update_data.is_active)
    if update_data.tags is not None:
        updates.append("tags = %s::jsonb")
        params.append(json.dumps(update_data.tags))
    if update_data.config is not None:
        updates.append("config = %s::jsonb")
        params.append(json.dumps(update_data.config))
    
    if not updates:
        return False
    
    updates.append("updated_at = CURRENT_TIMESTAMP")
    params.append(agent_id)
    
    query = f"""
        UPDATE agent_registry
        SET {', '.join(updates)}
        WHERE agent_id = %s
    """
    
    rowcount = execute_update(query, tuple(params))
    return rowcount > 0


# uag_usage_daily_fact keeps 30 days; a longer window can't be answered from it.
_METRIC_WINDOW_MAX_DAYS = 30
# uag_service_usage (the only source of latency) is a 7-day rollup.
_LATENCY_WINDOW_DAYS = 7


def get_agent_metrics(
    agent_id: str,
    hours: int = 24,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Unity Gateway metrics for an agent, read through its serving endpoint.

    An agent is "on Unity Gateway" when its serving endpoint (in the agent's own
    workspace) maps to a UC service via ``uag_endpoint_service_map``. Only then are
    numbers returned; an endpoint with no mapping gets ``on_unity_gateway=False``
    and no metrics (the UI points the user to Unity Gateway > Legacy instead).

    Scoping: the chain endpoint name -> endpoint_id is workspace-scoped through
    ``serving_endpoints_inventory`` (endpoint names repeat across workspaces; ids don't).
      - requests / errors / tokens: ``uag_usage_daily_fact`` filtered to the agent's
        workspace and service. That fact carries ``workspace_id``; ``uag_service_usage``
        does not.
      - p50 / p95 latency: ``uag_service_usage``, only when the service's recent traffic
        comes from this workspace alone. Otherwise None rather than a cross-workspace blend.
    Tables are day-grain, so the window is ``hours`` rounded up to whole days (max 30).
    A metric with no trustworthy source is None (rendered "—"), never a fake 0.
    """
    agent = get_agent_by_id(agent_id, allowed_workspace_ids=allowed_workspace_ids)
    if not agent:
        return {}
    days = min(_METRIC_WINDOW_MAX_DAYS, max(1, -(-hours // 24)))
    endpoint = getattr(agent, "endpoint_name", None)
    out: Dict[str, Any] = {
        "endpoint_name": endpoint, "workspace_id": None, "window_days": days,
        "on_unity_gateway": False, "service_name": None, "service_type": None,
        "request_count": None, "error_count": None, "error_rate": None,
        "input_tokens": None, "output_tokens": None,
        "p50_latency": None, "p95_latency": None, "latency_window_days": None,
    }
    if not endpoint:
        return out

    def _one(sql: str, params: tuple) -> Dict[str, Any]:
        try:
            row = execute_one(sql, params)
            return dict(row) if row else {}
        except Exception:
            return {}  # table not synced yet -> leave the metric as None

    # Agent's workspace: discovered agents carry it; registry agents live in the
    # deploy workspace.
    ws = _one("SELECT workspace_id FROM discovered_agents WHERE agent_id = %s", (agent_id,)).get("workspace_id")
    if not ws:
        try:
            from backend.services.billing_service import get_current_workspace_id
            ws = get_current_workspace_id()
        except Exception:
            ws = None
    ws = str(ws) if ws else None
    out["workspace_id"] = ws
    if not ws:
        return out

    endpoint_id = _one(
        """SELECT endpoint_id FROM serving_endpoints_inventory
           WHERE workspace_id = %s AND endpoint_name = %s AND endpoint_id IS NOT NULL
           LIMIT 1""",
        (ws, endpoint),
    ).get("endpoint_id")
    if not endpoint_id:
        return out
    mapped = _one(
        "SELECT service_name, service_type FROM uag_endpoint_service_map WHERE endpoint_id = %s",
        (str(endpoint_id),),
    )
    service = mapped.get("service_name")
    if not service:
        return out  # not routed through Unity Gateway
    out.update(on_unity_gateway=True, service_name=service, service_type=mapped.get("service_type"))

    # SUM over zero rows still returns one row (NULLs): an empty dict means the table
    # itself was unreadable, which must stay None rather than read as zero traffic.
    usage = _one(
        """SELECT SUM(request_count) AS req, SUM(error_count) AS err,
                  SUM(input_tokens) AS inp, SUM(output_tokens) AS outp
           FROM uag_usage_daily_fact
           WHERE workspace_id = %s AND service_name = %s AND usage_date >= CURRENT_DATE - %s""",
        (ws, service, days),
    )
    if usage:
        req = int(usage.get("req") or 0)
        err = int(usage.get("err") or 0)
        out.update(
            request_count=req,
            error_count=err,
            error_rate=round(err * 100.0 / req, 2) if req else None,
            input_tokens=int(usage.get("inp") or 0),
            output_tokens=int(usage.get("outp") or 0),
        )

    # Latency is only trustworthy when this workspace is the service's only recent
    # traffic source. (0 rows or an unreadable table = unknown, so no latency.)
    owner = _one(
        """SELECT COUNT(DISTINCT workspace_id) AS n, MIN(workspace_id) AS w
           FROM uag_usage_daily_fact
           WHERE service_name = %s AND usage_date >= CURRENT_DATE - %s AND request_count > 0""",
        (service, days),
    )
    if owner and int(owner.get("n") or 0) == 1 and str(owner.get("w")) == ws:
        lat = _one(
            "SELECT p50_latency_ms, p95_latency_ms FROM uag_service_usage WHERE service_name = %s",
            (service,),
        )
        if lat.get("p95_latency_ms"):
            out["p50_latency"] = float(lat.get("p50_latency_ms") or 0) or None
            out["p95_latency"] = float(lat["p95_latency_ms"])
            out["latency_window_days"] = _LATENCY_WINDOW_DAYS
    return out
