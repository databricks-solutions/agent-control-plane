"""API routes for Admin access management — UC grants on AI resources.

All write endpoints require workspace-admin privileges (OBO auth).
Read endpoints require any authenticated user.
"""
from fastapi import APIRouter, Query, HTTPException, Depends
from pydantic import BaseModel
from typing import Dict, Any, List, Optional
from backend.services.access_service import (
    get_resource_permissions,
    grant_permission,
    revoke_permission,
    get_all_principals,
)
from backend.utils.auth import get_current_user, require_admin, UserInfo, _is_sp_fallback
from backend.utils.access_scope import get_allowed_workspace_ids

router = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(get_current_user)])


class GrantRequest(BaseModel):
    resource_type: str
    resource_name: str
    principal: str
    privileges: List[str]
    principal_type: str = "user"


class RevokeRequest(BaseModel):
    resource_type: str
    resource_name: str
    principal: str
    privileges: List[str]


@router.get("/permissions")
def list_permissions(
    resource_type: str = Query(
        ..., description="model_service, mcp_service, model_provider_service (Unity Gateway), "
                         "function, table, schema, catalog, or serving_endpoint (legacy)"),
    resource_name: str = Query(..., description="UC full name, or endpoint name for serving_endpoint"),
    user: UserInfo = Depends(get_current_user),
) -> List[Dict[str, Any]]:
    """Get permissions on a specific resource. UC kinds are read as the caller."""
    from backend.utils.access_scope import sees_deploy_workspace
    if not sees_deploy_workspace(get_allowed_workspace_ids(user)):
        return []
    token = "" if _is_sp_fallback(user) else (user.token or "")
    return get_resource_permissions(resource_type, resource_name, user_token=token)


# Unity Gateway service kinds only exist in grants_service; the legacy app-SP helpers
# (_grant_uc / _revoke_uc) don't know them.
_UG_SERVICE_KINDS = {"model_service", "mcp_service", "model_provider_service"}


def _as_user(resource_type: str, user: UserInfo) -> Optional[str]:
    """Token for grants_service, or None for the legacy app-SP path.

    UC securables are changed as the caller when there's a user token. Without one
    (no-OBO deployment; the route is admin-gated), Unity Gateway service kinds still
    go through grants_service — as the app SP ("") — since the legacy path can't
    handle them; other UC kinds keep the legacy path."""
    from backend.services.grants_service import UC_KINDS
    token = "" if _is_sp_fallback(user) else (user.token or "")
    if resource_type in UC_KINDS and token:
        return token
    if resource_type in _UG_SERVICE_KINDS:
        return ""
    return None


def _raise_if_failed(r: Dict[str, Any], action: str) -> None:
    if not r.get("ok"):
        raise HTTPException(status_code=400, detail=f"{action} failed: {r.get('error') or 'unknown error'}")


@router.post("/permissions/grant")
def grant(body: GrantRequest, user: UserInfo = Depends(require_admin)) -> Dict[str, Any]:
    """Grant permissions on a resource (admin only). UC securables are changed as
    the caller; serving endpoints as the app SP."""
    token = _as_user(body.resource_type, user)
    if token is not None:
        from backend.services import grants_service
        _raise_if_failed(grants_service.update_grants(
            body.resource_type, body.resource_name, body.principal, add=body.privileges, user_token=token), "Grant")
        return {"status": "ok", "message": f"Granted {body.privileges} to {body.principal}", "granted_by": user.username}
    ok = grant_permission(
        body.resource_type,
        body.resource_name,
        body.principal,
        body.privileges,
        body.principal_type,
    )
    if not ok:
        raise HTTPException(status_code=400, detail="Grant failed — check logs")
    return {"status": "ok", "message": f"Granted {body.privileges} to {body.principal}", "granted_by": user.username}


@router.post("/permissions/revoke")
def revoke(body: RevokeRequest, user: UserInfo = Depends(require_admin)) -> Dict[str, Any]:
    """Revoke permissions from a resource (admin only). UC securables are changed
    as the caller; serving endpoints as the app SP."""
    token = _as_user(body.resource_type, user)
    if token is not None:
        from backend.services import grants_service
        _raise_if_failed(grants_service.update_grants(
            body.resource_type, body.resource_name, body.principal, remove=body.privileges, user_token=token), "Revoke")
        return {"status": "ok", "message": f"Revoked {body.privileges} from {body.principal}", "revoked_by": user.username}
    ok = revoke_permission(
        body.resource_type,
        body.resource_name,
        body.principal,
        body.privileges,
    )
    if not ok:
        raise HTTPException(status_code=400, detail="Revoke failed — check logs")
    return {"status": "ok", "message": f"Revoked {body.privileges} from {body.principal}", "revoked_by": user.username}


@router.get("/search-principals")
def search_principals_route(
    q: str = Query(..., min_length=1, description="Search query"),
    type: Optional[str] = Query(None, description="user, group, service_principal"),
    limit: int = Query(20, le=100),
    user: UserInfo = Depends(get_current_user),
) -> List[Dict[str, Any]]:
    """Search for principals (users/groups/SPs) by name — for autocomplete."""
    from backend.utils.access_scope import sees_deploy_workspace
    from backend.services.access_service import search_principals
    if not sees_deploy_workspace(get_allowed_workspace_ids(user)):
        return []
    return search_principals(q, type, limit)


@router.get("/principals")
def list_principals(
    days: int = Query(default=30, ge=1, le=365),
    user: UserInfo = Depends(get_current_user),
) -> List[Dict[str, Any]]:
    """Get all principals with access to AI resources (serving endpoints + usage)."""
    # Account-wide principal inventory — not filterable by workspace.
    if get_allowed_workspace_ids(user) is not None:
        return []
    return get_all_principals(days=days)
