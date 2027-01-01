"""Install the Studio protocol around the feature routers shipped in this build."""

from __future__ import annotations

import asyncio
import importlib
import inspect
import json
import pkgutil
import re
import time
from functools import wraps
from types import ModuleType

from core.db import db_conn
from core.prod_auth_guard import (
    NO_STORE_HEADERS,
    AuthenticatedPrincipal,
    authenticate_request,
    recheck_command_access,
    record_immutable_usage,
    require_roles,
)
from core.prod_records import (
    CrossTenantAccessError,
    OptimisticLockError,
    RecordNotFoundError,
)
from core.prod_transaction import studio_command
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.routing import APIRoute, APIWebSocketRoute
from starlette.concurrency import run_in_threadpool

from api import routers

PREFIX = "/api/v2/rj_eleven"


def _command(endpoint, feature_id: str, method: str):
    """Keep record, child, event and billing writes on the same worker and connection."""

    @wraps(endpoint)
    def handle(**kwargs):
        principal = kwargs["principal"]
        request = kwargs.pop("studio_request")
        if method == "POST":
            key = kwargs.get("idempotency_key")
            if not key or not key.strip() or len(key) > 256:
                raise HTTPException(
                    422,
                    "A nonempty Idempotency-Key (up to 256 characters) is required",
                    headers=NO_STORE_HEADERS,
                )
        try:
            with studio_command(
                principal.tenant_id, principal.actor_id, feature_id, method
            ) as cmd:
                response = endpoint(**kwargs)
                if method in {"PUT", "PATCH"} and cmd.changed and not cmd.metered:
                    record_immutable_usage(
                        principal.tenant_id, feature_id, principal.actor_id, "update"
                    )
                if cmd.changed:
                    recheck_command_access(request, principal, cmd.conn)
                return response
        except OptimisticLockError as exc:
            raise HTTPException(
                409, "Record version conflict", headers=NO_STORE_HEADERS
            ) from exc
        except RecordNotFoundError as exc:
            raise HTTPException(
                404, "Record not found", headers=NO_STORE_HEADERS
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                403, "Cross-tenant access denied", headers=NO_STORE_HEADERS
            ) from exc

    # The Pydantic request classes are local to the feature module.
    signature = inspect.signature(endpoint, eval_str=True)
    injected = inspect.Parameter(
        "studio_request", inspect.Parameter.KEYWORD_ONLY, annotation=Request
    )
    handle.__dict__["__signature__"] = signature.replace(
        parameters=[*signature.parameters.values(), injected]
    )
    return handle


def _changes(tenant_id: str, feature_id: str, record_id: str, since: int):
    with db_conn() as conn:
        return conn.execute(
            "SELECT * FROM prod_record_events WHERE tenant_id=? AND feature_id=? AND record_id=? "
            "AND version>? ORDER BY version LIMIT 100",
            (tenant_id, feature_id, record_id, since),
        ).fetchall()


def _stream(module: ModuleType):
    async def events(
        record_id: str,
        request: Request,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        last_event_id: int = Header(default=0, ge=0, le=2**63 - 1),
        follow: int = Query(default=0, ge=0, le=30),
    ):
        """Replay committed changes and optionally follow for up to 30 seconds."""
        try:
            await run_in_threadpool(
                module._REPO.get, tenant_id=principal.tenant_id, record_id=record_id
            )
        except RecordNotFoundError as exc:
            raise HTTPException(
                404, "Record not found", headers=NO_STORE_HEADERS
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                403, "Cross-tenant access denied", headers=NO_STORE_HEADERS
            ) from exc

        async def generate():
            cursor = last_event_id
            deadline = time.monotonic() + follow
            while True:
                rows = await run_in_threadpool(
                    _changes, principal.tenant_id, module.FEATURE_ID, record_id, cursor
                )
                if rows and follow:
                    try:
                        current = await run_in_threadpool(authenticate_request, request)
                    except HTTPException:
                        return
                    if current != principal:
                        return
                for row in rows:
                    cursor = row["version"]
                    event = {
                        "specversion": "1.0",
                        "type": module.EVENT_TYPE,
                        "source": module.EVENT_SOURCE,
                        "subject": record_id,
                        "time": row["occurred_at"],
                        "tenantid": principal.tenant_id,
                        "id": f"{record_id}:{cursor}",
                        "datacontenttype": "application/json",
                        "data": {
                            "version": cursor,
                            "status": row["status"],
                            "audit_checksum": row["checksum"],
                        },
                    }
                    yield f"id: {cursor}\nevent: {module.EVENT_TYPE}\ndata: {json.dumps(event)}\n\n"
                    if row["status"] == "deleted":
                        return
                if len(rows) == 100:
                    continue
                if time.monotonic() >= deadline:
                    return
                await asyncio.sleep(0.5)

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={**NO_STORE_HEADERS, "X-Accel-Buffering": "no"},
        )

    return events


def install_studio_routes(app: FastAPI) -> None:
    installed = []
    seen = set()
    studio = APIRouter()
    for info in sorted(pkgutil.iter_modules(routers.__path__), key=lambda m: m.name):
        match = re.fullmatch(r"prod_f(\d\d)_[a-z0-9_]+", info.name)
        if not match:
            continue
        module = importlib.import_module(f"api.routers.{info.name}")
        fid = module.FEATURE_ID
        if fid != f"R02-F{match[1]}" or module._REPO.feature_id != fid or fid in seen:
            raise ValueError(f"Inconsistent Studio feature {info.name}")
        seen.add(fid)
        methods = set()
        for router in (module.router, module.alias_router):
            if not router.prefix.startswith(PREFIX + "/") or router.prefix in seen:
                raise ValueError(f"Invalid or duplicate Studio prefix {router.prefix}")
            seen.add(router.prefix)
            for route in router.routes:
                if (
                    isinstance(route, APIWebSocketRoute)
                    and fid in {"R02-F03", "R02-F05"}
                    and route.path == router.prefix + "/{record_id}/ws"
                ):
                    studio.add_api_websocket_route(
                        route.path, route.endpoint, name=route.name
                    )
                    continue
                if not isinstance(route, APIRoute) or len(route.methods) != 1:
                    raise ValueError(f"Invalid Studio route in {info.name}")
                method = next(iter(route.methods))
                endpoint = route.endpoint
                if route.path.endswith(("/stream", "/events")):
                    endpoint = _stream(module)
                elif method != "GET":
                    endpoint = _command(endpoint, fid, method)
                if method in {"PUT", "PATCH"}:
                    methods.add(method)
                studio.add_api_route(
                    route.path,
                    endpoint,
                    methods=[method],
                    tags=route.tags,
                    dependencies=[Depends(authenticate_request)],
                    name=route.name,
                    response_model=route.response_model,
                    status_code=route.status_code,
                )
        if len(methods) != 1:
            raise ValueError(f"Expected a single update method for {fid}")
        installed.append(
            {
                "id": fid,
                "endpoint": module.router.prefix,
                "alias": module.alias_router.prefix,
                "update": methods.pop(),
            }
        )

    @studio.get(PREFIX + "/catalog")
    def catalog(principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        return JSONResponse({"features": installed}, headers=NO_STORE_HEADERS)

    app.include_router(studio)
