# -*- coding: utf-8 -*-
"""自动运维智能体 FastAPI 路由（/api/ops/*）。"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body
from fastapi.responses import JSONResponse

from . import bdap_identity, ops_engine

router = APIRouter(prefix="/api/ops", tags=["ops-agent"])


@router.get("/dashboard")
def api_ops_dashboard() -> dict[str, Any]:
    data = ops_engine.get_dashboard(actor=bdap_identity.operator())
    return {"success": True, "data": data, **data}


@router.get("/summary-badge")
def api_ops_badge() -> dict[str, Any]:
    data = ops_engine.get_summary_badge()
    return {"success": True, "data": data, **data}


@router.post("/scan")
def api_ops_scan(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        scope = str(payload.get("scope") or "all")
        auto_heal = bool(payload.get("auto_heal", True))
        res = ops_engine.run_scan(scope=scope, auto_heal=auto_heal, actor=bdap_identity.operator(), trigger_mode="manual")
        return {"success": True, "ok": True, "data": res, **res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "ok": False, "error": str(exc)})


@router.post("/action")
def api_ops_action(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        action = str(payload.get("action") or "")
        params = dict(payload.get("params") or {})
        res = ops_engine.execute_action(action=action, params=params, actor=bdap_identity.operator())
        return {"success": True, "data": res, **res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "ok": False, "error": str(exc)})


@router.post("/policy")
def api_ops_policy(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        st = ops_engine.get_store()
        updated = st.save_policy(payload, actor=bdap_identity.operator())
        return {"success": True, "ok": True, "policy": updated, "data": updated}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "ok": False, "error": str(exc)})
