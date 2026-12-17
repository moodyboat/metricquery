# -*- coding: utf-8 -*-
"""v4.0 智能门户工作台、AI 动态数据活报告与交互式指标体系树 FastAPI 路由（/api/studio/*）。"""
from __future__ import annotations

from typing import Any, Literal
from urllib.parse import quote

from fastapi import APIRouter, Body, Query
from fastapi.responses import JSONResponse, Response

from . import bdap_identity, studio_hub

router = APIRouter(prefix="/api/studio", tags=["studio-v4"])


@router.get("/portal")
def api_studio_portal(space: Literal["business", "warehouse"] | None = None) -> dict[str, Any]:
    return {"success": True, "data": studio_hub.get_portal_overview(space)}


@router.post("/scenarios")
def api_studio_create_scenario(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = studio_hub.create_scenario(
            title=str(payload.get("title") or ""),
            kind=str(payload.get("kind") or "ppt"),
            template_code=str(payload.get("template_code") or ""),
            prompt=str(payload.get("prompt") or ""),
            domain=str(payload.get("domain") or "综合经营"),
            space=payload.get("space"),
            actor=bdap_identity.operator() or "当前用户",
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.post("/scenarios/{scenario_id}/star")
def api_studio_star(scenario_id: str):
    try:
        return {"success": True, "data": studio_hub.toggle_star(scenario_id)}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=404, content={"success": False, "error": str(exc)})


@router.put("/scenarios/{scenario_id}/content")
def api_studio_update_content(scenario_id: str, payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = studio_hub.update_scenario_content(
            scenario_id=scenario_id,
            title=str(payload.get("title") or ""),
            slides=payload.get("slides"),
            sections=payload.get("sections"),
            note=str(payload.get("note") or "在线编辑正文并保存版本"),
            actor=bdap_identity.operator() or "当前用户",
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.delete("/scenarios/{scenario_id}")
def api_studio_delete(scenario_id: str) -> dict[str, Any]:
    return {"success": True, "data": {"deleted": studio_hub.delete_scenario(scenario_id)}}


@router.get("/scenarios/{scenario_id}/versions")
def api_studio_versions(scenario_id: str) -> dict[str, Any]:
    return {"success": True, "data": studio_hub.list_versions(scenario_id)}


@router.post("/scenarios/{scenario_id}/versions")
def api_studio_save_version(scenario_id: str, payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = studio_hub.save_version(
            scenario_id=scenario_id,
            note=str(payload.get("note") or "保存新版本快照"),
            actor=bdap_identity.operator() or "当前用户",
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.get("/reports/render")
def api_studio_render_report(
    id: str = Query(default=""),
    as_of: str = Query(default=""),
):
    try:
        return {"success": True, "data": studio_hub.render_live_report(scenario_id=id, as_of=as_of)}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=404, content={"success": False, "error": str(exc)})


@router.get("/reports/{scenario_id}/export.docx")
def api_studio_export_docx(scenario_id: str, as_of: str = Query(default="")):
    try:
        raw, fname = studio_hub.export_report_docx(scenario_id=scenario_id, as_of=as_of)
        return Response(
            content=raw,
            media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(fname)}"},
        )
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=404, content={"success": False, "error": str(exc)})


@router.get("/mindmap")
def api_studio_mindmap(as_of: str = Query(default="")) -> dict[str, Any]:
    return {"success": True, "data": studio_hub.get_metric_mindmap(as_of=as_of)}
