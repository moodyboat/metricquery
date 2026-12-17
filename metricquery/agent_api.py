# -*- coding: utf-8 -*-
"""企业数据智能体工作台 FastAPI 路由（/api/agent/*）。"""
from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, BackgroundTasks, Body, Query, HTTPException
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from . import agent_hub, agent_inspections, inspection_review

router = APIRouter(prefix="/api/agent", tags=["data-agent"])


Space = Literal["business", "warehouse"]


@router.get("/inspections")
def inspection_overview(batch_id: int | None = Query(default=None, ge=1), space: Space | None = None):
    data = agent_inspections.overview(batch_id, space)
    if batch_id is not None and not data["current"]:
        return JSONResponse(status_code=404, content={"success": False, "error": "该批次不在最近巡检记录中"})
    return {"success": True, "data": data}


@router.post("/inspections", status_code=202)
def start_inspection(background: BackgroundTasks, space: Space | None = None):
    batch_id = agent_inspections.reserve("manual", space)
    if batch_id is None:
        return JSONResponse(status_code=409, content={"success": False, "error": "已有巡检在运行"})
    background.add_task(agent_inspections.execute, batch_id)
    return {"success": True, "data": {"id": batch_id}}


Role = Literal["analyst", "auditor", "ops", "architect"]
Mark = Literal["pending", "watch", "read"]


class ReviewMarks(BaseModel):
    items: list[str] = Field(min_length=1, max_length=100)
    mark: Mark


def _check_team(space, role):
    if role not in agent_inspections.TEAMS[space]:
        raise HTTPException(404, "当前空间没有这个角色")


@router.get("/inspections/{batch}/items")
def review_items(batch: int, role: Role, space: Space, q: str = Query("", max_length=160),
                 category: str = "", priority: str = "", area: str = "", mark: Mark | None = None,
                 sort: Literal["priority", "largest", "name"] = "priority", item: str = "",
                 page: int = Query(1, ge=1), size: int = Query(20, ge=1, le=100), export: bool = False):
    _check_team(space, role)
    filters = dict(q=q, category=category, priority=priority, area=area, mark=mark, sort=sort)
    try:
        if export:
            inspection_review.ensure_batch(batch, role)
            return StreamingResponse(inspection_review.export_rows(batch, role, filters), media_type="text/csv; charset=utf-8",
                                     headers={"Content-Disposition": f"attachment; filename=inspection-{batch}-{role}.csv"})
        data = inspection_review.page(batch, role, filters, page, size, item)
        return {"success": True, "data": data}
    except KeyError as exc:
        return JSONResponse(status_code=404, content={"success": False, "error": exc.args[0] if exc.args else str(exc)})


@router.post("/inspections/{batch}/marks")
def review_mark(batch: int, role: Role, space: Space, payload: ReviewMarks):
    _check_team(space, role)
    try:
        data = inspection_review.mark_items(batch, role, payload.items, payload.mark)
        return {"success": True, "data": data}
    except KeyError as exc:
        return JSONResponse(status_code=404, content={"success": False, "error": exc.args[0] if exc.args else str(exc)})


@router.get("/overview")
def api_agent_overview() -> dict[str, Any]:
    return {"success": True, "data": agent_hub.get_overview()}


@router.get("/skills")
def api_agent_skills(
    category: str = Query(default=""),
    keyword: str = Query(default=""),
) -> dict[str, Any]:
    return {"success": True, "data": agent_hub.list_skills(category=category, keyword=keyword)}


@router.get("/sessions")
def api_agent_sessions(space: Space | None = None) -> dict[str, Any]:
    return {"success": True, "data": agent_hub.list_sessions(space=space)}


@router.get("/sessions/{session_id}")
def api_agent_session_messages(session_id: str) -> dict[str, Any]:
    return {"success": True, "data": agent_hub.get_session_messages(session_id)}


@router.delete("/sessions/{session_id}")
def api_agent_session_delete(session_id: str) -> dict[str, Any]:
    return {"success": True, "data": {"deleted": agent_hub.delete_session(session_id)}}


@router.delete("/sessions")
def api_agent_sessions_clear(space: Space | None = None) -> dict[str, Any]:
    return {"success": True, "data": {"cleared": agent_hub.clear_sessions(space)}}


@router.post("/chat")
def api_agent_chat(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = agent_hub.chat(
            message=str(payload.get("message") or ""),
            session_id=str(payload.get("session_id") or ""),
            persona=str(payload.get("persona") or "auto"),
            page_context=payload.get("page_context") if isinstance(payload.get("page_context"), dict) else None,
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.post("/execute-action")
def api_agent_execute_action(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = agent_hub.execute_action(
            action=str(payload.get("action") or ""),
            payload=payload.get("payload") if isinstance(payload.get("payload"), dict) else {},
            actor=str(payload.get("actor") or "智能体副驾驶"),
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.get("/search")
def api_agent_search(space: Space | None = None, q: str = Query(default=""), limit: int = Query(default=24)) -> dict[str, Any]:
    return {"success": True, "data": agent_hub.global_search(q=q, limit=limit, space=space)}


@router.get("/value-chain")
def api_agent_value_chain() -> dict[str, Any]:
    return {"success": True, "data": agent_hub.get_value_chain()}


@router.post("/tool")
def api_agent_tool(payload: dict[str, Any] = Body(default_factory=dict)):
    tool = str(payload.get("tool") or "").strip()
    args = dict(payload.get("args") or {})
    res = agent_hub.invoke_tool(tool, args)
    return {"success": True, "data": res}


@router.get("/workspace/files")
def api_agent_workspace_files() -> dict[str, Any]:
    return {"success": True, "data": agent_hub.list_workspace_files()}


@router.get("/workspace/download/{filename}")
def api_agent_workspace_download(filename: str):
    try:
        path, safe = agent_hub.read_workspace_file(filename)
        return FileResponse(str(path), filename=safe, media_type="text/csv; charset=utf-8")
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=404, content={"success": False, "error": str(exc)})


@router.get("/yuanqi")
def yuanqi_status(space: Space, dataset: Literal["deposit", "loan", "lending"] = "deposit"):
    from . import yuanqi

    if space != "warehouse":
        raise HTTPException(404, "当前工作区未提供源启运维入口")
    if not yuanqi.mode():
        return {"success": True, "data": {"mode": "disabled"}}
    try:
        data = yuanqi.invoke("pg_status" if dataset == "lending" else "inspect", dataset)
    except RuntimeError as exc:
        return JSONResponse(status_code=503, content={"success": False, "error": str(exc)})
    return {"success": True, "data": dict(data, mode=yuanqi.mode())}


class YuanqiAction(BaseModel, extra="forbid"):
    space: Literal["warehouse"]
    dataset: Literal["deposit", "loan"]
    action: Literal["extract", "develop", "develop_org", "submit", "verify", "pipeline"]
    strategy: Literal["day", "org"] = "day"


@router.post("/yuanqi/execute")
def yuanqi_execute(payload: YuanqiAction):
    from . import yuanqi

    if yuanqi.mode() != "operate":
        raise HTTPException(403, "当前环境未开放源启操作")
    try:
        if payload.action == "pipeline":
            develop = "develop_org" if payload.strategy == "org" else "develop"
            label = "贷款" if payload.dataset == "loan" else "存款"
            method = "先分机构再按日汇总" if payload.strategy == "org" else "按日直接汇总"
            data = agent_hub.chat(
                f"请立即执行 HU {label}日批 {payload.dataset} 全流程。先检查，再采集，"
                f"{method}并保存试跑，提交一次调度，确认本次实例成功后核验服务草稿。"
                f"依次执行 inspect、extract、{develop}、submit、verify。失败即停，不发布。用一句话报告结果。",
                persona="ops", page_context={"space": "warehouse", "page": "portal"},
                pipeline=(payload.dataset, develop),
            )
        else:
            data = yuanqi.perform(payload.action, payload.dataset)
    except (ValueError, RuntimeError) as exc:
        return JSONResponse(status_code=409, content={"success": False, "error": str(exc)})
    return {"success": True, "data": data}


@router.get("/yuanqi/services/{dataset}/{api_id}")
def yuanqi_service(dataset: Literal["loan", "deposit","lending"], api_id: str, biz_date: str | None = None):
    """Invoke an unpublished service in the authenticated integration environment."""
    from . import yuanqi

    if not yuanqi.mode():
        raise HTTPException(404, "未启用源启服务")
    options = {"api_id": api_id}
    if biz_date is not None:
        options["biz_date"] = biz_date
    try:
        result = yuanqi.invoke("call_api", dataset, **options)
    except (ValueError, RuntimeError) as exc:
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})
    return {"success":True, "data":result["record"], "api_id":api_id, "api_version":result["api_version"],
            "verified": result["verified"], "instance_id": result.get("instance_id")}


@router.get("/watch")
def watch_status(space: Space):
    from . import agent_watch
    return {"success": True, "data": agent_watch.read(space)}
