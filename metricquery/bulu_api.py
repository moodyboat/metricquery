# -*- coding: utf-8 -*-
"""数据补录模块 HTTP 路由（挂载于 metricquery/api.py）。"""
from __future__ import annotations

import logging
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse, Response

from . import bulu
from .bdap_identity import operator as portal_operator

logger = logging.getLogger("metricquery.bulu_api")
router = APIRouter(prefix="/api/bulu")


def _err(msg: str, code: int = 400) -> JSONResponse:
    return JSONResponse({"success": False, "error": msg}, status_code=code)


def _actor() -> str:
    try:
        return portal_operator() or "平台用户"
    except Exception:
        return "平台用户"


@router.get("/templates")
def api_templates() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": bulu.list_templates()})
    except Exception as e:  # noqa: BLE001
        logger.exception("补录模板列表失败")
        return _err(str(e), 500)


@router.get("/templates/{template_id}")
def api_template_detail(template_id: int) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": bulu.get_template(template_id)})
    except ValueError as e:
        return _err(str(e), 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("补录模板详情失败")
        return _err(str(e), 500)


@router.post("/templates")
async def api_template_create(request: Request) -> JSONResponse:
    try:
        body: Any = await request.json()
        return JSONResponse({"success": True, "data": bulu.save_template(body, actor=_actor())})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录模板保存失败")
        return _err(str(e), 500)


@router.put("/templates/{template_id}")
async def api_template_update(template_id: int, request: Request) -> JSONResponse:
    try:
        body: Any = await request.json()
        body["id"] = template_id
        return JSONResponse({"success": True, "data": bulu.save_template(body, actor=_actor())})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录模板更新失败")
        return _err(str(e), 500)


@router.get("/tasks")
def api_tasks() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": bulu.list_tasks()})
    except Exception as e:  # noqa: BLE001
        logger.exception("补录任务列表失败")
        return _err(str(e), 500)


@router.post("/tasks")
async def api_task_create(request: Request) -> JSONResponse:
    try:
        body: Any = await request.json()
        return JSONResponse({"success": True, "data": bulu.save_task(body, actor=_actor())})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录任务创建失败")
        return _err(str(e), 500)


@router.put("/tasks/{task_id}")
async def api_task_update(task_id: int, request: Request) -> JSONResponse:
    try:
        body: Any = await request.json()
        body["id"] = task_id
        return JSONResponse({"success": True, "data": bulu.save_task(body, actor=_actor())})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录任务更新失败")
        return _err(str(e), 500)


@router.delete("/tasks/{task_id}")
def api_task_delete(task_id: int) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": bulu.delete_task(task_id, actor=_actor())})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录任务删除失败")
        return _err(str(e), 500)


@router.get("/tasks/{task_id}/entries")
def api_entries(task_id: int, status: str = Query("", max_length=20)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": bulu.list_entries(task_id, status=status)})
    except ValueError as e:
        return _err(str(e), 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("补录填报列表失败")
        return _err(str(e), 500)


@router.post("/tasks/{task_id}/entries")
async def api_entries_save(task_id: int, request: Request) -> JSONResponse:
    try:
        body: Any = await request.json()
        rows = body.get("rows") if isinstance(body, dict) else None
        submit = bool(body.get("submit")) if isinstance(body, dict) else False
        if not isinstance(rows, list):
            raise ValueError("rows 须为数组")
        res = bulu.save_entries(task_id, rows, actor=_actor(), submit=submit)
        return JSONResponse({"success": True, "data": res})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录填报保存失败")
        return _err(str(e), 500)


@router.post("/entries/{entry_id}/review")
async def api_entry_review(entry_id: int, request: Request) -> JSONResponse:
    try:
        body: Any = await request.json() if await request.body() else {}
        action = str(body.get("action") or "")
        note = str(body.get("note") or "")
        res = bulu.review_entry(entry_id, action, note=note, actor=_actor())
        return JSONResponse({"success": True, "data": res})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录审核失败")
        return _err(str(e), 500)


@router.post("/tasks/{task_id}/approve")
async def api_task_approve(task_id: int, request: Request) -> JSONResponse:
    try:
        body: Any = await request.json() if await request.body() else {}
        res = bulu.review_task(task_id, note=str(body.get("note") or ""), actor=_actor())
        return JSONResponse({"success": True, "data": res})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录任务批量审核失败")
        return _err(str(e), 500)


@router.post("/tasks/{task_id}/import")
async def api_import(task_id: int, request: Request, submit: bool = Query(False), filename: str = Query("upload.xlsx")) -> JSONResponse:
    try:
        raw = await request.body()
        if not raw:
            raise ValueError("上传文件为空")
        if filename.lower().endswith(".xls") and not filename.lower().endswith(".xlsx"):
            raise ValueError("请使用 .xlsx 格式（.xls 请先另存为 .xlsx）")
        res = bulu.import_xlsx(task_id, raw, actor=_actor(), submit=submit)
        return JSONResponse({"success": True, "data": res})
    except ValueError as e:
        return _err(str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("补录 Excel 导入失败")
        return _err(f"Excel 解析失败: {e}", 500)


@router.get("/tasks/{task_id}/export")
def api_export(task_id: int) -> Response:
    try:
        raw, fname = bulu.export_xlsx(task_id)
        headers = {
            "Content-Disposition": f"attachment; filename*=UTF-8''{quote(fname)}",
        }
        return Response(content=raw,
                        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        headers=headers)
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, status_code=404)


@router.get("/sync-status")
def api_sync_status() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": bulu.sync_status()})
    except Exception as e:  # noqa: BLE001
        return _err(str(e), 500)


@router.post("/sync")
def api_sync() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": bulu.sync_snapshot()})
    except Exception as e:  # noqa: BLE001
        logger.exception("补录快照同步失败")
        return _err(str(e), 500)
