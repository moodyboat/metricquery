# -*- coding: utf-8 -*-
"""全息驾驶舱与「源启」智能讲解 FastAPI 路由（/api/cockpit/*）。"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body, Query
from fastapi.responses import JSONResponse

from . import cockpit

router = APIRouter(prefix="/api/cockpit", tags=["cockpit"])


@router.get("/summary")
def api_cockpit_summary(board_id: str = Query(default="hub")) -> dict[str, Any]:
    return {"success": True, "data": cockpit.get_hub_summary(board_id=board_id)}


@router.get("/narrator/plan")
def api_narrator_plan(board_id: str = Query(default="hub")) -> dict[str, Any]:
    return {"success": True, "data": cockpit.get_narrator_plan(board_id=board_id)}


@router.post("/narrator/segment")
def api_narrator_segment(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = cockpit.narrate_segment(
            board_id=str(payload.get("board_id") or "hub"),
            chapter_id=str(payload.get("chapter_id") or ""),
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.post("/narrator/ask")
def api_narrator_ask(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = cockpit.ask_narrator(
            board_id=str(payload.get("board_id") or "hub"),
            question=str(payload.get("question") or ""),
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})
