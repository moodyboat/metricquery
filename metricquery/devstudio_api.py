# -*- coding: utf-8 -*-
"""数仓研发辅助工作台 FastAPI 路由（/api/devstudio/*）。"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body, Query
from fastapi.responses import JSONResponse

from . import bdap_identity, devstudio

router = APIRouter(prefix="/api/devstudio", tags=["devstudio"])


@router.get("/overview")
def api_devstudio_overview() -> dict[str, Any]:
    return {"success": True, "data": devstudio.get_overview()}


@router.post("/sql/format")
def api_devstudio_format(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = devstudio.format_and_lint_sql(str(payload.get("sql") or ""))
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.post("/sql/lineage")
def api_devstudio_lineage(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = devstudio.parse_field_lineage(
            str(payload.get("sql") or ""),
            target_table=str(payload.get("target_table") or "dwd.dwd_demo_target"),
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.post("/etl/generate")
def api_devstudio_etl(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = devstudio.generate_etl_script(
            source_schema=str(payload.get("source_schema") or "dwd"),
            source_table=str(payload.get("source_table") or "dwd_sts_dep"),
            target_schema=str(payload.get("target_schema") or "dws"),
            target_table=str(payload.get("target_table") or ""),
            date_col=str(payload.get("date_col") or "DATA_DT"),
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.get("/env-diff")
def api_devstudio_env_diff(
    schema: str = Query(default="dwd"),
    table: str = Query(default="dwd_sts_dep"),
) -> dict[str, Any]:
    return {"success": True, "data": devstudio.compare_three_envs(schema=schema, table=table)}


@router.post("/backfill")
def api_devstudio_backfill(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = devstudio.create_backfill_plan(
            job_name=str(payload.get("job_name") or "WF_DWD_BACKFILL"),
            target_table=str(payload.get("target_table") or "dwd.dwd_sts_dep"),
            start_dt=str(payload.get("start_dt") or ""),
            end_dt=str(payload.get("end_dt") or ""),
            actor=bdap_identity.operator(),
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})
