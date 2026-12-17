# -*- coding: utf-8 -*-
"""企业团队共享知识库 FastAPI 路由（/api/kb/*）。"""
from __future__ import annotations

from typing import Any, Optional, Literal

Space = Literal["business", "warehouse"]

from fastapi import APIRouter, Body, File, Form, Query, UploadFile
from fastapi.responses import FileResponse, JSONResponse

from . import bdap_identity, kb

router = APIRouter(prefix="/api/kb", tags=["kbase"])


@router.get("/tree")
def api_kb_tree(space: Space | None = None) -> dict[str, Any]:
    return {"success": True, "data": kb.get_tree(space)}


@router.get("/items")
def api_kb_items(
    folder_id: Optional[int] = Query(default=None),
    search: str = Query(default=""),
    space: Space | None = None,
) -> dict[str, Any]:
    return {"success": True, "data": kb.list_items(folder_id=folder_id, search=search, space=space)}


@router.post("/folders")
def api_kb_create_folder(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = kb.create_folder(
            name=str(payload.get("name") or ""),
            parent_id=kb.target_folder(payload.get("space"), payload.get("parent_id")),
            actor=bdap_identity.operator(),
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.delete("/folders/{folder_id}")
def api_kb_delete_folder(folder_id: int):
    try:
        ok = kb.delete_folder(folder_id)
        return {"success": True, "data": {"deleted": ok}}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.post("/files/upload")
async def api_kb_upload(
    file: UploadFile = File(...),
    folder_id: Optional[int] = Form(default=None),
    space: Space | None = Form(default=None),
):
    try:
        raw = await file.read()
        res = kb.save_uploaded_file(kb.target_folder(space, folder_id), file.filename or "untitled.txt", raw, actor=bdap_identity.operator())
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.post("/files/create-note")
def api_kb_create_note(payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        name = str(payload.get("name") or "").strip()
        if not name.endswith((".md", ".txt", ".sql")):
            name += ".md"
        content = str(payload.get("content") or "")
        res = kb.save_uploaded_file(kb.target_folder(payload.get("space"), payload.get("folder_id")), name, content.encode("utf-8"), actor=bdap_identity.operator())
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.get("/files/{file_id}/preview")
def api_kb_preview(file_id: int, space: Space | None = None):
    try:
        doc = kb.get_file_preview(file_id)
        if space and doc.get("folder_id") not in {f["id"] for f in kb.get_tree(space)["folders"]}:
            return JSONResponse(status_code=404, content={"success": False, "error": "当前空间没有这份文档"})
        return {"success": True, "data": doc}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=404, content={"success": False, "error": str(exc)})


@router.get("/files/{file_id}/download")
def api_kb_download(file_id: int):
    try:
        fpath, name, mime = kb.get_file_for_download(file_id)
        return FileResponse(str(fpath), filename=name, media_type=mime)
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=404, content={"success": False, "error": str(exc)})


@router.put("/files/{file_id}")
def api_kb_update_file(file_id: int, payload: dict[str, Any] = Body(default_factory=dict)):
    try:
        res = kb.update_file_content(
            file_id=file_id,
            content=str(payload.get("content") or ""),
            name=str(payload.get("name") or ""),
            actor=bdap_identity.operator(),
        )
        return {"success": True, "data": res}
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"success": False, "error": str(exc)})


@router.delete("/files/{file_id}")
def api_kb_delete_file(file_id: int):
    ok = kb.delete_file(file_id)
    return {"success": True, "data": {"deleted": ok}}
