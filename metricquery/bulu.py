# -*- coding: utf-8 -*-
"""数据补录模块（轻量配置驱动）。

设计参考成熟开源 schema 表单产品的做法：
- JSON Forms（EclipseSource，MIT）：字段 schema 与界面 schema 分离；
- Formily（Alibaba，MIT）：声明式字段、联动计算与校验规则；
- SurveyJS / 开源表单工具：模板配置 → 任务下发 → 多人填报 → 审核 → 归档。

本模块只依赖标准库与平台现有 GBase 连接，不引入新的三方包。
元数据（模板、任务、填报行、审计）存储于 data/bulu.db；
每次保存/提交/审核后把「同业客户授信录入」模板（code=rsk_ib_cust_credit）的全部有效填报记录
（含所有任务/期间的历史数据，不含已驳回）按业务主键增量同步到 GBase ods.ods_rec_27_rsk_ib_cust_credit：
表中只保留一份当前全量历史数据（不再按 ETL_DATE 存每日快照），按 TASK_ID+ROW_KEY 增量删改/新增。
其他模板的填报数据保留在 data/bulu.db 的 bulu_entry 中，不会混写进 27 号固定列归档表；
如需归档，须按模板单独配置目标表/编号后再接入。
"""
from __future__ import annotations

import datetime as _dt
import json
import re
import sqlite3
import threading
import xml.etree.ElementTree as ET
import zipfile
import io
from pathlib import Path
from typing import Any, Iterable, Optional

from . import app_config, xlsx_writer

_LOCK = threading.RLock()
_INITIALIZED = False
BULU_DB = app_config.ROOT_DIR / "data" / "bulu.db"
SNAPSHOT_TABLE = "ods.ods_rec_27_rsk_ib_cust_credit"
SNAPSHOT_SEQ = "27"

# 同业客户授信录入模板（字段配置与《同业客户授信录入模板.xlsx》一致）
DEFAULT_TEMPLATE_SCHEMA = {
    "version": 1,
    "unique_key": ["credit_code", "serial_no"],
    "fields": [
        {"key": "org_type", "label": "机构类型", "type": "select", "required": True,
         "options": ["银行", "证券公司", "财务公司", "基金公司", "保险公司", "其他"], "width": 120},
        {"key": "cust_name", "label": "客户名称", "type": "text", "required": True, "width": 190, "maxLength": 200},
        {"key": "credit_code", "label": "统一社会信用代码", "type": "text", "required": True,
         "width": 190, "maxLength": 18, "pattern": "^[0-9A-Za-z]{18}$",
         "placeholder": "18 位统一社会信用代码"},
        {"key": "serial_no", "label": "编号", "type": "text", "required": True, "width": 110,
         "placeholder": "如 202601（同一客户不同笔数授信区分）", "maxLength": 40},
        {"key": "limit_deposit", "label": "同业存款类授信额度", "type": "number", "required": True,
         "min": 0, "precision": 2, "width": 150},
        {"key": "limit_cd", "label": "同业存单类授信额度", "type": "number", "required": True,
         "min": 0, "precision": 2, "width": 150},
        {"key": "limit_funding", "label": "资金融通类授信额度", "type": "number", "required": True,
         "min": 0, "precision": 2, "width": 150},
        {"key": "limit_fixed_income", "label": "固定收益证券投资类授信额度", "type": "number", "required": True,
         "min": 0, "precision": 2, "width": 190},
        {"key": "limit_other", "label": "其他类授信额度", "type": "number", "required": True,
         "min": 0, "precision": 2, "width": 140},
        {"key": "total_credit_limit", "label": "总授信额度", "type": "number", "required": False,
         "computed": {"op": "sum", "fields": ["limit_deposit", "limit_cd", "limit_funding", "limit_fixed_income", "limit_other"]},
         "precision": 2, "readonly": True, "width": 150},
        {"key": "currency", "label": "币种", "type": "select", "required": True,
         "options": ["人民币", "美元", "欧元", "港币", "日元", "英镑", "其他"], "default": "人民币", "width": 96},
        {"key": "unit", "label": "单位", "type": "select", "required": True,
         "options": ["元", "万元", "亿元"], "default": "万元", "width": 90},
        {"key": "start_date", "label": "授信开始日期", "type": "date", "required": True, "width": 130},
        {"key": "end_date", "label": "授信到期日期", "type": "date", "required": True, "width": 130,
         "not_before": "start_date"},
        {"key": "revolving", "label": "是否循环额度", "type": "select", "required": True,
         "options": ["是", "否"], "width": 110},
        {"key": "temporary", "label": "是否临时额度", "type": "select", "required": True,
         "options": ["是", "否"], "width": 110},
    ],
}

DEFAULT_TEMPLATE = {
    "code": "rsk_ib_cust_credit",
    "name": "同业客户授信录入",
    "description": "风险管理与法律部 · 同业客户授信额度录入（含配置、任务下发与归档）",
    "schema": DEFAULT_TEMPLATE_SCHEMA,
}


def _now() -> str:
    return _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _connect() -> sqlite3.Connection:
    BULU_DB.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(BULU_DB), timeout=30.0)
    conn.row_factory = sqlite3.Row
    return conn


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS bulu_template (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          code TEXT UNIQUE NOT NULL,
          name TEXT NOT NULL,
          description TEXT DEFAULT '',
          schema_json TEXT NOT NULL,
          created_at TEXT,
          updated_at TEXT,
          active INTEGER DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS bulu_task (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          template_id INTEGER NOT NULL,
          title TEXT NOT NULL,
          period TEXT DEFAULT '',
          org_scope TEXT DEFAULT '',
          assignee TEXT DEFAULT '',
          due_date TEXT DEFAULT '',
          status TEXT DEFAULT 'open',
          note TEXT DEFAULT '',
          created_by TEXT DEFAULT '',
          created_at TEXT,
          updated_at TEXT
        );
        CREATE TABLE IF NOT EXISTS bulu_entry (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          task_id INTEGER NOT NULL,
          template_id INTEGER NOT NULL,
          row_key TEXT NOT NULL,
          data_json TEXT NOT NULL,
          status TEXT DEFAULT 'draft',
          submitted_by TEXT DEFAULT '',
          submitted_at TEXT DEFAULT '',
          reviewed_by TEXT DEFAULT '',
          reviewed_at TEXT DEFAULT '',
          review_note TEXT DEFAULT '',
          created_by TEXT DEFAULT '',
          created_at TEXT,
          updated_at TEXT
        );
        CREATE UNIQUE INDEX IF NOT EXISTS ux_bulu_entry_task_row
          ON bulu_entry(task_id, row_key);
        CREATE TABLE IF NOT EXISTS bulu_audit (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          ts TEXT,
          actor TEXT,
          action TEXT,
          detail TEXT
        );
        CREATE TABLE IF NOT EXISTS bulu_meta (
          k TEXT PRIMARY KEY,
          v TEXT
        );
        """
    )


def init() -> None:
    global _INITIALIZED
    with _LOCK:
        conn = _connect()
        try:
            _ensure_schema(conn)
            row = conn.execute("SELECT id FROM bulu_template WHERE code=?", (DEFAULT_TEMPLATE["code"],)).fetchone()
            if not row:
                now = _now()
                conn.execute(
                    "INSERT INTO bulu_template(code,name,description,schema_json,created_at,updated_at,active) VALUES(?,?,?,?,?,?,1)",
                    (DEFAULT_TEMPLATE["code"], DEFAULT_TEMPLATE["name"], DEFAULT_TEMPLATE["description"],
                     json.dumps(DEFAULT_TEMPLATE_SCHEMA, ensure_ascii=False), now, now),
                )
            conn.commit()
            _INITIALIZED = True
        finally:
            conn.close()


def _conn() -> sqlite3.Connection:
    if not _INITIALIZED:
        init()
    return _connect()


def _audit(conn: sqlite3.Connection, actor: str, action: str, detail: Any) -> None:
    conn.execute("INSERT INTO bulu_audit(ts,actor,action,detail) VALUES(?,?,?,?)",
                 (_now(), actor or "平台用户", action,
                  json.dumps(detail, ensure_ascii=False) if not isinstance(detail, str) else detail))


def _template_schema(row: sqlite3.Row | dict) -> dict[str, Any]:
    raw = row["schema_json"] if isinstance(row, sqlite3.Row) else row.get("schema_json")
    if isinstance(raw, dict):
        return raw
    try:
        return json.loads(raw or "{}")
    except Exception:
        return {}


def _row_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {k: row[k] for k in row.keys()}


# ---------------- 模板 ----------------

def list_templates() -> list[dict[str, Any]]:
    conn = _conn()
    try:
        out = []
        for r in conn.execute("SELECT * FROM bulu_template ORDER BY active DESC, id"):
            d = _row_dict(r)
            schema = _template_schema(r)
            d["schema"] = schema
            d["field_count"] = len(schema.get("fields") or [])
            del d["schema_json"]
            out.append(d)
        return out
    finally:
        conn.close()


def get_template(template_id: int) -> dict[str, Any]:
    conn = _conn()
    try:
        r = conn.execute("SELECT * FROM bulu_template WHERE id=?", (template_id,)).fetchone()
        if not r:
            raise ValueError("模板不存在")
        d = _row_dict(r)
        d["schema"] = _template_schema(r)
        del d["schema_json"]
        return d
    finally:
        conn.close()


def _normalize_schema(schema: Any) -> dict[str, Any]:
    if isinstance(schema, str):
        try:
            schema = json.loads(schema)
        except Exception as e:
            raise ValueError(f"模板字段配置不是合法 JSON: {e}")
    if not isinstance(schema, dict) or not isinstance(schema.get("fields"), list) or not schema["fields"]:
        raise ValueError("模板至少需要一个字段")
    seen = set()
    fields = []
    for i, f in enumerate(schema["fields"]):
        if not isinstance(f, dict):
            raise ValueError(f"第 {i + 1} 个字段格式错误")
        key = str(f.get("key") or "").strip()
        label = str(f.get("label") or "").strip()
        ftype = str(f.get("type") or "text").strip()
        if not key or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", key):
            raise ValueError(f"字段 key 不合法: {key!r}")
        if key in seen:
            raise ValueError(f"字段 key 重复: {key}")
        if not label:
            raise ValueError(f"字段 {key} 缺少中文名称")
        if ftype not in ("text", "textarea", "number", "select", "date", "boolean"):
            raise ValueError(f"字段 {key} 类型不支持: {ftype}")
        seen.add(key)
        nf = dict(f)
        nf["key"], nf["label"], nf["type"] = key, label, ftype
        if ftype == "select":
            opts = nf.get("options")
            if not isinstance(opts, list) or not opts:
                raise ValueError(f"下拉字段 {label} 需要配置选项")
            nf["options"] = [str(o) for o in opts]
        if nf.get("computed"):
            comp = nf["computed"]
            if not isinstance(comp, dict) or comp.get("op") != "sum" or not isinstance(comp.get("fields"), list):
                raise ValueError(f"计算字段 {label} 仅支持 sum 聚合")
            missing = [k for k in comp["fields"] if k not in seen]
            if missing:
                raise ValueError(f"计算字段 {label} 引用了不存在的字段: {missing}")
        fields.append(nf)
    return {"version": int(schema.get("version") or 1), "unique_key": schema.get("unique_key") or [],
            "fields": fields}


def save_template(payload: dict[str, Any], actor: str = "") -> dict[str, Any]:
    name = str(payload.get("name") or "").strip()
    code = str(payload.get("code") or "").strip()
    if not name:
        raise ValueError("模板名称必填")
    if not code or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", code):
        raise ValueError("模板编码须为字母/数字/下划线")
    schema = _normalize_schema(payload.get("schema"))
    conn = _conn()
    try:
        now = _now()
        tid = payload.get("id")
        if tid:
            r = conn.execute("SELECT id FROM bulu_template WHERE id=?", (int(tid),)).fetchone()
            if not r:
                raise ValueError("模板不存在")
            conn.execute(
                "UPDATE bulu_template SET code=?,name=?,description=?,schema_json=?,updated_at=?,active=? WHERE id=?",
                (code, name, str(payload.get("description") or ""), json.dumps(schema, ensure_ascii=False), now,
                 1 if payload.get("active", 1) else 0, int(tid)),
            )
            tid = int(tid)
        else:
            cur = conn.execute(
                "INSERT INTO bulu_template(code,name,description,schema_json,created_at,updated_at,active) VALUES(?,?,?,?,?,?,1)",
                (code, name, str(payload.get("description") or ""), json.dumps(schema, ensure_ascii=False), now, now),
            )
            tid = int(cur.lastrowid)
        _audit(conn, actor, "保存模板", {"template_id": tid, "name": name, "field_count": len(schema["fields"])})
        conn.commit()
        return get_template(tid)
    finally:
        conn.close()


# ---------------- 校验 ----------------

def _to_number(v: Any) -> Optional[float]:
    if v is None or v == "":
        return None
    if isinstance(v, bool):
        return 1.0 if v else 0.0
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(",", "").replace("，", "")
    if s in ("", "-", "—", "/"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _is_empty(v: Any) -> bool:
    return v is None or (isinstance(v, str) and v.strip() == "")


def _fmt_num(n: Optional[float], precision: int = 2) -> Optional[float]:
    if n is None:
        return None
    q = 10 ** precision
    return round(n * q) / q


def validate_row(schema: dict[str, Any], data: dict[str, Any], row_index: int = 0) -> tuple[dict[str, Any], list[str]]:
    """校验并规范化单行数据，返回 (clean_data, errors)。"""
    errors: list[str] = []
    fields = schema.get("fields") or []
    clean: dict[str, Any] = {}
    # 先处理普通字段
    for f in fields:
        if f.get("computed"):
            continue
        key, label, ftype = f["key"], f["label"], f["type"]
        raw = data.get(key)
        if ftype == "boolean":
            val: Any = raw
            if isinstance(raw, bool):
                val = "是" if raw else "否"
            elif not _is_empty(raw):
                val = str(raw).strip()
            else:
                val = "" if not f.get("required") else val
            if f.get("required") and _is_empty(val):
                errors.append(f"第 {row_index + 1} 行：{label}必填")
            clean[key] = val
            continue
        if _is_empty(raw):
            if f.get("required"):
                errors.append(f"第 {row_index + 1} 行：{label}必填")
            clean[key] = "" if ftype != "number" else None
            continue
        if ftype == "number":
            n = _to_number(raw)
            if n is None:
                errors.append(f"第 {row_index + 1} 行：{label}须为数字")
                clean[key] = None
                continue
            if f.get("min") is not None and n < float(f["min"]):
                errors.append(f"第 {row_index + 1} 行：{label}不能小于 {f['min']}")
            if f.get("max") is not None and n > float(f["max"]):
                errors.append(f"第 {row_index + 1} 行：{label}不能大于 {f['max']}")
            clean[key] = _fmt_num(n, int(f.get("precision") or 2))
        elif ftype == "select":
            s = str(raw).strip()
            opts = [str(o) for o in (f.get("options") or [])]
            if s not in opts:
                errors.append(f"第 {row_index + 1} 行：{label}须从下拉选项中选择（{ '/'.join(opts) }）")
            clean[key] = s
        elif ftype == "date":
            s = str(raw).strip()
            m = re.match(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})", s)
            if not m:
                errors.append(f"第 {row_index + 1} 行：{label}须为 YYYY-MM-DD 日期")
                clean[key] = s
            else:
                try:
                    d = _dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
                    clean[key] = d.isoformat()
                except ValueError:
                    errors.append(f"第 {row_index + 1} 行：{label}不是有效日期")
                    clean[key] = s
        else:
            s = str(raw).strip()
            if f.get("maxLength") and len(s) > int(f["maxLength"]):
                errors.append(f"第 {row_index + 1} 行：{label}长度不能超过 {f['maxLength']}")
            if f.get("pattern") and not re.match(str(f["pattern"]), s):
                errors.append(f"第 {row_index + 1} 行：{label}格式不正确" + (f"（{f['placeholder']}）" if f.get("placeholder") else ""))
            clean[key] = s
    # 日期先后
    for f in fields:
        nb = f.get("not_before")
        if nb and not _is_empty(clean.get(f["key"])) and not _is_empty(clean.get(nb)):
            try:
                if clean[f["key"]] < clean[nb]:
                    errors.append(f"第 {row_index + 1} 行：{f['label']}不能早于 {next((x['label'] for x in fields if x['key'] == nb), nb)}")
            except TypeError:
                pass
    # 计算字段
    by_key = {f["key"]: f for f in fields}
    for f in fields:
        comp = f.get("computed")
        if not comp:
            continue
        vals = [_to_number(clean.get(k)) for k in comp.get("fields", [])]
        if comp.get("op") == "sum":
            total = sum(v for v in vals if v is not None) if all(v is not None for v in vals) else 0.0
            calc = _fmt_num(total, int(f.get("precision") or 2))
            clean[f["key"]] = calc
            provided = _to_number(data.get(f["key"]))
            if provided is not None and abs(provided - total) > 0.005:
                errors.append(f"第 {row_index + 1} 行：{f['label']}应等于各项之和 {calc}，当前填写 {provided}")
    return clean, errors


def _row_key(schema: dict[str, Any], data: dict[str, Any]) -> str:
    keys = schema.get("unique_key") or []
    if keys:
        parts = [str(data.get(k) or "").strip() for k in keys]
        if all(parts):
            return "|".join(parts)
    return "AUTO-" + _dt.datetime.now().strftime("%Y%m%d%H%M%S%f")


# ---------------- 任务 ----------------

def list_tasks() -> list[dict[str, Any]]:
    conn = _conn()
    try:
        out = []
        for r in conn.execute(
            """SELECT t.*, tp.name AS template_name, tp.code AS template_code,
                      (SELECT COUNT(*) FROM bulu_entry e WHERE e.task_id=t.id) AS total_cnt,
                      (SELECT COUNT(*) FROM bulu_entry e WHERE e.task_id=t.id AND e.status='draft') AS draft_cnt,
                      (SELECT COUNT(*) FROM bulu_entry e WHERE e.task_id=t.id AND e.status='submitted') AS submitted_cnt,
                      (SELECT COUNT(*) FROM bulu_entry e WHERE e.task_id=t.id AND e.status='approved') AS approved_cnt,
                      (SELECT COUNT(*) FROM bulu_entry e WHERE e.task_id=t.id AND e.status='rejected') AS rejected_cnt,
                      COALESCE((SELECT SUM(CAST(json_extract(e.data_json,'$.total_credit_limit') AS REAL))
                                FROM bulu_entry e WHERE e.task_id=t.id AND e.status<>'rejected'),0) AS total_amount
               FROM bulu_task t LEFT JOIN bulu_template tp ON tp.id=t.template_id
               ORDER BY t.id DESC"""
        ):
            out.append(_row_dict(r))
        return out
    finally:
        conn.close()


def save_task(payload: dict[str, Any], actor: str = "") -> dict[str, Any]:
    title = str(payload.get("title") or "").strip()
    if not title:
        raise ValueError("任务标题必填")
    try:
        template_id = int(payload.get("template_id"))
    except (TypeError, ValueError):
        raise ValueError("请选择补录模板")
    conn = _conn()
    try:
        if not conn.execute("SELECT id FROM bulu_template WHERE id=?", (template_id,)).fetchone():
            raise ValueError("模板不存在")
        now = _now()
        tid = payload.get("id")
        status = str(payload.get("status") or "open").strip()
        if status not in ("open", "in_progress", "submitted", "closed"):
            raise ValueError("任务状态不合法")
        fields = (title, str(payload.get("period") or "").strip(), str(payload.get("org_scope") or "").strip(),
                  str(payload.get("assignee") or "").strip(), str(payload.get("due_date") or "").strip(),
                  status, str(payload.get("note") or "").strip(), template_id)
        if tid:
            conn.execute(
                "UPDATE bulu_task SET title=?,period=?,org_scope=?,assignee=?,due_date=?,status=?,note=?,template_id=?,updated_at=? WHERE id=?",
                (*fields, now, int(tid)),
            )
            tid = int(tid)
        else:
            cur = conn.execute(
                "INSERT INTO bulu_task(title,period,org_scope,assignee,due_date,status,note,template_id,created_by,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (*fields, actor or "平台用户", now, now),
            )
            tid = int(cur.lastrowid)
        _audit(conn, actor, "保存任务", {"task_id": tid, "title": title, "status": status})
        conn.commit()
        row = conn.execute("SELECT * FROM bulu_task WHERE id=?", (tid,)).fetchone()
        return _row_dict(row)
    finally:
        conn.close()


def delete_task(task_id: int, actor: str = "") -> dict[str, Any]:
    conn = _conn()
    try:
        n = conn.execute("DELETE FROM bulu_entry WHERE task_id=?", (task_id,)).rowcount
        conn.execute("DELETE FROM bulu_task WHERE id=?", (task_id,))
        _audit(conn, actor, "删除任务", {"task_id": task_id, "entries": n})
        conn.commit()
        _sync_snapshot_safe()
        return {"deleted_task": task_id, "deleted_entries": n}
    finally:
        conn.close()


# ---------------- 填报 ----------------

def list_entries(task_id: int, status: str = "") -> dict[str, Any]:
    conn = _conn()
    try:
        task = conn.execute("SELECT * FROM bulu_task WHERE id=?", (task_id,)).fetchone()
        if not task:
            raise ValueError("任务不存在")
        tp = conn.execute("SELECT * FROM bulu_template WHERE id=?", (task["template_id"],)).fetchone()
        schema = _template_schema(tp) if tp else {}
        sql = "SELECT * FROM bulu_entry WHERE task_id=?"
        params: list[Any] = [task_id]
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY id"
        rows = []
        for r in conn.execute(sql, params):
            d = _row_dict(r)
            try:
                d["data"] = json.loads(d.pop("data_json") or "{}")
            except Exception:
                d["data"] = {}
            rows.append(d)
        return {"task": _row_dict(task), "template": {"id": tp["id"], "name": tp["name"], "code": tp["code"]} if tp else None,
                "schema": schema, "entries": rows}
    finally:
        conn.close()


def save_entries(task_id: int, rows: Iterable[dict[str, Any]], actor: str = "", submit: bool = False) -> dict[str, Any]:
    conn = _conn()
    try:
        task = conn.execute("SELECT * FROM bulu_task WHERE id=?", (task_id,)).fetchone()
        if not task:
            raise ValueError("任务不存在")
        if task["status"] == "closed" and not task["status"] == "closed":
            pass
        tp = conn.execute("SELECT * FROM bulu_template WHERE id=?", (task["template_id"],)).fetchone()
        if not tp:
            raise ValueError("模板不存在")
        schema = _template_schema(tp)
        now = _now()
        saved: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        seen_keys: dict[str, int] = {}
        for i, item in enumerate(rows):
            data = item.get("data") if isinstance(item, dict) and "data" in item else item
            if not isinstance(data, dict):
                errors.append({"row": i + 1, "errors": ["行数据格式错误"]})
                continue
            clean, errs = validate_row(schema, data, i)
            rk = _row_key(schema, clean)
            if rk in seen_keys:
                errs.append(f"第 {i + 1} 行：唯一键重复（{rk}）")
            seen_keys[rk] = i
            if errs:
                errors.append({"row": i + 1, "row_key": rk, "errors": errs})
                continue
            entry_id = item.get("id") if isinstance(item, dict) else None
            status = "submitted" if submit else "draft"
            if entry_id:
                ex = conn.execute("SELECT * FROM bulu_entry WHERE id=? AND task_id=?", (int(entry_id), task_id)).fetchone()
                if not ex:
                    errors.append({"row": i + 1, "errors": ["记录不存在"]})
                    continue
                conn.execute(
                    "UPDATE bulu_entry SET row_key=?,data_json=?,status=?,submitted_by=?,submitted_at=?,updated_at=? WHERE id=?",
                    (rk, json.dumps(clean, ensure_ascii=False), status,
                     actor if submit else ex["submitted_by"], now if submit else ex["submitted_at"], now, int(entry_id)),
                )
                eid = int(entry_id)
            else:
                ex = conn.execute("SELECT id,status FROM bulu_entry WHERE task_id=? AND row_key=?", (task_id, rk)).fetchone()
                if ex:
                    # 同一业务键已存在：覆盖为草稿/提交
                    conn.execute(
                        "UPDATE bulu_entry SET data_json=?,status=?,submitted_by=?,submitted_at=?,updated_at=? WHERE id=?",
                        (json.dumps(clean, ensure_ascii=False), status if status == "submitted" else ex["status"],
                         actor if submit else "", now if submit else "", now, ex["id"]),
                    )
                    eid = int(ex["id"])
                else:
                    cur = conn.execute(
                        "INSERT INTO bulu_entry(task_id,template_id,row_key,data_json,status,submitted_by,submitted_at,created_by,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (task_id, task["template_id"], rk, json.dumps(clean, ensure_ascii=False), status,
                         actor if submit else "", now if submit else "", actor, now, now),
                    )
                    eid = int(cur.lastrowid)
            saved.append({"id": eid, "row_key": rk, "data": clean, "status": status})
        # 任务状态随填报联动
        if saved and task["status"] == "open":
            conn.execute("UPDATE bulu_task SET status='in_progress', updated_at=? WHERE id=?", (now, task_id))
        if submit and saved:
            conn.execute("UPDATE bulu_task SET status='submitted', updated_at=? WHERE id=?", (now, task_id))
        _audit(conn, actor, "保存填报" if not submit else "提交填报",
               {"task_id": task_id, "saved": len(saved), "errors": len(errors), "submit": submit})
        conn.commit()
    finally:
        conn.close()
    sync = _sync_snapshot_safe()
    return {"saved": saved, "errors": errors, "sync": sync}


def review_entry(entry_id: int, action: str, note: str = "", actor: str = "") -> dict[str, Any]:
    if action not in ("approve", "reject", "reset"):
        raise ValueError("审核动作不支持")
    conn = _conn()
    try:
        r = conn.execute("SELECT * FROM bulu_entry WHERE id=?", (entry_id,)).fetchone()
        if not r:
            raise ValueError("记录不存在")
        now = _now()
        if action == "approve":
            conn.execute("UPDATE bulu_entry SET status='approved', reviewed_by=?, reviewed_at=?, review_note=?, updated_at=? WHERE id=?",
                         (actor, now, note, now, entry_id))
        elif action == "reject":
            conn.execute("UPDATE bulu_entry SET status='rejected', reviewed_by=?, reviewed_at=?, review_note=?, updated_at=? WHERE id=?",
                         (actor, now, note, now, entry_id))
        else:
            conn.execute("UPDATE bulu_entry SET status='draft', reviewed_by='', reviewed_at='', review_note='', updated_at=? WHERE id=?",
                         (now, entry_id))
        _audit(conn, actor, "审核-" + action, {"entry_id": entry_id, "note": note})
        conn.commit()
        row = conn.execute("SELECT * FROM bulu_entry WHERE id=?", (entry_id,)).fetchone()
        d = _row_dict(row)
        d["data"] = json.loads(d.pop("data_json") or "{}")
    finally:
        conn.close()
    sync = _sync_snapshot_safe()
    return {"entry": d, "sync": sync}


def review_task(task_id: int, note: str = "", actor: str = "") -> dict[str, Any]:
    conn = _conn()
    try:
        now = _now()
        n = conn.execute(
            "UPDATE bulu_entry SET status='approved', reviewed_by=?, reviewed_at=?, review_note=?, updated_at=? WHERE task_id=? AND status='submitted'",
            (actor, now, note, now, task_id),
        ).rowcount
        conn.execute("UPDATE bulu_task SET status='closed', updated_at=? WHERE id=?", (now, task_id))
        _audit(conn, actor, "批量审核通过", {"task_id": task_id, "rows": n, "note": note})
        conn.commit()
    finally:
        conn.close()
    sync = _sync_snapshot_safe()
    return {"approved": n, "sync": sync}


# ---------------- GBase 补录快照（纳入补录归档） ----------------

SNAPSHOT_COLUMNS = [
    "ROW_KEY", "TASK_ID", "TASK_TITLE", "PERIOD", "ORG_SCOPE", "ASSIGNEE",
    "ORG_TYPE", "CUST_NAME", "CREDIT_CODE", "SERIAL_NO",
    "LIMIT_DEPOSIT", "LIMIT_CD", "LIMIT_FUNDING", "LIMIT_FIXED_INCOME", "LIMIT_OTHER", "TOTAL_CREDIT_LIMIT",
    "CURRENCY", "UNIT", "START_DATE", "END_DATE", "REVOLVING", "TEMPORARY",
    "STATUS", "SUBMITTED_BY", "SUBMITTED_AT", "REVIEWED_BY", "REVIEWED_AT", "UPDATED_AT",
]


def _gbase_write(sql: str, params: tuple = ()) -> None:
    from . import db
    conn = db.connect()
    try:
        cur = conn.cursor()
        try:
            db.execute(cur, sql, params)
            jdbc = getattr(conn, "jconn", None)
            if jdbc is None or not jdbc.getAutoCommit():
                conn.commit()
        finally:
            cur.close()
    finally:
        conn.close()


def _ensure_snapshot_table() -> None:
    cols = []
    from . import db as _db
    is_gbase = _db.current_backend() == "gbase"
    vlen = 1000 if is_gbase else 255
    for c in SNAPSHOT_COLUMNS:
        if c in ("TASK_ID",):
            cols.append(f"`{c}` BIGINT DEFAULT NULL")
        elif c in ("LIMIT_DEPOSIT", "LIMIT_CD", "LIMIT_FUNDING", "LIMIT_FIXED_INCOME", "LIMIT_OTHER", "TOTAL_CREDIT_LIMIT"):
            cols.append(f"`{c}` DECIMAL(24,2) DEFAULT NULL")
        else:
            cols.append(f"`{c}` VARCHAR({vlen}) DEFAULT NULL")
    eng = "EXPRESS" if is_gbase else "InnoDB"
    _gbase_write(
        f"CREATE TABLE IF NOT EXISTS {SNAPSHOT_TABLE} (" + ",".join(cols) +
        f") ENGINE={eng} DEFAULT CHARSET=utf8mb4 COMMENT='补录快照[27]-风险管理与法律部/同业客户授信录入(源:metricquery 数据补录模块)'"
    )


def _q(v: Any) -> str:
    if v is None or v == "":
        return "NULL"
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return str(v)
    return "'" + str(v).replace("\\", "\\\\").replace("'", "''") + "'"


def sync_snapshot() -> dict[str, Any]:
    """将「同业客户授信录入」模板的全部有效历史记录增量同步到 GBase 归档表（单份全量，不按日快照）。"""
    conn = _conn()
    try:
        rows = []
        for r in conn.execute(
            """SELECT e.*, t.title, t.period, t.org_scope, t.assignee
               FROM bulu_entry e
               JOIN bulu_task t ON t.id=e.task_id
               JOIN bulu_template tp ON tp.id=e.template_id
               WHERE e.status <> 'rejected' AND tp.code = ?
               ORDER BY e.task_id, e.id""",
            (DEFAULT_TEMPLATE["code"],),
        ):
            rows.append((r, json.loads(r["data_json"] or "{}")))
        desired = {(int(r["task_id"]), str(r["row_key"])): (r, d) for r, d in rows}
        _ensure_snapshot_table()
        from . import db
        gconn = db.connect()
        try:
            cur = gconn.cursor()
            try:
                db.execute(cur, f"SELECT TASK_ID, ROW_KEY FROM {SNAPSHOT_TABLE}")
                existing = set()
                for row in cur.fetchall():
                    try:
                        existing.add((int(row[0]), str(row[1])))
                    except Exception:
                        pass
                # 1) 删除已删除/已驳回/不再属于本模板的记录
                for tid, rk in sorted(existing - set(desired)):
                    db.execute(cur, f"DELETE FROM {SNAPSHOT_TABLE} WHERE TASK_ID={int(tid)} AND ROW_KEY={_q(rk)}")
                # 2) 按业务主键增量更新/插入
                cols = ",".join("`" + c + "`" for c in SNAPSHOT_COLUMNS)
                for (tid, rk), (r, d) in desired.items():
                    db.execute(cur, f"DELETE FROM {SNAPSHOT_TABLE} WHERE TASK_ID={int(tid)} AND ROW_KEY={_q(rk)}")
                    vals = [
                        r["row_key"], r["task_id"], r["title"], r["period"], r["org_scope"], r["assignee"],
                        d.get("org_type"), d.get("cust_name"), d.get("credit_code"), d.get("serial_no"),
                        d.get("limit_deposit"), d.get("limit_cd"), d.get("limit_funding"),
                        d.get("limit_fixed_income"), d.get("limit_other"), d.get("total_credit_limit"),
                        d.get("currency"), d.get("unit"), d.get("start_date"), d.get("end_date"),
                        d.get("revolving"), d.get("temporary"), r["status"],
                        r["submitted_by"], r["submitted_at"], r["reviewed_by"], r["reviewed_at"], r["updated_at"],
                    ]
                    db.execute(cur, f"INSERT INTO {SNAPSHOT_TABLE} ({cols}) VALUES (" + ",".join(_q(v) for v in vals) + ")")
                jdbc = getattr(gconn, "jconn", None)
                if jdbc is not None and not jdbc.getAutoCommit():
                    gconn.commit()
            finally:
                cur.close()
        finally:
            gconn.close()
        etl = _dt.date.today().strftime("%Y%m%d")
        snap = _now()
        # 归档日志保留最近同步批次信息（不是数据快照）
        try:
            _gbase_write(
                "DELETE FROM ods.ods_rec_archive_log WHERE etl_date=? AND target_tbl=?",
                (etl, SNAPSHOT_TABLE),
            )
            _gbase_write(
                "INSERT INTO ods.ods_rec_archive_log (etl_date, seq_no, src_view, target_tbl, row_cnt, status, err_msg, snap_time) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (etl, SNAPSHOT_SEQ, "metricquery.bulu", SNAPSHOT_TABLE, len(desired), "OK", "", snap),
            )
        except Exception:
            pass
        result = {"ok": True, "etl_date": etl, "sync_time": snap, "rows": len(desired), "table": SNAPSHOT_TABLE}
        conn2 = _conn()
        try:
            conn2.execute("INSERT INTO bulu_meta(k,v) VALUES('last_sync',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                          (json.dumps(result, ensure_ascii=False),))
            conn2.execute("DELETE FROM bulu_meta WHERE k='last_sync_error'")
            conn2.commit()
        finally:
            conn2.close()
        return result
    finally:
        conn.close()

def _sync_snapshot_safe() -> dict[str, Any]:
    try:
        return sync_snapshot()
    except Exception as e:  # noqa: BLE001 — 返回错误给界面，不静默吞掉
        err = {"ok": False, "error": str(e)[:500], "ts": _now()}
        try:
            conn = _connect()
            try:
                conn.execute("INSERT INTO bulu_meta(k,v) VALUES('last_sync_error',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                             (json.dumps(err, ensure_ascii=False),))
                conn.commit()
            finally:
                conn.close()
        except Exception:
            pass
        return err


def sync_status() -> dict[str, Any]:
    conn = _conn()
    try:
        out = {}
        for r in conn.execute("SELECT k,v FROM bulu_meta WHERE k IN ('last_sync','last_sync_error')"):
            try:
                out[r["k"]] = json.loads(r["v"])
            except Exception:
                out[r["k"]] = r["v"]
        out.setdefault("target_table", SNAPSHOT_TABLE)
        return out
    finally:
        conn.close()


# ---------------- Excel 导入 / 导出（纯标准库） ----------------

_NS_MAIN = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_NS_REL = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"


def _col_index(ref: str) -> int:
    m = re.match(r"([A-Z]+)", ref or "")
    if not m:
        return 0
    n = 0
    for ch in m.group(1):
        n = n * 26 + (ord(ch) - 64)
    return n - 1


def parse_xlsx_rows(raw: bytes) -> list[list[Any]]:
    """读取 xlsx 第一个工作表为二维数组（支持共享字符串、内联字符串、数字）。"""
    zf = zipfile.ZipFile(io.BytesIO(raw))
    shared: list[str] = []
    if "xl/sharedStrings.xml" in zf.namelist():
        root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
        for si in root.findall(f"{_NS_MAIN}si"):
            texts = [t.text or "" for t in si.iter(f"{_NS_MAIN}t")]
            shared.append("".join(texts))
    # locate first sheet
    sheet_path = "xl/worksheets/sheet1.xml"
    if "xl/workbook.xml" in zf.namelist():
        wb = ET.fromstring(zf.read("xl/workbook.xml"))
        first = wb.find(f"{_NS_MAIN}sheets/{_NS_MAIN}sheet")
        if first is not None:
            rid = first.attrib.get(f"{_NS_REL}id")
            rels = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
            for rel in rels:
                if rel.attrib.get("Id") == rid:
                    tgt = rel.attrib.get("Target", "")
                    if not tgt.startswith("xl/"):
                        tgt = "xl/" + tgt.lstrip("/")
                    sheet_path = tgt
                    break
    root = ET.fromstring(zf.read(sheet_path))
    out: list[list[Any]] = []
    for row in root.iter(f"{_NS_MAIN}row"):
        cells: dict[int, Any] = {}
        maxc = -1
        for c in row.findall(f"{_NS_MAIN}c"):
            idx = _col_index(c.attrib.get("r", "A1"))
            t = c.attrib.get("t", "")
            v = c.find(f"{_NS_MAIN}v")
            if t == "s" and v is not None and v.text is not None:
                try:
                    val: Any = shared[int(v.text)]
                except Exception:
                    val = v.text
            elif t == "inlineStr":
                is_el = c.find(f"{_NS_MAIN}is")
                val = "".join(x.text or "" for x in is_el.iter(f"{_NS_MAIN}t")) if is_el is not None else ""
            elif t == "b" and v is not None:
                val = (v.text or "") == "1"
            else:
                val = v.text if v is not None else ""
            cells[idx] = val
            maxc = max(maxc, idx)
        line = [cells.get(i, "") for i in range(maxc + 1)] if maxc >= 0 else []
        if any(not _is_empty(x) for x in line):
            out.append(line)
    return out


def _excel_date_to_iso(v: Any) -> str:
    if isinstance(v, (int, float)) or (isinstance(v, str) and re.match(r"^\d{5}(\.\d+)?$", v.strip())):
        try:
            serial = int(float(v))
            return (_dt.date(1899, 12, 30) + _dt.timedelta(days=serial)).isoformat()
        except Exception:
            pass
    s = str(v).strip()
    m = re.match(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})", s)
    if m:
        return f"{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    return s


def import_xlsx(task_id: int, raw: bytes, actor: str = "", submit: bool = False) -> dict[str, Any]:
    rows = parse_xlsx_rows(raw)
    if not rows:
        raise ValueError("Excel 没有可读取的数据行")
    header = [str(x).strip() for x in rows[0]]
    conn = _conn()
    try:
        task = conn.execute("SELECT * FROM bulu_task WHERE id=?", (task_id,)).fetchone()
        if not task:
            raise ValueError("任务不存在")
        tp = conn.execute("SELECT * FROM bulu_template WHERE id=?", (task["template_id"],)).fetchone()
        schema = _template_schema(tp)
    finally:
        conn.close()
    label_to_key = {f["label"]: f["key"] for f in schema.get("fields", [])}
    key_to_field = {f["key"]: f for f in schema.get("fields", [])}
    data_rows = []
    skipped_guide = 0
    for ra in rows[1:]:
        mapped: dict[str, Any] = {}
        for i, lab in enumerate(header):
            key = label_to_key.get(lab)
            if key and i < len(ra):
                val = ra[i]
                if key_to_field[key].get("type") == "date":
                    val = _excel_date_to_iso(val) if not _is_empty(val) else ""
                mapped[key] = val
        # 模板第 2 行为填写说明（含“下拉选项/校验关系”），跳过
        if any(isinstance(v, str) and ("下拉选项" in v or "校验关系" in v or "可做为" in v) for v in mapped.values()):
            skipped_guide += 1
            continue
        if not any(not _is_empty(v) for v in mapped.values()):
            continue
        data_rows.append(mapped)
    if not data_rows:
        raise ValueError("Excel 中没有有效数据行（需与模板表头一致）")
    res = save_entries(task_id, [{"data": d} for d in data_rows], actor=actor, submit=submit)
    res["imported"] = len(data_rows)
    res["skipped_guide_rows"] = skipped_guide
    res["headers_unmatched"] = [h for h in header if h and h not in label_to_key]
    return res


def export_xlsx(task_id: int) -> tuple[bytes, str]:
    conn = _conn()
    try:
        task = conn.execute("SELECT * FROM bulu_task WHERE id=?", (task_id,)).fetchone()
        if not task:
            raise ValueError("任务不存在")
        tp = conn.execute("SELECT * FROM bulu_template WHERE id=?", (task["template_id"],)).fetchone()
        schema = _template_schema(tp)
        fields = schema.get("fields") or []
        entries = []
        for r in conn.execute("SELECT * FROM bulu_entry WHERE task_id=? AND status<>'rejected' ORDER BY id", (task_id,)):
            d = json.loads(r["data_json"] or "{}")
            entries.append((r, d))
    finally:
        conn.close()
    headers = [f["label"] for f in fields] + ["状态", "提交人", "提交时间", "审核人", "审核时间", "审核意见"]
    rows = []
    for r, d in entries:
        rows.append([d.get(f["key"], "") for f in fields] +
                    [r["status"], r["submitted_by"], r["submitted_at"], r["reviewed_by"], r["reviewed_at"], r["review_note"]])
    widths = [max(10, min(28, int(f.get("width", 120) / 7))) for f in fields] + [10, 12, 18, 12, 18, 20]
    xb = xlsx_writer.build_xlsx([{"name": "授信补录", "headers": headers, "rows": rows, "widths": widths}])
    fname = f"同业客户授信补录_{task['period'] or task_id}.xlsx"
    return xb, fname
