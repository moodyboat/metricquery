# -*- coding: utf-8 -*-
"""字段级质量检核规则引擎（码值联动 + 自动生成 + 定期监控）。

设计来源：中台原数据管控平台（达梦 `gdgp_dataquality`）的规则生成思路——
规则模板化（唯一/非空/码值/值域范围/长度/主外键/表行数/日期格式/自定义）、
按目标表与字段批量生成、按表分组调度、每条规则同时产出总行数与违规行/样例。
本模块不复制其静态 SQL，而是复用新平台的权威元数据与码值资产：

1. 码值联动：enum 规则只保存“码值域引用”（标准码表编号 / DWD 字段枚举 / ODS 字段枚举 / DIM 表），
   执行时实时读取允许码值，因此新增或调整码值无需改规则；不再固化 `not in ('...')` 列表。
2. 自动生成：从生产 DIM `dim_dwd_standard_map + dim_dw_standard_code`、`dim_dwd_field_enum`、
   `dim_ods_field_enum`、治理库非空约束及统一社会信用代码标准，幂等生成规则。
3. 定期监控：规则与结果落本地 `governance.db`（`dq_rules` / `dq_rule_runs` / `dq_rule_results`），
   随平台每日定时任务执行，也支持按需后台执行与单条即时检核。
4. 只读安全：只执行 SELECT 聚合查询；表名/字段名来自白名单元数据并做标识符校验；
   任何码值域为空或查询异常都记为 error，杜绝把配置异常误判成数据违规。
"""
from __future__ import annotations

import hashlib
import json
import logging
import queue
import re
import threading
import time
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional

from . import db, gov_store, governance

logger = logging.getLogger(__name__)

RULE_TYPES: dict[str, dict[str, str]] = {
    "enum": {"label": "码值合法性", "short": "码值", "desc": "非空取值须落在联动的标准码表/字段枚举/DIM 码表范围内"},
    "non_null": {"label": "非空", "short": "非空", "desc": "字段不得为 NULL（字符型可同时检查空白串）"},
    "length": {"label": "长度", "short": "长度", "desc": "字段字符长度/字节长度符合精确值或上下限"},
    "range": {"label": "值域范围", "short": "范围", "desc": "数值型字段取值在声明的最小值与最大值之间"},
    "unique": {"label": "唯一性", "short": "唯一", "desc": "单字段或联合字段在检核范围内不得重复"},
    "referential": {"label": "主外键/引用完整性", "short": "引用", "desc": "字段非空取值须能在参照表字段中找到"},
    "row_count": {"label": "表行数", "short": "行数", "desc": "检核范围内记录数满足最小/最大行数阈值"},
    "date_valid": {"label": "日期格式", "short": "日期", "desc": "日期字符串须匹配声明格式"},
    "custom": {"label": "自定义条件", "short": "自定义", "desc": "满足自定义只读条件表达式的行数"},
}

CODE_DOMAINS: dict[str, str] = {
    "standard_code": "标准码表",
    "dwd_field_enum": "DWD 字段枚举",
    "ods_field_enum": "ODS 字段枚举",
    "dim_table": "DIM 码表",
}

STATUS_LABELS: dict[str, str] = {
    "pass": "通过",
    "fail": "未通过",
    "error": "异常",
    "no_data": "无数据",
    "skipped": "已跳过",
    "never": "未运行",
}

_DATE_COL_PRIORITY = ("ETL_DATE", "DATA_DT", "ETL_DT", "DATA_DATE")
_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_SAFE_REGEX_RE = re.compile(r"^[\^$\dA-Za-z_\[\]\(\)\{\}\|\?\+\*\.\-,\:\s]+$")
_CUSTOM_FORBIDDEN_RE = re.compile(
    r"(;|--|/\*|\*/|\b(insert|update|delete|drop|alter|truncate|create|grant|revoke|replace|call|exec|execute)\b)",
    re.I,
)
_MAX_DISTINCT = 1000
_KEEP_RUNS = 30
_SCHEMA_LOCK = threading.Lock()
_SCHEMA_PATH = ""
_BG_LOCK = threading.Lock()
_BG_STATE: dict[str, Any] = {
    "running": False,
    "started_at": "",
    "finished_at": "",
    "run_id": None,
    "error": "",
}

_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS dq_rules (
    id TEXT PRIMARY KEY,
    dedupe_key TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    rule_type TEXT NOT NULL,
    layer TEXT NOT NULL DEFAULT '',
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL DEFAULT '',
    code_domain TEXT NOT NULL DEFAULT '',
    code_ref TEXT NOT NULL DEFAULT '',
    params_json TEXT NOT NULL DEFAULT '{}',
    scope_json TEXT NOT NULL DEFAULT '{}',
    source TEXT NOT NULL DEFAULT 'auto',
    status TEXT NOT NULL DEFAULT 'active',
    severity TEXT NOT NULL DEFAULT 'P1',
    description TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_run_at TEXT NOT NULL DEFAULT '',
    last_status TEXT NOT NULL DEFAULT '',
    last_total_rows INTEGER NOT NULL DEFAULT 0,
    last_checked_rows INTEGER NOT NULL DEFAULT 0,
    last_violation_rows INTEGER NOT NULL DEFAULT 0,
    last_violation_rate REAL NOT NULL DEFAULT 0,
    last_data_date TEXT NOT NULL DEFAULT '',
    last_error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_dq_rules_type ON dq_rules(rule_type);
CREATE INDEX IF NOT EXISTS idx_dq_rules_layer ON dq_rules(layer);
CREATE INDEX IF NOT EXISTS idx_dq_rules_status ON dq_rules(last_status);
CREATE INDEX IF NOT EXISTS idx_dq_rules_table ON dq_rules(schema_name, table_name);

CREATE TABLE IF NOT EXISTS dq_rule_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    trigger_type TEXT NOT NULL DEFAULT 'manual',
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL DEFAULT '',
    elapsed_ms INTEGER NOT NULL DEFAULT 0,
    rule_count INTEGER NOT NULL DEFAULT 0,
    pass_cnt INTEGER NOT NULL DEFAULT 0,
    fail_cnt INTEGER NOT NULL DEFAULT 0,
    error_cnt INTEGER NOT NULL DEFAULT 0,
    skipped_cnt INTEGER NOT NULL DEFAULT 0,
    nodata_cnt INTEGER NOT NULL DEFAULT 0,
    total_violation_rows INTEGER NOT NULL DEFAULT 0,
    message TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS dq_rule_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL,
    rule_id TEXT NOT NULL,
    status TEXT NOT NULL,
    total_rows INTEGER NOT NULL DEFAULT 0,
    checked_rows INTEGER NOT NULL DEFAULT 0,
    violation_rows INTEGER NOT NULL DEFAULT 0,
    violation_rate REAL NOT NULL DEFAULT 0,
    data_date TEXT NOT NULL DEFAULT '',
    detail_json TEXT NOT NULL DEFAULT '{}',
    sql_text TEXT NOT NULL DEFAULT '',
    error_msg TEXT NOT NULL DEFAULT '',
    elapsed_ms INTEGER NOT NULL DEFAULT 0,
    checked_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dq_results_run ON dq_rule_results(run_id);
CREATE INDEX IF NOT EXISTS idx_dq_results_rule ON dq_rule_results(rule_id, run_id DESC);
"""


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _ensure_schema() -> None:
    global _SCHEMA_PATH
    gov_store.ensure_initialized()
    path = str(gov_store.db_path())
    with _SCHEMA_LOCK:
        if _SCHEMA_PATH == path:
            return
        conn = gov_store._connect()
        try:
            conn.executescript(_TABLES_SQL)
            conn.commit()
        finally:
            conn.close()
        _SCHEMA_PATH = path


def _ident(name: str, label: str = "标识符") -> str:
    value = str(name or "").strip()
    if not _IDENT_RE.match(value):
        raise ValueError(f"非法{label}: {name!r}")
    return value


def _table_sql(schema: str, table: str) -> str:
    return f"`{_ident(schema, '库名')}`.`{_ident(table, '表名')}`"


def _as_int(v: Any) -> int:
    if v is None:
        return 0
    if isinstance(v, bool):
        return int(v)
    try:
        if isinstance(v, Decimal):
            return int(v)
        return int(float(str(v)))
    except (TypeError, ValueError):
        return 0


def _code_raw(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, bytes):
        try:
            return v.decode("utf-8").strip()
        except UnicodeDecodeError:
            return v.decode("gb18030", "ignore").strip()
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, Decimal):
        s = format(v, "f")
    elif isinstance(v, float):
        s = format(v, "f").rstrip("0").rstrip(".")
    else:
        s = str(v)
    s = s.strip()
    if re.fullmatch(r"-?\d+\.0+", s):
        s = s.split(".", 1)[0]
    return s


def _code_key(v: Any) -> Optional[str]:
    """码值比较键：去首尾空白、去十进制定点尾零、忽略大小写。"""
    if v is None:
        return None
    raw = _code_raw(v)
    if raw == "":
        return ""
    return raw.casefold()


def _render_sql(sql: str, params: list[Any]) -> str:
    """仅用于结果展示：把占位符替换成可读字面量，不用于执行。"""
    out = sql
    for p in params:
        if p is None:
            lit = "NULL"
        elif isinstance(p, (int, float, Decimal)):
            lit = str(p)
        else:
            lit = "'" + str(p).replace("'", "''") + "'"
        out = out.replace("?", lit, 1)
    return out


# ------------------------------------------------------------------ 码值域解析
def _resolve_codes(rule: dict[str, Any], cache: dict[str, Any]) -> dict[str, Any]:
    domain = str(rule.get("code_domain") or "").strip()
    ref = str(rule.get("code_ref") or "").strip()
    if not domain:
        raise ValueError("规则未配置码值域")
    key = (domain, ref, str(rule.get("table_name") or "").upper(), str(rule.get("column_name") or "").upper())
    lock: threading.Lock = cache["lock"]
    with lock:
        hit = cache["codes"].get(key)
    if hit is not None:
        return hit

    if domain == "standard_code":
        if not ref:
            raise ValueError("标准码值规则缺少标准编号")
        rows = db.fetch_all(
            "SELECT DW_CODE, DW_COMMENT FROM dim.dim_dw_standard_code WHERE UPPER(STANDARD_NO) = ?",
            (ref.upper(),),
        )
        display = f"标准码表 {ref.upper()}"
    elif domain in ("dwd_field_enum", "ods_field_enum"):
        table_name = str(rule.get("table_name") or "").upper()
        column_name = str(rule.get("column_name") or "").upper()
        if domain == "dwd_field_enum":
            rows = db.fetch_all(
                "SELECT field_code, field_label FROM dim.dim_dwd_field_enum "
                "WHERE UPPER(dwd_table) = ? AND UPPER(dwd_column) = ?",
                (table_name, column_name),
            )
        else:
            rows = db.fetch_all(
                "SELECT field_code, field_label FROM dim.dim_ods_field_enum "
                "WHERE UPPER(ods_table) = ? AND UPPER(ods_column) = ?",
                (table_name, column_name),
            )
        display = f"{CODE_DOMAINS[domain]} {table_name}.{column_name}"
    elif domain == "dim_table":
        parts = ref.split(".")
        if len(parts) != 3:
            raise ValueError("DIM 码表引用须为 schema.table.column")
        sch, tbl, col = (_ident(x, "码表标识符") for x in parts)
        rows = db.fetch_all(f"SELECT DISTINCT `{col}` FROM `{sch}`.`{tbl}`")
        display = f"DIM 码表 {ref}"
    else:
        raise ValueError(f"不支持的码值域: {domain}")

    codes: set[str] = set()
    labels: dict[str, str] = {}
    for row in rows:
        raw_code = row[0] if len(row) > 0 else None
        label = row[1] if len(row) > 1 else ""
        if raw_code is None:
            continue
        k = _code_key(raw_code)
        if k is None:
            continue
        codes.add(k)
        if label and k not in labels:
            labels[k] = str(label).strip()

    # DWD 字段已核定实值（治理库 ont_field_enum_values）纳入允许域：
    # 生产 DWD 中许多字段直接落源系统码或中文名（经 transcode_ref 对应标准码），
    # 仅按企业标准 dw_code 比对会把全部历史合法值误判为违规。
    if domain in ("standard_code", "dwd_field_enum") and str(rule.get("schema_name") or "") == "dwd":
        try:
            table_id = "dwd." + str(rule.get("table_name") or "").strip().lower()
            column_name = str(rule.get("column_name") or "").strip().upper()
            if domain == "standard_code":
                o_rows = gov_store.query_all(
                    "SELECT raw_code, direct_std, transcode_ref FROM ont_field_enum_values "
                    "WHERE lower(table_id)=? AND upper(column_name)=? AND val_kind='VALUE'",
                    (table_id, column_name),
                )
                for o in o_rows:
                    if str(o.get("direct_std") or "").strip().upper() != ref.upper():
                        continue
                    raw_key = _code_key(o.get("raw_code"))
                    if not raw_key:
                        continue
                    transcode = str(o.get("transcode_ref") or "")
                    m = re.search(r"→\s*([^\s]+)", transcode)
                    if m and _code_key(m.group(1)) not in codes:
                        continue
                    codes.add(raw_key)
            else:
                o_rows = gov_store.query_all(
                    "SELECT raw_code FROM ont_field_enum_values "
                    "WHERE lower(table_id)=? AND upper(column_name)=? AND val_kind='VALUE'",
                    (table_id, column_name),
                )
                for o in o_rows:
                    raw_key = _code_key(o.get("raw_code"))
                    if raw_key:
                        codes.add(raw_key)
        except Exception:
            logger.debug("读取已核定字段实值失败，仅使用原码值域: %s.%s", rule.get("table_name"), rule.get("column_name"))

    result = {"codes": codes, "labels": labels, "count": len(codes), "display": display, "domain": domain, "ref": ref}
    with lock:
        cache["codes"][key] = result
    return result


# ------------------------------------------------------------------ 范围解析
def _resolve_scope(rule: dict[str, Any], cache: dict[str, Any], alias: str = "") -> tuple[str, list[Any], str, bool]:
    """返回 (WHERE 子句, 参数, 数据日期, 是否有最新数据)。"""
    try:
        scope = json.loads(rule.get("scope_json") or "{}")
    except (TypeError, ValueError):
        scope = {}
    mode = str(scope.get("mode") or "latest")
    if mode == "full":
        return "", [], "", True
    date_col = str(scope.get("date_col") or "").strip()
    if not date_col:
        return "", [], "", True
    date_col = _ident(date_col, "日期分区列")
    schema = _ident(rule.get("schema_name"), "库名")
    table = _ident(rule.get("table_name"), "表名")
    key = (schema, table, date_col)
    lock: threading.Lock = cache["lock"]
    with lock:
        hit = cache["scope"].get(key)
    if hit is None:
        rows = db.fetch_all(f"SELECT MAX(`{date_col}`) FROM `{schema}`.`{table}`")
        value = db.norm_cell(rows[0][0]) if rows else None
        hit = "" if value is None else str(value).strip()
        with lock:
            cache["scope"][key] = hit
    if hit == "":
        return "", [], "", False
    prefix = f"{alias}." if alias else ""
    return f" WHERE {prefix}`{date_col}` = ?", [hit], hit, True


# ------------------------------------------------------------------ 单规则执行
def _blank_condition(column: str, params: dict[str, Any]) -> str:
    check_empty = params.get("check_empty")
    if check_empty is None:
        dtype = str(params.get("data_type") or "").lower()
        check_empty = any(tok in dtype for tok in ("char", "text", "string"))
    if check_empty:
        return f"(`{column}` IS NULL OR TRIM(`{column}`) = '')"
    return f"`{column}` IS NULL"


def _execute_rule(rule: dict[str, Any], cache: dict[str, Any]) -> dict[str, Any]:
    t0 = time.perf_counter()
    result: dict[str, Any] = {
        "status": "error", "total_rows": 0, "checked_rows": 0, "violation_rows": 0,
        "violation_rate": 0.0, "data_date": "", "detail": {}, "sql_text": "", "error_msg": "",
    }
    sql_text = ""
    try:
        schema = _ident(rule.get("schema_name"), "库名")
        table = _ident(rule.get("table_name"), "表名")
        column = _ident(rule.get("column_name"), "字段名") if rule.get("column_name") else ""
        rule_type = str(rule.get("rule_type") or "")
        if rule_type not in RULE_TYPES:
            raise ValueError(f"不支持的规则类型: {rule_type}")
        try:
            params = json.loads(rule.get("params_json") or "{}")
        except (TypeError, ValueError):
            params = {}
        tbl = _table_sql(schema, table)

        where, wparams, data_date, has_data = _resolve_scope(rule, cache)
        result["data_date"] = data_date
        if not has_data:
            result["status"] = "no_data"
            result["detail"] = {"message": "日期分区列当前无最大日期值"}
            return result

        if rule_type == "enum":
            if not column:
                raise ValueError("码值规则缺少字段名")
            domain = _resolve_codes(rule, cache)
            if not domain["codes"]:
                raise ValueError(f"码值域为空（{domain['display']}），无法判定数据违规")
            max_distinct = int(params.get("max_distinct") or _MAX_DISTINCT)
            sql = (
                f"SELECT `{column}` AS v, COUNT(*) AS cnt FROM {tbl}{where} "
                f"GROUP BY `{column}` ORDER BY 2 DESC LIMIT {max_distinct + 1}"
            )
            sql_text = _render_sql(sql, wparams)
            rows = db.fetch_all(sql, wparams)
            if len(rows) > max_distinct:
                raise ValueError(f"字段枚举基数超过 {max_distinct}，疑似非码值字段，请调整或停用该规则")
            include_null = bool(params.get("include_null", False))
            include_empty = bool(params.get("include_empty", False))
            allowed = domain["codes"]
            total = 0
            checked = 0
            bad = 0
            unregistered: list[dict[str, Any]] = []
            for raw, cnt in rows:
                c = _as_int(cnt)
                total += c
                raw_s = _code_raw(raw)
                if raw is None:
                    if include_null:
                        bad += c
                        checked += c
                        if len(unregistered) < 20:
                            unregistered.append({"value": "NULL", "count": c, "reason": "空值(NULL)"})
                    continue
                if raw_s == "":
                    if not include_empty:
                        continue
                    checked += c
                    if "" not in allowed:
                        bad += c
                        if len(unregistered) < 20:
                            unregistered.append({"value": "(空字符串)", "count": c, "reason": "空字符串不在码值域"})
                    continue
                checked += c
                k = _code_key(raw_s)
                if k not in allowed:
                    bad += c
                    if len(unregistered) < 20:
                        unregistered.append({"value": raw_s, "count": c, "reason": "码值未在域内注册"})
            result.update({
                "status": "no_data" if total == 0 else ("fail" if bad else "pass"),
                "total_rows": total, "checked_rows": checked, "violation_rows": bad,
                "violation_rate": round(bad / total, 6) if total else 0.0,
                "detail": {
                    "code_domain": domain["domain"], "code_ref": domain["ref"],
                    "code_source": domain["display"], "expected_count": domain["count"],
                    "unregistered_distinct": len(unregistered), "samples": unregistered,
                },
                "sql_text": sql_text,
            })
            return result

        if rule_type == "non_null":
            if not column:
                raise ValueError("非空规则缺少字段名")
            cond = _blank_condition(column, params)
            sql = f"SELECT COUNT(*) AS total, SUM(CASE WHEN {cond} THEN 1 ELSE 0 END) AS bad FROM {tbl}{where}"
            sql_text = _render_sql(sql, wparams)
            rows = db.fetch_all(sql, wparams)
            total = _as_int(rows[0][0]) if rows else 0
            bad = _as_int(rows[0][1]) if rows and len(rows[0]) > 1 else 0
            result.update({
                "status": "no_data" if total == 0 else ("fail" if bad else "pass"),
                "total_rows": total, "checked_rows": total, "violation_rows": bad,
                "violation_rate": round(bad / total, 6) if total else 0.0,
                "detail": {"condition": "NULL 或空白串" if "TRIM" in cond else "NULL", "samples": []},
                "sql_text": sql_text,
            })
            return result

        if rule_type == "length":
            if not column:
                raise ValueError("长度规则缺少字段名")
            unit = str(params.get("unit") or "char").lower()
            fn = "LENGTH" if unit == "byte" else "CHAR_LENGTH"
            conds: list[str] = []
            pvals: list[Any] = []
            if params.get("exact") is not None:
                conds.append(f"{fn}(`{column}`) <> ?")
                pvals.append(int(params["exact"]))
            if params.get("min") is not None:
                conds.append(f"{fn}(`{column}`) < ?")
                pvals.append(int(params["min"]))
            if params.get("max") is not None:
                conds.append(f"{fn}(`{column}`) > ?")
                pvals.append(int(params["max"]))
            if not conds:
                raise ValueError("长度规则缺少 exact/min/max 参数")
            bad_expr = "(" + " OR ".join(conds) + ")"
            if params.get("flag_null"):
                bad_expr = f"(`{column}` IS NULL OR {bad_expr})"
            else:
                bad_expr = f"(`{column}` IS NOT NULL AND {bad_expr})"
            sql = f"SELECT COUNT(*) AS total, SUM(CASE WHEN {bad_expr} THEN 1 ELSE 0 END) AS bad FROM {tbl}{where}"
            all_params = wparams + pvals
            sql_text = _render_sql(sql, all_params)
            rows = db.fetch_all(sql, all_params)
            total = _as_int(rows[0][0]) if rows else 0
            bad = _as_int(rows[0][1]) if rows and len(rows[0]) > 1 else 0
            result.update({
                "status": "no_data" if total == 0 else ("fail" if bad else "pass"),
                "total_rows": total, "checked_rows": total, "violation_rows": bad,
                "violation_rate": round(bad / total, 6) if total else 0.0,
                "detail": {k: params[k] for k in ("exact", "min", "max", "unit") if params.get(k) is not None},
                "sql_text": sql_text,
            })
            return result

        if rule_type == "range":
            if not column:
                raise ValueError("值域范围规则缺少字段名")
            cvals: list[Any] = []
            conds = []
            if params.get("min") is not None:
                conds.append(f"`{column}` < ?")
                cvals.append(params["min"])
            if params.get("max") is not None:
                conds.append(f"`{column}` > ?")
                cvals.append(params["max"])
            if not conds:
                raise ValueError("值域范围规则缺少 min/max 参数")
            bad_expr = f"`{column}` IS NOT NULL AND (" + " OR ".join(conds) + ")"
            sql = f"SELECT COUNT(*) AS total, SUM(CASE WHEN {bad_expr} THEN 1 ELSE 0 END) AS bad FROM {tbl}{where}"
            all_params = wparams + cvals
            sql_text = _render_sql(sql, all_params)
            rows = db.fetch_all(sql, all_params)
            total = _as_int(rows[0][0]) if rows else 0
            bad = _as_int(rows[0][1]) if rows and len(rows[0]) > 1 else 0
            result.update({
                "status": "no_data" if total == 0 else ("fail" if bad else "pass"),
                "total_rows": total, "checked_rows": total, "violation_rows": bad,
                "violation_rate": round(bad / total, 6) if total else 0.0,
                "detail": {"min": params.get("min"), "max": params.get("max"), "samples": []},
                "sql_text": sql_text,
            })
            return result

        if rule_type == "unique":
            cols = params.get("columns") or ([column] if column else [])
            if not cols:
                raise ValueError("唯一性规则缺少字段列表")
            cols = [_ident(c, "唯一性字段") for c in cols]
            col_sql = ", ".join(f"`{c}`" for c in cols)
            where_nn = (where + " AND " if where else " WHERE ") + " AND ".join(f"`{c}` IS NOT NULL" for c in cols)
            sql_total = f"SELECT COUNT(*) FROM {tbl}{where}"
            sql_dup = (
                f"SELECT COUNT(*) AS groups_cnt, COALESCE(SUM(cnt), 0) AS dup_rows FROM ("
                f"SELECT {col_sql}, COUNT(*) AS cnt FROM {tbl}{where_nn} "
                f"GROUP BY {col_sql} HAVING COUNT(*) > 1) d"
            )
            total_rows = db.fetch_all(sql_total, wparams)
            total = _as_int(total_rows[0][0]) if total_rows else 0
            dup_rows = db.fetch_all(sql_dup, wparams)
            groups = _as_int(dup_rows[0][0]) if dup_rows else 0
            bad = _as_int(dup_rows[0][1]) if dup_rows and len(dup_rows[0]) > 1 else 0
            samples: list[dict[str, Any]] = []
            if groups:
                ssql = (
                    f"SELECT {col_sql}, COUNT(*) AS cnt FROM {tbl}{where_nn} "
                    f"GROUP BY {col_sql} HAVING COUNT(*) > 1 ORDER BY {len(cols) + 1} DESC LIMIT 10"
                )
                for r in db.fetch_all(ssql, wparams):
                    samples.append({
                        "keys": {c: _code_raw(v) for c, v in zip(cols, r[:len(cols)])},
                        "count": _as_int(r[len(cols)]) if len(r) > len(cols) else 0,
                    })
            sql_text = _render_sql(sql_dup, wparams)
            result.update({
                "status": "no_data" if total == 0 else ("fail" if bad else "pass"),
                "total_rows": total, "checked_rows": total, "violation_rows": bad,
                "violation_rate": round(bad / total, 6) if total else 0.0,
                "detail": {"columns": cols, "duplicate_groups": groups, "samples": samples},
                "sql_text": sql_text,
            })
            return result

        if rule_type == "referential":
            if not column:
                raise ValueError("引用完整性规则缺少字段名")
            ref_schema = _ident(params.get("ref_schema") or schema, "参照库名")
            ref_table = _ident(params.get("ref_table") or "", "参照表名")
            ref_column = _ident(params.get("ref_column") or "", "参照字段名")
            ref_sql = f"`{ref_schema}`.`{ref_table}`"
            ref_where, ref_wparams, ref_date, ref_has_data = _resolve_scope(rule, cache, alias="a")
            if not ref_has_data:
                result["status"] = "no_data"
                result["detail"] = {"message": "日期分区列当前无最大日期值"}
                return result
            sql = (
                f"SELECT COUNT(*) AS total, SUM(CASE WHEN a.`{column}` IS NOT NULL AND b.`{ref_column}` IS NULL THEN 1 ELSE 0 END) AS bad "
                f"FROM {tbl} a LEFT JOIN {ref_sql} b ON a.`{column}` = b.`{ref_column}`{ref_where}"
            )
            sql_text = _render_sql(sql, ref_wparams)
            rows = db.fetch_all(sql, ref_wparams)
            total = _as_int(rows[0][0]) if rows else 0
            bad = _as_int(rows[0][1]) if rows and len(rows[0]) > 1 else 0
            result.update({
                "status": "no_data" if total == 0 else ("fail" if bad else "pass"),
                "total_rows": total, "checked_rows": total, "violation_rows": bad,
                "violation_rate": round(bad / total, 6) if total else 0.0,
                "detail": {"ref": f"{ref_schema}.{ref_table}.{ref_column}", "samples": []},
                "sql_text": sql_text,
            })
            return result

        if rule_type == "row_count":
            sql = f"SELECT COUNT(*) FROM {tbl}{where}"
            sql_text = _render_sql(sql, wparams)
            rows = db.fetch_all(sql, wparams)
            total = _as_int(rows[0][0]) if rows else 0
            low = params.get("min")
            high = params.get("max")
            violated = (low is not None and total < int(low)) or (high is not None and total > int(high))
            if not has_data:
                status = "no_data"
            elif violated:
                status = "fail"
            elif total == 0 and low is None:
                status = "no_data"
            else:
                status = "pass"
            result.update({
                "status": status,
                "total_rows": total, "checked_rows": total,
                "violation_rows": 1 if violated else 0,
                "violation_rate": 1.0 if violated else 0.0,
                "detail": {"min": low, "max": high,
                           "message": f"行数 {total} 不在阈值 [{low if low is not None else '-∞'}, {high if high is not None else '+∞'}]" if violated else "行数满足阈值"},
                "sql_text": sql_text,
            })
            return result

        if rule_type == "date_valid":
            if not column:
                raise ValueError("日期格式规则缺少字段名")
            pattern = str(params.get("pattern") or r"^[0-9]{4}(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$")
            if not _SAFE_REGEX_RE.match(pattern):
                raise ValueError("日期格式表达式包含不支持的字符")
            sql = (
                f"SELECT COUNT(*) AS total, SUM(CASE WHEN `{column}` IS NOT NULL AND TRIM(`{column}`) <> '' "
                f"AND NOT (`{column}` REGEXP ?) THEN 1 ELSE 0 END) AS bad FROM {tbl}{where}"
            )
            all_params = wparams + [pattern]
            sql_text = _render_sql(sql, all_params)
            rows = db.fetch_all(sql, all_params)
            total = _as_int(rows[0][0]) if rows else 0
            bad = _as_int(rows[0][1]) if rows and len(rows[0]) > 1 else 0
            result.update({
                "status": "no_data" if total == 0 else ("fail" if bad else "pass"),
                "total_rows": total, "checked_rows": total, "violation_rows": bad,
                "violation_rate": round(bad / total, 6) if total else 0.0,
                "detail": {"pattern": pattern, "samples": []},
                "sql_text": sql_text,
            })
            return result

        if rule_type == "custom":
            condition = str(params.get("condition") or "").strip()
            if not condition or len(condition) > 500 or _CUSTOM_FORBIDDEN_RE.search(condition):
                raise ValueError("自定义条件为空、过长或包含禁止片段")
            sql = f"SELECT COUNT(*) AS total, SUM(CASE WHEN ({condition}) THEN 1 ELSE 0 END) AS bad FROM {tbl}{where}"
            sql_text = _render_sql(sql, wparams)
            rows = db.fetch_all(sql, wparams)
            total = _as_int(rows[0][0]) if rows else 0
            bad = _as_int(rows[0][1]) if rows and len(rows[0]) > 1 else 0
            result.update({
                "status": "no_data" if total == 0 else ("fail" if bad else "pass"),
                "total_rows": total, "checked_rows": total, "violation_rows": bad,
                "violation_rate": round(bad / total, 6) if total else 0.0,
                "detail": {"condition": condition, "samples": []},
                "sql_text": sql_text,
            })
            return result

        raise ValueError(f"不支持的规则类型: {rule_type}")
    except Exception as exc:  # noqa: BLE001
        logger.info("质量规则执行失败 %s: %s", rule.get("id"), exc)
        result["status"] = "error"
        result["error_msg"] = str(exc)[:500]
        result["sql_text"] = result.get("sql_text") or sql_text
    finally:
        result["elapsed_ms"] = int((time.perf_counter() - t0) * 1000)
    return result


# ------------------------------------------------------------------ 自动规则生成
def _standard_date_col(columns: dict[str, tuple[str, str]]) -> str:
    for cand in _DATE_COL_PRIORITY:
        if cand in columns:
            return columns[cand][0]
    return ""


def _collect_generation_context(refresh_live: bool = True) -> dict[str, Any]:
    """读取权威元数据与生产 DIM 码值引用，用于生成规则（只读）。"""
    live_map, live_ok = governance.get_live_tables(refresh=refresh_live)
    live_tables: set[str] = set()
    for v in (live_map or {}).values():
        # 仅对 BASE TABLE 生成规则；视图可能包含复杂下推/连接，不作为字段级检核对象。
        if str(v.get("type") or "").upper() == "TABLE":
            live_tables.add(f"{str(v.get('schema')).lower()}.{str(v.get('table')).lower()}")

    col_rows = gov_store.query_all(
        "SELECT mc.table_id, UPPER(mc.column_name) AS col_up, mc.column_name AS col_raw, "
        "COALESCE(mc.data_type,'') AS data_type, COALESCE(mc.db_comment,'') AS db_comment, "
        "COALESCE(mc.custom_cn,'') AS custom_cn FROM meta_columns mc "
        "JOIN meta_tables mt ON mt.id = mc.table_id "
        "WHERE mt.layer IN ('dwd','ods') AND mt.is_temp = 0"
    )
    table_cols: dict[str, dict[str, tuple[str, str]]] = {}
    field_labels: dict[tuple[str, str], set[str]] = {}
    for r in col_rows:
        tid = str(r["table_id"]).lower()
        col_up = str(r["col_up"]).upper()
        table_cols.setdefault(tid, {})[col_up] = (str(r["col_raw"]), str(r.get("data_type") or ""))
        labels = field_labels.setdefault((tid, col_up), set())
        for v in (r.get("db_comment"), r.get("custom_cn")):
            if v and str(v).strip():
                labels.add(str(v).strip())
    try:
        for r in gov_store.query_all(
            "SELECT LOWER(table_name) AS tbl, UPPER(column_name) AS col_up, "
            "COALESCE(col_cn,'') AS col_cn, COALESCE(de_name,'') AS de_name "
            "FROM std_field_mappings WHERE LOWER(schema_name)='dwd'"
        ):
            labels = field_labels.setdefault((f"dwd.{str(r['tbl']).lower()}", str(r['col_up']).upper()), set())
            for v in (r.get("col_cn"), r.get("de_name")):
                if v and str(v).strip():
                    labels.add(str(v).strip())
    except Exception as exc:  # noqa: BLE001
        errors.append(f"std_field_mappings: {str(exc)[:120]}")
    pk_rows = gov_store.query_all(
        "SELECT LOWER(table_name) AS tbl, COALESCE(pk_cols,'') AS pk_cols "
        "FROM meta_tables WHERE layer='dwd' AND is_temp=0 AND COALESCE(pk_cols,'')<>''"
    )

    errors: list[str] = []

    def _safe(sql: str, params: tuple | list = ()) -> list[tuple]:
        try:
            return db.fetch_all(sql, params)
        except Exception as exc:  # noqa: BLE001
            errors.append(str(exc)[:200])
            logger.warning("规则生成读取失败: %s", exc)
            return []

    # 以生产 information_schema.columns 实际列清单为准（meta_columns 可能有历史残留列）。
    live_cols: dict[str, dict[str, tuple[str, str]]] = {}
    for sch in ("dwd", "ods"):
        names = sorted({str(v.get("table") or "") for v in (live_map or {}).values()
                        if str(v.get("schema") or "").lower() == sch and str(v.get("type") or "").upper() == "TABLE"})
        for i in range(0, len(names), 120):
            chunk = [n for n in names[i:i + 120] if n]
            if not chunk:
                continue
            ph = ",".join("?" for _ in chunk)
            rows = _safe(
                f"SELECT LOWER(table_name), UPPER(column_name), column_name, COALESCE(column_type,'') "
                f"FROM information_schema.columns WHERE LOWER(table_schema) = ? AND LOWER(table_name) IN ({ph})",
                [sch] + [n.lower() for n in chunk],
            )
            for tname, col_up, col_raw, col_type in rows:
                tid = f"{sch}.{str(tname).lower()}"
                live_cols.setdefault(tid, {})[str(col_up).upper()] = (str(col_raw), str(col_type or ""))

    std_codes = _safe(
        "SELECT UPPER(STANDARD_NO), MAX(STANDARD_NAME), COUNT(DISTINCT DW_CODE) "
        "FROM dim.dim_dw_standard_code GROUP BY UPPER(STANDARD_NO)"
    )
    std_sets = {str(r[0]).upper(): (str(r[1] or ""), _as_int(r[2])) for r in std_codes if r and r[0]}
    dwd_map = _safe(
        "SELECT DISTINCT UPPER(DWD_TABLE), UPPER(DWD_COLUMN), UPPER(STANDARD_NO), "
        "COALESCE(MAX(DWD_COLUMN_NAME), '') FROM dim.dim_dwd_standard_map "
        "GROUP BY UPPER(DWD_TABLE), UPPER(DWD_COLUMN), UPPER(STANDARD_NO)"
    )
    dwd_enum = _safe(
        "SELECT UPPER(dwd_table), UPPER(dwd_column), COUNT(DISTINCT field_code) "
        "FROM dim.dim_dwd_field_enum GROUP BY UPPER(dwd_table), UPPER(dwd_column)"
    )
    ods_enum = _safe(
        "SELECT UPPER(ods_table), UPPER(ods_column), COUNT(DISTINCT field_code) "
        "FROM dim.dim_ods_field_enum GROUP BY UPPER(ods_table), UPPER(ods_column)"
    )
    non_null_rows = gov_store.query_all(
        "SELECT mc.table_id, UPPER(mc.column_name) AS col_up, mc.column_name AS col_raw, "
        "COALESCE(mc.data_type,'') AS data_type FROM meta_columns mc "
        "JOIN meta_tables mt ON mt.id = mc.table_id "
        "WHERE mt.layer IN ('dwd','ods') AND mt.is_temp = 0 AND mc.is_nullable IN ('NO','N')"
    )
    uscc_rows = gov_store.query_all(
        "SELECT LOWER(table_name) AS tbl, UPPER(column_name) AS col_up, COALESCE(col_cn,'') AS col_cn "
        "FROM std_field_mappings WHERE LOWER(schema_name)='dwd' "
        "AND (col_cn LIKE '%统一社会信用代码%' OR de_name LIKE '%统一社会信用代码%')"
    )
    return {
        "live_ok": bool(live_ok),
        "live_tables": live_tables,
        "table_cols": table_cols,
        "live_cols": live_cols,
        "std_sets": std_sets,
        "dwd_map": dwd_map,
        "dwd_enum": dwd_enum,
        "ods_enum": ods_enum,
        "non_null_rows": non_null_rows,
        "uscc_rows": uscc_rows,
        "field_labels": field_labels,
        "pk_rows": pk_rows,
        "errors": errors,
    }


def _build_rule_definitions(ctx: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    defs: list[dict[str, Any]] = []
    stats = {"dwd_standard_enum": 0, "dwd_enum_fallback": 0, "ods_enum": 0, "non_null": 0,
             "length_uscc": 0, "unique_pk": 0, "non_null_pk": 0,
             "skipped_no_table": 0, "skipped_no_column": 0}
    live = ctx["live_tables"]
    table_cols = ctx.get("live_cols") or ctx["table_cols"]

    def _add(dedupe_key: str, **fields: Any) -> None:
        fields["dedupe_key"] = dedupe_key
        fields["id"] = "QR-" + hashlib.sha1(dedupe_key.encode("utf-8")).hexdigest()[:10].upper()
        defs.append(fields)

    def _scope(schema: str, table: str) -> dict[str, Any]:
        cols = table_cols.get(f"{schema}.{table}", {})
        date_col = _standard_date_col(cols)
        return {"mode": "latest", "date_col": date_col} if date_col else {"mode": "full"}

    def _actual_column(tid: str, col_up: str) -> Optional[tuple[str, str]]:
        hit = table_cols.get(tid, {}).get(col_up.upper())
        if not hit:
            return None
        return hit[0], hit[1]

    # 1) DWD 标准码表联动码值规则（运行时读取 dim.dim_dw_standard_code）
    std_rule_fields: set[tuple[str, str]] = set()
    for row in ctx["dwd_map"]:
        dwd_table, dwd_col, std_no = (str(row[0] or "").upper(), str(row[1] or "").upper(), str(row[2] or "").upper())
        col_cn = str(row[3] or "") if len(row) > 3 else ""
        if not dwd_table or not dwd_col or not std_no:
            continue
        if std_no not in ctx["std_sets"] or ctx["std_sets"][std_no][1] <= 0:
            continue
        tbl = dwd_table.lower()
        tid = f"dwd.{tbl}"
        if tid not in live:
            stats["skipped_no_table"] += 1
            continue
        actual = _actual_column(tid, dwd_col)
        if not actual:
            stats["skipped_no_column"] += 1
            continue
        col_raw, dtype = actual
        std_name = ctx["std_sets"][std_no][0] or std_no
        std_rule_fields.add((tid, col_raw.upper()))
        _add(
            f"enum|dwd|{tbl}|{col_raw.upper()}|standard_code|{std_no}",
            name=f"DWD 码值校验 · {tbl}.{col_raw} → {std_no} {std_name}",
            rule_type="enum", layer="dwd", schema_name="dwd", table_name=tbl, column_name=col_raw,
            code_domain="standard_code", code_ref=std_no,
            params_json=json.dumps({"include_null": False, "include_empty": False, "data_type": dtype}, ensure_ascii=False),
            scope_json=json.dumps(_scope("dwd", tbl), ensure_ascii=False),
            source="auto", severity="P1",
            description=(col_cn or col_raw) + f" 取值须属于标准码表 {std_no}（{std_name}），允许码值在每次检核时从生产 dim.dim_dw_standard_code 实时读取。",
        )
        stats["dwd_standard_enum"] += 1

    # 2) DWD 字段级枚举兜底（未被标准码表规则覆盖的字段）
    for row in ctx["dwd_enum"]:
        dwd_table, dwd_col = str(row[0] or "").upper(), str(row[1] or "").upper()
        if not dwd_table or not dwd_col:
            continue
        tbl = dwd_table.lower()
        tid = f"dwd.{tbl}"
        if tid not in live:
            stats["skipped_no_table"] += 1
            continue
        actual = _actual_column(tid, dwd_col)
        if not actual:
            stats["skipped_no_column"] += 1
            continue
        col_raw, dtype = actual
        if (tid, col_raw.upper()) in std_rule_fields:
            continue
        _add(
            f"enum|dwd|{tbl}|{col_raw.upper()}|dwd_field_enum|{tbl}.{col_raw.upper()}",
            name=f"DWD 字段枚举校验 · {tbl}.{col_raw}",
            rule_type="enum", layer="dwd", schema_name="dwd", table_name=tbl, column_name=col_raw,
            code_domain="dwd_field_enum", code_ref=f"{tbl}.{col_raw.upper()}",
            params_json=json.dumps({"include_null": False, "include_empty": False, "data_type": dtype}, ensure_ascii=False),
            scope_json=json.dumps(_scope("dwd", tbl), ensure_ascii=False),
            source="auto", severity="P1",
            description=f"{tbl}.{col_raw} 取值须属于生产 dim.dim_dwd_field_enum 已登记字段码值（动态读取）。",
        )
        stats["dwd_enum_fallback"] += 1

    # 3) ODS 字段级枚举（替代中台管控平台静态 not in 列表）
    for row in ctx["ods_enum"]:
        ods_table, ods_col = str(row[0] or "").upper(), str(row[1] or "").upper()
        if not ods_table or not ods_col or ods_table.startswith("STG_"):
            continue
        tbl = ods_table.lower()
        tid = f"ods.{tbl}"
        if tid not in live:
            stats["skipped_no_table"] += 1
            continue
        actual = _actual_column(tid, ods_col)
        if not actual:
            stats["skipped_no_column"] += 1
            continue
        col_raw, dtype = actual
        _add(
            f"enum|ods|{tbl}|{col_raw.upper()}|ods_field_enum|{ods_table}.{ods_col}",
            name=f"ODS 码值校验 · {tbl}.{col_raw}",
            rule_type="enum", layer="ods", schema_name="ods", table_name=tbl, column_name=col_raw,
            code_domain="ods_field_enum", code_ref=f"{ods_table}.{ods_col}",
            params_json=json.dumps({"include_null": False, "include_empty": False, "data_type": dtype}, ensure_ascii=False),
            scope_json=json.dumps(_scope("ods", tbl), ensure_ascii=False),
            source="auto", severity="P1",
            description=f"{tbl}.{col_raw} 取值须属于生产 dim.dim_ods_field_enum 已核定字段码值（动态读取，替代静态 not in 列表）。",
        )
        stats["ods_enum"] += 1

    # 4) 元数据 NOT NULL 约束生成非空规则
    for r in ctx["non_null_rows"]:
        tid = str(r["table_id"]).lower()
        if tid not in live:
            continue
        schema, _, tbl = tid.partition(".")
        if schema not in ("dwd", "ods") or not tbl:
            continue
        actual = _actual_column(tid, str(r["col_up"]).upper())
        if not actual:
            continue
        col_raw, dtype = actual
        scope = _scope(schema, tbl)
        if scope.get("date_col") and scope["date_col"].upper() == col_raw.upper():
            continue  # 日期分区列作为范围过滤条件时无法检核空值
        _add(
            f"non_null|{schema}|{tbl}|{col_raw.upper()}|",
            name=f"{schema.upper()} 非空校验 · {tbl}.{col_raw}",
            rule_type="non_null", layer=schema, schema_name=schema, table_name=tbl, column_name=col_raw,
            code_domain="", code_ref="",
            params_json=json.dumps({"data_type": dtype, "check_empty": any(t in dtype.lower() for t in ("char", "text", "string"))}, ensure_ascii=False),
            scope_json=json.dumps(scope, ensure_ascii=False),
            source="auto", severity="P1",
            description=f"元数据声明 {tid}.{col_raw} 为非空字段（NOT NULL），检核最新分区内空值/空串行数。",
        )
        stats["non_null"] += 1

    # 5) DWD 声明主键（pk_cols）→ 唯一性 + 主键字段非空
    labels_map = ctx.get("field_labels") or {}
    for r in ctx.get("pk_rows") or []:
        tbl = str(r.get("tbl") or "").lower()
        tid = f"dwd.{tbl}"
        if tid not in live:
            continue
        tokens = [x.strip() for x in re.split(r"[+、,，/]", str(r.get("pk_cols") or "")) if x.strip()]
        mapped: list[str] = []
        ok = bool(tokens)
        for tok in tokens:
            hits = [col_up for col_up in table_cols.get(tid, {}) if tok in (labels_map.get((tid, col_up)) or set())]
            if len(hits) != 1 or hits[0] in mapped:
                ok = False
                break
            mapped.append(hits[0])
        if not ok:
            continue
        actual_cols = []
        for col_up in mapped:
            hit = _actual_column(tid, col_up)
            if not hit:
                ok = False
                break
            actual_cols.append((hit[0], hit[1]))
        if not ok or not actual_cols:
            continue
        col_up_sig = ",".join(c[0].upper() for c in actual_cols)
        scope = _scope("dwd", tbl)
        if len(actual_cols) == 1:
            cname, dtype = actual_cols[0]
            _add(
                f"unique|dwd|{tbl}|{col_up_sig}|pk",
                name=f"DWD 唯一性校验 · {tbl}.{cname}（主键）",
                rule_type="unique", layer="dwd", schema_name="dwd", table_name=tbl, column_name=cname,
                code_domain="", code_ref="",
                params_json=json.dumps({"columns": [cname], "data_type": dtype}, ensure_ascii=False),
                scope_json=json.dumps(scope, ensure_ascii=False),
                source="auto", severity="P1",
                description=f"按表元数据声明主键「{r.get('pk_cols')}」检核 {tbl}.{cname} 在最新分区内的重复行。",
            )
        else:
            _add(
                f"unique|dwd|{tbl}|{col_up_sig}|pk",
                name=f"DWD 联合唯一性校验 · {tbl}.({','.join(c[0] for c in actual_cols)})（主键）",
                rule_type="unique", layer="dwd", schema_name="dwd", table_name=tbl, column_name="",
                code_domain="", code_ref="",
                params_json=json.dumps({"columns": [c[0] for c in actual_cols], "data_type": "varchar"}, ensure_ascii=False),
                scope_json=json.dumps(scope, ensure_ascii=False),
                source="auto", severity="P1",
                description=f"按表元数据声明主键「{r.get('pk_cols')}」检核 {tbl} 联合主键在最新分区内的重复行组。",
            )
        stats["unique_pk"] += 1
        for cname, dtype in actual_cols:
            if scope.get("date_col") and scope["date_col"].upper() == cname.upper():
                continue
            _add(
                f"non_null|dwd|{tbl}|{cname.upper()}|pk",
                name=f"DWD 主键非空校验 · {tbl}.{cname}",
                rule_type="non_null", layer="dwd", schema_name="dwd", table_name=tbl, column_name=cname,
                code_domain="", code_ref="",
                params_json=json.dumps({"data_type": dtype, "check_empty": any(t in dtype.lower() for t in ("char", "text", "string"))}, ensure_ascii=False),
                scope_json=json.dumps(scope, ensure_ascii=False),
                source="auto", severity="P1",
                description=f"按表元数据声明主键「{r.get('pk_cols')}」检核 {tbl}.{cname} 在最新分区内的空值/空串。",
            )
            stats["non_null_pk"] += 1

    # 6) 统一社会信用代码长度标准（18 位）生成长度规则
    for r in ctx["uscc_rows"]:
        tbl = str(r["tbl"] or "").lower()
        tid = f"dwd.{tbl}"
        if tid not in live:
            continue
        actual = _actual_column(tid, str(r["col_up"]).upper())
        if not actual:
            continue
        col_raw, dtype = actual
        _add(
            f"length|dwd|{tbl}|{col_raw.upper()}|exact=18",
            name=f"DWD 长度校验 · {tbl}.{col_raw} = 18 位",
            rule_type="length", layer="dwd", schema_name="dwd", table_name=tbl, column_name=col_raw,
            code_domain="", code_ref="",
            params_json=json.dumps({"exact": 18, "unit": "char", "data_type": dtype}, ensure_ascii=False),
            scope_json=json.dumps(_scope("dwd", tbl), ensure_ascii=False),
            source="auto", severity="P1",
            description=f"{r.get('col_cn') or '统一社会信用代码'} 按 GB 32100 应为 18 位字符，检核非空取值长度。",
        )
        stats["length_uscc"] += 1

    return defs, stats


def generate_rules(refresh_live: bool = True) -> dict[str, Any]:
    """幂等生成/刷新自动规则（不删除人工规则，不覆盖已有规则的启停状态）。"""
    _ensure_schema()
    ctx = _collect_generation_context(refresh_live=refresh_live)
    defs, stats = _build_rule_definitions(ctx)
    now = _now()
    inserted = updated = 0
    conn = gov_store._connect()
    try:
        existing = {
            r["dedupe_key"]: r
            for r in conn.execute("SELECT id, dedupe_key, name, params_json, scope_json, description FROM dq_rules WHERE source='auto'").fetchall()
        }
        for d in defs:
            prev = existing.get(d["dedupe_key"])
            if prev is None:
                conn.execute(
                    "INSERT INTO dq_rules(id,dedupe_key,name,rule_type,layer,schema_name,table_name,column_name,"
                    "code_domain,code_ref,params_json,scope_json,source,status,severity,description,created_at,updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?, 'active',?,?,?,?)",
                    (d["id"], d["dedupe_key"], d["name"], d["rule_type"], d.get("layer", ""),
                     d["schema_name"], d["table_name"], d.get("column_name", ""), d.get("code_domain", ""),
                     d.get("code_ref", ""), d.get("params_json", "{}"), d.get("scope_json", "{}"),
                     "auto", d.get("severity", "P1"), d.get("description", ""), now, now),
                )
                inserted += 1
            else:
                if (prev["name"] != d["name"] or prev["params_json"] != d.get("params_json", "{}")
                        or prev["scope_json"] != d.get("scope_json", "{}") or prev["description"] != d.get("description", "")):
                    conn.execute(
                        "UPDATE dq_rules SET name=?, rule_type=?, layer=?, column_name=?, code_domain=?, code_ref=?, "
                        "params_json=?, scope_json=?, severity=?, description=?, updated_at=? WHERE dedupe_key=?",
                        (d["name"], d["rule_type"], d.get("layer", ""), d.get("column_name", ""),
                         d.get("code_domain", ""), d.get("code_ref", ""), d.get("params_json", "{}"),
                         d.get("scope_json", "{}"), d.get("severity", "P1"), d.get("description", ""), now,
                         d["dedupe_key"]),
                    )
                    updated += 1
        summary = {"inserted": inserted, "updated": updated, "total_generated": len(defs),
                   "live_ok": ctx["live_ok"], "skipped_no_table": stats["skipped_no_table"],
                   "skipped_no_column": stats["skipped_no_column"], "by_family": {
                       k: stats[k] for k in ("dwd_standard_enum", "dwd_enum_fallback", "ods_enum",
                                             "non_null", "unique_pk", "non_null_pk", "length_uscc")
                   }, "errors": ctx["errors"][:5], "generated_at": now}
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta(k, v) VALUES ('dq_rules_generated_at', ?)", (now,)
        )
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta(k, v) VALUES ('dq_rules_generated_summary', ?)",
            (json.dumps(summary, ensure_ascii=False),),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    logger.info("质量检核规则生成完成: 新增 %d, 更新 %d, 规则定义 %d (%s)", inserted, updated, len(defs), stats)
    return summary


def bootstrap() -> None:
    """启动时确保表结构与至少一批自动规则存在（无规则时生成）。"""
    _ensure_schema()
    row = gov_store.query_one("SELECT COUNT(*) AS n FROM dq_rules WHERE status='active'")
    if not row or _as_int(row.get("n")) == 0:
        generate_rules(refresh_live=False)


# ------------------------------------------------------------------ 执行与结果落库
def _create_run(trigger: str, rule_count: int) -> int:
    conn = gov_store._connect()
    try:
        cur = conn.execute(
            "INSERT INTO dq_rule_runs(trigger_type, started_at, rule_count) VALUES (?,?,?)",
            (trigger, _now(), rule_count),
        )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


def _load_active_rules(rule_ids: Optional[list[str]] = None,
                       layer: Optional[str] = None,
                       rule_type: Optional[str] = None) -> list[dict[str, Any]]:
    sql = "SELECT * FROM dq_rules WHERE status='active'"
    params: list[Any] = []
    if rule_ids:
        ph = ",".join("?" for _ in rule_ids)
        sql += f" AND id IN ({ph})"
        params.extend(rule_ids)
    if layer and layer != "all":
        sql += " AND layer=?"
        params.append(layer)
    if rule_type and rule_type != "all":
        sql += " AND rule_type=?"
        params.append(rule_type)
    sql += " ORDER BY layer, table_name, column_name, id"
    return gov_store.query_all(sql, params)


def _persist_run(run_id: int, started_at: str, t0: float, results: list[dict[str, Any]], message: str = "") -> dict[str, Any]:
    finished = _now()
    elapsed = int((time.perf_counter() - t0) * 1000)
    counts = {"pass": 0, "fail": 0, "error": 0, "skipped": 0, "no_data": 0}
    total_violation = 0
    result_rows = []
    rule_updates = []
    for item in results:
        rule = item["rule"]
        res = item["result"]
        st = res["status"]
        counts[st] = counts.get(st, 0) + 1
        total_violation += _as_int(res.get("violation_rows"))
        detail_json = json.dumps(res.get("detail") or {}, ensure_ascii=False)
        result_rows.append((
            run_id, rule["id"], st, _as_int(res.get("total_rows")), _as_int(res.get("checked_rows")),
            _as_int(res.get("violation_rows")), float(res.get("violation_rate") or 0), str(res.get("data_date") or ""),
            detail_json, str(res.get("sql_text") or ""), str(res.get("error_msg") or ""),
            _as_int(res.get("elapsed_ms")), finished,
        ))
        rule_updates.append((
            finished, st, _as_int(res.get("total_rows")), _as_int(res.get("checked_rows")),
            _as_int(res.get("violation_rows")), float(res.get("violation_rate") or 0),
            str(res.get("data_date") or ""), str(res.get("error_msg") or ""), rule["id"],
        ))
    conn = gov_store._connect()
    try:
        conn.executemany(
            "INSERT INTO dq_rule_results(run_id,rule_id,status,total_rows,checked_rows,violation_rows,"
            "violation_rate,data_date,detail_json,sql_text,error_msg,elapsed_ms,checked_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            result_rows,
        )
        conn.executemany(
            "UPDATE dq_rules SET last_run_at=?, last_status=?, last_total_rows=?, last_checked_rows=?, "
            "last_violation_rows=?, last_violation_rate=?, last_data_date=?, last_error=? WHERE id=?",
            rule_updates,
        )
        conn.execute(
            "UPDATE dq_rule_runs SET finished_at=?, elapsed_ms=?, pass_cnt=?, fail_cnt=?, error_cnt=?, "
            "skipped_cnt=?, nodata_cnt=?, total_violation_rows=?, message=? WHERE id=?",
            (finished, elapsed, counts["pass"], counts["fail"], counts["error"], counts["skipped"],
             counts["no_data"], total_violation, message, run_id),
        )
        keep_min = conn.execute(
            "SELECT COALESCE(MAX(id), 0) FROM (SELECT id FROM dq_rule_runs ORDER BY id DESC LIMIT ?)",
            (_KEEP_RUNS,),
        ).fetchone()[0]
        if keep_min > 0:
            conn.execute("DELETE FROM dq_rule_results WHERE run_id < ?", (keep_min,))
            conn.execute("DELETE FROM dq_rule_runs WHERE id < ?", (keep_min,))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {
        "run_id": run_id, "trigger_type": "", "started_at": started_at, "finished_at": finished,
        "elapsed_ms": elapsed, "rule_count": len(results),
        "pass_cnt": counts.get("pass", 0), "fail_cnt": counts.get("fail", 0),
        "error_cnt": counts.get("error", 0), "skipped_cnt": counts.get("skipped", 0),
        "nodata_cnt": counts.get("no_data", 0),
        "total_violation_rows": total_violation, "message": message,
    }


def run_all(trigger: str = "manual", rule_ids: Optional[list[str]] = None,
            layer: Optional[str] = None, rule_type: Optional[str] = None,
            max_workers: int = 6) -> dict[str, Any]:
    """并发执行全部（或筛选）启用规则，并把结果写入治理库。"""
    _ensure_schema()
    rules = _load_active_rules(rule_ids=rule_ids, layer=layer, rule_type=rule_type)
    started_at = _now()
    t0 = time.perf_counter()
    if not rules:
        run_id = _create_run(trigger, 0)
        return _persist_run(run_id, started_at, t0, [], "没有启用的规则")
    run_id = _create_run(trigger, len(rules))
    cache = {"codes": {}, "scope": {}, "lock": threading.Lock()}
    q: "queue.Queue[dict[str, Any]]" = queue.Queue()
    for r in rules:
        q.put(r)
    results: list[dict[str, Any]] = []
    rlock = threading.Lock()

    def _worker() -> None:
        try:
            while True:
                try:
                    rule = q.get_nowait()
                except queue.Empty:
                    return
                try:
                    res = _execute_rule(rule, cache)
                    with rlock:
                        results.append({"rule": rule, "result": res})
                finally:
                    q.task_done()
        finally:
            db.close_thread_connection()

    workers = [threading.Thread(target=_worker, daemon=True) for _ in range(min(max(1, max_workers), len(rules)))]
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    message = "执行完成" if len(results) == len(rules) else f"部分规则未返回结果（{len(results)}/{len(rules)}）"
    summary = _persist_run(run_id, started_at, t0, results, message)
    summary["trigger_type"] = trigger
    logger.info(
        "质量检核规则执行完成(run=%s, trigger=%s): 规则 %d, 通过 %d, 未通过 %d, 异常 %d, 无数据 %d, 命中 %d 行, 耗时 %dms",
        run_id, trigger, summary["rule_count"], summary["pass_cnt"], summary["fail_cnt"],
        summary["error_cnt"], summary["nodata_cnt"], summary["total_violation_rows"], summary["elapsed_ms"],
    )
    return summary


def run_one(rule_id: str) -> dict[str, Any]:
    """同步即时检核单条规则，并把结果记入一次独立 run。"""
    _ensure_schema()
    row = gov_store.query_one("SELECT * FROM dq_rules WHERE id=?", (rule_id,))
    if not row:
        raise KeyError("规则不存在")
    started_at = _now()
    t0 = time.perf_counter()
    run_id = _create_run("single", 1)
    cache = {"codes": {}, "scope": {}, "lock": threading.Lock()}
    res = _execute_rule(row, cache)
    summary = _persist_run(run_id, started_at, t0, [{"rule": row, "result": res}], "单条即时检核")
    summary["trigger_type"] = "single"
    summary["result"] = res
    return summary


def start_background_run(trigger: str = "manual") -> dict[str, Any]:
    _ensure_schema()
    with _BG_LOCK:
        if _BG_STATE.get("running"):
            return {"started": False, "running": True, "state": dict(_BG_STATE)}
        _BG_STATE.update({"running": True, "started_at": _now(), "finished_at": "", "run_id": None, "error": ""})

    def _job() -> None:
        try:
            res = run_all(trigger=trigger)
            with _BG_LOCK:
                _BG_STATE.update({"running": False, "finished_at": res.get("finished_at") or _now(),
                                  "run_id": res.get("run_id")})
        except Exception as exc:  # noqa: BLE001
            logger.exception("后台质量规则检核失败")
            with _BG_LOCK:
                _BG_STATE.update({"running": False, "finished_at": _now(), "error": str(exc)[:300]})

    threading.Thread(target=_job, daemon=True, name="dq-rule-runner").start()
    return {"started": True, "running": True, "state": dict(_BG_STATE)}


def background_status() -> dict[str, Any]:
    with _BG_LOCK:
        return dict(_BG_STATE)


# ------------------------------------------------------------------ 查询与元数据
def _rule_view(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for key in ("params_json", "scope_json"):
        try:
            out[key[:-5]] = json.loads(out.get(key) or "{}")
        except (TypeError, ValueError):
            out[key[:-5]] = {}
    st = str(out.get("last_status") or "")
    out["status_label"] = STATUS_LABELS.get(st, STATUS_LABELS["never"])
    out["rule_type_label"] = RULE_TYPES.get(out.get("rule_type"), {}).get("label", out.get("rule_type"))
    out["code_domain_label"] = CODE_DOMAINS.get(out.get("code_domain") or "", out.get("code_domain") or "—")
    return out


def summary() -> dict[str, Any]:
    _ensure_schema()
    last = gov_store.query_one("SELECT * FROM dq_rule_runs ORDER BY id DESC LIMIT 1")
    total_row = gov_store.query_one("SELECT COUNT(*) AS n, SUM(CASE WHEN status='active' THEN 1 ELSE 0 END) AS active FROM dq_rules")
    by_status_rows = gov_store.query_all(
        "SELECT CASE WHEN COALESCE(last_status,'')='' THEN 'never' ELSE last_status END AS k, COUNT(*) AS n "
        "FROM dq_rules WHERE status='active' GROUP BY CASE WHEN COALESCE(last_status,'')='' THEN 'never' ELSE last_status END"
    )
    by_type_rows = gov_store.query_all("SELECT rule_type AS k, COUNT(*) AS n FROM dq_rules WHERE status='active' GROUP BY rule_type ORDER BY n DESC")
    by_layer_rows = gov_store.query_all("SELECT CASE WHEN COALESCE(layer,'')='' THEN 'other' ELSE layer END AS k, COUNT(*) AS n FROM dq_rules WHERE status='active' GROUP BY 1 ORDER BY n DESC")
    by_domain_rows = gov_store.query_all("SELECT CASE WHEN COALESCE(code_domain,'')='' THEN 'none' ELSE code_domain END AS k, COUNT(*) AS n FROM dq_rules WHERE status='active' GROUP BY 1 ORDER BY n DESC")
    gen_at = gov_store.query_one("SELECT v FROM kv_meta WHERE k='dq_rules_generated_at'") or {}
    gen_sum = {}
    row_sum = gov_store.query_one("SELECT v FROM kv_meta WHERE k='dq_rules_generated_summary'") or {}
    if row_sum.get("v"):
        try:
            gen_sum = json.loads(row_sum["v"])
        except (TypeError, ValueError):
            gen_sum = {}
    return {
        "total_rules": _as_int(total_row.get("n")) if total_row else 0,
        "active_rules": _as_int(total_row.get("active")) if total_row else 0,
        "last_run": last,
        "by_status": {("never" if r["k"] in (None, "") else r["k"]): _as_int(r["n"]) for r in by_status_rows},
        "by_type": {r["k"]: _as_int(r["n"]) for r in by_type_rows},
        "by_layer": {r["k"]: _as_int(r["n"]) for r in by_layer_rows},
        "by_domain": {r["k"]: _as_int(r["n"]) for r in by_domain_rows},
        "generated_at": gen_at.get("v") or "",
        "generated_summary": gen_sum,
        "running": background_status(),
        "rule_types": RULE_TYPES,
        "code_domains": CODE_DOMAINS,
        "status_labels": STATUS_LABELS,
    }


def list_rules(kw: str = "", layer: str = "all", rule_type: str = "all", status: str = "all",
               code_domain: str = "all", page: int = 1, page_size: int = 50) -> dict[str, Any]:
    _ensure_schema()
    conds: list[str] = ["status='active'"]
    params: list[Any] = []
    if layer and layer != "all":
        conds.append("layer=?")
        params.append(layer)
    if rule_type and rule_type != "all":
        conds.append("rule_type=?")
        params.append(rule_type)
    if code_domain and code_domain != "all":
        conds.append("code_domain=?")
        params.append(code_domain)
    if status and status != "all":
        if status == "never":
            conds.append("COALESCE(last_status,'') = ''")
        else:
            conds.append("last_status=?")
            params.append(status)
    kwl = (kw or "").strip()
    if re.fullmatch(r"[a-zA-Z_]\w*\.[a-zA-Z_]\w*", kwl) and kwl.split(".")[0].lower() in gov_store.ALLOWED_LIVE_SCHEMAS:
        # 巡检传入库名.表名，精确定位，避免下划线通配或匹配到同名前缀的表。
        conds.append("LOWER(schema_name)=? AND LOWER(table_name)=?")
        params.extend(kwl.lower().split("."))
    elif kwl:
        like = f"%{kwl}%"
        conds.append("(name LIKE ? OR table_name LIKE ? OR column_name LIKE ? OR code_ref LIKE ? OR description LIKE ? OR id LIKE ?)")
        params.extend([like] * 6)
    where = " WHERE " + " AND ".join(conds)
    page = max(1, int(page or 1))
    page_size = max(1, min(200, int(page_size or 50)))
    total_row = gov_store.query_one(f"SELECT COUNT(*) AS n FROM dq_rules{where}", params)
    total = _as_int(total_row.get("n")) if total_row else 0
    order = (
        " ORDER BY CASE last_status WHEN 'fail' THEN 0 WHEN 'error' THEN 1 WHEN 'no_data' THEN 2 "
        "WHEN 'pass' THEN 3 ELSE 4 END, layer, table_name, column_name, id LIMIT ? OFFSET ?"
    )
    rows = gov_store.query_all(f"SELECT * FROM dq_rules{where}{order}", params + [page_size, (page - 1) * page_size])
    return {"total": total, "page": page, "page_size": page_size, "items": [_rule_view(r) for r in rows]}


def get_rule(rule_id: str) -> dict[str, Any]:
    _ensure_schema()
    row = gov_store.query_one("SELECT * FROM dq_rules WHERE id=?", (rule_id,))
    if not row:
        raise KeyError("规则不存在")
    latest = gov_store.query_one(
        "SELECT * FROM dq_rule_results WHERE rule_id=? ORDER BY id DESC LIMIT 1", (rule_id,)
    )
    history = gov_store.query_all(
        "SELECT rr.id, rr.run_id, rr.status, rr.total_rows, rr.checked_rows, rr.violation_rows, "
        "rr.violation_rate, rr.data_date, rr.error_msg, rr.elapsed_ms, rr.checked_at, r.trigger_type "
        "FROM dq_rule_results rr LEFT JOIN dq_rule_runs r ON r.id=rr.run_id "
        "WHERE rr.rule_id=? ORDER BY rr.id DESC LIMIT 12", (rule_id,)
    )
    def _result_view(r: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
        if not r:
            return None
        out = dict(r)
        try:
            out["detail"] = json.loads(out.get("detail_json") or "{}")
        except (TypeError, ValueError):
            out["detail"] = {}
        out["status_label"] = STATUS_LABELS.get(out.get("status") or "", out.get("status") or "")
        return out
    return {"rule": _rule_view(row), "latest": _result_view(latest), "history": history}


def list_runs(limit: int = 12) -> dict[str, Any]:
    _ensure_schema()
    rows = gov_store.query_all("SELECT * FROM dq_rule_runs ORDER BY id DESC LIMIT ?", (max(1, min(50, int(limit))),))
    return {"runs": rows}


def create_rule(payload: dict[str, Any]) -> dict[str, Any]:
    """人工新增规则（供界面/脚本补充范围、长度、唯一、引用等规则）。"""
    _ensure_schema()
    rule_type = str(payload.get("rule_type") or "").strip()
    if rule_type not in RULE_TYPES:
        raise ValueError("不支持的规则类型")
    schema = _ident(payload.get("schema_name") or payload.get("schema"), "库名").lower()
    table = _ident(payload.get("table_name") or payload.get("table"), "表名").lower()
    column = str(payload.get("column_name") or payload.get("column") or "").strip()
    if rule_type not in ("unique", "row_count"):
        column = _ident(column, "字段名")
    else:
        column = _ident(column, "字段名") if column else ""
    params = payload.get("params") or {}
    if rule_type == "unique" and not params.get("columns"):
        if not column:
            raise ValueError("唯一性规则需提供字段列表")
        params["columns"] = [column]
    if rule_type == "enum" and not (payload.get("code_domain") and payload.get("code_ref")):
        raise ValueError("码值规则需提供 code_domain 与 code_ref")
    scope = payload.get("scope") or {"mode": "full"}
    dedupe_key = f"manual|{rule_type}|{schema}|{table}|{column.upper()}|{payload.get('code_domain','')}|{payload.get('code_ref','')}|{json.dumps(params, sort_keys=True, ensure_ascii=False)}"
    rule_id = "QR-" + hashlib.sha1(dedupe_key.encode("utf-8")).hexdigest()[:10].upper()
    now = _now()
    conn = gov_store._connect()
    try:
        conn.execute(
            "INSERT OR REPLACE INTO dq_rules(id,dedupe_key,name,rule_type,layer,schema_name,table_name,column_name,"
            "code_domain,code_ref,params_json,scope_json,source,status,severity,description,created_at,updated_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?, 'manual', 'active', ?, ?, ?, ?)",
            (rule_id, dedupe_key, str(payload.get("name") or f"{RULE_TYPES[rule_type]['label']} · {table}.{column or '-'}"),
             rule_type, payload.get("layer") or schema, schema, table, column,
             str(payload.get("code_domain") or ""), str(payload.get("code_ref") or ""),
             json.dumps(params, ensure_ascii=False), json.dumps(scope, ensure_ascii=False),
             str(payload.get("severity") or "P1"), str(payload.get("description") or ""), now, now),
        )
        conn.commit()
    finally:
        conn.close()
    return _rule_view(gov_store.query_one("SELECT * FROM dq_rules WHERE id=?", (rule_id,)))


def set_rule_status(rule_id: str, status: str) -> dict[str, Any]:
    _ensure_schema()
    if status not in ("active", "disabled"):
        raise ValueError("状态仅支持 active / disabled")
    n = gov_store.execute_write("UPDATE dq_rules SET status=?, updated_at=? WHERE id=?", (status, _now(), rule_id))
    if not n:
        raise KeyError("规则不存在")
    return _rule_view(gov_store.query_one("SELECT * FROM dq_rules WHERE id=?", (rule_id,)))
