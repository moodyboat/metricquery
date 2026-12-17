# -*- coding: utf-8 -*-
"""DWD/ODS 缺中文释义码值自动扫描、简洁模板导出、回填导入与全链路自动更新。

设计目标：
1. 自动化发现：按需 / 每日定时自动扫描 DWD 与血缘活跃 ODS 枚举字段，标记缺少中文含义的原始码值；
   单表在线查看枚举分布时同步增量刷新；手工维护或批量导入后即时清除缺义标记并联动更新本体快照。
2. 模板极致简洁：默认导出纯标准库生成的 .xlsx（零第三方依赖），原始码值强制文本格式保留前导零，
   共 9 列，业务人员仅需填写「中文含义（请填写）」一列，留空行自动跳过；同时支持 .csv 导出与导入。
3. 安全落库：全部写入经 dim_codes 生产写锁、字段校验与 data/dim-edits.jsonl 审计日志落库，
   支持导入前 dry-run 差异预览（新增/更新/无变更/错误）。
"""
from __future__ import annotations

import base64
import csv
import io
import json
import logging
import re
import threading
import time
import xml.etree.ElementTree as ET
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional
from xml.sax.saxutils import escape as xml_escape

from . import asset_enums, db, dim_codes, dwd_enum_schema, gov_store

logger = logging.getLogger(__name__)

_CJK_RE = re.compile(r"[\u3400-\u9fff]")
_CTRL_XML_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_CELL_REF_RE = re.compile(r"^([A-Za-z]+)(\d+)$")
_SKIP_TMP_TOKENS = ("_bk", "_bak", "_tmp", "_temp", "_backup")
_SKIP_ODS_COL_RE = re.compile(
    r"(^|_)(ID|NO|NUM|CODE_NO|SEQ|UUID|GUID|KEY|NAME|TITLE|DESC|REMARK|NOTE|MEMO|ADDR|ADDRESS|"
    r"URL|PATH|JSON|XML|SQL|EMAIL|PHONE|MOBILE|TEL|DATE|DT|TIME|AMT|BAL|PRICE|RATE|QTY|CNT|COUNT|"
    r"MONEY|SUM|TOTAL|YEAR|MONTH|DAY|TIMESTAMP|CREATEDBY|MODIFIEDBY|CREATOR|MODIFIER)$",
    re.I,
)
_ODS_SYS_LABELS = {
    "ftms": "核心系统(FTMS)",
    "tms": "司库系统(TMS)",
    "ykbl": "票据系统(YKBL)",
    "jds": "同业投资(JDS)",
    "gls7": "总账系统(GLS7)",
    "mdm": "集团主数据(MDM)",
    "qxb": "启信宝(QXB)",
    "mkt": "外部行情(MKT)",
    "jqr": "久其(JQR)",
    "rec": "补录对账(REC)",
}

MAX_AUDIT_DISTINCT = 120
TEMPLATE_HEADERS = (
    "库层",
    "物理表名",
    "表中文名",
    "字段名",
    "字段中文名",
    "原始码值",
    "记录数",
    "中文含义（请填写）",
    "备注（选填）",
)
_HEADER_ALIASES = {
    "库层": "schema",
    "分层": "schema",
    "schema": "schema",
    "物理表名": "table",
    "表名": "table",
    "table": "table",
    "字段名": "column",
    "字段": "column",
    "column": "column",
    "原始码值": "code",
    "码值": "code",
    "原始值": "code",
    "code": "code",
    "中文含义（请填写）": "label",
    "中文含义": "label",
    "中文释义": "label",
    "含义": "label",
    "label": "label",
    "备注（选填）": "note",
    "备注": "note",
    "说明/来源（选填）": "note",
    "依据": "note",
    "evidence": "note",
}

_scan_lock = threading.Lock()
_scan_state: dict[str, Any] = {
    "running": False,
    "started_at": "",
    "finished_at": "",
    "scope": "",
    "done_tables": 0,
    "total_tables": 0,
    "last_error": "",
    "elapsed_ms": 0,
}


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _clean_xml(val: Any) -> str:
    return _CTRL_XML_RE.sub("", "" if val is None else str(val))


def _infer_source_sys(schema: str, table: str, meta_sys: str = "") -> str:
    if meta_sys and meta_sys.strip():
        return meta_sys.strip()
    if schema.lower() == "dwd":
        return "数仓DWD"
    parts = table.lower().split("_")
    if len(parts) >= 2 and parts[0] == "ods":
        return _ODS_SYS_LABELS.get(parts[1], parts[1].upper())
    return "ODS贴源"


def _col_letter(idx: int) -> str:
    """0-based index -> Excel column letters (A, B, ..., Z, AA)."""
    out = []
    n = idx + 1
    while n > 0:
        n, rem = divmod(n - 1, 26)
        out.append(chr(ord("A") + rem))
    return "".join(reversed(out))


def _col_index(letters: str) -> int:
    n = 0
    for ch in letters.upper():
        n = n * 26 + (ord(ch) - ord("A") + 1)
    return n - 1


def _has_cjk(text: Optional[str]) -> bool:
    return bool(text and _CJK_RE.search(str(text)))


# ---------------------------------------------------------------------------
# 1. 审计结果持久化与增量更新（SQLite governance.db）
# ---------------------------------------------------------------------------
def seed_dwd_audit_from_ontology() -> int:
    """冷启动/离线兜底：若 enum_audit_fields 尚无 DWD 记录，则从本体快照同步基线。"""
    gov_store.ensure_initialized()
    existing = (gov_store.query_one("SELECT COUNT(*) AS c FROM enum_audit_fields WHERE schema_name='dwd'") or {}).get("c", 0)
    if existing:
        return 0
    stats = gov_store.query_all("SELECT * FROM ont_field_enum_stats")
    if not stats:
        return 0
    now = _now()
    t_cn_map = {
        r["id"].lower(): (r["custom_cn"] or r["db_comment"] or "")
        for r in gov_store.query_all("SELECT id, custom_cn, db_comment FROM meta_tables WHERE LOWER(schema_name)='dwd'")
    }
    missing_vals = gov_store.query_all(
        "SELECT table_id, column_name, raw_code, row_cnt, pct "
        "FROM ont_field_enum_values WHERE val_kind='VALUE' AND verify_status='缺中文释义'"
    )
    conn = gov_store._connect()
    try:
        conn.executemany(
            """
            INSERT OR IGNORE INTO enum_audit_fields(
                schema_name,table_name,table_cn,source_sys,column_name,column_cn,
                enum_source,direct_std,total_rows,non_empty_cnt,labeled_cnt,missing_cnt,scanned_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            [
                (
                    "dwd",
                    r["table_id"].split(".")[-1].lower(),
                    t_cn_map.get(r["table_id"].lower(), ""),
                    "数仓DWD",
                    r["column_name"].upper(),
                    r["col_cn"] or "",
                    "本体码值快照",
                    r["direct_std"] or "",
                    int(r["total_rows"] or 0),
                    int(r["distinct_cnt"] or 0),
                    int(r["verified_cnt"] or 0) + int(r["inferred_cnt"] or 0),
                    int(r["missing_cnt"] or 0),
                    now,
                )
                for r in stats
            ],
        )
        col_cn_map = {(r["table_id"].lower(), r["column_name"].upper()): (r["col_cn"] or "", int(r["total_rows"] or 0)) for r in stats}
        if missing_vals:
            conn.executemany(
                """
                INSERT OR IGNORE INTO enum_audit_missing(
                    schema_name,table_name,table_cn,source_sys,column_name,column_cn,
                    raw_code,row_cnt,total_rows,pct,scanned_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
                """,
                [
                    (
                        "dwd",
                        v["table_id"].split(".")[-1].lower(),
                        t_cn_map.get(v["table_id"].lower(), ""),
                        "数仓DWD",
                        v["column_name"].upper(),
                        col_cn_map.get((v["table_id"].lower(), v["column_name"].upper()), ("", 0))[0],
                        v["raw_code"],
                        int(v["row_cnt"] or 0),
                        col_cn_map.get((v["table_id"].lower(), v["column_name"].upper()), ("", 0))[1],
                        float(v["pct"] or 0.0),
                        now,
                    )
                    for v in missing_vals
                ],
            )
        conn.commit()
    finally:
        conn.close()
    return len(stats)


def record_field_distribution(
    schema: str,
    table: str,
    col: dict[str, Any],
    total_rows: int,
    items: list[dict[str, Any]],
    *,
    table_cn: str = "",
    source_sys: str = "",
) -> None:
    """将单字段在线分布结果增量写入 enum_audit_fields / enum_audit_missing。"""
    sl = schema.strip().lower()
    tl = table.strip().lower()
    cl = col["name"].strip().upper()
    if sl not in ("dwd", "ods"):
        return
    info = col.get("enum_info") or {}
    non_empty = [x for x in items if x["code"] not in (None, "") and (x.get("count") or 0) > 0]
    if not info.get("registered") and len(non_empty) > MAX_AUDIT_DISTINCT:
        return
    missing = [x for x in non_empty if x.get("missing_cn")]
    labeled = len(non_empty) - len(missing)
    now = _now()

    if not table_cn or not source_sys:
        mt = gov_store.query_one(
            "SELECT custom_cn, db_comment, source_sys FROM meta_tables WHERE id=?",
            (f"{sl}.{tl}",),
        )
        if mt:
            table_cn = table_cn or mt["custom_cn"] or mt["db_comment"] or ""
            source_sys = source_sys or mt["source_sys"] or ""
    source_sys = _infer_source_sys(sl, tl, source_sys)

    conn = gov_store._connect()
    try:
        conn.execute(
            """
            INSERT OR REPLACE INTO enum_audit_fields(
                schema_name,table_name,table_cn,source_sys,column_name,column_cn,
                enum_source,direct_std,total_rows,non_empty_cnt,labeled_cnt,missing_cnt,scanned_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                sl, tl, table_cn, source_sys, cl, col.get("cn") or col.get("db_comment") or "",
                info.get("source") or "", "/".join(info.get("sets") or []),
                int(total_rows or 0), len(non_empty), labeled, len(missing), now,
            ),
        )
        conn.execute(
            "DELETE FROM enum_audit_missing WHERE schema_name=? AND table_name=? AND column_name=?",
            (sl, tl, cl),
        )
        if missing:
            conn.executemany(
                """
                INSERT OR REPLACE INTO enum_audit_missing(
                    schema_name,table_name,table_cn,source_sys,column_name,column_cn,
                    raw_code,row_cnt,total_rows,pct,scanned_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
                """,
                [
                    (
                        sl, tl, table_cn, source_sys, cl, col.get("cn") or col.get("db_comment") or "",
                        str(x["code"]), int(x.get("count") or 0), int(total_rows or 0),
                        round(float(x.get("pct") or 0.0), 4), now,
                    )
                    for x in missing
                ],
            )
        conn.commit()
    finally:
        conn.close()


def _is_ods_enum_candidate(col: dict[str, Any]) -> bool:
    info = col.get("enum_info")
    if not info:
        return False
    if info.get("registered") or info.get("ftms_code") or info.get("ykbl"):
        return True
    name = col["name"].upper()
    if _SKIP_ODS_COL_RE.search(name):
        return False
    ctype = (col.get("type") or "").lower()
    if any(ctype.startswith(p) for p in ("date", "time", "decimal", "numeric", "float", "double", "text", "blob", "clob")):
        return False
    m = re.search(r"varchar\s*\(\s*(\d+)", ctype)
    if m and int(m.group(1)) > 80:
        return False
    return True


def _select_scan_tables(
    schemas: tuple[str, ...],
    ods_scope: str = "active",
    single_table: Optional[tuple[str, str]] = None,
) -> list[tuple[str, str, str, str]]:
    """返回待扫描物理表列表: [(schema, table, table_cn, source_sys), ...]"""
    gov_store.ensure_initialized()
    if single_table:
        sl, tl = single_table[0].strip().lower(), single_table[1].strip().lower()
        mt = gov_store.query_one("SELECT custom_cn, db_comment, source_sys FROM meta_tables WHERE id=?", (f"{sl}.{tl}",))
        tcn = (mt["custom_cn"] or mt["db_comment"] or "") if mt else ""
        ssys = _infer_source_sys(sl, tl, (mt["source_sys"] if mt else "") or "")
        return [(sl, tl, tcn, ssys)]

    meta_map = {
        r["id"].lower(): (r["custom_cn"] or r["db_comment"] or "", r["source_sys"] or "")
        for r in gov_store.query_all("SELECT id, custom_cn, db_comment, source_sys FROM meta_tables")
    }
    lineage_ods = {
        r["src"].split(".")[-1].lower()
        for r in gov_store.query_all("SELECT DISTINCT src FROM lineage_edges WHERE LOWER(src) LIKE 'ods.%'")
    }
    dim_idx = dim_codes.snapshot(True)
    dim_ods = {t.lower() for (t, _) in dim_idx["ods"].keys()} | {t.lower() for (t, _) in dim_idx.get("ods_field_values", {}).keys()}

    targets: list[tuple[str, str, str, str]] = []
    for sch in schemas:
        sl = sch.strip().lower()
        if sl not in ("dwd", "ods"):
            continue
        live_rows = db.fetch_all(
            "SELECT table_name, table_comment FROM information_schema.tables "
            "WHERE table_schema=? AND table_type='BASE TABLE' ORDER BY table_name",
            (sl,),
        )
        for tname, tcomment in live_rows:
            tl = str(tname).strip().lower()
            if gov_store._is_temp_name(tl) or any(tok in tl for tok in _SKIP_TMP_TOKENS):
                continue
            if sl == "ods" and ods_scope != "all" and tl not in lineage_ods and tl not in dim_ods:
                continue
            m_cn, m_sys = meta_map.get(f"{sl}.{tl}", ("", ""))
            targets.append((sl, tl, m_cn or (str(tcomment or "").strip()), _infer_source_sys(sl, tl, m_sys)))
    return targets


def _scan_one_table(
    schema: str,
    table: str,
    table_cn: str,
    source_sys: str,
    max_distinct: int = MAX_AUDIT_DISTINCT,
) -> dict[str, Any]:
    """扫描单张物理表所有候选枚举字段并写入审计表。"""
    col_rows = db.fetch_all(
        "SELECT column_name, column_comment, column_type, column_key FROM information_schema.columns "
        "WHERE table_schema=? AND LOWER(table_name)=? ORDER BY ordinal_position",
        (schema, table),
    )
    if not col_rows:
        return {"fields": 0, "missing_fields": 0, "missing_codes": 0}
    cols = [
        {
            "name": str(r[0]),
            "cn": str(r[1] or ""),
            "db_comment": str(r[1] or ""),
            "type": str(r[2] or ""),
            "pk": str(r[3] or "").upper() == "PRI",
        }
        for r in col_rows
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(r[0] or ""))
    ]
    asset_enums.describe_fields(schema, table, cols, True)
    candidates = [
        c for c in cols
        if c.get("enum_info") and (schema == "dwd" or _is_ods_enum_candidate(c))
    ]
    if not candidates:
        return {"fields": 0, "missing_fields": 0, "missing_codes": 0}

    # 先快速检查表是否为空，空表跳过逐列 GROUP BY
    cnt_rows = db.fetch_all(f"SELECT COUNT(*) FROM `{schema}`.`{table}`")
    table_total = int(cnt_rows[0][0] or 0) if cnt_rows else 0
    if table_total == 0:
        now = _now()
        conn = gov_store._connect()
        try:
            for c in candidates:
                info = c["enum_info"]
                conn.execute(
                    """
                    INSERT OR REPLACE INTO enum_audit_fields(
                        schema_name,table_name,table_cn,source_sys,column_name,column_cn,
                        enum_source,direct_std,total_rows,non_empty_cnt,labeled_cnt,missing_cnt,scanned_at
                    ) VALUES (?,?,?,?,?,?,?,?,0,0,0,0,?)
                    """,
                    (schema, table, table_cn, source_sys, c["name"].upper(), c["cn"],
                     info.get("source") or "", "/".join(info.get("sets") or []), now),
                )
            conn.execute("DELETE FROM enum_audit_missing WHERE schema_name=? AND table_name=?", (schema, table))
            conn.commit()
        finally:
            conn.close()
        return {"fields": len(candidates), "missing_fields": 0, "missing_codes": 0}

    now = _now()
    field_records: list[tuple[Any, ...]] = []
    missing_records: list[tuple[Any, ...]] = []
    missing_fields = 0

    for c in candidates:
        ident = c["name"]
        info = c["enum_info"]
        labels, _ = asset_enums._dictionary(schema, table, c, True)
        try:
            grows = db.fetch_all(f"SELECT `{ident}`, COUNT(*) FROM `{schema}`.`{table}` GROUP BY `{ident}`")
        except Exception as exc:
            logger.warning("枚举扫描跳过 %s.%s.%s: %s", schema, table, ident, exc)
            continue
        counts: dict[Optional[str], int] = {}
        for raw, n in grows:
            code = None if raw is None else str(raw)
            if isinstance(raw, Decimal) and raw == raw.to_integral_value():
                code = str(int(raw))
            counts[code] = counts.get(code, 0) + int(n)
        non_empty_codes = [(k, v) for k, v in counts.items() if k is not None and k != "" and v > 0]
        if not info.get("registered") and len(non_empty_codes) > max_distinct:
            # 非登记的高基数文本/数量/编号列，不按枚举字段入账
            continue
        miss_list = []
        for code, cnt in non_empty_codes:
            names = sorted(labels.get(code, ()))
            if not names and _has_cjk(code):
                names = [code]
            if not any(_has_cjk(s) for s in names):
                pct = round(100.0 * cnt / table_total, 4) if table_total else 0.0
                miss_list.append((
                    schema, table, table_cn, source_sys, ident.upper(), c["cn"],
                    code, cnt, table_total, pct, now,
                ))
        labeled_cnt = len(non_empty_codes) - len(miss_list)
        field_records.append((
            schema, table, table_cn, source_sys, ident.upper(), c["cn"],
            info.get("source") or "", "/".join(info.get("sets") or []),
            table_total, len(non_empty_codes), labeled_cnt, len(miss_list), now,
        ))
        if miss_list:
            missing_fields += 1
            missing_records.extend(miss_list)

    conn = gov_store._connect()
    try:
        conn.execute("DELETE FROM enum_audit_fields WHERE schema_name=? AND table_name=?", (schema, table))
        conn.execute("DELETE FROM enum_audit_missing WHERE schema_name=? AND table_name=?", (schema, table))
        if field_records:
            conn.executemany(
                """
                INSERT OR REPLACE INTO enum_audit_fields(
                    schema_name,table_name,table_cn,source_sys,column_name,column_cn,
                    enum_source,direct_std,total_rows,non_empty_cnt,labeled_cnt,missing_cnt,scanned_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                field_records,
            )
        if missing_records:
            conn.executemany(
                """
                INSERT OR REPLACE INTO enum_audit_missing(
                    schema_name,table_name,table_cn,source_sys,column_name,column_cn,
                    raw_code,row_cnt,total_rows,pct,scanned_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
                """,
                missing_records,
            )
        conn.commit()
    finally:
        conn.close()

    return {
        "fields": len(field_records),
        "missing_fields": missing_fields,
        "missing_codes": len(missing_records),
    }


def run_enum_audit(
    schemas: tuple[str, ...] = ("dwd", "ods"),
    ods_scope: str = "active",
    single_table: Optional[tuple[str, str]] = None,
    max_workers: int = 6,
    max_distinct: int = MAX_AUDIT_DISTINCT,
) -> dict[str, Any]:
    """执行 DWD/ODS 缺中文释义码值自动扫描并落盘至 governance.db。"""
    t0 = time.time()
    scope_desc = (
        f"{single_table[0]}.{single_table[1]}"
        if single_table else f"{'+'.join(s.upper() for s in schemas)}({ods_scope})"
    )
    with _scan_lock:
        if _scan_state["running"]:
            return {"already_running": True, "status": dict(_scan_state)}
        _scan_state.update({
            "running": True,
            "started_at": _now(),
            "scope": scope_desc,
            "done_tables": 0,
            "total_tables": 0,
            "last_error": "",
        })

    try:
        asset_enums.refresh_dictionaries()
        targets = _select_scan_tables(schemas, ods_scope=ods_scope, single_table=single_table)
        with _scan_lock:
            _scan_state["total_tables"] = len(targets)

        tot_fields = 0
        tot_missing_fields = 0
        tot_missing_codes = 0
        errors: list[str] = []

        workers = max(1, min(max_workers, len(targets) or 1))
        if workers == 1:
            for sch, tbl, tcn, ssys in targets:
                try:
                    res = _scan_one_table(sch, tbl, tcn, ssys, max_distinct=max_distinct)
                    tot_fields += res["fields"]
                    tot_missing_fields += res["missing_fields"]
                    tot_missing_codes += res["missing_codes"]
                except Exception as exc:
                    errors.append(f"{sch}.{tbl}: {exc}")
                    logger.warning("枚举审计扫描表失败 %s.%s: %s", sch, tbl, exc)
                with _scan_lock:
                    _scan_state["done_tables"] += 1
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futs = {
                    pool.submit(_scan_one_table, sch, tbl, tcn, ssys, max_distinct): (sch, tbl)
                    for sch, tbl, tcn, ssys in targets
                }
                for fut in as_completed(futs):
                    sch, tbl = futs[fut]
                    try:
                        res = fut.result()
                        tot_fields += res["fields"]
                        tot_missing_fields += res["missing_fields"]
                        tot_missing_codes += res["missing_codes"]
                    except Exception as exc:
                        errors.append(f"{sch}.{tbl}: {exc}")
                        logger.warning("枚举审计扫描表失败 %s.%s: %s", sch, tbl, exc)
                    with _scan_lock:
                        _scan_state["done_tables"] += 1

        elapsed_ms = int((time.time() - t0) * 1000)
        finished_at = _now()
        meta = {
            "last_scan_at": finished_at,
            "scope": scope_desc,
            "tables_scanned": len(targets),
            "fields_scanned": tot_fields,
            "missing_fields": tot_missing_fields,
            "missing_codes": tot_missing_codes,
            "elapsed_ms": elapsed_ms,
            "errors_count": len(errors),
        }
        conn = gov_store._connect()
        try:
            conn.execute(
                "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('enum_audit_meta', ?)",
                (json.dumps(meta, ensure_ascii=False),),
            )
            conn.commit()
        finally:
            conn.close()
        with _scan_lock:
            _scan_state.update({
                "running": False,
                "finished_at": finished_at,
                "elapsed_ms": elapsed_ms,
                "last_error": errors[0] if errors else "",
            })
        return {"ok": True, **meta, "summary": get_missing_summary()}
    except Exception as exc:
        with _scan_lock:
            _scan_state.update({"running": False, "finished_at": _now(), "last_error": str(exc)})
        raise


def start_background_scan(
    schemas: tuple[str, ...] = ("dwd", "ods"),
    ods_scope: str = "active",
    single_table: Optional[tuple[str, str]] = None,
) -> dict[str, Any]:
    with _scan_lock:
        if _scan_state["running"]:
            return {"started": False, "already_running": True, "status": dict(_scan_state)}

    def _runner():
        try:
            run_enum_audit(schemas=schemas, ods_scope=ods_scope, single_table=single_table)
        except Exception:
            logger.exception("后台缺义码值扫描失败")

    threading.Thread(target=_runner, daemon=True, name="enum-audit-scan").start()
    time.sleep(0.05)
    return {"started": True, "status": get_audit_status()}


def get_audit_status() -> dict[str, Any]:
    gov_store.ensure_initialized()
    with _scan_lock:
        st = dict(_scan_state)
    row = gov_store.query_one("SELECT v FROM kv_meta WHERE k='enum_audit_meta'")
    if row:
        try:
            st["last_meta"] = json.loads(row["v"])
        except Exception:
            st["last_meta"] = {}
    else:
        st["last_meta"] = {}
    return st


# ---------------------------------------------------------------------------
# 2. 缺义查询接口（服务物理表目录徽标 & 缺义码值工作台）
# ---------------------------------------------------------------------------
def get_table_missing_counts() -> dict[str, dict[str, int]]:
    """返回 { 'schema.table': {'missing_codes': N, 'missing_fields': M} } 供表目录快速标记。"""
    gov_store.ensure_initialized()
    seed_dwd_audit_from_ontology()
    rows = gov_store.query_all(
        "SELECT LOWER(schema_name) AS s, LOWER(table_name) AS t, "
        "COUNT(*) AS fcnt, SUM(missing_cnt) AS mcnt "
        "FROM enum_audit_fields WHERE missing_cnt > 0 GROUP BY LOWER(schema_name), LOWER(table_name)"
    )
    return {
        f"{r['s']}.{r['t']}": {"missing_fields": int(r["fcnt"] or 0), "missing_codes": int(r["mcnt"] or 0)}
        for r in rows
    }


def get_missing_summary() -> dict[str, Any]:
    gov_store.ensure_initialized()
    seed_dwd_audit_from_ontology()
    by_schema = gov_store.query_all(
        "SELECT LOWER(schema_name) AS s, COUNT(*) AS fields_cnt, "
        "SUM(CASE WHEN missing_cnt > 0 THEN 1 ELSE 0 END) AS missing_fields, "
        "SUM(missing_cnt) AS missing_codes, "
        "COUNT(DISTINCT CASE WHEN missing_cnt > 0 THEN table_name END) AS missing_tables "
        "FROM enum_audit_fields GROUP BY LOWER(schema_name)"
    )
    info = {
        "dwd_fields": 0, "dwd_missing_fields": 0, "dwd_missing_codes": 0, "dwd_missing_tables": 0,
        "ods_fields": 0, "ods_missing_fields": 0, "ods_missing_codes": 0, "ods_missing_tables": 0,
    }
    for r in by_schema:
        s = r["s"]
        if s in ("dwd", "ods"):
            info[f"{s}_fields"] = int(r["fields_cnt"] or 0)
            info[f"{s}_missing_fields"] = int(r["missing_fields"] or 0)
            info[f"{s}_missing_codes"] = int(r["missing_codes"] or 0)
            info[f"{s}_missing_tables"] = int(r["missing_tables"] or 0)
    info["total_missing_codes"] = info["dwd_missing_codes"] + info["ods_missing_codes"]
    info["total_missing_fields"] = info["dwd_missing_fields"] + info["ods_missing_fields"]
    info["total_missing_tables"] = info["dwd_missing_tables"] + info["ods_missing_tables"]
    return info


def list_missing_enums(
    schema: str = "all",
    source_sys: str = "all",
    q: str = "",
    table: str = "",
    column: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    gov_store.ensure_initialized()
    seed_dwd_audit_from_ontology()
    conds = ["1=1"]
    params: list[Any] = []
    sl = (schema or "all").strip().lower()
    if sl in ("dwd", "ods"):
        conds.append("LOWER(schema_name)=?")
        params.append(sl)
    if source_sys and source_sys.strip().lower() != "all":
        conds.append("source_sys=?")
        params.append(source_sys.strip())
    if table and table.strip():
        conds.append("LOWER(table_name)=?")
        params.append(table.strip().lower())
    if column and column.strip():
        conds.append("UPPER(column_name)=?")
        params.append(column.strip().upper())
    kw = (q or "").strip().lower()
    if kw:
        like = f"%{kw}%"
        conds.append("(LOWER(table_name) LIKE ? OR LOWER(table_cn) LIKE ? OR LOWER(column_name) LIKE ? OR LOWER(column_cn) LIKE ? OR LOWER(raw_code) LIKE ?)")
        params.extend([like] * 5)

    where_sql = " AND ".join(conds)
    total = int((gov_store.query_one(f"SELECT COUNT(*) AS c FROM enum_audit_missing WHERE {where_sql}", params) or {}).get("c") or 0)
    ps = max(10, min(int(page_size or 50), 500))
    pg = max(1, int(page or 1))
    offset = (pg - 1) * ps
    rows = gov_store.query_all(
        f"SELECT schema_name, table_name, table_cn, source_sys, column_name, column_cn, "
        f"raw_code, row_cnt, total_rows, pct, scanned_at "
        f"FROM enum_audit_missing WHERE {where_sql} "
        f"ORDER BY CASE WHEN schema_name='dwd' THEN 0 ELSE 1 END, row_cnt DESC, table_name ASC, column_name ASC, raw_code ASC "
        f"LIMIT ? OFFSET ?",
        params + [ps, offset],
    )
    sys_opts = [
        r["source_sys"]
        for r in gov_store.query_all("SELECT DISTINCT source_sys FROM enum_audit_missing WHERE source_sys != '' ORDER BY source_sys")
    ]
    return {
        "total": total,
        "page": pg,
        "page_size": ps,
        "summary": get_missing_summary(),
        "audit_status": get_audit_status(),
        "source_systems": sys_opts,
        "items": [dict(r) for r in rows],
    }


# ---------------------------------------------------------------------------
# 3. 极简模板导出（纯 Python 标准库 .xlsx 保留前导零 + .csv）
# ---------------------------------------------------------------------------
def build_concise_xlsx(rows: list[list[Any]]) -> bytes:
    """零依赖生成标准 .xlsx：强制文本保存原始码值（不丢前导零），冻结首行，高亮唯一填报列。"""
    widths = [7, 30, 22, 22, 20, 18, 12, 30, 24]
    cols_xml = "".join(
        f'<col min="{i}" max="{i}" width="{w}" customWidth="1"/>'
        for i, w in enumerate(widths, 1)
    )
    # 样式索引:
    # 0: 默认常规; 1: 表头(深蓝底白字加粗); 2: 填报列表头(浅黄底深字加粗);
    # 3: 文本单元格('@'); 4: 数字千分位; 5: 填报列单元格(浅黄底文本'@')
    sheet_rows_xml = []
    # Header row
    hdr_cells = []
    for ci, title in enumerate(TEMPLATE_HEADERS):
        ref = f"{_col_letter(ci)}1"
        style = 2 if ci == 7 else 1
        hdr_cells.append(f'<c r="{ref}" t="inlineStr" s="{style}"><is><t>{xml_escape(title)}</t></is></c>')
    sheet_rows_xml.append(f'<row r="1" ht="24" customHeight="1">{"".join(hdr_cells)}</row>')

    for ri, row in enumerate(rows, 2):
        cells = []
        for ci in range(len(TEMPLATE_HEADERS)):
            val = row[ci] if ci < len(row) else ""
            ref = f"{_col_letter(ci)}{ri}"
            if ci == 6 and isinstance(val, (int, float)):
                cells.append(f'<c r="{ref}" s="4"><v>{int(val)}</v></c>')
            else:
                style = 5 if ci == 7 else 3
                txt = xml_escape(_clean_xml(val))
                cells.append(f'<c r="{ref}" t="inlineStr" s="{style}"><is><t xml:space="preserve">{txt}</t></is></c>')
        sheet_rows_xml.append(f'<row r="{ri}">{"".join(cells)}</row>')

    last_row = max(1, len(rows) + 1)
    last_col = _col_letter(len(TEMPLATE_HEADERS) - 1)
    sheet1_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<sheetViews><sheetView tabSelected="1" workbookViewId="0">'
        '<pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/>'
        '</sheetView></sheetViews>'
        f'<cols>{cols_xml}</cols>'
        f'<sheetData>{"".join(sheet_rows_xml)}</sheetData>'
        f'<autoFilter ref="A1:{last_col}{last_row}"/>'
        '</worksheet>'
    )

    guide_lines = [
        ("缺义码值简洁填报说明", True),
        ("1. 只需填写第 H 列「中文含义（请填写）」，第 I 列「备注（选填）」可不填。", False),
        ("2. 请勿修改 A/B/D/F 列（库层、物理表名、字段名、原始码值），码值列已设文本格式防止丢前导零。", False),
        ("3. 暂不确定的行直接留空即可，导入时会自动跳过，下次导出仍会保留。", False),
        ("4. 填写完成后保存文件，回到「资产目录 → 缺义码值与模板」点击「导入已填模板」，预览无误后一键入库并自动更新全站展示。", False),
    ]
    g_rows = []
    for ri, (line, is_hdr) in enumerate(guide_lines, 1):
        s = 1 if is_hdr else 3
        g_rows.append(f'<row r="{ri}"><c r="A{ri}" t="inlineStr" s="{s}"><is><t>{xml_escape(line)}</t></is></c></row>')
    sheet2_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<cols><col min="1" max="1" width="96" customWidth="1"/></cols>'
        f'<sheetData>{"".join(g_rows)}</sheetData>'
        '</worksheet>'
    )

    styles_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<fonts count="3">'
        '<font><sz val="10"/><name val="Microsoft YaHei"/></font>'
        '<font><b/><sz val="10"/><color rgb="FFFFFFFF"/><name val="Microsoft YaHei"/></font>'
        '<font><b/><sz val="10"/><color rgb="FF7C2D12"/><name val="Microsoft YaHei"/></font>'
        '</fonts>'
        '<fills count="4">'
        '<fill><patternFill patternType="none"/></fill>'
        '<fill><patternFill patternType="gray125"/></fill>'
        '<fill><patternFill patternType="solid"><fgColor rgb="FF1E3A5F"/></patternFill></fill>'
        '<fill><patternFill patternType="solid"><fgColor rgb="FFFEF3C7"/></patternFill></fill>'
        '</fills>'
        '<borders count="2">'
        '<border><left/><right/><top/><bottom/><diagonal/></border>'
        '<border>'
        '<left style="thin"><color rgb="FFD1D5DB"/></left>'
        '<right style="thin"><color rgb="FFD1D5DB"/></right>'
        '<top style="thin"><color rgb="FFD1D5DB"/></top>'
        '<bottom style="thin"><color rgb="FFD1D5DB"/></bottom>'
        '<diagonal/></border>'
        '</borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
        '<cellXfs count="6">'
        '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
        '<xf numFmtId="49" fontId="1" fillId="2" borderId="1" xfId="0" applyFont="1" applyFill="1" applyBorder="1" applyAlignment="1"><alignment vertical="center"/></xf>'
        '<xf numFmtId="49" fontId="2" fillId="3" borderId="1" xfId="0" applyFont="1" applyFill="1" applyBorder="1" applyAlignment="1"><alignment vertical="center"/></xf>'
        '<xf numFmtId="49" fontId="0" fillId="0" borderId="1" xfId="0" applyNumberFormat="1" applyBorder="1"/>'
        '<xf numFmtId="3" fontId="0" fillId="0" borderId="1" xfId="0" applyNumberFormat="1" applyBorder="1"/>'
        '<xf numFmtId="49" fontId="0" fillId="3" borderId="1" xfId="0" applyNumberFormat="1" applyFill="1" applyBorder="1"/>'
        '</cellXfs>'
        '</styleSheet>'
    )
    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        '</Types>'
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
        '</Relationships>'
    )
    wb_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheets>'
        '<sheet name="缺义码值填报" sheetId="1" r:id="rId1"/>'
        '<sheet name="填写说明" sheetId="2" r:id="rId2"/>'
        '</sheets></workbook>'
    )
    wb_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>'
        '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        '</Relationships>'
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("xl/workbook.xml", wb_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", wb_rels)
        zf.writestr("xl/styles.xml", styles_xml)
        zf.writestr("xl/worksheets/sheet1.xml", sheet1_xml)
        zf.writestr("xl/worksheets/sheet2.xml", sheet2_xml)
    return buf.getvalue()


def build_concise_csv(rows: list[list[Any]]) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(TEMPLATE_HEADERS)
    for r in rows:
        w.writerow(r)
    return ("\ufeff" + buf.getvalue()).encode("utf-8")


def export_template(
    *,
    fmt: str = "xlsx",
    schema: str = "all",
    source_sys: str = "all",
    q: str = "",
    table: str = "",
    column: str = "",
    limit: int = 5000,
) -> tuple[bytes, str, str, int]:
    """按当前筛选导出极简填报模板，返回 (content_bytes, filename, media_type, row_count)。"""
    gov_store.ensure_initialized()
    seed_dwd_audit_from_ontology()
    conds = ["1=1"]
    params: list[Any] = []
    sl = (schema or "all").strip().lower()
    if sl in ("dwd", "ods"):
        conds.append("LOWER(schema_name)=?")
        params.append(sl)
    if source_sys and source_sys.strip().lower() != "all":
        conds.append("source_sys=?")
        params.append(source_sys.strip())
    if table and table.strip():
        conds.append("LOWER(table_name)=?")
        params.append(table.strip().lower())
    if column and column.strip():
        conds.append("UPPER(column_name)=?")
        params.append(column.strip().upper())
    kw = (q or "").strip().lower()
    if kw:
        like = f"%{kw}%"
        conds.append("(LOWER(table_name) LIKE ? OR LOWER(table_cn) LIKE ? OR LOWER(column_name) LIKE ? OR LOWER(column_cn) LIKE ? OR LOWER(raw_code) LIKE ?)")
        params.extend([like] * 5)

    rows = gov_store.query_all(
        f"SELECT schema_name, table_name, table_cn, column_name, column_cn, raw_code, row_cnt "
        f"FROM enum_audit_missing WHERE {' AND '.join(conds)} "
        f"ORDER BY CASE WHEN schema_name='dwd' THEN 0 ELSE 1 END, row_cnt DESC, table_name ASC, column_name ASC, raw_code ASC "
        f"LIMIT ?",
        params + [max(1, min(int(limit or 5000), 20000))],
    )
    data_rows = [
        [
            str(r["schema_name"]).upper(),
            r["table_name"],
            r["table_cn"] or "",
            r["column_name"],
            r["column_cn"] or "",
            r["raw_code"],
            int(r["row_cnt"] or 0),
            "",
            "",
        ]
        for r in rows
    ]
    stamp = datetime.now().strftime("%Y%m%d_%H%M")
    tag = sl if sl in ("dwd", "ods") else "all"
    if (fmt or "xlsx").strip().lower() == "csv":
        return (
            build_concise_csv(data_rows),
            f"缺义码值填报模板_{tag}_{stamp}.csv",
            "text/csv; charset=utf-8",
            len(data_rows),
        )
    return (
        build_concise_xlsx(data_rows),
        f"缺义码值填报模板_{tag}_{stamp}.xlsx",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        len(data_rows),
    )


# ---------------------------------------------------------------------------
# 4. 模板解析（支持 .xlsx / .csv）+ 预览与入库 + 全链路即时自动更新
# ---------------------------------------------------------------------------
def parse_xlsx_rows(content: bytes) -> list[list[str]]:
    """纯标准库解析 .xlsx 首个工作表，精确处理共享字符串、内联字符串、数字与空单元格。"""
    ns_main = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    with zipfile.ZipFile(io.BytesIO(content)) as zf:
        names = set(zf.namelist())
        shared: list[str] = []
        if "xl/sharedStrings.xml" in names:
            ss_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in ss_root.findall(f"{ns_main}si"):
                parts = [t.text or "" for t in si.iter(f"{ns_main}t")]
                shared.append("".join(parts))
        sheet_name = "xl/worksheets/sheet1.xml"
        if sheet_name not in names:
            cands = sorted(n for n in names if n.startswith("xl/worksheets/sheet") and n.endswith(".xml"))
            if not cands:
                raise ValueError("Excel 文件中未找到工作表")
            sheet_name = cands[0]
        root = ET.fromstring(zf.read(sheet_name))
        out: list[list[str]] = []
        for row_el in root.findall(f".//{ns_main}sheetData/{ns_main}row"):
            row_map: dict[int, str] = {}
            max_idx = -1
            for c_el in row_el.findall(f"{ns_main}c"):
                ref = c_el.attrib.get("r", "")
                m = _CELL_REF_RE.match(ref)
                ci = _col_index(m.group(1)) if m else (max_idx + 1)
                max_idx = max(max_idx, ci)
                ctype = c_el.attrib.get("t", "")
                val = ""
                if ctype == "inlineStr":
                    val = "".join(t.text or "" for t in c_el.iter(f"{ns_main}t"))
                elif ctype == "s":
                    v_el = c_el.find(f"{ns_main}v")
                    if v_el is not None and v_el.text is not None:
                        idx_s = int(v_el.text)
                        val = shared[idx_s] if 0 <= idx_s < len(shared) else ""
                elif ctype == "str":
                    v_el = c_el.find(f"{ns_main}v")
                    val = v_el.text or "" if v_el is not None else ""
                else:
                    v_el = c_el.find(f"{ns_main}v")
                    if v_el is not None and v_el.text is not None:
                        raw_txt = v_el.text
                        # Excel 数字整数可能写成 "2.0"
                        if re.fullmatch(r"-?\d+\.0+", raw_txt):
                            raw_txt = raw_txt.split(".")[0]
                        val = raw_txt
                row_map[ci] = val
            if max_idx >= 0:
                out.append([row_map.get(i, "") for i in range(max_idx + 1)])
        return out


def parse_csv_rows(content: bytes) -> list[list[str]]:
    text = None
    for enc in ("utf-8-sig", "utf-8", "gb18030"):
        try:
            text = content.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        raise ValueError("无法识别 CSV 文件编码，请使用 UTF-8 或 GB18030 保存")
    return [row for row in csv.reader(io.StringIO(text))]


def parse_template_upload(content: bytes, filename: str = "") -> list[dict[str, Any]]:
    """解析上传的 .xlsx 或 .csv 模板，提取所有非空行（含行号）。"""
    if not content:
        raise ValueError("上传文件为空")
    low = (filename or "").lower()
    is_zip = content[:4] == b"PK\x03\x04"
    raw_rows = parse_xlsx_rows(content) if (is_zip or low.endswith(".xlsx")) else parse_csv_rows(content)
    if not raw_rows:
        raise ValueError("模板内容为空")
    headers = [str(h or "").strip() for h in raw_rows[0]]
    col_idx: dict[str, int] = {}
    for i, h in enumerate(headers):
        mapped = _HEADER_ALIASES.get(h) or _HEADER_ALIASES.get(h.lower())
        if mapped and mapped not in col_idx:
            col_idx[mapped] = i
    missing_cols = [k for k in ("schema", "table", "column", "code", "label") if k not in col_idx]
    if missing_cols:
        raise ValueError(
            "模板表头缺少必填列（需包含：库层、物理表名、字段名、原始码值、中文含义（请填写）），"
            "请使用平台导出的标准简洁模板"
        )
    parsed: list[dict[str, Any]] = []
    for line_no, r in enumerate(raw_rows[1:], 2):
        def _get(k: str) -> str:
            ci = col_idx.get(k)
            return str(r[ci]) if ci is not None and ci < len(r) and r[ci] is not None else ""

        if not any(str(x or "").strip() for x in r):
            continue
        parsed.append({
            "line_no": line_no,
            "schema": _get("schema").strip().lower(),
            "table": _get("table").strip(),
            "column": _get("column").strip(),
            "code": _get("code"),
            "label": _get("label").strip(),
            "note": _get("note").strip(),
        })
    return parsed


def sync_after_dim_save(kind: str, after: Optional[dict[str, Any]]) -> None:
    """单条 DIM 保存或模板入库后，立即刷新 governance.db 中的缺义缓存与本体统计。"""
    if not after or kind not in ("values", "ods_values"):
        return
    schema = "dwd" if kind == "values" else "ods"
    table = (after.get("dwd_table") if kind == "values" else after.get("ods_table") or "").strip().lower()
    col = (after.get("dwd_column") if kind == "values" else after.get("ods_column") or "").strip().upper()
    code = after.get("field_code")
    label = after.get("field_label") or ""
    evidence = after.get("evidence") or ""
    if not table or not col or code is None or not _has_cjk(label):
        return
    sync_resolved_codes([(schema, table, col, str(code), label, evidence)])


def sync_resolved_codes(entries: list[tuple[str, str, str, str, str, str]]) -> None:
    """批量清除已补齐释义的缺义标记，并同步刷新 DWD 本体快照表。"""
    if not entries:
        return
    gov_store.ensure_initialized()
    touched_fields: set[tuple[str, str, str]] = set()
    dwd_touched: set[tuple[str, str]] = set()
    conn = gov_store._connect()
    try:
        for schema, table, col, code, label, evidence in entries:
            sl, tl, cl = schema.lower(), table.lower(), col.upper()
            cur = conn.execute(
                "DELETE FROM enum_audit_missing WHERE schema_name=? AND table_name=? AND column_name=? AND raw_code=?",
                (sl, tl, cl, code),
            )
            if cur.rowcount:
                touched_fields.add((sl, tl, cl))
            if sl == "dwd":
                tid = f"dwd.{tl}"
                cur_ont = conn.execute(
                    "UPDATE ont_field_enum_values SET cn_label=?, verify_status='中文已核', evidence=? "
                    "WHERE table_id=? AND column_name=? AND val_kind='VALUE' AND raw_code=? AND verify_status='缺中文释义'",
                    (label, evidence, tid, cl, code),
                )
                if cur_ont.rowcount:
                    dwd_touched.add((tid, cl))

        for sl, tl, cl in touched_fields:
            rem = int(conn.execute(
                "SELECT COUNT(*) FROM enum_audit_missing WHERE schema_name=? AND table_name=? AND column_name=?",
                (sl, tl, cl),
            ).fetchone()[0])
            row = conn.execute(
                "SELECT non_empty_cnt FROM enum_audit_fields WHERE schema_name=? AND table_name=? AND column_name=?",
                (sl, tl, cl),
            ).fetchone()
            if row is not None:
                ne = max(rem, int(row[0] or 0))
                conn.execute(
                    "UPDATE enum_audit_fields SET missing_cnt=?, labeled_cnt=?, scanned_at=? "
                    "WHERE schema_name=? AND table_name=? AND column_name=?",
                    (rem, ne - rem, _now(), sl, tl, cl),
                )

        for tid, cl in dwd_touched:
            counts = conn.execute(
                "SELECT "
                "SUM(CASE WHEN verify_status='缺中文释义' THEN 1 ELSE 0 END) AS m, "
                "SUM(CASE WHEN verify_status='加工推断' THEN 1 ELSE 0 END) AS inf, "
                "SUM(CASE WHEN verify_status NOT IN ('缺中文释义','加工推断') AND (cn_label != '' OR verify_status LIKE '%判读%') THEN 1 ELSE 0 END) AS ver "
                "FROM ont_field_enum_values WHERE table_id=? AND column_name=? AND val_kind='VALUE'",
                (tid, cl),
            ).fetchone()
            if counts:
                conn.execute(
                    "UPDATE ont_field_enum_stats SET verified_cnt=?, inferred_cnt=?, missing_cnt=? "
                    "WHERE table_id=? AND column_name=?",
                    (int(counts[2] or 0), int(counts[1] or 0), int(counts[0] or 0), tid, cl),
                )
        conn.commit()
    finally:
        conn.close()


def import_template(
    content: bytes,
    filename: str = "",
    *,
    dry_run: bool = True,
    operator: str = "模板导入",
) -> dict[str, Any]:
    """解析并校验回填模板；dry_run=True 仅返回差异预览，dry_run=False 落库并自动刷新全站状态。"""
    parsed = parse_template_upload(content, filename)
    today = datetime.now().strftime("%Y-%m-%d")
    default_ev = f"简洁模板批量导入（{today}，{operator}）"

    # 若需落库，确保 dim_ods_field_enum 表已存在
    if not dry_run:
        try:
            dwd_enum_schema.ensure_ods_table()
        except Exception as exc:
            logger.warning("ensure_ods_table 跳过或异常: %s", exc)

    idx = dim_codes.snapshot(True)
    # 预拉取物理字段集合，避免逐行查 information_schema
    phys_cache: dict[str, set[tuple[str, str]]] = {}
    for sch in ("dwd", "ods"):
        try:
            phys_cache[sch] = dim_codes._physical_fields(sch, refresh=True)
        except Exception:
            phys_cache[sch] = set()

    existing_map: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for r in idx["records"]["values"]:
        k = ("dwd", (r["dwd_table"] or "").upper(), (r["dwd_column"] or "").upper(), r["field_code"])
        existing_map[k] = r
    for r in idx["records"]["ods_values"]:
        k = ("ods", (r["ods_table"] or "").upper(), (r["ods_column"] or "").upper(), r["field_code"])
        existing_map[k] = r

    # 读一次当前缺失列表，以便精确保留带尾空格的原始码值（如 'C '）
    missing_raw_lookup: dict[tuple[str, str, str, str], str] = {}
    for r in gov_store.query_all("SELECT schema_name, table_name, column_name, raw_code FROM enum_audit_missing"):
        mk = (r["schema_name"].lower(), r["table_name"].upper(), r["column_name"].upper(), r["raw_code"].strip())
        missing_raw_lookup.setdefault(mk, r["raw_code"])

    seen_upload: dict[tuple[str, str, str, str], tuple[int, str]] = {}
    preview_items: list[dict[str, Any]] = []
    ops: list[dict[str, Any]] = []
    skipped_blank = 0
    to_insert = 0
    to_update = 0
    unchanged = 0
    err_cnt = 0

    for item in parsed:
        ln = item["line_no"]
        sch = item["schema"]
        tbl = item["table"].upper()
        col = item["column"].upper()
        raw_code = item["code"]
        label = item["label"]
        note = item["note"]

        if not label:
            skipped_blank += 1
            continue

        # 精确还原带尾部空格的历史码值，普通码值去首尾空白
        if (sch, tbl, col, raw_code) in existing_map:
            code = raw_code
        elif raw_code.strip() != raw_code and (sch, tbl, col, raw_code.strip()) in missing_raw_lookup:
            code = missing_raw_lookup[(sch, tbl, col, raw_code.strip())]
        elif (sch, tbl, col, raw_code.strip()) in missing_raw_lookup:
            code = missing_raw_lookup[(sch, tbl, col, raw_code.strip())]
        else:
            code = raw_code.strip()

        err = ""
        if sch not in ("dwd", "ods"):
            err = f"库层仅支持 DWD 或 ODS（当前为 {item['schema'] or '空'}）"
        elif not tbl or not col or code == "":
            err = "物理表名、字段名或原始码值不能为空"
        elif not _has_cjk(label):
            err = "中文含义必须包含中文字符"
        elif len(label) > 240:
            err = "中文含义超过 240 字上限"
        elif phys_cache.get(sch) and (tbl, col) not in phys_cache[sch]:
            err = f"生产物理库 {sch} 中未找到 {tbl}.{col}"

        ukey = (sch, tbl, col, code)
        if not err and ukey in seen_upload:
            prev_ln, prev_lbl = seen_upload[ukey]
            if prev_lbl != label:
                err = f"与第 {prev_ln} 行存在重复键且释义冲突（{prev_lbl} vs {label}）"
            else:
                skipped_blank += 1
                continue
        if not err:
            seen_upload[ukey] = (ln, label)

        if err:
            err_cnt += 1
            preview_items.append({
                "line_no": ln, "schema": sch.upper(), "table": tbl, "column": col,
                "code": code, "label": label, "action": "error", "message": err,
            })
            continue

        before = existing_map.get(ukey)
        ev = (note or (before["evidence"] if before else "") or default_ev)[:500]
        if sch == "dwd":
            after = {
                "dwd_table": tbl, "dwd_column": col, "field_code": code,
                "field_label": label,
                "ref_standard": before["ref_standard"] if before else None,
                "ref_code": before["ref_code"] if before else None,
                "evidence": ev,
            }
            kind = "values"
        else:
            after = {
                "ods_table": tbl, "ods_column": col, "field_code": code,
                "field_label": label,
                "ref_standard": before["ref_standard"] if before else None,
                "ref_code": before["ref_code"] if before else None,
                "evidence": ev,
            }
            kind = "ods_values"

        if before == after:
            unchanged += 1
            preview_items.append({
                "line_no": ln, "schema": sch.upper(), "table": tbl, "column": col,
                "code": code, "label": label, "action": "unchanged", "message": "与库中一致",
            })
            continue

        action = "update" if before is not None else "insert"
        if action == "insert":
            to_insert += 1
        else:
            to_update += 1
        ops.append({
            "line_no": ln, "schema": sch, "table": tbl, "column": col,
            "code": code, "label": label, "evidence": ev,
            "kind": kind, "before": before, "after": after, "action": action,
        })
        preview_items.append({
            "line_no": ln, "schema": sch.upper(), "table": tbl, "column": col,
            "code": code, "label": label, "before_label": before["field_label"] if before else "",
            "action": action, "message": "将更新已有释义" if action == "update" else "将新增释义",
        })

    summary = {
        "total_rows": len(parsed),
        "skipped_blank": skipped_blank,
        "to_insert": to_insert,
        "to_update": to_update,
        "unchanged": unchanged,
        "errors": err_cnt,
        "dry_run": dry_run,
    }
    if dry_run:
        return {"ok": err_cnt == 0, "summary": summary, "items": preview_items[:300]}

    if err_cnt > 0:
        return {
            "ok": False,
            "error": f"模板包含 {err_cnt} 条校验错误，请修正后重新导入",
            "summary": summary,
            "items": [x for x in preview_items if x["action"] == "error"][:100],
        }

    # 正式写入生产 DIM（若 DWD 字段尚未在 dim_dwd_standard_map 登记，先自动补登记再落值）
    applied_insert = 0
    applied_update = 0
    resolved_sync: list[tuple[str, str, str, str, str, str]] = []
    write_errors: list[dict[str, Any]] = []

    dwd_registered = set(idx["dwd"].keys())
    for op in ops:
        try:
            if op["kind"] == "values" and (op["table"], op["column"]) not in dwd_registered:
                mt = gov_store.query_one(
                    "SELECT custom_cn, db_comment FROM meta_tables WHERE id=?",
                    (f"dwd.{op['table'].lower()}",),
                )
                mc = gov_store.query_one(
                    "SELECT custom_cn, db_comment FROM meta_columns WHERE table_id=? AND UPPER(column_name)=?",
                    (f"dwd.{op['table'].lower()}", op["column"]),
                )
                dwd_row = {
                    "dwd_table": op["table"],
                    "dwd_table_name": ((mt["custom_cn"] or mt["db_comment"] or "") if mt else "")[:60],
                    "dwd_column": op["column"],
                    "dwd_column_name": ((mc["custom_cn"] or mc["db_comment"] or "") if mc else "")[:60],
                    "standard_no": None,
                }
                dim_codes.save_record("dwd", None, dwd_row)
                dwd_registered.add((op["table"], op["column"]))

            res = dim_codes.save_record(op["kind"], op["before"], op["after"])
            if res.get("changed"):
                if op["action"] == "insert":
                    applied_insert += 1
                else:
                    applied_update += 1
                resolved_sync.append((op["schema"], op["table"], op["column"], op["code"], op["label"], op["evidence"]))
        except Exception as exc:
            write_errors.append({
                "line_no": op["line_no"], "schema": op["schema"].upper(),
                "table": op["table"], "column": op["column"], "code": op["code"],
                "label": op["label"], "action": "error", "message": str(exc),
            })

    dim_codes.invalidate()
    sync_resolved_codes(resolved_sync)
    try:
        c_meta = gov_store._connect()
        try:
            c_meta.execute(
                "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('enum_import_last', ?)",
                (json.dumps({
                    "time": _now(),
                    "filename": filename or "template",
                    "operator": operator,
                    "applied_insert": applied_insert,
                    "applied_update": applied_update,
                    "unchanged": unchanged,
                    "write_errors": len(write_errors),
                }, ensure_ascii=False),),
            )
            c_meta.commit()
        finally:
            c_meta.close()
    except Exception:
        logger.warning("记录模板导入元信息失败", exc_info=True)
    summary.update({
        "applied_insert": applied_insert,
        "applied_update": applied_update,
        "write_errors": len(write_errors),
    })
    return {
        "ok": len(write_errors) == 0,
        "summary": summary,
        "items": write_errors[:100] if write_errors else preview_items[:200],
        "missing_summary": get_missing_summary(),
    }


def decode_base64_upload(content_base64: str) -> bytes:
    raw = (content_base64 or "").strip()
    if "," in raw and raw.startswith("data:"):
        raw = raw.split(",", 1)[1]
    return base64.b64decode(raw)
