# -*- coding: utf-8 -*-
"""可视化指标加工逻辑引擎与双向联动核心 (口径即逻辑 · 逻辑即口径).

核心能力:
  1. SQL 深度解析 (`parse_metric_sql`):
     支持 4 类生产脚本形态：单指标原子直算 (`direct_atomic`)、单指标衍生 (`direct_derived`)、
     一脚多指标复合脚本 (`multi_metric_batch`)、通用衍生批引擎 (`generic_engine`: AVG_DAY / TPNT_YOY / TPNT_MOM / YTD_TOT_YOY / ST_INS_YOY)。
  2. 14 项企业级 SQL 规范体检 (`lint_metric_sql`):
     涵盖 P0 阻断红线(括号闭合、GBase 9.5 无 GROUP BY 禁 HAVING、DWS→ADS 倒挂、幂等 DELETE、USE tmp、DSMP 分组)、
     P1 严重规范(标量子查询、小写维度键、废表引用、废弃维度别名)、P2 治理提示(未注册维度、口径漂移、零值守卫、硬编码日期)。
  3. 可视化逻辑流水线 (`get_metric_logic_detail`):
     为任意指标输出 6 阶段可视化管道 (数据源 → 过滤关联 → 统一维度绑定 → 聚合公式 → 守卫与调度落表 → 下游BI)
     及「口径元信息 vs 加工 SQL」逐字段一致性核对。
  4. 双向联动引擎:
     - 方向 A (`sync_logic_to_spec`): 从 SQL 逻辑反推/校准 `dws.dws_metric_info`（审计日志 + 可选受控写库 + 回读验收）。
     - 方向 B (`compile_spec_to_sql` -> `dryrun_parity_check` -> `publish_logic_to_dsmp`):
       基于统一维度注册中心可视化编辑口径 → 编译 100% 合规 GBase SQL → 实库只读对数试跑 → 经本机 adms-studio 安全推送 DSMP 并联动更新口径。
"""
from __future__ import annotations

import difflib
import fcntl
import json
import logging
import re
import threading
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from . import app_config, db, dim_registry, gov_store, metric_info

logger = logging.getLogger(__name__)

SNAPSHOT_FILE = Path(__file__).resolve().parent / "data" / "metric_scripts_snapshot.json"

_METRIC_CODE_RE = re.compile(r"\b((?:FC|ST)-[A-Z]{2,5}-\d{2}-\d{4}-[A-Z0-9]+)\b", re.I)
_FROM_JOIN_TBL_RE = re.compile(
    r"\b(from|(?:(?:left|right|inner|full|cross)\s+(?:outer\s+)?)?join)\s+"
    r"[`\"]?(ods|dwd|dim|dws|rec|ads|stg|rs_dwd|rs_app|mig|gbase_report)[`\"]?\.[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?"
    r"(?:\s+(?:as\s+)?([a-zA-Z_][a-zA-Z0-9_]*))?",
    re.I,
)
_INSERT_TGT_RE = re.compile(
    r"\binsert\s+(?:overwrite\s+)?(?:into\s+)?(?:table\s+)?"
    r"[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?\.[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?",
    re.I,
)
_DELETE_STMT_RE = re.compile(r"\bdelete\s+from\b[\s\S]*?;", re.I)
_DIM_JSON_KEY_RE = re.compile(r'"([A-Za-z_][A-Za-z0-9_]{0,63})"\s*:')
_DROPPED_TABLES = frozenset({
    "dws.dws_metric_val_cx",
    "dws.dws_metric_val_zpx",
    "dws.dws_zwfxjc_metric_val_st",
    "dws.dws_metric_val_20260929",
})
_GENERIC_ENGINE_INFO: dict[str, tuple[str, str, str]] = {
    "DWS_METRIC_VAL_AVG_DAY": ("年日均批处理引擎", "AVG_DAY", "SUM(VAL) / DAYOFYEAR(data_dt)"),
    "DWS_METRIC_VAL_TPNT_YOY": ("时点同比批处理引擎", "YOY", "(当日VAL - 去年同期VAL) / NULLIF(去年同期VAL, 0)"),
    "DWS_METRIC_VAL_TPNT_MOM": ("时点环比批处理引擎", "MOM", "(当日VAL - 上期VAL) / NULLIF(上期VAL, 0)"),
    "DWS_METRIC_VAL_YTD_TOT_YOY": ("年累计同比批处理引擎", "YTD_YOY", "(当年累计VAL - 去年同期累计VAL) / NULLIF(去年同期累计VAL, 0)"),
    "DWS_METRIC_VAL_ST_INS_YOY": ("司库保险同比批处理引擎", "YOY", "(当日保费/赔付VAL - 去年同期VAL) / NULLIF(去年同期VAL, 0)"),
    "DWS_METRIC_VAL_ST_TPNT_YOY": ("司库账户时点同比批处理引擎", "YOY", "(当日VAL - 去年同期VAL) / NULLIF(去年同期VAL, 0)"),
    "DWS_METRIC_VAL_ST_TPNT_MOM": ("司库账户时点环比批处理引擎", "MOM", "(当日VAL - 上期VAL) / NULLIF(上期VAL, 0)"),
}
_LAYER_LABELS = {
    "ods": "ODS贴源层",
    "dwd": "DWD明细层",
    "dim": "DIM公共维表",
    "rec": "REC补录台账",
    "dws": "DWS指标/汇总层",
    "ads": "ADS应用集市(倒挂告警)",
    "rs_dwd": "RS_DWD监管明细",
    "rs_app": "RS_APP风险应用",
    "stg": "STG暂存层",
}

_init_lock = threading.RLock()
_loaded_db_path: Optional[str] = None
_METRIC_VAL_TABLES = frozenset({"dws.dws_metric_val", "dws.dws_metric_val_st"})
_SAFE_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)?$")


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def is_protected_metric(metric_code: str, proc_name: str = "", target_table: str = "") -> tuple[bool, str]:
    """范围校验：凡属 dws.dws_metric* 指标体系的指标（不区分风险/非风险/业务域）一律一视同仁开放双向联动；仅拦截非指标结果表。"""
    tgt = (target_table or "").strip().lower()
    if tgt and tgt not in _METRIC_VAL_TABLES:
        return True, f"目标表 {tgt} 不属于 dws.dws_metric_val / dws.dws_metric_val_st 指标表范围，已拦截。"
    return False, ""


def _strip_sql_comments(sql: str) -> str:
    s = re.sub(r"/\*[\s\S]*?\*/", " ", sql or "")
    s = re.sub(r"--[^\n]*", " ", s)
    return s


def _split_sql_statements(sql: str) -> list[str]:
    """按顶层分号切分 SQL 语句（跳过字符串字面量与注释）。"""
    out: list[str] = []
    n = len(sql or "")
    pos = 0
    while pos < n:
        end = _scan_stmt_end(sql, pos)
        chunk = sql[pos:end].strip().rstrip(";").strip()
        if chunk:
            out.append(chunk)
        pos = end
    return out


def _split_top_level_union(sql: str) -> list[str]:
    """按括号深度 0 的 UNION [ALL] 切分查询分支（跳过字符串字面量与注释）。"""
    n = len(sql or "")
    parts: list[str] = []
    start = 0
    i = 0
    depth = 0
    in_sq = False
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_sq:
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            nl = sql.find("\n", i + 2)
            i = n if nl < 0 else nl + 1
            continue
        if ch == "/" and nxt == "*":
            ec = sql.find("*/", i + 2)
            i = n if ec < 0 else ec + 2
            continue
        if ch == "'":
            in_sq = True
            i += 1
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch == "u" or ch == "U"):
            m = re.match(r"UNION(?:\s+ALL)?\b", sql[i:], re.I)
            prev_ok = (i == 0) or (not (sql[i - 1].isalnum() or sql[i - 1] == "_"))
            if m and prev_ok:
                seg = sql[start:i].strip()
                if seg:
                    parts.append(seg)
                i += m.end()
                start = i
                continue
        i += 1
    tail = sql[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _extract_engine_mappings(sql_no_comments: str) -> dict[str, str]:
    """解析通用引擎脚本中 `target_metric -> source_metric` 映射。

    支持两类生产模式：
      1. `CASE ... WHEN 'SRC' THEN 'TGT'`
      2. 司库账户维度切片分支（ST_TPNT_YOY / ST_TPNT_MOM Branch 2）：
         `CROSS JOIN (...) TT2` + `WHEN TT2.METRIC_CODE = 'TGT' THEN ...` 读取单一上游 `metric_code IN ('SRC')`。
    """
    out: dict[str, str] = {}
    for m in re.finditer(
        r"\bWHEN\s+'((?:FC|ST)-[A-Z]{2,5}-\d{2}-\d{4}-[A-Z0-9]+)'\s+THEN\s+'((?:FC|ST)-[A-Z]{2,5}-\d{2}-\d{4}-[A-Z0-9]+)'",
        sql_no_comments,
        re.I,
    ):
        src_c = m.group(1).upper()
        tgt_c = m.group(2).upper()
        if src_c != tgt_c:
            out[tgt_c] = src_c

    # 模式 2：按语句识别 `WHEN [alias.]METRIC_CODE = 'TGT'` + 上游 `metric_code IN ('SRC')`
    for stmt in _split_sql_statements(sql_no_comments):
        if not re.search(r"\bINSERT\s+INTO\b", stmt, re.I):
            continue
        when_tgts = [
            m.group(1).upper()
            for m in re.finditer(
                r"\bWHEN\s+(?:[A-Za-z0-9_]+\.)?METRIC_CODE\s*=\s*'((?:FC|ST)-[A-Z]{2,5}-\d{2}-\d{4}-[A-Z0-9]+)'",
                stmt,
                re.I,
            )
        ]
        if not when_tgts:
            continue
        when_set = set(when_tgts)
        src_candidates: list[str] = []
        for im in re.finditer(r"\bMETRIC_CODE\s+(?:IN\s*\(([^)]+)\)|=\s*'([^']+)')", stmt, re.I):
            raw_blk = im.group(1) or im.group(2) or ""
            for sc in _METRIC_CODE_RE.findall(raw_blk):
                scu = sc.upper()
                if scu not in when_set and scu not in src_candidates:
                    src_candidates.append(scu)
        if len(src_candidates) == 1:
            src_c = src_candidates[0]
            for tgt_c in when_tgts:
                if tgt_c != src_c:
                    out[tgt_c] = src_c
    return out


def _extract_engine_branch_filters(sql_no_comments: str) -> dict[str, str]:
    """提取通用引擎 Branch 2（如 ST_TPNT_YOY / ST_TPNT_MOM 账户切片）中每个目标指标对应的 DIM 切片条件。"""
    out: dict[str, str] = {}
    for stmt in _split_sql_statements(sql_no_comments):
        if not re.search(r"\bINSERT\s+INTO\b", stmt, re.I):
            continue
        # 收集每个聚合列别名对应的 JSON 维度条件：SUM(CASE WHEN ... JSON_VALUE(dim, '$.KEY') ... = 'VAL' ...) AS COL
        col_filters: dict[str, str] = {}
        for cm in re.finditer(
            r"(?:JSON_VALUE|get_json_object)\s*\(\s*(?:\w+\.)?dim\s*,\s*'\$\.([A-Za-z0-9_]+)'\s*\)[^=]{0,60}=\s*'([^']+)'[\s\S]{0,80}?\bEND\s*\)\s*(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*)",
            stmt,
            re.I,
        ):
            dk = cm.group(1).upper()
            dv = cm.group(2).strip()
            col = cm.group(3).upper()
            if not col.startswith("LAST_"):
                col_filters[col] = f"{dk} = '{dv}'"
        # 匹配 WHEN TT2.METRIC_CODE = 'TGT' THEN (TT1.<COL> - TT1.LAST_<COL>) / ...
        for wm in re.finditer(
            r"\bWHEN\s+(?:[A-Za-z0-9_]+\.)?METRIC_CODE\s*=\s*'((?:FC|ST)-[A-Z]{2,5}-\d{2}-\d{4}-[A-Z0-9]+)'\s+THEN\s+\(\s*(?:[A-Za-z0-9_]+\.)?([A-Za-z_][A-Za-z0-9_]*)\s*-",
            stmt,
            re.I,
        ):
            tgt_c = wm.group(1).upper()
            col = wm.group(2).upper()
            if col in col_filters:
                out[tgt_c] = col_filters[col]
            elif col == "VAL":
                out[tgt_c] = "全量汇总(不限维度切片)"
    return out


def _detect_delete_strategy(sql_no_comments: str) -> str:
    dels = _DELETE_STMT_RE.findall(sql_no_comments)
    if not dels:
        return "none"
    joined = " ".join(dels).upper()
    if "BETWEEN" in joined or ">=" in joined or "DATE_SUB" in joined:
        return "rolling_window"
    if "DATA_DT" in joined:
        return "single_day_data_dt"
    if "ETL_DATE" in joined:
        return "single_day_etl_date"
    if "METRIC_CODE" in joined:
        return "full_refresh"
    return "custom"


_JSON_SQL_TOKEN = re.compile(
    r"""'(?:''|\\.|[^'\\])*'|"(?:\"\"|\\.|[^"\\])*"|`[^`]*`|\bJSON_(?:OBJECT|SET)\b|[(),]""", re.I
)


def _json_dimension_pairs(sql: str):
    """只取构造函数的常量键位置。嵌套调用、引号中的逗号和读取路径不构成新键。"""
    tokens = list(_JSON_SQL_TOKEN.finditer(sql))
    for i, token in enumerate(tokens[:-1]):
        fn = token[0].upper()
        if fn not in ("JSON_OBJECT", "JSON_SET") or tokens[i+1][0] != "(":
            continue
        if sql[token.end():tokens[i+1].start()].strip():
            continue
        start, depth, args = tokens[i+1].end(), 0, []
        for j in range(i+2, len(tokens)):
            t = tokens[j]
            if t[0] == "(":
                depth += 1
            elif t[0] == ")" and depth:
                depth -= 1
            elif depth == 0 and t[0] in (",", ")"):
                args.append(sql[start:t.start()].strip())
                start = t.end()
                if t[0] == ")":
                    break
        else:
            continue
        offset = int(fn == "JSON_SET")
        for key, value in zip(args[offset::2], args[offset+1::2]):
            match = re.fullmatch(r"'([A-Za-z_]\w{0,63})'" if not offset else r"'\$\.([A-Za-z_]\w{0,63})'", key, re.ASCII)
            if match:
                yield match[1], value


def _extract_dim_mappings(sql_text: str) -> list[dict[str, Any]]:
    """提取 SQL 中构造 DIM JSON 的维度键及对应源字段表达式，并绑定统一维度注册中心。"""
    reg_idx = dim_registry.get_registry_index()
    by_key = reg_idx["by_key"]
    alias_map = reg_idx["alias_to_canon"]

    # 在未去注释的原始 SQL 中先去除 /* ... */ 和行尾注释（但小心不要截断引号内）
    clean = _strip_sql_comments(sql_text)
    # 排除 GET_JSON_OBJECT(DIM, '$.KEY') 里的读取键，仅提取 JSON 拼接或字面量 JSON 的键
    no_delete = _DELETE_STMT_RE.sub(" ", clean)

    seen: dict[str, dict[str, Any]] = {}
    pairs = list(_json_dimension_pairs(no_delete))
    for m in _DIM_JSON_KEY_RE.finditer(no_delete):
        raw_key = m.group(1)
        ku = raw_key.upper()
        if ku in ("NULL",):
            continue
        # 跳过纯读取上下文
        pre = no_delete[max(0, m.start() - 25):m.start()].upper()
        if "GET_JSON_OBJECT" in pre or "$." in pre:
            continue
        # 尝试抓取紧跟在 `"KEY":"', <expr>,` 之后的字段表达式
        after = no_delete[m.end():m.end() + 180]
        expr = ""
        m_expr = re.match(
            r'''\s*"'\s*,\s*(?:REPLACE\s*\(\s*)?(?:NVL|COALESCE|IFNULL)?\s*\(?\s*([^,'\n\)]+(?:\([^)]*\))?)''',
            after,
            re.I,
        )
        if m_expr:
            expr = m_expr.group(1).strip().strip('"').strip("'")
        else:
            m_lit = re.match(r'\s*"([^"]{1,40})"', after)
            if m_lit:
                expr = f"常量 '{m_lit.group(1)}'"

        pairs.append((raw_key, expr))

    for raw_key, expr in pairs:
        ku = raw_key.upper()
        if ku == "NULL" or ku in seen:
            continue
        reg = by_key.get(ku)
        alias_target = alias_map.get(ku, "") if not reg else ""
        seen[ku] = {
            "dim_key": ku,
            "raw_key": raw_key,
            "is_lowercase": raw_key != ku,
            "sql_expr": expr,
            "registered": reg is not None,
            "dim_name": reg["dim_name"] if reg else raw_key,
            "domain": reg["domain"] if reg else "未注册",
            "standard_no": reg["standard_no"] if reg else "",
            "status": reg["status"] if reg else "unregistered",
            "replace_key": (reg["replace_key"] if reg else "") or alias_target,
            "is_alias_violation": bool(alias_target),
        }
    return [seen[k] for k in sorted(seen.keys())]


def _extract_joins(sql_no_delete: str) -> list[dict[str, str]]:
    joins: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for m in re.finditer(
        r"\b((?:left|right|inner|full|cross)\s+(?:outer\s+)?join)\s+"
        r"(?:[`\"]?(ods|dwd|dim|dws|rec|ads|stg)[`\"]?\.[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?|\()"
        r"(?:\s+(?:as\s+)?([a-zA-Z_][a-zA-Z0-9_]*))?"
        r"(?:\s+on\s+([^\n;]{4,140}))?",
        sql_no_delete,
        re.I,
    ):
        jtype = re.sub(r"\s+", " ", m.group(1).strip().upper())
        if m.group(2) and m.group(3):
            tbl = f"{m.group(2).lower()}.{m.group(3).lower()}"
        else:
            tbl = "(派生子查询)"
        alias = m.group(4) or ""
        cond = (m.group(5) or "").strip()
        # 截断 ON 后可能出现的 WHERE/JOIN/GROUP BY
        cond = re.split(r"\b(?:WHERE|LEFT|INNER|RIGHT|GROUP|ORDER|UNION)\b", cond, maxsplit=1, flags=re.I)[0].strip()
        key = (tbl, cond[:60])
        if key in seen:
            continue
        seen.add(key)
        joins.append({"join_type": jtype, "table": tbl, "alias": alias, "on": cond[:120]})
        if len(joins) >= 12:
            break
    return joins


def _extract_filters(sql_no_delete: str) -> list[str]:
    filters: list[str] = []
    seen: set[str] = set()
    for m in re.finditer(r"\bWHERE\s+([\s\S]{3,600}?)(?=\bGROUP\s+BY\b|\bORDER\s+BY\b|\bUNION\b|\bHAVING\b|\)\s*[a-zA-Z0-9_]|;|$)", sql_no_delete, re.I):
        blk = re.sub(r"\s+", " ", m.group(1)).strip()
        # 按顶层 AND 拆句
        for part in re.split(r"\bAND\b", blk, flags=re.I):
            p = part.strip().rstrip(")")
            if not p or p == "1=1" or p == "1 = 1" or len(p) < 3:
                continue
            if len(p) > 140:
                p = p[:137] + "..."
            pu = p.upper()
            if pu not in seen:
                seen.add(pu)
                filters.append(p)
            if len(filters) >= 12:
                return filters
    return filters


def _extract_expr_before_alias(sql_text: str, alias_name: str) -> str:
    """按括号深度 0 准确回溯 `expr AS alias_name` 的完整表达式（不会在 ROUND(..., 4) 内逗号截断）。"""
    for m in re.finditer(r"\bAS\s+" + re.escape(alias_name) + r"\b", sql_text, re.I):
        end = m.start()
        depth = 0
        i = end - 1
        start = max(0, end - 260)
        found = start
        while i >= start:
            ch = sql_text[i]
            if ch == ")":
                depth += 1
            elif ch == "(":
                if depth == 0:
                    found = i + 1
                    break
                depth -= 1
            elif ch == "," and depth == 0:
                found = i + 1
                break
            elif depth == 0 and sql_text[max(0, i - 6):i + 1].upper().endswith("SELECT"):
                found = i + 1
                break
            i -= 1
        expr = re.sub(r"\s+", " ", sql_text[found:end]).strip().lstrip(",").strip()
        if expr and not re.match(r"^(?:SELECT|FROM)\b", expr, re.I):
            return expr[:200]
    return ""


def _extract_val_and_agg(sql_no_delete: str, engine_info: Optional[tuple[str, str, str]]) -> tuple[str, str]:
    if engine_info:
        return engine_info[2], engine_info[1]
    val_expr = _extract_expr_before_alias(sql_no_delete, "VAL")
    up = sql_no_delete.upper()
    # 如果 AS VAL 只是引用子查询列别名（如 T1.rate_val），继续往内层找真实聚合表达式
    if val_expr and re.match(r"^[A-Za-z0-9_.]+$", val_expr):
        col = val_expr.split(".")[-1]
        if col.upper() != "VAL":
            inner = _extract_expr_before_alias(sql_no_delete, col)
            if inner:
                val_expr = inner

    ev_u = val_expr.upper()
    if "/" in ev_u or "NULLIF(" in ev_u:
        agg = "RATIO"
    elif "COUNT(DISTINCT" in ev_u or "COUNT( DISTINCT" in ev_u:
        agg = "COUNT_DISTINCT"
    elif "COUNT(" in ev_u:
        agg = "COUNT"
    elif "AVG(" in ev_u:
        agg = "AVG"
    elif "MAX(" in ev_u:
        agg = "MAX"
    elif "MIN(" in ev_u:
        agg = "MIN"
    elif "SUM(" in ev_u:
        agg = "SUM"
    elif "SUM(" in up:
        agg = "SUM"
    elif "COUNT(" in up:
        agg = "COUNT"
    else:
        agg = "DIRECT"
    return val_expr[:200], agg


def parse_metric_sql(sql_text: str, proc_name: str = "") -> dict[str, Any]:
    """将任意生产指标加工 SQL 解析为结构化逻辑模型 (`logic_spec`)。"""
    clean = _strip_sql_comments(sql_text or "")
    no_del = _DELETE_STMT_RE.sub(" ", clean)
    up_all = clean.upper()
    up_nodel = no_del.upper()
    pn_u = (proc_name or "").strip().upper()

    # 1. 目标表 (仅从 INSERT INTO 提取)
    target_tables: list[str] = []
    for m in _INSERT_TGT_RE.finditer(clean):
        t = f"{m.group(1).lower()}.{m.group(2).lower()}"
        if t not in target_tables:
            target_tables.append(t)

    # 2. 来源表 (仅从非 DELETE 的 SELECT FROM/JOIN 提取)
    source_tables: list[dict[str, str]] = []
    src_tbl_set: set[str] = set()
    for m in _FROM_JOIN_TBL_RE.finditer(no_del):
        schema = m.group(2).lower()
        tname = m.group(3).lower()
        fq = f"{schema}.{tname}"
        if fq in src_tbl_set:
            continue
        src_tbl_set.add(fq)
        source_tables.append({
            "table": fq,
            "schema": schema,
            "layer_label": _LAYER_LABELS.get(schema, schema.upper()),
            "is_metric_hub": fq in ("dws.dws_metric_val", "dws.dws_metric_val_st"),
            "is_ads": schema == "ads",
        })

    # 3. 识别通用引擎映射 / 写入指标 / 读取上游指标
    engine_info = _GENERIC_ENGINE_INFO.get(pn_u)
    engine_mappings = _extract_engine_mappings(no_del)

    # 从 DELETE WHERE METRIC_CODE = / IN (...) 提取权威目标指标清单
    written_codes: list[str] = []
    for del_stmt in _DELETE_STMT_RE.findall(clean):
        for mc in _METRIC_CODE_RE.findall(del_stmt):
            mcu = mc.upper()
            if mcu not in written_codes:
                written_codes.append(mcu)
    # 兼容 engine_mappings 目标侧与单指标头部注释 / SELECT 常量
    for tgt_mc in engine_mappings.keys():
        if tgt_mc not in written_codes:
            written_codes.append(tgt_mc)
    if not written_codes:
        m_pn = _METRIC_CODE_RE.search(pn_u)
        if m_pn:
            written_codes.append(m_pn.group(1).upper())
        else:
            for mc in _METRIC_CODE_RE.findall(no_del):
                mcu = mc.upper()
                if mcu not in written_codes:
                    written_codes.append(mcu)

    # 上游指标：仅在存在通用引擎映射或脚本实际读取指标结果表时提取，避免原子直算脚本误匹配注释/常量
    written_set = set(written_codes)
    reads_metric_hub = any(st["is_metric_hub"] for st in source_tables)
    upstream_metrics: list[str] = []
    for src_mc in engine_mappings.values():
        if src_mc not in upstream_metrics:
            upstream_metrics.append(src_mc)
    if engine_mappings or reads_metric_hub:
        for mc in _METRIC_CODE_RE.findall(no_del):
            mcu = mc.upper()
            if mcu not in written_set and mcu not in upstream_metrics:
                upstream_metrics.append(mcu)

    # 4. 判断加工模式
    if engine_info or len(engine_mappings) >= 3:
        mode = "generic_engine"
    elif len(written_codes) > 1:
        mode = "multi_metric_batch"
    elif upstream_metrics or any(st["is_metric_hub"] for st in source_tables):
        mode = "direct_derived"
    else:
        mode = "direct_atomic"

    # 5. 维度映射、JOIN、WHERE、VAL 公式、守卫
    dim_mappings = _extract_dim_mappings(sql_text)
    joins = _extract_joins(no_del)
    filters = _extract_filters(no_del)
    val_expr, agg_type = _extract_val_and_agg(no_del, engine_info)
    delete_strategy = _detect_delete_strategy(clean)
    has_zero_guard = bool(
        re.search(r"(?:HAVING|WHERE)[^;]{0,180}(?:<>|!=|>)\s*0\b", up_nodel)
        or re.search(r"\bABS\s*\([^)]+\)\s*>\s*0", up_nodel)
    )
    use_tmp = bool(re.search(r"\bUSE\s+TMP\b", up_all))
    has_temp_table = bool(re.search(r"\b(?:CREATE|DROP)\s+(?:TEMPORARY\s+)?TABLE\b", up_all))
    has_union = bool(re.search(r"\bUNION\b", up_nodel))
    has_group_by = bool(re.search(r"\bGROUP\s+BY\b", up_nodel))
    m_dt = re.search(r",\s*([^,\n]{3,80}?)\s+AS\s+DATA_DT\b", no_del, re.I)
    date_expr = m_dt.group(1).strip() if m_dt else "CAST('${etl_date}' AS DATE)"

    return {
        "mode": mode,
        "engine_label": engine_info[0] if engine_info else "",
        "target_tables": target_tables,
        # 组合加工脚本（同时写 DWD 与 dws_metric_val*）时，指标逻辑主目标表必须取指标结果表
        "target_table": (
            [t for t in target_tables if t in ("dws.dws_metric_val", "dws.dws_metric_val_st")][-1]
            if any(t in ("dws.dws_metric_val", "dws.dws_metric_val_st") for t in target_tables)
            else (target_tables[-1] if target_tables else "")
        ),
        "written_metrics": written_codes,
        "upstream_metrics": upstream_metrics,
        "engine_mappings": engine_mappings,
        "source_tables": source_tables,
        "physical_source_tables": [st["table"] for st in source_tables if not st["is_metric_hub"]],
        "joins": joins,
        "filters": filters,
        "dim_mappings": dim_mappings,
        "dim_keys": [d["dim_key"] for d in dim_mappings],
        "val_expr": val_expr,
        "agg_type": agg_type,
        "date_expr": date_expr,
        "delete_strategy": delete_strategy,
        "has_zero_guard": has_zero_guard,
        "use_tmp": use_tmp,
        "has_temp_table": has_temp_table,
        "has_union": has_union,
        "has_group_by": has_group_by,
    }


def _extract_positional_val_expr(select_sql: str) -> str:
    """无 `AS VAL` 别名时，从 `SELECT c1, c2, ... FROM` 顶层列清单中推断指标值列（优先聚合表达式或第 5 列）。"""
    m_sel = re.search(r"\bSELECT\s+", select_sql, re.I)
    if not m_sel:
        return ""
    i = m_sel.end()
    n = len(select_sql)
    depth = 0
    in_sq = False
    cols: list[str] = []
    cur_start = i
    from_pos = -1
    while i < n:
        ch = select_sql[i]
        nxt = select_sql[i + 1] if i + 1 < n else ""
        if in_sq:
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if ch == "'":
            in_sq = True
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif ch == "," and depth == 0:
            cols.append(re.sub(r"\s+", " ", select_sql[cur_start:i]).strip())
            cur_start = i + 1
        elif depth == 0 and (ch == "f" or ch == "F"):
            mf = re.match(r"FROM\b", select_sql[i:], re.I)
            prev_ok = (i == 0) or (not (select_sql[i - 1].isalnum() or select_sql[i - 1] == "_"))
            if mf and prev_ok:
                cols.append(re.sub(r"\s+", " ", select_sql[cur_start:i]).strip())
                from_pos = i
                break
        i += 1
    if from_pos < 0 or not cols:
        return ""
    # 优先挑含 SUM/COUNT/AVG/ROUND 的列（排除 metric_code / metric_name / data_dt / dim）
    for c in reversed(cols):
        cu = c.upper()
        if any(fn in cu for fn in ("SUM(", "COUNT(", "AVG(", "ROUND(", "MAX(", "MIN(", "NULLIF(")):
            if "CONCAT(" not in cu and "DATE_FORMAT(" not in cu and "STR_TO_DATE(" not in cu:
                return c[:200]
    # 常见 INSERT 6 列结构 (METRIC_CODE, METRIC_NAME, DATA_DT, DIM, VAL, ETL_DATE) -> 第 5 列 (index 4)
    if len(cols) >= 5:
        return cols[4][:200]
    return cols[-1][:200]


def _isolate_insert_stmt_for_code(stmt: str, cu: str, written_set: set[str]) -> str:
    """在写多个指标的单条 INSERT 语句中，按 UNION [ALL] 精准剥离仅属于 `cu` 的分支。"""
    clean_stmt = _strip_sql_comments(stmt)
    codes_in_stmt = {c.upper() for c in _METRIC_CODE_RE.findall(clean_stmt)} & written_set
    if len(codes_in_stmt) <= 1:
        return stmt

    # 1) 检查 INSERT INTO ... 后的顶层 SELECT 是否直接 UNION 多个指标（如 FC-RSK-06-0019-B）
    m_sel = re.search(r"\bSELECT\b", stmt, re.I)
    if m_sel:
        prefix = stmt[: m_sel.start()]
        body = stmt[m_sel.start() :]
        top_branches = _split_top_level_union(body)
        if len(top_branches) > 1:
            kept = [
                b for b in top_branches
                if cu in {c.upper() for c in _METRIC_CODE_RE.findall(_strip_sql_comments(b))}
            ]
            if kept and len(kept) < len(top_branches):
                return prefix + "\nUNION ALL\n".join(kept)

    # 2) 检查外层 SELECT ... FROM ( <branch1> UNION ALL <branch2> ... ) alias 形态
    for fm in re.finditer(r"\bFROM\s*\(", stmt, re.I):
        open_idx = fm.end() - 1
        close_idx = _scan_matching_paren(stmt, open_idx)
        if close_idx < 0:
            continue
        inner = stmt[open_idx + 1 : close_idx]
        branches = _split_top_level_union(inner)
        if len(branches) <= 1:
            continue
        branch_codes = [
            {c.upper() for c in _METRIC_CODE_RE.findall(_strip_sql_comments(b))} & written_set
            for b in branches
        ]
        if any(cu in bc for bc in branch_codes) and any(bc and cu not in bc for bc in branch_codes):
            kept = [b for b, bc in zip(branches, branch_codes) if cu in bc]
            if kept:
                return stmt[: open_idx + 1] + "\n" + "\nUNION ALL\n".join(kept) + "\n" + stmt[close_idx:]
    return stmt


def _build_dim_mappings_from_keys(dim_keys: list[str], expr_template: str = "t.{key}") -> list[dict[str, Any]]:
    reg_idx = dim_registry.get_registry_index()
    by_key = reg_idx["by_key"]
    alias_map = reg_idx["alias_to_canon"]
    out: list[dict[str, Any]] = []
    for dk in sorted(set(dim_keys)):
        ku = dk.upper()
        reg = by_key.get(ku)
        alias_target = alias_map.get(ku, "") if not reg else ""
        out.append({
            "dim_key": ku,
            "raw_key": ku,
            "is_lowercase": False,
            "sql_expr": expr_template.format(key=ku),
            "registered": reg is not None,
            "dim_name": reg["dim_name"] if reg else ku,
            "domain": reg["domain"] if reg else "未注册",
            "standard_no": reg["standard_no"] if reg else "",
            "status": reg["status"] if reg else "unregistered",
            "replace_key": (reg["replace_key"] if reg else "") or alias_target,
            "is_alias_violation": bool(alias_target),
        })
    return out


def _resolve_temp_table_lineage(
    isolated_sql_clean: str,
    full_sql_clean: str,
    all_insert_stmts: list[str],
) -> tuple[list[dict[str, str]], bool]:
    """解析隔离后 SQL 引用的所有物理来源表（自动穿透多跳 CREATE/INSERT TEMPORARY TABLE）。"""
    tmp_defs: dict[str, str] = {}
    for st in _split_sql_statements(full_sql_clean):
        mc = re.match(
            r"^\s*CREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:tmp\.)?[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?\b",
            st,
            re.I,
        )
        if mc:
            tn = mc.group(1).lower()
            tmp_defs[tn] = (tmp_defs.get(tn, "") + "\n" + st).strip()
            continue
        mi = re.match(
            r"^\s*INSERT\s+(?:INTO|OVERWRITE)\s+(?:TABLE\s+)?(?:tmp\.)?[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?\b",
            st,
            re.I,
        )
        if mi:
            tn = mi.group(1).lower()
            if tn in tmp_defs or tn.startswith("tmp_"):
                tmp_defs[tn] = (tmp_defs.get(tn, "") + "\n" + st).strip()

    # BFS 收集 isolated_sql 直接或间接引用的全部临时表
    visited_tmps: list[str] = []
    queue: list[str] = []
    if tmp_defs:
        for tn in tmp_defs:
            if re.search(rf"\b(?:tmp\.)?{re.escape(tn)}\b", isolated_sql_clean, re.I):
                visited_tmps.append(tn)
                queue.append(tn)
        while queue:
            cur_tn = queue.pop(0)
            body = tmp_defs.get(cur_tn, "")
            for tn in tmp_defs:
                if tn not in visited_tmps and re.search(rf"\b(?:tmp\.)?{re.escape(tn)}\b", body, re.I):
                    visited_tmps.append(tn)
                    queue.append(tn)

    # 判断是否引用了批处理脚本中的共享多指标临时表
    uses_shared_tmp = False
    if visited_tmps:
        if len(all_insert_stmts) > 1:
            uses_shared_tmp = True
        else:
            # 单条 INSERT 内多指标 UNION 读取同一临时表
            uses_shared_tmp = True

    combined = isolated_sql_clean + "\n" + "\n".join(tmp_defs[tn] for tn in visited_tmps)
    source_tables: list[dict[str, str]] = []
    seen_tbls: set[str] = set()
    for m in _FROM_JOIN_TBL_RE.finditer(combined):
        schema = m.group(2).lower()
        tname = m.group(3).lower()
        fq = f"{schema}.{tname}"
        if fq in seen_tbls:
            continue
        seen_tbls.add(fq)
        source_tables.append({
            "table": fq,
            "schema": schema,
            "layer_label": _LAYER_LABELS.get(schema, schema.upper()),
            "is_metric_hub": fq in ("dws.dws_metric_val", "dws.dws_metric_val_st"),
            "is_ads": schema == "ads",
        })
    return source_tables, uses_shared_tmp


def parse_metric_sql_for_code(
    sql_text: str,
    proc_name: str,
    metric_code: str,
    base_parsed: Optional[dict[str, Any]] = None,
    info_by_code: Optional[dict[str, dict[str, Any]]] = None,
) -> dict[str, Any]:
    """按目标指标编码精准隔离解析结果（解决通用引擎与多指标复合脚本的串台/漏检问题）。"""
    cu = (metric_code or "").strip().upper()
    bp = dict(base_parsed) if base_parsed else parse_metric_sql(sql_text, proc_name=proc_name)
    pn_u = (proc_name or "").strip().upper()
    written_all = [str(x).upper() for x in (bp.get("written_metrics") or [])]
    siblings = [c for c in written_all if c != cu]

    if not cu or bp.get("mode") in ("direct_atomic", "direct_derived"):
        bp["isolated"] = True
        bp["isolated_for_metric"] = cu
        bp["batch_siblings"] = siblings
        bp["branch_filter"] = ""
        bp["uses_shared_tmp"] = False
        return bp

    clean_full = _strip_sql_comments(sql_text or "")
    stmts = _split_sql_statements(sql_text or "")
    insert_stmts = [s for s in stmts if re.search(r"\bINSERT\s+INTO\b", _strip_sql_comments(s), re.I)]

    # ---- 模式 A: generic_engine（7 个通用衍生批引擎）----
    if bp.get("mode") == "generic_engine":
        emp = bp.get("engine_mappings") or {}
        src_c = str(emp.get(cu) or "").upper()
        tgt_tbl = bp.get("target_table") or gov_store.infer_metric_val_table(cu)
        branch_filters = _extract_engine_branch_filters(clean_full)
        br_flt = branch_filters.get(cu, "")

        # 定位实际写入 cu 的 INSERT 语句（例如区分 TPNT_YOY stmt[1] 标量 vs stmt[2] LOAN_BIZ_CLASS）
        matched_inserts = [
            _isolate_insert_stmt_for_code(s, cu, set(written_all))
            for s in insert_stmts
            if re.search(rf"'{re.escape(cu)}'", _strip_sql_comments(s), re.I)
        ]
        iso_sql = "\n;\n".join(matched_inserts) if matched_inserts else (insert_stmts[0] if insert_stmts else sql_text)
        iso_clean = _strip_sql_comments(iso_sql)

        # 维度解析：AVG_DAY 透传上游指标全部维度；其余引擎直接从命中的 INSERT 语句提取 DIM JSON 键
        dim_inherited = False
        upstream_dim_known = False
        if pn_u == "DWS_METRIC_VAL_AVG_DAY":
            dim_inherited = True
            src_row = (info_by_code or {}).get(src_c) if src_c else None
            if src_row is None and src_c:
                local_src = gov_store.query_one("SELECT valid_dim FROM meta_metrics WHERE UPPER(metric_code)=?", (src_c,))
                if local_src:
                    src_row = dict(local_src)
            if src_row is not None:
                upstream_dim_known = True
                src_dims = _norm_valid_dim_set(str(src_row.get("valid_dim") or ""))
                dim_mappings = _build_dim_mappings_from_keys(src_dims, expr_template=f"透传上游 {src_c}.DIM")
            else:
                dim_mappings = []
        else:
            dim_mappings = _extract_dim_mappings(iso_sql)

        src_tables = [{
            "table": tgt_tbl,
            "schema": tgt_tbl.split(".")[0],
            "layer_label": _LAYER_LABELS.get(tgt_tbl.split(".")[0], "DWS指标/汇总层"),
            "is_metric_hub": True,
            "is_ads": False,
        }]
        filters = [f"上游指标: METRIC_CODE = '{src_c}'"] if src_c else []
        if br_flt:
            filters.append(f"维度切片: {br_flt}")
        val_expr = bp.get("val_expr") or ""
        if br_flt and br_flt != "全量汇总(不限维度切片)":
            val_expr = f"{val_expr}（切片 {br_flt}）"

        out = dict(bp)
        out.update({
            "isolated": True,
            "isolated_for_metric": cu,
            "batch_siblings": siblings,
            "branch_filter": br_flt,
            "uses_shared_tmp": False,
            "dim_inherited_from_upstream": dim_inherited,
            "upstream_dim_known": upstream_dim_known,
            "upstream_metrics": [src_c] if src_c else [],
            "source_tables": src_tables,
            "physical_source_tables": [],
            "dim_mappings": dim_mappings,
            "dim_keys": [d["dim_key"] for d in dim_mappings],
            "joins": _extract_joins(iso_clean),
            "filters": filters,
            "val_expr": val_expr,
        })
        return out

    # ---- 模式 B: multi_metric_batch（12 个一脚多指标复合脚本）----
    written_set = set(written_all)
    matched_iso: list[str] = []
    for ins in insert_stmts:
        ins_clean = _strip_sql_comments(ins)
        if re.search(rf"'{re.escape(cu)}'", ins_clean, re.I):
            matched_iso.append(_isolate_insert_stmt_for_code(ins, cu, written_set))

    if not matched_iso:
        bp["isolated"] = False
        bp["isolated_for_metric"] = cu
        bp["batch_siblings"] = siblings
        bp["branch_filter"] = ""
        bp["uses_shared_tmp"] = False
        return bp

    iso_sql = "\n;\n".join(matched_iso)
    iso_clean = _strip_sql_comments(iso_sql)

    src_tables, uses_shared_tmp = _resolve_temp_table_lineage(iso_clean, clean_full, insert_stmts)
    reads_metric_hub = any(st["is_metric_hub"] for st in src_tables)
    upstream_metrics: list[str] = []
    if reads_metric_hub:
        for mc in _METRIC_CODE_RE.findall(iso_clean):
            mcu = mc.upper()
            if mcu != cu and mcu not in upstream_metrics:
                upstream_metrics.append(mcu)

    dim_mappings = _extract_dim_mappings(iso_sql)
    joins = _extract_joins(iso_clean)
    filters = _extract_filters(iso_clean)
    val_expr, agg_type = _extract_val_and_agg(iso_clean, None)
    if not val_expr or val_expr.upper() in ("VAL", "T.VAL", "R.U_CNT", "R.T_CNT"):
        pos_val = _extract_positional_val_expr(iso_clean)
        if pos_val:
            val_expr, agg_type = _extract_val_and_agg(f"SELECT {pos_val} AS VAL FROM DUAL", None)
    m_dt = re.search(r",\s*([^,\n]{3,80}?)\s+AS\s+DATA_DT\b", iso_clean, re.I)
    date_expr = m_dt.group(1).strip() if m_dt else bp.get("date_expr") or "CAST('${etl_date}' AS DATE)"

    out = dict(bp)
    out.update({
        "isolated": True,
        "isolated_for_metric": cu,
        "batch_siblings": siblings,
        "branch_filter": "",
        "uses_shared_tmp": uses_shared_tmp,
        "upstream_metrics": upstream_metrics,
        "source_tables": src_tables,
        "physical_source_tables": [st["table"] for st in src_tables if not st["is_metric_hub"]],
        "dim_mappings": dim_mappings,
        "dim_keys": [d["dim_key"] for d in dim_mappings],
        "joins": joins,
        "filters": filters,
        "val_expr": val_expr,
        "agg_type": agg_type,
        "date_expr": date_expr,
    })
    return out


def _find_having_without_group_by(sql_no_comments: str) -> list[str]:
    """检测 GBase 8a 9.5 致命错误：无 GROUP BY 使用 HAVING（触发 GBA-02SC-1001）。"""
    hits: list[str] = []
    for m in re.finditer(r"\bHAVING\b", sql_no_comments, re.I):
        pre = sql_no_comments[max(0, m.start() - 1800):m.start()]
        chunk = re.split(r";|\bUNION\b", pre, flags=re.I)[-1]
        # 去掉已经闭合的括号内子查询，只看当前层是否包含 GROUP BY
        if not re.search(r"\bGROUP\s+BY\b", chunk, re.I):
            snippet = re.sub(r"\s+", " ", sql_no_comments[max(0, m.start() - 40):m.end() + 50]).strip()
            hits.append(snippet)
    return hits


def lint_metric_sql(
    sql_text: str,
    proc_name: str = "",
    parsed: Optional[dict[str, Any]] = None,
    task_meta: Optional[dict[str, Any]] = None,
    metric_row: Optional[dict[str, Any]] = None,
    metric_code: str = "",
) -> dict[str, Any]:
    """14 项企业级指标 SQL 规范体检（覆盖红线 1、红线 2、维度规范与口径一致性）。"""
    p = parsed or parse_metric_sql(sql_text, proc_name=proc_name)
    clean = _strip_sql_comments(sql_text or "")
    no_str = re.sub(r"'(?:''|[^'])*'", "''", clean)
    no_del = _DELETE_STMT_RE.sub(" ", clean)
    issues: list[dict[str, str]] = []

    def _add(sev: str, code: str, title: str, detail: str, fix_hint: str) -> None:
        issues.append({
            "sev": sev, "code": code, "title": title, "detail": detail, "fix_hint": fix_hint,
        })

    # --- P0 阻断红线 (6 项) ---
    opens, closes = no_str.count("("), no_str.count(")")
    if opens != closes:
        _add("P0", "UNBALANCED_PARENS", "SQL 括号不闭合或脚本截断",
             f"左括号 ({opens}) 与右括号 ({closes}) 数量不一致，执行必报语法错。",
             "检查截断位置或回滚至最近正常版本后重新编译。")

    having_hits = _find_having_without_group_by(no_del)
    if having_hits:
        _add("P0", "HAVING_WITHOUT_GROUP_BY", "无 GROUP BY 使用 HAVING (GBase 9.5 阻断)",
             f"检出 {len(having_hits)} 处无 GROUP BY 的 HAVING（如 {having_hits[0][:70]}），生产 gcluster 报 GBA-02SC-1001。",
             "改为子查询输出聚合列并在外层使用 WHERE 过滤。")

    ads_refs = [st["table"] for st in p["source_tables"] if st["is_ads"]]
    if ads_refs:
        _add("P0", "ADS_INVERSION", "DWS 指标反向依赖 ADS 层",
             f"指标脚本违规读取 ADS 集市表：{', '.join(ads_refs)}，违反数仓单向分层原则。",
             "改写为直接读取 DWD/DIM/DWS 底层事实表或汇总表。")

    if p["target_tables"] and p["delete_strategy"] == "none":
        _add("P0", "MISSING_IDEMPOTENT_DELETE", "缺失幂等 DELETE 清理",
             "写入指标结果表前未检测到带 METRIC_CODE 条件的 DELETE 语句，重跑将产生重复脏数。",
             "在 INSERT 前增加 DELETE FROM 目标表 WHERE DATA_DT=... AND METRIC_CODE=...。")

    if p["has_temp_table"] and not p["use_tmp"]:
        _add("P0", "MISSING_USE_TMP", "建临时表前未切库 USE tmp",
             "脚本含 CREATE/DROP TABLE 但未显式 USE tmp;，DSMP 默认 -D gbase 会报 1702 系统库错。",
             "在临时表语句前增加 USE tmp; 并显式指定 tmp.表名。")

    if task_meta:
        tg = task_meta.get("task_group_id")
        wg = task_meta.get("worker_group_id")
        if tg is None or (wg is not None and int(wg) <= 0):
            _add("P0", "DSMP_GROUP_INVALID", "DSMP 调度分组/执行组非法",
                 f"task_group_id={tg}, worker_group_id={wg}，会触发 Master 10 作业批处理非空连坐卡死。",
                 "按 dsmp-scheduler-ops 规程补齐 task_group_id=3 及 worker_group_id=3。")

    # --- P1 严重规范 (4 项) ---
    if re.search(r"\bSELECT\b[^;]{0,300}\(\s*SELECT\b", no_del, re.I):
        # 区分 FROM (SELECT ...) 与 SELECT 列表里的标量子查询
        for m in re.finditer(r"\bSELECT\b([\s\S]{1,400}?)\bFROM\b", no_del, re.I):
            if re.search(r"\(\s*SELECT\b", m.group(1), re.I):
                _add("P1", "SCALAR_SUBQUERY_IN_SELECT", "SELECT 列表含标量子查询",
                     "GBase 8a 红线禁止在 SELECT 列表使用标量子查询，易导致性能骤降或报错。",
                     "改写为 LEFT JOIN / INNER JOIN 派生表。")
                break

    lower_dims = [d["raw_key"] for d in p["dim_mappings"] if d["is_lowercase"]]
    has_null_json = bool(re.search(r'"NULL"\s*:\s*"', no_del, re.I))
    has_null_json = has_null_json or any(k.upper() == "NULL" for k, _ in _json_dimension_pairs(no_del))
    if lower_dims or has_null_json:
        detail_parts = []
        if lower_dims:
            detail_parts.append(f"小写/混合键名: {', '.join(lower_dims)}")
        if has_null_json:
            detail_parts.append('含 {"NULL":"NULL"} 非法占位')
        _add("P1", "LOWERCASE_DIM_KEY", "DIM JSON 键名命名违规",
             "；".join(detail_parts),
             "维度键一律全大写标准英文键；标量指标 DIM 直接输出空串 ''。")

    dropped = [st["table"] for st in p["source_tables"] if st["table"] in _DROPPED_TABLES]
    if dropped:
        _add("P1", "DROPPED_TABLE_REF", "引用已物理下线废表",
             f"脚本引用已删除表：{', '.join(dropped)}。",
             "切换至 dws.dws_metric_val 或 dws.dws_metric_val_st。")

    alias_dims = [d for d in p["dim_mappings"] if d.get("is_alias_violation")]
    if alias_dims:
        desc = ", ".join(f"{d['dim_key']}→{d['replace_key']}" for d in alias_dims)
        _add("P1", "DEPRECATED_DIM_ALIAS", "使用已废弃非标维度别名",
             f"检出历史非标别名：{desc}。",
             "替换为统一维度注册中心中的标准维度键，并同步切换关联 BI 视图。")

    # --- P2 治理优化 (4 项) ---
    unreg_dims = [d["dim_key"] for d in p["dim_mappings"] if not d["registered"] and not d.get("is_alias_violation")]
    if unreg_dims:
        _add("P2", "UNREGISTERED_DIM_KEY", "存在未注册维度键",
             f"维度键 {', '.join(unreg_dims)} 尚未登记在统一维度注册中心。",
             "前往「维度管理」完成注册并绑定数据标准，或收敛至已有标准维度。")

    if metric_row and (p.get("isolated") or p["mode"] in ("direct_atomic", "direct_derived")):
        diff = compute_bidirectional_diff(metric_row, p, metric_code=metric_code)
        if diff["status"] == "drifted":
            flds = [f["label"] for f in diff["fields"] if not f["aligned"]]
            _add("P2", "META_LOGIC_DRIFT", "口径定义与加工逻辑存在漂移",
                 f"不一致项：{', '.join(flds)}。",
                 "点击「逻辑→口径同步」自动校准 dws_metric_info，或按新口径重新编译逻辑。")

    if p["target_tables"] and not p["has_zero_guard"] and p["mode"] != "generic_engine":
        _add("P2", "NO_ZERO_GUARD", "未显式配置零值过滤守卫",
             "提示：未检测到 VAL <> 0 / > 0 过滤（若业务需保留零值占位如预算对比则可忽略）。",
             "如业务无需零值行，可在可视化编译器开启「零值守卫」。")

    hc_dates = re.findall(r"=\s*'(20\d{2}-\d{2}-\d{2})'", no_del)
    if hc_dates:
        # 识别 FC-DEP-06-0007-B 已核实的 2025-12-31 年末专项凭证补录特例
        if not (hc_dates == ["2025-12-31"] and "FC-DEP-06-0007-B" in (proc_name or "").upper()):
            _add("P2", "HARDCODED_DATE_EQ", "存在硬编码等值日期",
                 f"检出静态日期等值条件：{', '.join(sorted(set(hc_dates)))}。",
                 "确认为临时调试日期时请改为 ${etl_date} 参数。")

    p0 = sum(1 for i in issues if i["sev"] == "P0")
    p1 = sum(1 for i in issues if i["sev"] == "P1")
    p2 = sum(1 for i in issues if i["sev"] == "P2")
    score = max(0, 100 - p0 * 25 - p1 * 10 - p2 * 3)
    grade = "A" if score >= 95 else ("B" if score >= 85 else ("C" if score >= 70 else "D"))
    return {
        "score": score,
        "grade": grade,
        "p0": p0,
        "p1": p1,
        "p2": p2,
        "passed": p0 == 0,
        "issues": issues,
    }


def _norm_valid_dim_set(raw: str) -> list[str]:
    if not raw:
        return []
    out: list[str] = []
    for tok in re.split(r"[,，;；、\s]+", raw):
        t = tok.strip().upper()
        if t and re.match(r"^[A-Z][A-Z0-9_]{0,63}$", t) and t not in out:
            out.append(t)
    return sorted(out)


def _norm_source_table_set(raw: str) -> list[str]:
    if not raw:
        return []
    out: list[str] = []
    for m in re.finditer(r"\b(?:(ods|dwd|dim|dws|rec|ads|stg|rs_dwd|rs_app)\.)?((?:ods|dwd|dim|dws|rec|ads|stg|rs_dwd|rs_app)_[a-zA-Z0-9_]+)\b", raw, re.I):
        tbl = m.group(2).lower()
        sch = (m.group(1) or tbl.split("_", 1)[0]).lower()
        if tbl.startswith("rs_dwd_"):
            sch = "rs_dwd"
        elif tbl.startswith("rs_app_"):
            sch = "rs_app"
        fq = f"{sch}.{tbl}"
        if fq not in out:
            out.append(fq)
    return sorted(out)


def compute_bidirectional_diff(
    metric_row: Optional[dict[str, Any]],
    parsed: Optional[dict[str, Any]],
    metric_code: str = "",
) -> dict[str, Any]:
    """逐字段核对「口径元信息 (dws_metric_info)」与「加工 SQL (DSMP/DDP/ADMS)」5 项一致性。"""
    if not parsed:
        return {"status": "no_script", "aligned_count": 0, "total_fields": 0, "fields": [], "suggested_updates": {}}
    m = metric_row or {}
    cu = (metric_code or m.get("metric_code") or "").upper()
    is_isolated = bool(parsed.get("isolated"))
    mode = parsed.get("mode") or ""

    # 确定该指标在 SQL 中的期望来源表、来源指标与维度
    if mode == "generic_engine":
        src_m = (parsed.get("engine_mappings") or {}).get(cu, "")
        if not src_m and parsed.get("upstream_metrics"):
            src_m = str(parsed["upstream_metrics"][0]).upper()
        sql_src_tbls = [parsed["target_table"]] if parsed.get("target_table") else []
        sql_src_str = f"{parsed['target_table']}({src_m})" if src_m else (parsed.get("target_table") or "")
        sql_src_metrics = [src_m] if src_m else []
        if is_isolated and (not parsed.get("dim_inherited_from_upstream") or parsed.get("upstream_dim_known")):
            sql_dims = sorted(set(parsed.get("dim_keys") or []))
            dim_checkable = True
        else:
            sql_dims = _norm_valid_dim_set(m.get("valid_dim") or "")
            dim_checkable = False
    elif mode == "multi_metric_batch":
        sql_src_tbls = sorted(set(st["table"] for st in parsed.get("source_tables") or []))
        if not sql_src_tbls:
            sql_src_tbls = sorted(set(parsed.get("physical_source_tables") or []))
        sql_src_str = ",".join(sql_src_tbls)
        sql_src_metrics = sorted(set(c.upper() for c in (parsed.get("upstream_metrics") or [])))
        sql_dims = sorted(set(parsed.get("dim_keys") or []))
        dim_checkable = is_isolated
    else:
        sql_src_tbls = sorted(set(st["table"] for st in parsed.get("source_tables") or []))
        sql_src_str = ",".join(sql_src_tbls)
        sql_src_metrics = sorted(set(c.upper() for c in (parsed.get("upstream_metrics") or [])))
        sql_dims = sorted(set(parsed.get("dim_keys") or []))
        dim_checkable = True

    meta_dims = _norm_valid_dim_set(m.get("valid_dim") or "")
    meta_tbls = _norm_source_table_set(m.get("source_table") or "")
    meta_src_metrics = sorted(set(c.upper() for c in _METRIC_CODE_RE.findall(str(m.get("source_metric") or ""))))
    # 忽略仅用于取指标中文名的 dws.dws_metric_info 与通用层级辅助表差异
    ignorable_tbls = {"dws.dws_metric_info", "dim.dim_pub_lvl_tree"}
    sql_tbl_cmp = sorted(set(sql_src_tbls) - ignorable_tbls)
    meta_tbl_cmp = sorted(set(meta_tbls) - ignorable_tbls)

    if mode == "multi_metric_batch":
        if is_isolated:
            dim_ok = (meta_dims == sql_dims)
            if parsed.get("uses_shared_tmp"):
                src_ok = bool(meta_tbl_cmp) and set(meta_tbl_cmp).issubset(set(sql_tbl_cmp)) if sql_tbl_cmp else True
            else:
                src_ok = (meta_tbl_cmp == sql_tbl_cmp) if sql_tbl_cmp else True
        else:
            dim_ok = set(meta_dims).issubset(set(sql_dims)) if sql_dims else True
            src_ok = bool(set(meta_tbl_cmp) & set(sql_tbl_cmp)) if (meta_tbl_cmp and sql_tbl_cmp) else (not sql_tbl_cmp)
    elif mode == "generic_engine":
        dim_ok = (meta_dims == sql_dims) if dim_checkable else True
        src_ok = (meta_tbl_cmp == sql_tbl_cmp) if sql_tbl_cmp else True
    else:
        dim_ok = (meta_dims == sql_dims)
        src_ok = (meta_tbl_cmp == sql_tbl_cmp) if sql_tbl_cmp else True

    src_metric_checkable = is_isolated or (mode != "multi_metric_batch")
    src_metric_ok = (meta_src_metrics == sql_src_metrics) if src_metric_checkable else True

    sql_val_tbl = parsed.get("target_table") or ""
    meta_val_tbl = str(m.get("val_table") or "").lower()
    val_tbl_ok = (not meta_val_tbl) or (not sql_val_tbl) or (meta_val_tbl == sql_val_tbl)

    sql_mtype = "基础/原子" if cu.endswith("-B") else ("复合/衍生" if cu.endswith("-C") else "")
    meta_mtype = str(m.get("metric_type") or "").strip()
    if not sql_mtype or not meta_mtype:
        mtype_ok = True
    elif cu.endswith("-B"):
        mtype_ok = any(tok in meta_mtype for tok in ("基础", "原子"))
    else:
        mtype_ok = any(tok in meta_mtype for tok in ("复合", "衍生", "派生"))

    src_table_syncable = (
        (mode in ("direct_atomic", "direct_derived", "generic_engine") or (mode == "multi_metric_batch" and is_isolated and not parsed.get("uses_shared_tmp")))
        and not src_ok
        and bool(sql_tbl_cmp)
    )
    fields = [
        {
            "field": "valid_dim",
            "label": "可用维度 (valid_dim)",
            "spec_value": ",".join(meta_dims) if meta_dims else (m.get("valid_dim") or "(标量无维度)"),
            "logic_value": ",".join(sql_dims) if sql_dims else "(标量无维度)",
            "aligned": dim_ok,
            "syncable": dim_checkable and not dim_ok,
            "suggested_value": ",".join(sql_dims),
        },
        {
            "field": "source_table",
            "label": "来源物理表 (source_table)",
            "spec_value": m.get("source_table") or "(未登记)",
            "logic_value": sql_src_str or "(未解析)",
            "aligned": src_ok,
            "syncable": src_table_syncable,
            "suggested_value": ",".join(sql_tbl_cmp),
        },
        {
            "field": "source_metric",
            "label": "来源指标 (source_metric)",
            "spec_value": ",".join(meta_src_metrics) if meta_src_metrics else "(直取明细表/无上游指标)",
            "logic_value": ",".join(sql_src_metrics) if sql_src_metrics else "(直取明细表/无上游指标)",
            "aligned": src_metric_ok,
            "syncable": src_metric_checkable and not src_metric_ok,
            "suggested_value": ",".join(sql_src_metrics),
        },
        {
            "field": "val_table",
            "label": "落库结果表",
            "spec_value": meta_val_tbl or "(未落库)",
            "logic_value": sql_val_tbl or "(未解析)",
            "aligned": val_tbl_ok,
            "syncable": False,
            "suggested_value": sql_val_tbl,
        },
        {
            "field": "metric_type",
            "label": "指标类型",
            "spec_value": meta_mtype or "(未登记)",
            "logic_value": f"{sql_mtype} ({mode})" if sql_mtype else mode,
            "aligned": mtype_ok,
            "syncable": False,
            "suggested_value": sql_mtype,
        },
    ]

    suggested_updates = {
        f["field"]: f["suggested_value"]
        for f in fields
        if f["syncable"]
    }
    aligned_cnt = sum(1 for f in fields if f["aligned"])
    return {
        "status": "aligned" if aligned_cnt == len(fields) else "drifted",
        "aligned_count": aligned_cnt,
        "total_fields": len(fields),
        "fields": fields,
        "suggested_updates": suggested_updates,
    }


def ensure_scripts_loaded(force_reload: bool = False) -> int:
    """幂等加载 `metric_scripts_snapshot.json` 到 governance.db 并完成全量解析与 14 项体检。"""
    global _loaded_db_path
    cur_path = str(gov_store.db_path())
    with _init_lock:
        if not force_reload and _loaded_db_path == cur_path:
            return int((gov_store.query_one("SELECT COUNT(*) AS c FROM metric_logic_scripts") or {}).get("c") or 0)
        gov_store.ensure_initialized()
        dim_registry.ensure_seeded()

        existing_cnt = int((gov_store.query_one("SELECT COUNT(*) AS c FROM metric_logic_scripts") or {}).get("c") or 0)
        if not SNAPSHOT_FILE.is_file():
            _loaded_db_path = cur_path
            return existing_cnt

        snap = json.loads(SNAPSHOT_FILE.read_text(encoding="utf-8"))
        snap_ts = str(snap.get("exported_at") or "")
        saved_ts_row = gov_store.query_one("SELECT v FROM kv_meta WHERE k='metric_scripts_snapshot_ts'")
        saved_ts = str(saved_ts_row["v"]) if saved_ts_row else ""
        if existing_cnt > 0 and not force_reload and saved_ts == snap_ts and snap_ts:
            _loaded_db_path = cur_path
            return existing_cnt

        items = snap.get("items") or []
        now = _now()
        # 读取本地 meta_metrics 索引供口径漂移体检
        meta_by_code = {
            str(r["metric_code"]).upper(): dict(r)
            for r in gov_store.query_all("SELECT * FROM meta_metrics")
        }

        rows_to_write = []
        for it in items:
            pn = str(it.get("proc_name") or "").strip()
            sql_text = str(it.get("sql_text") or "")
            if not pn or not sql_text:
                continue
            parsed = parse_metric_sql(sql_text, proc_name=pn)
            first_mc = parsed["written_metrics"][0] if len(parsed["written_metrics"]) == 1 else ""
            mrow = meta_by_code.get(first_mc) if first_mc else None
            lint = lint_metric_sql(
                sql_text, proc_name=pn, parsed=parsed,
                task_meta={"task_group_id": it.get("task_group_id"), "worker_group_id": it.get("worker_group_id")},
                metric_row=mrow,
            )
            rows_to_write.append((
                pn,
                str(it.get("proc_code") or ""),
                str(it.get("task_code") or ""),
                str(it.get("project_code") or "20102669300928"),
                int(it.get("release_state") or 0),
                str(it.get("worker_group") or "ALL"),
                int(it.get("worker_group_id") or 3),
                it.get("task_group_id"),
                json.dumps(it.get("schedules") or [], ensure_ascii=False),
                json.dumps(it.get("last_run") or {}, ensure_ascii=False),
                sql_text,
                json.dumps(parsed, ensure_ascii=False),
                json.dumps(lint, ensure_ascii=False),
                int(lint["score"]),
                "snapshot",
                now,
            ))

        conn = gov_store._connect()
        try:
            conn.executemany(
                """INSERT INTO metric_logic_scripts (
                    proc_name, proc_code, task_code, project_code, release_state,
                    worker_group, worker_group_id, task_group_id, schedules_json,
                    last_run_json, sql_text, parsed_json, lint_json, lint_score,
                    sync_source, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(proc_name) DO UPDATE SET
                    proc_code=excluded.proc_code,
                    task_code=excluded.task_code,
                    release_state=excluded.release_state,
                    schedules_json=excluded.schedules_json,
                    last_run_json=excluded.last_run_json,
                    sql_text=excluded.sql_text,
                    parsed_json=excluded.parsed_json,
                    lint_json=excluded.lint_json,
                    lint_score=excluded.lint_score,
                    sync_source=excluded.sync_source,
                    updated_at=excluded.updated_at""",
                rows_to_write,
            )
            # 清理已被 DSMP 下线删除的历史快照/拉取残留作业（保留用户手工 published 作业）
            snap_names = [r[0] for r in rows_to_write]
            if snap_names:
                ph = ",".join("?" for _ in snap_names)
                conn.execute(
                    f"DELETE FROM metric_logic_scripts WHERE sync_source IN ('snapshot', 'adms_live') "
                    f"AND proc_name NOT IN ({ph})",
                    tuple(snap_names),
                )
            conn.execute(
                "INSERT INTO kv_meta(k, v) VALUES ('metric_scripts_snapshot_ts', ?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (snap_ts,),
            )
            conn.commit()
        finally:
            conn.close()
        _loaded_db_path = cur_path
        return len(rows_to_write)


def reset_cache() -> None:
    global _loaded_db_path
    with _init_lock:
        _loaded_db_path = None


def _adms_http(method: str, path: str, payload: Optional[dict[str, Any]] = None, timeout: int = 20) -> dict[str, Any]:
    url = app_config.adms_studio_url() + path
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return json.loads(raw)
    except urllib.error.HTTPError as he:
        body = he.read().decode("utf-8", errors="replace")
        try:
            err_obj = json.loads(body)
            msg = err_obj.get("detail") or err_obj.get("error") or body
        except Exception:
            msg = body or str(he)
        raise RuntimeError(f"ADMS Studio 接口拒绝 ({he.code}): {msg}") from he
    except Exception as exc:
        raise RuntimeError(f"无法连接同机 ADMS Studio ({url}): {exc}") from exc


def check_adms_bridge() -> dict[str, Any]:
    """探测同机 adms-studio (127.0.0.1:8595) 调度联动桥接可用性。"""
    try:
        res = _adms_http("GET", "/api/dsmp/projects", timeout=3)
        projs = res.get("items") or []
        return {"online": True, "url": app_config.adms_studio_url(), "projects": projs}
    except Exception as exc:
        return {"online": False, "url": app_config.adms_studio_url(), "error": str(exc)}


def sync_from_adms_studio(keyword: str = "DWS_METRIC_VAL", limit: int = 200) -> dict[str, Any]:
    """从同机 adms-studio 实时拉取最新 DSMP 指标脚本并重新解析体检。"""
    ensure_scripts_loaded()
    qs = urllib.parse.urlencode({"keyword": keyword, "limit": min(max(1, limit), 300)})
    res = _adms_http("GET", f"/api/dsmp/tasks?{qs}", timeout=20)
    tasks = res.get("items") or []
    updated = 0
    errors: list[str] = []
    meta_by_code = {
        str(r["metric_code"]).upper(): dict(r)
        for r in gov_store.query_all("SELECT * FROM meta_metrics")
    }
    now = _now()
    for t in tasks:
        tname = str(t.get("name") or "")
        tu = tname.upper()
        if any(x in tu for x in ("SFTP", "_TMP", "_BAK", "TEST")):
            continue
        tcode = str(t.get("code") or "")
        try:
            detail = _adms_http("GET", f"/api/dsmp/tasks/{tcode}/sql", timeout=15)
            sql_text = str(detail.get("sql") or "")
            if not sql_text.strip():
                continue
            parsed = parse_metric_sql(sql_text, proc_name=tname)
            # 凡实际写入 dws.dws_metric_val / dws.dws_metric_val_st 的脚本一律纳管（不区分风险/非风险）
            if not any(tb in _METRIC_VAL_TABLES for tb in (parsed.get("target_tables") or [])):
                continue
            first_mc = parsed["written_metrics"][0] if len(parsed["written_metrics"]) == 1 else ""
            lint = lint_metric_sql(
                sql_text, proc_name=tname, parsed=parsed,
                metric_row=meta_by_code.get(first_mc) if first_mc else None,
            )
            gov_store.execute_write(
                """INSERT INTO metric_logic_scripts (
                    proc_name, proc_code, task_code, project_code, release_state,
                    worker_group, worker_group_id, task_group_id, sql_text,
                    parsed_json, lint_json, lint_score, sync_source, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(proc_name) DO UPDATE SET
                    task_code=excluded.task_code,
                    release_state=excluded.release_state,
                    sql_text=excluded.sql_text,
                    parsed_json=excluded.parsed_json,
                    lint_json=excluded.lint_json,
                    lint_score=excluded.lint_score,
                    sync_source='adms_live',
                    updated_at=excluded.updated_at""",
                (
                    tname, str(t.get("process_code") or ""), tcode,
                    str(t.get("project_code") or "20102669300928"),
                    int(t.get("release_state") or 0),
                    "ALL", 3, 3, sql_text,
                    json.dumps(parsed, ensure_ascii=False),
                    json.dumps(lint, ensure_ascii=False),
                    int(lint["score"]), "adms_live", now,
                ),
            )
            updated += 1
        except Exception as exc:
            errors.append(f"{tname}: {exc}")
    return {"synced_scripts": updated, "scanned_tasks": len(tasks), "errors": errors[:15], "synced_at": now}


def _find_script_for_metric(metric_code: str) -> Optional[dict[str, Any]]:
    """为指定指标定位最权威的在线加工脚本（优先单指标直算 > 复合脚本 > 通用衍生引擎）。"""
    ensure_scripts_loaded()
    cu = (metric_code or "").strip().upper()
    if not cu:
        return None
    rows = gov_store.query_all(
        "SELECT * FROM metric_logic_scripts ORDER BY release_state DESC, proc_name ASC"
    )
    candidates: list[tuple[int, dict[str, Any], dict[str, Any]]] = []
    for r in rows:
        try:
            parsed = json.loads(r.get("parsed_json") or "{}")
        except Exception:
            parsed = parse_metric_sql(r.get("sql_text") or "", r.get("proc_name") or "")
        written = [str(x).upper() for x in (parsed.get("written_metrics") or [])]
        eng_tgts = {k.upper() for k in (parsed.get("engine_mappings") or {}).keys()}
        pn_u = str(r.get("proc_name") or "").upper()
        if cu in written or cu in eng_tgts or cu in pn_u:
            # 优先级：1=在线且精确单指标脚本 > 2=在线通用引擎目标 > 3=在线复合脚本 > 4=下线脚本
            rel_bonus = 0 if int(r.get("release_state") or 0) == 1 else 100
            if cu in pn_u and len(written) <= 1:
                rank = rel_bonus + 1
            elif cu in eng_tgts:
                rank = rel_bonus + 2
            elif cu in written:
                rank = rel_bonus + 3
            else:
                rank = rel_bonus + 5
            candidates.append((rank, dict(r), parsed))
    if not candidates:
        return None
    candidates.sort(key=lambda x: (x[0], x[1]["proc_name"]))
    _, row, parsed = candidates[0]
    row["parsed"] = parsed
    try:
        row["lint"] = json.loads(row.get("lint_json") or "{}")
    except Exception:
        row["lint"] = lint_metric_sql(row.get("sql_text") or "", row.get("proc_name") or "", parsed=parsed)
    try:
        row["schedules"] = json.loads(row.get("schedules_json") or "[]")
    except Exception:
        row["schedules"] = []
    try:
        row["last_run"] = json.loads(row.get("last_run_json") or "{}")
    except Exception:
        row["last_run"] = {}
    return row


def _build_editable_spec(
    metric_row: dict[str, Any],
    script_row: Optional[dict[str, Any]],
    parsed_override: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """基于现有口径与解析出的 SQL，生成可直接用于可视化口径编辑器的初始配置对象。"""
    cu = str(metric_row.get("metric_code") or "").upper()
    parsed = parsed_override if parsed_override is not None else (script_row["parsed"] if script_row else None)
    reg_idx = dim_registry.get_registry_index()

    target_table = (
        (parsed.get("target_table") if parsed else "")
        or str(metric_row.get("val_table") or "")
        or gov_store.infer_metric_val_table(cu)
    )
    mode = "direct_derived" if cu.endswith("-C") else "direct_atomic"
    src_tables = parsed.get("physical_source_tables") if parsed else []
    main_table = src_tables[0] if src_tables else ""
    if not main_table:
        mt = _norm_source_table_set(metric_row.get("source_table") or "")
        main_table = mt[0] if mt else ""

    dim_items = []
    if parsed and parsed.get("dim_mappings"):
        for dm in parsed["dim_mappings"]:
            dim_items.append({
                "dim_key": dm["dim_key"],
                "dim_name": dm["dim_name"],
                "sql_expr": dm["sql_expr"] or f"t.{dm['dim_key']}",
            })
    else:
        for dk in _norm_valid_dim_set(metric_row.get("valid_dim") or ""):
            reg = reg_idx["by_key"].get(dk)
            dim_items.append({
                "dim_key": dk,
                "dim_name": reg["dim_name"] if reg else dk,
                "sql_expr": f"t.{dk}",
            })

    return {
        "metric_code": cu,
        "metric_name": str(metric_row.get("metric_name") or cu),
        "target_table": target_table,
        "mode": mode,
        "main_table": main_table,
        "main_alias": "t",
        "upstream_metric": (parsed.get("engine_mappings", {}).get(cu) or (parsed.get("upstream_metrics") or [""])[0]) if parsed else "",
        "joins": (parsed.get("joins") or [])[:4] if parsed else [],
        "filters": (parsed.get("filters") or [])[:6] if parsed else ["t.etl_date = '${etl_date}'"],
        "dimensions": dim_items,
        "val_expr": (parsed.get("val_expr") if parsed else "") or "SUM(t.bal)",
        "date_expr": (parsed.get("date_expr") if parsed else "") or "CAST('${etl_date}' AS DATE)",
        "delete_strategy": (parsed.get("delete_strategy") if parsed else "") or "single_day_data_dt",
        "zero_guard": bool(parsed.get("has_zero_guard")) if parsed else True,
        "workflow_name": (script_row.get("proc_name") if script_row else "") or (
            f"DWS_METRIC_VAL_ST_{cu}" if target_table.endswith("_st") else f"DWS_METRIC_VAL_{cu}"
        ),
    }


def get_metric_logic_detail(metric_code: str) -> dict[str, Any]:
    """获取单个指标的完整可视化加工逻辑、14 项规范体检、口径↔逻辑核对及可编辑模型。"""
    ensure_scripts_loaded()
    dim_registry.ensure_seeded()
    cu = (metric_code or "").strip().upper()
    if not cu:
        raise ValueError("指标编码不能为空")

    # 读取指标基本信息（优先实库快照，降级本地 meta_metrics）
    snap = metric_info._get_snapshot(refresh=False)
    mrow = snap["by_code"].get(cu)
    if not mrow:
        local = gov_store.query_one("SELECT * FROM meta_metrics WHERE UPPER(metric_code)=?", (cu,))
        if not local:
            raise KeyError(f"未找到指标: {metric_code}")
        mrow = dict(local)

    script = _find_script_for_metric(cu)
    parsed = (
        parse_metric_sql_for_code(
            script["sql_text"],
            script["proc_name"],
            cu,
            base_parsed=script["parsed"],
            info_by_code=snap["by_code"],
        )
        if script
        else None
    )
    if script:
        # 使用当前最新指标元信息 + 单指标隔离解析结果重算实时体检，确保口径漂移状态最新
        lint = lint_metric_sql(
            script["sql_text"],
            proc_name=script["proc_name"],
            parsed=parsed,
            task_meta={"task_group_id": script.get("task_group_id"), "worker_group_id": script.get("worker_group_id")},
            metric_row=mrow,
            metric_code=cu,
        )
    else:
        lint = {"score": 0, "grade": "—", "p0": 0, "p1": 0, "p2": 0, "passed": True, "issues": []}

    diff = compute_bidirectional_diff(mrow, parsed, metric_code=cu)
    protected, protect_reason = is_protected_metric(
        cu, script["proc_name"] if script else "", (parsed or {}).get("target_table") or ""
    )

    # 下游消费 BI 视图 + 下游衍生指标
    bi_views = gov_store.query_all(
        "SELECT bi_view_id, bi_view_name, bi_category, usage_type FROM lineage_bi_metrics WHERE UPPER(metric_code)=? ORDER BY bi_view_name",
        (cu,),
    )
    downstream_metrics: list[dict[str, str]] = []
    seen_ds: set[tuple[str, str]] = set()
    for r in gov_store.query_all("SELECT proc_name, sql_text, parsed_json FROM metric_logic_scripts WHERE release_state=1"):
        try:
            rp = json.loads(r.get("parsed_json") or "{}")
        except Exception:
            continue
        if cu in [x.upper() for x in (rp.get("upstream_metrics") or [])]:
            em = rp.get("engine_mappings") or {}
            if em:
                for tgt_c, src_c in em.items():
                    if src_c.upper() == cu and (tgt_c.upper(), r["proc_name"]) not in seen_ds:
                        seen_ds.add((tgt_c.upper(), r["proc_name"]))
                        ti = snap["by_code"].get(tgt_c.upper())
                        downstream_metrics.append({
                            "metric_code": tgt_c,
                            "metric_name": ti["metric_name"] if ti else tgt_c,
                            "via": r["proc_name"],
                        })
            elif rp.get("mode") == "multi_metric_batch":
                for tgt_c in rp.get("written_metrics") or []:
                    if tgt_c.upper() == cu:
                        continue
                    iso_rp = parse_metric_sql_for_code(r.get("sql_text") or "", r["proc_name"], tgt_c, base_parsed=rp, info_by_code=snap["by_code"])
                    if cu in [x.upper() for x in (iso_rp.get("upstream_metrics") or [])]:
                        if (tgt_c.upper(), r["proc_name"]) not in seen_ds:
                            seen_ds.add((tgt_c.upper(), r["proc_name"]))
                            ti = snap["by_code"].get(tgt_c.upper())
                            downstream_metrics.append({
                                "metric_code": tgt_c,
                                "metric_name": ti["metric_name"] if ti else tgt_c,
                                "via": r["proc_name"],
                            })
            else:
                for tgt_c in rp.get("written_metrics") or []:
                    if tgt_c.upper() != cu and (tgt_c.upper(), r["proc_name"]) not in seen_ds:
                        seen_ds.add((tgt_c.upper(), r["proc_name"]))
                        ti = snap["by_code"].get(tgt_c.upper())
                        downstream_metrics.append({
                            "metric_code": tgt_c,
                            "metric_name": ti["metric_name"] if ti else tgt_c,
                            "via": r["proc_name"],
                        })

    # 构建 6 阶段可视化流水线结构
    visual_flow = _build_visual_flow(cu, mrow, script, parsed, bi_views, downstream_metrics, snap["by_code"])
    audits = gov_store.query_all(
        "SELECT id, created_at, direction, target_system, operator, parity_passed, diff_summary, status "
        "FROM metric_sync_audit WHERE UPPER(metric_code)=? ORDER BY id DESC LIMIT 15",
        (cu,),
    )

    return {
        "metric_code": cu,
        "metric_name": mrow.get("metric_name") or cu,
        "has_script": script is not None,
        "protected": protected,
        "protect_reason": protect_reason,
        "script": {
            "proc_name": script["proc_name"],
            "proc_code": script["proc_code"],
            "task_code": script["task_code"],
            "release_state": script["release_state"],
            "schedules": script["schedules"],
            "last_run": script["last_run"],
            "sync_source": script["sync_source"],
            "updated_at": script["updated_at"],
            "sql_text": script["sql_text"],
        } if script else None,
        "parsed": parsed,
        "lint": lint,
        "diff": diff,
        "visual_flow": visual_flow,
        "editable_spec": _build_editable_spec(mrow, script, parsed_override=parsed),
        "audit_logs": audits,
    }


def _build_visual_flow(
    cu: str,
    mrow: dict[str, Any],
    script: Optional[dict[str, Any]],
    parsed: Optional[dict[str, Any]],
    bi_views: list[dict[str, Any]],
    downstream_metrics: list[dict[str, str]],
    by_code: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    if not parsed:
        return {
            "mode": "unmapped",
            "mode_label": "未匹配调度脚本",
            "sources": [],
            "transforms": [],
            "dimensions": [],
            "measure": {},
            "delivery": {},
            "consumers": {"bi_views": bi_views, "downstream_metrics": downstream_metrics},
        }
    mode_labels = {
        "direct_atomic": "单指标原子直算 (-B)",
        "direct_derived": "单指标衍生计算 (-C)",
        "multi_metric_batch": f"多指标复合批脚本 (共 {len(parsed.get('written_metrics') or [])} 项)",
        "generic_engine": parsed.get("engine_label") or "通用衍生批处理引擎",
    }
    sources = []
    if parsed["mode"] == "generic_engine":
        src_c = (parsed.get("engine_mappings") or {}).get(cu, "")
        if src_c:
            si = by_code.get(src_c.upper())
            sources.append({
                "kind": "metric",
                "id": src_c,
                "label": si["metric_name"] if si else src_c,
                "badge": "上游原子指标",
            })
    else:
        for um in parsed.get("upstream_metrics") or []:
            ui = by_code.get(um.upper())
            sources.append({
                "kind": "metric",
                "id": um,
                "label": ui["metric_name"] if ui else um,
                "badge": "上游指标",
            })
        for st in parsed.get("source_tables") or []:
            if st["is_metric_hub"] and parsed.get("upstream_metrics"):
                continue
            sources.append({
                "kind": "table",
                "id": st["table"],
                "label": st["table"],
                "badge": st["layer_label"],
                "is_ads": st["is_ads"],
            })

    del_labels = {
        "single_day_data_dt": "按 DATA_DT 单日幂等清理",
        "single_day_etl_date": "按 ETL_DATE 单日幂等清理",
        "rolling_window": "滑动日期窗口幂等重刷",
        "full_refresh": "按 METRIC_CODE 全量刷新",
        "none": "缺失 DELETE 幂等守卫",
        "custom": "自定义清理策略",
    }
    scheds = (script or {}).get("schedules") or []
    lr = (script or {}).get("last_run") or {}
    batch_siblings = [
        {
            "metric_code": sib,
            "metric_name": (by_code.get(sib.upper()) or {}).get("metric_name") or sib,
        }
        for sib in (parsed.get("batch_siblings") or [])
    ]
    return {
        "mode": parsed["mode"],
        "mode_label": mode_labels.get(parsed["mode"], parsed["mode"]),
        "batch_total_count": len(parsed.get("written_metrics") or []),
        "batch_siblings": batch_siblings,
        "branch_filter": parsed.get("branch_filter") or "",
        "sources": sources,
        "transforms": {
            "joins": parsed.get("joins") or [],
            "filters": parsed.get("filters") or [],
            "has_union": bool(parsed.get("has_union")),
            "use_tmp": bool(parsed.get("use_tmp")),
        },
        "dimensions": parsed.get("dim_mappings") or [],
        "measure": {
            "agg_type": parsed.get("agg_type") or "DIRECT",
            "val_expr": parsed.get("val_expr") or mrow.get("metric_exp") or "",
            "date_expr": parsed.get("date_expr") or "CAST('${etl_date}' AS DATE)",
            "unit": mrow.get("metric_unit") or "",
            "has_zero_guard": bool(parsed.get("has_zero_guard")),
        },
        "delivery": {
            "target_table": parsed.get("target_table") or mrow.get("val_table") or "",
            "delete_strategy": parsed.get("delete_strategy") or "none",
            "delete_label": del_labels.get(parsed.get("delete_strategy") or "none", ""),
            "proc_name": (script or {}).get("proc_name") or "",
            "release_state": (script or {}).get("release_state", 0),
            "schedules": scheds,
            "last_run": lr,
        },
        "consumers": {
            "bi_views": bi_views,
            "downstream_metrics": downstream_metrics,
        },
    }


def audit_all_scripts(only_issues: bool = False, kw: str = "", mode: str = "all") -> dict[str, Any]:
    """全量指标加工脚本 14 项规范体检全景看板（支持多指标/通用引擎逐指标漂移检测）。"""
    ensure_scripts_loaded()
    dim_registry.ensure_seeded()
    meta_by_code = {
        str(r["metric_code"]).upper(): dict(r)
        for r in gov_store.query_all("SELECT * FROM meta_metrics")
    }
    try:
        live_snap = metric_info._get_snapshot(refresh=False)
        for k, v in (live_snap.get("by_code") or {}).items():
            meta_by_code[k.upper()] = v
    except Exception:
        pass
    rows = gov_store.query_all("SELECT * FROM metric_logic_scripts ORDER BY release_state DESC, lint_score ASC, proc_name ASC")

    kw_l = (kw or "").strip().lower()
    items = []
    tot_p0 = tot_p1 = tot_p2 = 0
    online_cnt = 0
    score_sum = 0
    rule_counts: dict[str, int] = {}

    for r in rows:
        sql_text = r.get("sql_text") or ""
        parsed = json.loads(r.get("parsed_json") or "{}")
        written = [str(x).upper() for x in (parsed.get("written_metrics") or [])]
        first_mc = written[0] if len(written) == 1 else ""
        lint = lint_metric_sql(
            sql_text,
            proc_name=r["proc_name"],
            parsed=parsed,
            task_meta={"task_group_id": r.get("task_group_id"), "worker_group_id": r.get("worker_group_id")},
            metric_row=meta_by_code.get(first_mc) if first_mc else None,
            metric_code=first_mc,
        )
        # 对多指标复合脚本与通用衍生批引擎，补充逐指标口径漂移巡检
        if len(written) > 1 and parsed.get("mode") in ("generic_engine", "multi_metric_batch"):
            drifted_codes: list[str] = []
            for mc in written:
                mrow = meta_by_code.get(mc)
                if not mrow:
                    continue
                iso_p = parse_metric_sql_for_code(
                    sql_text, r["proc_name"], mc, base_parsed=parsed, info_by_code=meta_by_code
                )
                d = compute_bidirectional_diff(mrow, iso_p, metric_code=mc)
                if d["status"] == "drifted":
                    bad_flds = ",".join(f["field"] for f in d["fields"] if not f["aligned"])
                    drifted_codes.append(f"{mc}({bad_flds})")
            if drifted_codes:
                lint["issues"].append({
                    "sev": "P2",
                    "code": "META_LOGIC_DRIFT",
                    "title": "批处理脚本内指标口径存在漂移",
                    "detail": f"共 {len(drifted_codes)} 项不一致：{'; '.join(drifted_codes[:8])}" + ("..." if len(drifted_codes) > 8 else ""),
                    "fix_hint": "点击具体指标进入「口径↔逻辑核对」一键校准 dws_metric_info。",
                })
                lint["p2"] = int(lint["p2"]) + 1
                lint["score"] = max(0, 100 - int(lint["p0"]) * 25 - int(lint["p1"]) * 10 - int(lint["p2"]) * 3)
                sc = lint["score"]
                lint["grade"] = "A" if sc >= 95 else ("B" if sc >= 85 else ("C" if sc >= 70 else "D"))
        rel = int(r.get("release_state") or 0)
        if rel == 1:
            online_cnt += 1
            tot_p0 += lint["p0"]
            tot_p1 += lint["p1"]
            tot_p2 += lint["p2"]
            score_sum += lint["score"]
            for iss in lint["issues"]:
                rk = f"{iss['sev']}:{iss['code']}"
                rule_counts[rk] = rule_counts.get(rk, 0) + 1

        if mode not in ("", "all") and parsed.get("mode") != mode:
            continue
        if only_issues and not (lint["p0"] or lint["p1"] or lint["p2"]):
            continue
        if kw_l:
            hay = " ".join([
                r["proc_name"], " ".join(parsed.get("written_metrics") or []),
                " ".join(parsed.get("dim_keys") or []),
                " ".join(i["code"] + i["title"] for i in lint["issues"]),
            ]).lower()
            if kw_l not in hay:
                continue

        lr = json.loads(r.get("last_run_json") or "{}")
        scheds = json.loads(r.get("schedules_json") or "[]")
        items.append({
            "proc_name": r["proc_name"],
            "release_state": rel,
            "mode": parsed.get("mode") or "",
            "target_table": parsed.get("target_table") or "",
            "written_metrics": parsed.get("written_metrics") or [],
            "dim_keys": parsed.get("dim_keys") or [],
            "source_table_cnt": len(parsed.get("source_tables") or []),
            "schedules": scheds,
            "last_run": lr,
            "score": lint["score"],
            "grade": lint["grade"],
            "p0": lint["p0"],
            "p1": lint["p1"],
            "p2": lint["p2"],
            "issues": lint["issues"],
            "sync_source": r.get("sync_source") or "snapshot",
        })

    avg_score = round(score_sum / max(1, online_cnt), 1)
    return {
        "summary": {
            "total_scripts": len(rows),
            "online_scripts": online_cnt,
            "avg_score": avg_score,
            "p0_total": tot_p0,
            "p1_total": tot_p1,
            "p2_total": tot_p2,
            "zero_p0_rate": round(
                100.0 * sum(1 for x in items if x["release_state"] == 1 and x["p0"] == 0) / max(1, online_cnt), 1
            ) if online_cnt else 100.0,
            "rule_counts": dict(sorted(rule_counts.items(), key=lambda kv: (-kv[1], kv[0]))),
        },
        "adms_bridge": check_adms_bridge(),
        "items": items,
    }


# ---------------------------------------------------------------------------
# 双向联动 · 方向 A: 逻辑 → 口径同步 (`dws.dws_metric_info` + `meta_metrics`)
# ---------------------------------------------------------------------------
def _append_sync_journal(entry: dict[str, Any]) -> None:
    p = app_config.ROOT_DIR / "data" / "metric-sync-edits.jsonl"
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
            f.flush()
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def sync_logic_to_spec(
    metric_code: str,
    fields: Optional[list[str]] = None,
    overrides: Optional[dict[str, str]] = None,
    write_live_gbase: bool = False,
    operator: str = "platform",
) -> dict[str, Any]:
    """方向 A（逻辑 → 口径）：将解析出的 SQL 维度/源表/公式同步至指标口径元数据（含备份、审计、回读）。"""
    detail = get_metric_logic_detail(metric_code)
    cu = detail["metric_code"]
    if detail["protected"]:
        raise ValueError(detail["protect_reason"])
    if not detail["has_script"] and not overrides:
        raise ValueError(f"指标 {cu} 未关联加工脚本且未提供同步字段")

    allowed_cols = ("valid_dim", "source_table", "source_metric", "schd_lvl", "metric_exp", "metric_desc", "metric_name")
    diff = detail["diff"]
    proposed: dict[str, str] = dict(diff.get("suggested_updates") or {})
    if overrides:
        for k, v in overrides.items():
            if k in allowed_cols and v is not None:
                proposed[k] = str(v).strip()
    if fields:
        proposed = {k: v for k, v in proposed.items() if k in fields and k in allowed_cols}

    # 严格校验 valid_dim / source_metric / schd_lvl
    if "valid_dim" in proposed and proposed["valid_dim"]:
        norm_dims = _norm_valid_dim_set(proposed["valid_dim"])
        proposed["valid_dim"] = ",".join(norm_dims)
    if "source_metric" in proposed and proposed["source_metric"]:
        norm_sms = sorted(set(c.upper() for c in _METRIC_CODE_RE.findall(proposed["source_metric"])))
        proposed["source_metric"] = ",".join(norm_sms)
    if "schd_lvl" in proposed and proposed["schd_lvl"]:
        if not re.fullmatch(r"\d{1,2}", proposed["schd_lvl"]):
            raise ValueError(f"调度层级 schd_lvl 必须为非负整数，实收: {proposed['schd_lvl']!r}")

    if not proposed:
        return {"changed": False, "metric_code": cu, "message": "口径与加工逻辑已完全一致，无需同步。"}

    before_local = gov_store.query_one("SELECT * FROM meta_metrics WHERE UPPER(metric_code)=?", (cu,)) or {}
    before_snap = {k: str(before_local.get(k) or "") for k in proposed}
    now = _now()

    gbase_written = False
    gbase_note = "已同步更新本地治理库 meta_metrics"
    if write_live_gbase:
        # 参数化安全更新 dws.dws_metric_info + 强回读验收
        cols = list(proposed.keys())
        set_sql = ", ".join(f"{c} = ?" for c in cols)
        params = [proposed[c] for c in cols] + [cu]
        conn = db.connect()
        try:
            cur = conn.cursor()
            try:
                db.execute(cur, f"UPDATE dws.dws_metric_info SET {set_sql} WHERE metric_code = ?", params)
                if cur.rowcount == 0:
                    raise ValueError(f"生产 dws.dws_metric_info 中未找到指标 {cu}，已中止写入")
                jconn = getattr(conn, "jconn", None)
                if jconn is None or not jconn.getAutoCommit():
                    conn.commit()
            finally:
                cur.close()
        finally:
            conn.close()
        # 强制回读验证
        rb = db.fetch_all(
            f"SELECT {', '.join(cols)} FROM dws.dws_metric_info WHERE metric_code = ?",
            (cu,),
        )
        if not rb:
            raise RuntimeError("写入后回读 dws.dws_metric_info 失败")
        for idx, c in enumerate(cols):
            got = str(db.norm_cell(rb[0][idx]) or "").strip()
            if got != proposed[c]:
                raise RuntimeError(f"回读校验不一致：{c} 期望 {proposed[c]!r}，实读 {got!r}")
        gbase_written = True
        gbase_note = f"已安全写入生产 dws.dws_metric_info 并回读验收通过（更新字段：{', '.join(cols)}）"

    # 同步更新本地 meta_metrics
    set_local = ", ".join(f"{c} = ?" for c in proposed) + ", updated_at = ?"
    gov_store.execute_write(
        f"UPDATE meta_metrics SET {set_local} WHERE UPPER(metric_code) = ?",
        tuple(proposed.values()) + (now, cu),
    )
    diff_summary = "; ".join(f"{k}: {before_snap.get(k) or '(空)'} -> {v or '(空)'}" for k, v in proposed.items())
    audit_entry = {
        "time": now,
        "metric_code": cu,
        "direction": "logic_to_spec",
        "target_system": "gbase_metric_info" if gbase_written else "local_gov_db",
        "operator": operator,
        "before": before_snap,
        "after": proposed,
        "diff_summary": diff_summary,
    }
    _append_sync_journal(audit_entry)
    gov_store.execute_write(
        """INSERT INTO metric_sync_audit (
            created_at, metric_code, direction, target_system, operator, parity_passed,
            before_json, after_json, diff_summary, status
        ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            now, cu, "logic_to_spec",
            "gbase_metric_info" if gbase_written else "local_gov_db",
            operator, 1,
            json.dumps(before_snap, ensure_ascii=False),
            json.dumps(proposed, ensure_ascii=False),
            diff_summary, "success",
        ),
    )
    metric_info.clear_caches()
    return {
        "changed": True,
        "metric_code": cu,
        "gbase_written": gbase_written,
        "message": gbase_note,
        "updated_fields": proposed,
        "diff_summary": diff_summary,
    }


# ---------------------------------------------------------------------------
# 双向联动 · 方向 B: 口径 → 逻辑可视化编译、实库对数试跑与受控推送
# ---------------------------------------------------------------------------
def _esc_sql_lit(s: str) -> str:
    return str(s or "").replace("'", "''")


def compile_spec_to_sql(spec: dict[str, Any]) -> dict[str, Any]:
    """方向 B（口径 → 逻辑）：基于统一维度注册中心，将可视化口径配置编译为 100% 合规 GBase 8a 生产 SQL。"""
    if not isinstance(spec, dict):
        raise ValueError("口径逻辑配置须为 JSON 对象")
    dim_registry.ensure_seeded()
    reg_idx = dim_registry.get_registry_index()

    metric_code = str(spec.get("metric_code") or "").strip().upper()
    if not metric_code or not _METRIC_CODE_RE.fullmatch(metric_code):
        raise ValueError("指标编码格式须符合规范（如 FC-CRD-02-0001-B / ST-INV-01-0001-B）")
    metric_name = str(spec.get("metric_name") or metric_code).strip()[:80]
    target_table = str(spec.get("target_table") or "").strip().lower()
    if target_table not in ("dws.dws_metric_val", "dws.dws_metric_val_st"):
        raise ValueError("目标结果表仅允许 dws.dws_metric_val 或 dws.dws_metric_val_st")

    mode = str(spec.get("mode") or "direct_atomic").strip()
    main_table = str(spec.get("main_table") or "").strip().lower()
    main_alias = str(spec.get("main_alias") or "t").strip() or "t"
    if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]{0,15}$", main_alias):
        raise ValueError("主表别名格式不合法")

    upstream_metric = str(spec.get("upstream_metric") or "").strip().upper()
    if mode == "direct_derived" and not main_table:
        main_table = target_table
    if not main_table or not _SAFE_IDENT_RE.match(main_table) or "." not in main_table:
        raise ValueError("请填写合法的来源主表（schema.table，如 dwd.dwd_sts_dep）")
    if main_table.startswith("ads."):
        raise ValueError("红线阻断：禁止 DWS 指标反向依赖 ads.* 层！")

    # 校验并规范维度列表（强制源自统一维度注册中心）
    raw_dims = spec.get("dimensions") or []
    dims: list[dict[str, str]] = []
    seen_dk: set[str] = set()
    for d in raw_dims:
        dk = str(d.get("dim_key") or "").strip().upper()
        if not dk:
            continue
        if dk in reg_idx["alias_to_canon"]:
            raise ValueError(f"维度 {dk} 是历史废弃非标别名，请改用标准维度 {reg_idx['alias_to_canon'][dk]}")
        if dk not in reg_idx["by_key"]:
            raise ValueError(f"维度 {dk} 尚未在统一维度注册中心登记，请先前往「维度管理」注册后再使用")
        if dk in seen_dk:
            continue
        seen_dk.add(dk)
        expr = str(d.get("sql_expr") or f"{main_alias}.{dk}").strip()
        if ";" in expr:
            raise ValueError(f"维度 {dk} 表达式禁止包含分号")
        dims.append({
            "dim_key": dk,
            "dim_name": reg_idx["by_key"][dk]["dim_name"],
            "sql_expr": expr,
        })
    dims.sort(key=lambda x: x["dim_key"])

    val_expr = str(spec.get("val_expr") or "").strip()
    if not val_expr or ";" in val_expr:
        raise ValueError("请填写合法的指标值计算表达式 val_expr（不含分号）")
    date_expr = str(spec.get("date_expr") or "CAST('${etl_date}' AS DATE)").strip()
    if ";" in date_expr:
        raise ValueError("日期表达式禁止包含分号")

    delete_strategy = str(spec.get("delete_strategy") or "single_day_data_dt").strip()
    zero_guard = bool(spec.get("zero_guard", True))

    # 组装 JOIN
    join_lines: list[str] = []
    used_tables = [main_table]
    for j in spec.get("joins") or []:
        jtbl = str(j.get("table") or "").strip().lower()
        if not jtbl or jtbl == "(派生子查询)":
            continue
        if not _SAFE_IDENT_RE.match(jtbl) or "." not in jtbl:
            raise ValueError(f"关联表名不合法: {jtbl}")
        if jtbl.startswith("ads."):
            raise ValueError(f"红线阻断：关联表 {jtbl} 属于 ADS 层，禁止 DWS→ADS 倒挂")
        jtype = str(j.get("join_type") or "LEFT JOIN").strip().upper()
        if jtype not in ("LEFT JOIN", "INNER JOIN", "RIGHT JOIN", "LEFT OUTER JOIN"):
            jtype = "LEFT JOIN"
        jalias = str(j.get("alias") or "").strip()
        jon = str(j.get("on") or "").strip()
        if not jon or ";" in jon:
            raise ValueError(f"关联表 {jtbl} 缺少合法 ON 条件")
        join_lines.append(f"    {jtype} {jtbl} {jalias} ON {jon}".replace("  ", " "))
        if jtbl not in used_tables:
            used_tables.append(jtbl)

    # 组装 WHERE
    where_lines: list[str] = []
    if mode == "direct_derived" and upstream_metric:
        where_lines.append(f"{main_alias}.METRIC_CODE = '{_esc_sql_lit(upstream_metric)}'")
    for flt in spec.get("filters") or []:
        fs = str(flt or "").strip()
        if not fs or fs == "1=1":
            continue
        if ";" in fs:
            raise ValueError("过滤条件禁止包含分号")
        if fs not in where_lines:
            where_lines.append(fs)
    if not where_lines:
        where_lines.append(f"{main_alias}.ETL_DATE = '${{etl_date}}'")

    # 组装 DELETE 幂等块
    tgt_upper = target_table.split(".")[0] + "." + target_table.split(".")[1].upper()
    if delete_strategy == "single_day_etl_date":
        del_cond = "ETL_DATE = REPLACE('${etl_date}', '-', '')"
    elif delete_strategy == "full_refresh":
        del_cond = "1 = 1"
    else:
        del_cond = "DATA_DT = CAST('${etl_date}' AS DATE)"

    # 组装 DIM 表达式
    if not dims:
        dim_sql = "    '' AS DIM"
    else:
        if len(dims) > 32:
            raise ValueError("JSON_OBJECT 单次最多支持 32 个维度")
        pairs = [
            f"'{dm['dim_key']}', NVL(CAST({dm['sql_expr']} AS VARCHAR(200)), '')"
            for dm in dims
        ]
        dim_sql = "    CAST(JSON_OBJECT(\n        " + ",\n        ".join(pairs) + "\n    ) AS VARCHAR(2000)) AS DIM"

    # 组装 SELECT + GROUP BY + GBase 8a 9.5 安全零值守卫
    # 铁律：仅在有 GROUP BY 时用 HAVING；无 GROUP BY（标量指标）必须包一层外层 WHERE val <> 0！
    select_inner_cols = [
        f"    {date_expr} AS DATA_DT",
        dim_sql,
        f"    {val_expr} AS VAL",
    ]
    group_by_exprs = [date_expr] + [dm["sql_expr"] for dm in dims] if dims else []

    from_block = f"FROM {main_table} {main_alias}"
    if join_lines:
        from_block += "\n" + "\n".join(join_lines)
    where_block = "WHERE " + "\n  AND ".join(where_lines)

    header = (
        f"-- metric_code='{metric_code}'\n"
        f"/* [metricquery 可视化口径逻辑编译器生成 · {_now()}] 口径即逻辑 · 维度全量对齐统一维度注册中心 */\n"
    )
    delete_block = (
        f"DELETE FROM {tgt_upper}\n"
        f"WHERE {del_cond}\n"
        f"  AND METRIC_CODE = '{metric_code}';\n\n"
    )

    if group_by_exprs:
        gb_sql = "GROUP BY\n    " + ",\n    ".join(group_by_exprs)
        having_sql = f"\nHAVING {val_expr} <> 0" if zero_guard else ""
        insert_block = (
            f"INSERT INTO {tgt_upper} (METRIC_CODE, METRIC_NAME, DATA_DT, DIM, VAL, ETL_DATE)\n"
            f"SELECT\n"
            f"    '{metric_code}' AS METRIC_CODE,\n"
            f"    '{_esc_sql_lit(metric_name)}' AS METRIC_NAME,\n"
            f"    T1.DATA_DT AS DATA_DT,\n"
            f"    T1.DIM AS DIM,\n"
            f"    T1.VAL AS VAL,\n"
            f"    REPLACE('${{etl_date}}', '-', '') AS ETL_DATE\n"
            f"FROM (\n"
            f"    SELECT\n" + ",\n".join("    " + ln for ln in select_inner_cols) + "\n"
            f"    {from_block.replace(chr(10), chr(10) + '    ')}\n"
            f"    {where_block.replace(chr(10), chr(10) + '    ')}\n"
            f"    {gb_sql.replace(chr(10), chr(10) + '    ')}"
            + (f"\n    {having_sql.strip()}" if having_sql else "")
            + "\n) T1;\n"
        )
    else:
        # 标量指标：绝不生成无 GROUP BY 的 HAVING，统一用外层 WHERE T1.VAL IS NOT NULL AND T1.VAL <> 0！
        outer_where = "\nWHERE T1.VAL IS NOT NULL AND T1.VAL <> 0" if zero_guard else ""
        insert_block = (
            f"INSERT INTO {tgt_upper} (METRIC_CODE, METRIC_NAME, DATA_DT, DIM, VAL, ETL_DATE)\n"
            f"SELECT\n"
            f"    '{metric_code}' AS METRIC_CODE,\n"
            f"    '{_esc_sql_lit(metric_name)}' AS METRIC_NAME,\n"
            f"    T1.DATA_DT AS DATA_DT,\n"
            f"    T1.DIM AS DIM,\n"
            f"    T1.VAL AS VAL,\n"
            f"    REPLACE('${{etl_date}}', '-', '') AS ETL_DATE\n"
            f"FROM (\n"
            f"    SELECT\n" + ",\n".join("    " + ln for ln in select_inner_cols) + "\n"
            f"    {from_block.replace(chr(10), chr(10) + '    ')}\n"
            f"    {where_block.replace(chr(10), chr(10) + '    ')}\n"
            f") T1{outer_where};\n"
        )

    sql_text = header + delete_block + insert_block
    parsed = parse_metric_sql(sql_text, proc_name=str(spec.get("workflow_name") or ""))
    lint = lint_metric_sql(sql_text, proc_name=str(spec.get("workflow_name") or ""), parsed=parsed)

    synced_spec = {
        "valid_dim": ",".join(d["dim_key"] for d in dims),
        "source_table": ",".join(sorted(set(used_tables))),
        "metric_exp": f"{val_expr} (WHERE {' AND '.join(where_lines[:3])})"[:400],
    }
    return {
        "metric_code": metric_code,
        "sql": sql_text,
        "parsed": parsed,
        "lint": lint,
        "synced_spec": synced_spec,
    }


def _extract_readonly_selects(sql_text: str, etl_date: str) -> list[str]:
    """从 INSERT INTO ... SELECT ... 中安全提取纯只读 SELECT 语句用于对数试跑。"""
    s = (sql_text or "").replace("${etl_date}", etl_date)
    out: list[str] = []
    for stmt in s.split(";"):
        st = stmt.strip()
        if not st:
            continue
        up = st.upper()
        idx = up.find("INSERT INTO ")
        if idx >= 0:
            sel_idx = up.find("\nSELECT", idx)
            if sel_idx < 0:
                sel_idx = up.find(" SELECT", idx)
            if sel_idx >= 0:
                out.append(st[sel_idx:].strip())
    return out


def _comparison_dim(raw: Any) -> str:
    """按 JSON 键值对数，忽略序列化空白和键序，保留实际值内的引号和空格。"""
    if isinstance(raw, (bytes, bytearray, memoryview)) or type(raw).__name__ == "byte[]":
        raw = bytes(raw).decode("utf-8")
    value = str(db.norm_cell(raw) or "").strip()
    if not value.startswith("{"):
        return value
    return json.dumps(json.loads(value), sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def dryrun_parity_check(
    metric_code: str,
    sql_text: str,
    target_table: str = "",
    test_date: str = "",
) -> dict[str, Any]:
    """只读实库对数试跑：将待发布逻辑的 SELECT 在生产 GBase 上只读试跑，并与现网同日数值逐维比对。"""
    cu = (metric_code or "").strip().upper()
    if not cu:
        raise ValueError("指标编码不能为空")
    parsed = parse_metric_sql(sql_text)
    lint = lint_metric_sql(sql_text, parsed=parsed)
    if not lint["passed"]:
        return {
            "status": "lint_blocked",
            "parity_exact": False,
            "error": "SQL 存在 P0 阻断红线，已拒绝试跑：" + "; ".join(i["title"] for i in lint["issues"] if i["sev"] == "P0"),
            "lint": lint,
        }

    tgt = (target_table or parsed.get("target_table") or gov_store.infer_metric_val_table(cu)).lower()
    if tgt not in ("dws.dws_metric_val", "dws.dws_metric_val_st"):
        tgt = "dws.dws_metric_val"

    # 1. 自动确定对数基准日
    dt_iso = (test_date or "").strip()
    try:
        if not dt_iso:
            r = db.fetch_all(f"SELECT MAX(data_dt) FROM {tgt} WHERE metric_code = ?", (cu,))
            if r and r[0][0]:
                dt_iso = str(db.norm_cell(r[0][0]))[:10]
        if not dt_iso:
            r = db.fetch_all(f"SELECT MAX(data_dt) FROM {tgt}")
            dt_iso = str(db.norm_cell(r[0][0]))[:10] if (r and r[0][0]) else datetime.now().strftime("%Y-%m-%d")
    except Exception as exc:
        return {
            "status": "offline",
            "parity_exact": False,
            "error": f"当前环境 GBase 不可达，仅完成离线 14 项 SQL 体检（{exc}）",
            "lint": lint,
        }

    etl_date = dt_iso.replace("-", "")
    selects = _extract_readonly_selects(sql_text, etl_date)
    if not selects:
        return {"status": "sql_error", "parity_exact": False, "error": "未能从脚本中识别出 INSERT INTO ... SELECT 语句", "lint": lint}

    # 2. 只读执行新逻辑 SELECT + 查现网同日数据
    try:
        new_map: dict[str, float] = {}
        new_rows_cnt = 0
        for sq in selects:
            rows = db.fetch_all(sq)
            for row in rows:
                mc_r = str(db.norm_cell(row[0]) or "").strip().upper()
                if mc_r != cu:
                    continue
                dim_s = _comparison_dim(row[3])
                val_f = float(db.norm_cell(row[4]) or 0.0)
                new_map[dim_s] = round(new_map.get(dim_s, 0.0) + val_f, 6)
                new_rows_cnt += 1

        live_rows = db.fetch_all(
            f"SELECT dim, val FROM {tgt} WHERE metric_code = ? AND data_dt = ?",
            (cu, dt_iso),
        )
        live_map: dict[str, float] = {}
        for dim_raw, val_raw in live_rows:
            dim_s = _comparison_dim(dim_raw)
            live_map[dim_s] = round(live_map.get(dim_s, 0.0) + float(db.norm_cell(val_raw) or 0.0), 6)
    except Exception as exc:
        return {
            "status": "sql_error",
            "test_date": dt_iso,
            "parity_exact": False,
            "error": f"GBase 只读试跑报错：{exc}",
            "lint": lint,
        }

    all_keys = sorted(set(live_map.keys()) | set(new_map.keys()))
    only_live = [k for k in all_keys if k in live_map and k not in new_map]
    only_new = [k for k in all_keys if k in new_map and k not in live_map]
    val_diffs = []
    matched = 0
    for k in all_keys:
        if k in live_map and k in new_map:
            d = round(new_map[k] - live_map[k], 6)
            if abs(d) <= 1e-4:
                matched += 1
            else:
                val_diffs.append({"dim": k or "{}", "live": live_map[k], "new": new_map[k], "diff": d})

    live_sum = round(sum(live_map.values()), 6)
    new_sum = round(sum(new_map.values()), 6)
    abs_diff = round(abs(new_sum - live_sum), 6)
    parity_exact = (len(only_live) == 0 and len(only_new) == 0 and len(val_diffs) == 0 and (len(live_map) > 0 or len(new_map) > 0))
    if not live_map:
        status = "new_metric"
    elif parity_exact:
        status = "exact_match"
    else:
        status = "diff_detected"

    return {
        "status": status,
        "test_date": dt_iso,
        "target_table": tgt,
        "parity_exact": parity_exact,
        "live_rows": len(live_rows),
        "new_rows": new_rows_cnt,
        "live_sum": live_sum,
        "new_sum": new_sum,
        "abs_diff": abs_diff,
        "matched_keys": matched,
        "only_live_cnt": len(only_live),
        "only_new_cnt": len(only_new),
        "val_diff_cnt": len(val_diffs),
        "samples": {
            "only_live": [{"dim": k or "{}", "live": live_map[k]} for k in only_live[:10]],
            "only_new": [{"dim": k or "{}", "new": new_map[k]} for k in only_new[:10]],
            "val_diffs": val_diffs[:15],
        },
        "lint": lint,
    }


def publish_logic_to_dsmp(
    metric_code: str,
    sql_text: str,
    workflow_name: str = "",
    target_table: str = "",
    allow_update_online: bool = False,
    sync_spec_fields: Optional[dict[str, str]] = None,
    sync_live_gbase_spec: bool = True,
    require_parity: bool = True,
    force_skip_parity: bool = False,
    test_date: str = "",
    operator: str = "platform",
) -> dict[str, Any]:
    """方向 B（受控发布）：四重安全门禁（范围保护 + 14项零P0 + 实库对数试跑 + ADMS原子推调度 & 联动口径）。"""
    cu = (metric_code or "").strip().upper()
    if not cu:
        raise ValueError("指标编码不能为空")
    parsed = parse_metric_sql(sql_text, proc_name=workflow_name)
    tgt = (target_table or parsed.get("target_table") or gov_store.infer_metric_val_table(cu)).lower()
    wf = (workflow_name or "").strip() or (
        f"DWS_METRIC_VAL_ST_{cu}" if tgt.endswith("_st") else f"DWS_METRIC_VAL_{cu}"
    )

    # 门禁 1: 目标表必须属于 dws.dws_metric*
    protected, reason = is_protected_metric(cu, wf, tgt)
    if protected:
        raise ValueError(reason)

    # 门禁 2: 14 项规范零 P0
    lint = lint_metric_sql(sql_text, proc_name=wf, parsed=parsed)
    if not lint["passed"]:
        raise ValueError("SQL 存在 P0 阻断红线，已禁止发布：" + "; ".join(i["title"] for i in lint["issues"] if i["sev"] == "P0"))

    # 门禁 3: 实库对数试跑
    parity = None
    if require_parity:
        parity = dryrun_parity_check(cu, sql_text, target_table=tgt, test_date=test_date)
        if parity["status"] == "sql_error":
            raise ValueError(parity["error"])
        if parity["status"] == "diff_detected" and not force_skip_parity:
            raise ValueError(
                f"实库对数（{parity['test_date']}）检出差异：现网 {parity['live_rows']} 行 (合计 {parity['live_sum']}) "
                f"vs 新逻辑 {parity['new_rows']} 行 (合计 {parity['new_sum']})，绝对差 {parity['abs_diff']}。"
                "为防改出问题，已拦截发布；若确认属业务口径变更，请勾选「已知晓差异并确认覆盖」后重试。"
            )

    # 门禁 4: 经同机 ADMS Studio 原子推送 DSMP（留存快照 + 6 表 + _log + task_group_id/worker_group_id 守卫）
    push_res = _adms_http(
        "POST",
        "/api/dsmp/push",
        {
            "workflow_name": wf,
            "sql_text": sql_text,
            "target_table": tgt,
            "description": f"[metricquery 口径逻辑双向联动] {cu} by {operator}",
            "operator": operator,
            "allow_update_online": bool(allow_update_online),
        },
        timeout=30,
    )

    # 刷新本地 metric_logic_scripts 缓存
    now = _now()
    gov_store.execute_write(
        """INSERT INTO metric_logic_scripts (
            proc_name, proc_code, task_code, project_code, release_state,
            worker_group, worker_group_id, task_group_id, sql_text,
            parsed_json, lint_json, lint_score, sync_source, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(proc_name) DO UPDATE SET
            sql_text=excluded.sql_text,
            parsed_json=excluded.parsed_json,
            lint_json=excluded.lint_json,
            lint_score=excluded.lint_score,
            sync_source='published',
            updated_at=excluded.updated_at""",
        (
            wf, str(push_res.get("process_code") or ""), str(push_res.get("task_code") or ""),
            "20102669300928", int(push_res.get("release_state") or 0),
            "ALL", 3, 3, sql_text,
            json.dumps(parsed, ensure_ascii=False),
            json.dumps(lint, ensure_ascii=False),
            int(lint["score"]), "published", now,
        ),
    )

    # 联动更新口径元信息（口径即逻辑，逻辑即口径）
    spec_sync_res = None
    if sync_spec_fields:
        try:
            spec_sync_res = sync_logic_to_spec(
                cu, overrides=sync_spec_fields, write_live_gbase=sync_live_gbase_spec, operator=operator,
            )
        except Exception as exc:
            spec_sync_res = {"changed": False, "error": str(exc)}

    audit_summary = (
        f"推送调度 {wf} ({push_res.get('action')}, v{push_res.get('task_version')}); "
        f"对数={(parity or {}).get('status', 'skipped')}"
    )
    gov_store.execute_write(
        """INSERT INTO metric_sync_audit (
            created_at, metric_code, direction, target_system, operator, parity_passed,
            before_json, after_json, diff_summary, status
        ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            now, cu, "spec_to_logic", "dsmp_via_adms", operator,
            1 if (parity and parity.get("parity_exact")) else 0,
            json.dumps({"workflow": wf}, ensure_ascii=False),
            json.dumps({"push": push_res, "spec_sync": spec_sync_res}, ensure_ascii=False),
            audit_summary, "success",
        ),
    )
    return {
        "ok": True,
        "workflow_name": wf,
        "dsmp_push": push_res,
        "parity": parity,
        "lint": lint,
        "spec_sync": spec_sync_res,
    }


def list_sync_audits(limit: int = 50) -> list[dict[str, Any]]:
    gov_store.ensure_initialized()
    return gov_store.query_all(
        "SELECT id, created_at, metric_code, direction, target_system, operator, parity_passed, diff_summary, status "
        "FROM metric_sync_audit ORDER BY id DESC LIMIT ?",
        (min(max(1, limit), 200),),
    )


# ---------------- 通用衍生批处理引擎一键可视化挂接 (AVG_DAY / TPNT_YOY / TPNT_MOM / YTD_TOT_YOY / ST_*) ----------------

_ENGINE_CATALOG: dict[str, dict[str, Any]] = {
    "DWS_METRIC_VAL_AVG_DAY": {
        "label": "年日均批处理引擎",
        "kind": "AVG_DAY",
        "target_table": "dws.dws_metric_val",
        "dim_mode": "继承源指标全部 DIM 维度",
        "formula": "SUM(VAL) / DAYOFYEAR(data_dt)",
        "description": "按本年累计求和除以当年已过天数，完整保留上游原子指标的 JSON 维度切片，自带零值防呆。",
        "suffix_hint": "日均",
        "has_name_case": True,
    },
    "DWS_METRIC_VAL_TPNT_YOY": {
        "label": "时点同比批处理引擎",
        "kind": "YOY",
        "target_table": "dws.dws_metric_val",
        "dim_mode": "全量汇总（空维度）",
        "formula": "(当日VAL - 去年同期VAL) / NULLIF(去年同期VAL, 0)",
        "description": "计算业务域指标当日汇总值相对去年同期（ADD_MONTHS(-12)）的同比增速。",
        "suffix_hint": "同比",
        "has_name_case": False,
    },
    "DWS_METRIC_VAL_TPNT_MOM": {
        "label": "时点环比批处理引擎",
        "kind": "MOM",
        "target_table": "dws.dws_metric_val",
        "dim_mode": "全量汇总（空维度）",
        "formula": "(当日VAL - 上月末VAL) / NULLIF(上月末VAL, 0)",
        "description": "计算业务域指标当日汇总值相对上月末（last_day(ADD_MONTHS(-1))）的环比增速。",
        "suffix_hint": "环比",
        "has_name_case": False,
    },
    "DWS_METRIC_VAL_YTD_TOT_YOY": {
        "label": "年累计同比批处理引擎",
        "kind": "YTD_YOY",
        "target_table": "dws.dws_metric_val",
        "dim_mode": "按 LOAN_BIZ_CLASS 分组",
        "formula": "(本年累计VAL - 去年同期累计VAL) / NULLIF(去年同期累计VAL, 0)",
        "description": "计算发生额/笔数类指标本年截至当日累计值相对去年同期的同比增速（按贷款业务大类分组）。",
        "suffix_hint": "累计同比",
        "has_name_case": False,
    },
    "DWS_METRIC_VAL_ST_INS_YOY": {
        "label": "司库保险同比批处理引擎",
        "kind": "YOY",
        "target_table": "dws.dws_metric_val",
        "dim_mode": "全量汇总 ('{}')",
        "formula": "(当日VAL - 去年同期VAL) / NULLIF(去年同期VAL, 0)",
        "description": "司库保险域专用时点同比批引擎，标准 DIM='{}' 与 NULLIF 零值保护。",
        "suffix_hint": "同比",
        "has_name_case": False,
    },
    "DWS_METRIC_VAL_ST_TPNT_YOY": {
        "label": "司库账户时点同比批处理引擎",
        "kind": "YOY",
        "target_table": "dws.dws_metric_val_st",
        "dim_mode": "全量汇总（空维度）",
        "formula": "(当日VAL - 去年同期VAL) / NULLIF(去年同期VAL, 0)",
        "description": "司库账户与资金集中度指标表（dws_metric_val_st）时点同比批处理引擎。",
        "suffix_hint": "同比",
        "has_name_case": False,
    },
    "DWS_METRIC_VAL_ST_TPNT_MOM": {
        "label": "司库账户时点环比批处理引擎",
        "kind": "MOM",
        "target_table": "dws.dws_metric_val_st",
        "dim_mode": "全量汇总（空维度）",
        "formula": "(当日VAL - 上月末VAL) / NULLIF(上月末VAL, 0)",
        "description": "司库账户与资金集中度指标表（dws_metric_val_st）时点环比批处理引擎。",
        "suffix_hint": "环比",
        "has_name_case": False,
    },
}


def _scan_matching_paren(sql: str, open_idx: int) -> int:
    """从 open_idx ('(') 出发，跳过字符串字面量与 SQL 注释，返回配对 ')' 的下标；失败返回 -1。"""
    n = len(sql)
    depth = 0
    i = open_idx
    in_sq = False
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_sq:
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            nl = sql.find("\n", i + 2)
            i = n if nl < 0 else nl + 1
            continue
        if ch == "/" and nxt == "*":
            end_c = sql.find("*/", i + 2)
            i = n if end_c < 0 else end_c + 2
            continue
        if ch == "'":
            in_sq = True
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def _scan_stmt_end(sql: str, start_idx: int) -> int:
    """从 start_idx 出发，跳过字符串与注释，返回语句分号 ';' 之后的下标（若无分号返回 len(sql)）。"""
    n = len(sql)
    i = start_idx
    in_sq = False
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_sq:
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            nl = sql.find("\n", i + 2)
            i = n if nl < 0 else nl + 1
            continue
        if ch == "/" and nxt == "*":
            end_c = sql.find("*/", i + 2)
            i = n if end_c < 0 else end_c + 2
            continue
        if ch == "'":
            in_sq = True
            i += 1
            continue
        if ch == ";":
            return i + 1
        i += 1
    return n


def _append_code_to_in_list(chunk: str, open_paren: int, close_paren: int, code: str, comment: str = "") -> tuple[str, bool]:
    """向 `METRIC_CODE IN (...)` 安全追加一个编码（自动适配单行/多行及前导/尾随逗号，防注释误吞）。"""
    inner = chunk[open_paren + 1 : close_paren]
    # 若该 IN 列表已包含该编码（忽略注释），则无需重复追加
    if re.search(rf"'{re.escape(code)}'", _strip_sql_comments(inner), re.I):
        return chunk, False

    if "\n" not in inner:
        ins = f", '{code}'"
        return chunk[:close_paren] + ins + chunk[close_paren:], True

    # 多行 IN (...)：检测前一行缩进，统一以独立行前导逗号追加在 ')' 所在行之前
    indent = "        "
    for ln in reversed(inner.splitlines()):
        stripped = ln.lstrip()
        if stripped.startswith("'") or stripped.startswith(",'"):
            indent = ln[: len(ln) - len(stripped)]
            break
    cmt_tail = f"  -- {comment}" if comment else ""
    new_line = f"{indent},'{code}'{cmt_tail}\n"
    line_start = chunk.rfind("\n", open_paren, close_paren)
    if line_start >= 0 and not chunk[line_start + 1 : close_paren].strip():
        return chunk[: line_start + 1] + new_line + chunk[line_start + 1 :], True
    return chunk[:close_paren] + "\n" + new_line.rstrip("\n") + chunk[close_paren:], True


def _append_when_to_case(chunk: str, case_pos: int, when_val: str, then_val: str, comment: str = "") -> str:
    """在从 case_pos 开始的 `CASE ... END` 块末尾 `END` 之前安全追加 `WHEN 'A' THEN 'B'`。"""
    # 扫描匹配的 END（考虑嵌套 CASE，跳过字符串与注释）
    n = len(chunk)
    i = case_pos
    depth = 0
    in_sq = False
    end_pos = -1
    while i < n:
        ch = chunk[i]
        nxt = chunk[i + 1] if i + 1 < n else ""
        if in_sq:
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            nl = chunk.find("\n", i + 2)
            i = n if nl < 0 else nl + 1
            continue
        if ch == "/" and nxt == "*":
            ec = chunk.find("*/", i + 2)
            i = n if ec < 0 else ec + 2
            continue
        if ch == "'":
            in_sq = True
            i += 1
            continue
        if ch.isalpha() or ch == "_":
            j = i
            while j < n and (chunk[j].isalnum() or chunk[j] == "_"):
                j += 1
            word = chunk[i:j].upper()
            if word == "CASE":
                depth += 1
            elif word == "END":
                depth -= 1
                if depth == 0:
                    end_pos = i
                    break
            i = j
            continue
        i += 1
    if end_pos < 0:
        raise ValueError("未能定位引擎脚本中 CASE ... END 块的结束位置")

    body = chunk[case_pos:end_pos]
    indent = "         "
    for ln in reversed(body.splitlines()):
        stripped = ln.lstrip()
        if re.match(r"WHEN\s+'", stripped, re.I):
            indent = ln[: len(ln) - len(stripped)]
            break
    cmt_tail = f"  -- {comment}" if comment else ""
    new_line = f"{indent}WHEN '{when_val}' THEN '{then_val}'{cmt_tail}\n"
    line_start = chunk.rfind("\n", case_pos, end_pos)
    if line_start >= 0 and not chunk[line_start + 1 : end_pos].strip():
        return chunk[: line_start + 1] + new_line + chunk[line_start + 1 :]
    return chunk[:end_pos] + "\n" + new_line + chunk[end_pos:]


def _patch_generic_engine_sql(
    proc_name: str,
    sql_text: str,
    source_metric: str,
    target_metric: str,
    target_name: str,
) -> tuple[str, list[str]]:
    """无侵入式向通用衍生批引擎 SQL 注入一条 `source_metric -> target_metric` 映射。"""
    pn = proc_name.strip().upper()
    if pn not in _ENGINE_CATALOG:
        raise ValueError(f"不支持的通用衍生批引擎: {proc_name}")
    src = (source_metric or "").strip().upper()
    tgt = (target_metric or "").strip().upper()
    tname = (target_name or tgt).strip().replace("'", "''")
    if not _METRIC_CODE_RE.fullmatch(src):
        raise ValueError(f"源指标编码格式不规范: {source_metric}（示例：FC-CRD-02-0001-B）")
    if not _METRIC_CODE_RE.fullmatch(tgt):
        raise ValueError(f"目标衍生指标编码格式不规范: {target_metric}（示例：FC-CRD-02-0099-C）")
    if src == tgt:
        raise ValueError("源指标与目标衍生指标编码不能相同")

    parsed_old = parse_metric_sql(sql_text, proc_name=pn)
    existing_map = parsed_old.get("engine_mappings") or {}
    if tgt in existing_map:
        raise ValueError(f"目标指标 {tgt} 已挂接在引擎 {pn} 中（上游源指标 {existing_map[tgt]}），无需重复挂接")

    meta = _ENGINE_CATALOG[pn]
    changes: list[str] = []

    # 1) 切分第一条 DELETE 语句与第一条 INSERT 语句（不动第二个特殊多维分支）
    del_m = re.search(r"\bDELETE\s+FROM\b", sql_text, re.I)
    if not del_m:
        raise ValueError(f"引擎 {pn} 缺少 DELETE 幂等语句，禁止自动改写")
    del_end = _scan_stmt_end(sql_text, del_m.start())
    del_chunk = sql_text[del_m.start() : del_end]

    in_del_m = re.search(r"\bMETRIC_CODE\s+IN\s*\(", del_chunk, re.I)
    if not in_del_m:
        raise ValueError(f"引擎 {pn} 的 DELETE 语句中未找到 METRIC_CODE IN (...) 列表")
    op_del = in_del_m.end() - 1
    cp_del = _scan_matching_paren(del_chunk, op_del)
    if cp_del < 0:
        raise ValueError(f"引擎 {pn} 的 DELETE IN (...) 括号不匹配")
    new_del_chunk, added_del = _append_code_to_in_list(del_chunk, op_del, cp_del, tgt, comment=tname)
    if added_del:
        changes.append(f"DELETE 幂等清单新增目标指标 '{tgt}'")

    # 先替换 DELETE 段
    work_sql = sql_text[: del_m.start()] + new_del_chunk + sql_text[del_end:]

    # 2) 定位第一条 INSERT INTO ... ; 语句
    ins_m = re.search(r"\bINSERT\s+INTO\b", work_sql, re.I)
    if not ins_m:
        raise ValueError(f"引擎 {pn} 未找到 INSERT INTO 语句")
    ins_end = _scan_stmt_end(work_sql, ins_m.start())
    ins_chunk = work_sql[ins_m.start() : ins_end]

    # 2a) 在第一条 INSERT 中补齐 CASE 映射（从后向前修补，避免偏移漂移）
    case_matches = list(re.finditer(r"\bCASE\s+(?:[A-Za-z0-9_]+\.)?METRIC_CODE\b", ins_chunk, re.I))
    if not case_matches:
        raise ValueError(f"引擎 {pn} 未找到 CASE [T1.]METRIC_CODE 路由块")
    if meta["has_name_case"] and len(case_matches) >= 2:
        # AVG_DAY 第 2 个 CASE 是 metric_name，第 1 个 CASE 是 metric_code
        ins_chunk = _append_when_to_case(ins_chunk, case_matches[1].start(), src, tname)
        changes.append(f"CASE metric_name 新增 WHEN '{src}' THEN '{tname}'")
        ins_chunk = _append_when_to_case(ins_chunk, case_matches[0].start(), src, tgt)
        changes.append(f"CASE metric_code 新增 WHEN '{src}' THEN '{tgt}'")
    else:
        ins_chunk = _append_when_to_case(ins_chunk, case_matches[0].start(), src, tgt, comment=tname)
        changes.append(f"CASE METRIC_CODE 新增 WHEN '{src}' THEN '{tgt}'")

    # 2b) 在第一条 INSERT 中找到所有 metric_code IN (...)（AVG_DAY 1 处；YoY/MoM 的 T1/T2 共 2 处）
    in_matches = list(re.finditer(r"\bMETRIC_CODE\s+IN\s*\(", ins_chunk, re.I))
    if not in_matches:
        raise ValueError(f"引擎 {pn} 的 INSERT 语句中未找到上游 metric_code IN (...) 过滤条件")
    added_in_cnt = 0
    for im in reversed(in_matches):
        op = im.end() - 1
        cp = _scan_matching_paren(ins_chunk, op)
        if cp < 0:
            raise ValueError(f"引擎 {pn} 的上游 metric_code IN (...) 括号不匹配")
        ins_chunk, added_one = _append_code_to_in_list(ins_chunk, op, cp, src)
        if added_one:
            added_in_cnt += 1
    if added_in_cnt:
        changes.append(f"上游源指标过滤 IN (...) 共 {added_in_cnt} 处追加 '{src}'")
    else:
        changes.append(f"上游源指标 '{src}' 已存在于过滤清单中（复用既有取数）")

    new_sql = work_sql[: ins_m.start()] + ins_chunk + work_sql[ins_end:]

    # 3) 自检：括号平衡 + 解析器回读验证映射生效
    stripped_new = _strip_sql_comments(new_sql)
    no_str_new = re.sub(r"'(?:''|[^'])*'", "''", stripped_new)
    bal = 0
    for ch in no_str_new:
        if ch == "(":
            bal += 1
        elif ch == ")":
            bal -= 1
            if bal < 0:
                break
    if bal != 0:
        raise ValueError("自动补丁后 SQL 括号校验未通过，已中止操作")
    parsed_new = parse_metric_sql(new_sql, proc_name=pn)
    if parsed_new.get("engine_mappings", {}).get(tgt) != src:
        raise ValueError("补丁自检未确认新映射生效，请检查引擎 SQL 格式")

    return new_sql, changes


def list_generic_engines() -> dict[str, Any]:
    """列出全部通用衍生批处理引擎（AVG_DAY / TPNT_YOY / TPNT_MOM / YTD_TOT_YOY / ST_*）及已挂接清单。"""
    ensure_scripts_loaded()
    snap = metric_info._get_snapshot(refresh=False)
    by_code = snap["by_code"]
    local_meta = {
        str(r["metric_code"]).upper(): dict(r)
        for r in gov_store.query_all(
            "SELECT metric_code, metric_name, lvl1_type, lvl2_type, lvl3_type, source_table, valid_dim FROM meta_metrics"
        )
    }

    def _name_of(code: str) -> str:
        cu = code.upper()
        if cu in by_code and by_code[cu].get("metric_name"):
            return str(by_code[cu]["metric_name"])
        if cu in local_meta and local_meta[cu].get("metric_name"):
            return str(local_meta[cu]["metric_name"])
        return cu

    rows_by_proc = {
        str(r["proc_name"]).upper(): dict(r)
        for r in gov_store.query_all(
            "SELECT * FROM metric_logic_scripts WHERE UPPER(proc_name) IN (%s)"
            % ",".join("?" for _ in _ENGINE_CATALOG),
            tuple(_ENGINE_CATALOG.keys()),
        )
    }

    engines: list[dict[str, Any]] = []
    for proc_name, meta in _ENGINE_CATALOG.items():
        r = rows_by_proc.get(proc_name)
        parsed = json.loads(r["parsed_json"] or "{}") if r else {}
        lint = json.loads(r["lint_json"] or "{}") if r else {"score": 0, "p0": 0, "p1": 0, "p2": 0, "passed": False}
        emp = parsed.get("engine_mappings") or {}
        mappings = [
            {
                "target_code": tgt,
                "target_name": _name_of(tgt),
                "source_code": src,
                "source_name": _name_of(src),
            }
            for tgt, src in sorted(emp.items())
        ]
        engines.append({
            "proc_name": proc_name,
            "proc_code": r["proc_code"] if r else "",
            "task_code": r["task_code"] if r else "",
            "release_state": int(r["release_state"]) if r else 0,
            "available": r is not None,
            "label": meta["label"],
            "kind": meta["kind"],
            "target_table": meta["target_table"],
            "dim_mode": meta["dim_mode"],
            "formula": meta["formula"],
            "description": meta["description"],
            "suffix_hint": meta["suffix_hint"],
            "mapped_count": len(mappings),
            "mappings": mappings,
            "lint_score": int(lint.get("score") or 0),
            "lint_passed": bool(lint.get("passed", True)),
            "schedules": json.loads(r["schedules_json"] or "[]") if r else [],
            "last_run": json.loads(r["last_run_json"] or "{}") if r else {},
            "updated_at": r["updated_at"] if r else "",
        })

    # 候选上游源指标（以现行 -B 原子指标为主，支持按目标表筛选）
    candidates: list[dict[str, str]] = []
    seen_c: set[str] = set()
    for code, row in sorted(by_code.items()):
        if code in seen_c:
            continue
        if not code.endswith("-B") and not code.endswith("-C"):
            continue
        seen_c.add(code)
        candidates.append({
            "metric_code": code,
            "metric_name": str(row.get("metric_name") or code),
            "domain": str(row.get("lvl1_type") or row.get("lvl2_type") or ""),
            "target_table": gov_store.infer_metric_val_table(code),
            "valid_dim": str(row.get("valid_dim") or ""),
        })

    return {
        "engines": engines,
        "adms_bridge": check_adms_bridge(),
        "candidate_sources": candidates[:400],
    }


def preview_engine_attach(
    engine_proc: str,
    source_metric: str,
    target_metric: str,
    target_name: str = "",
) -> dict[str, Any]:
    """预览向通用衍生批引擎挂接衍生指标的 SQL Diff、14 项规范体检与待登记口径预览（纯只读）。"""
    ensure_scripts_loaded()
    pn = (engine_proc or "").strip().upper()
    if pn not in _ENGINE_CATALOG:
        raise ValueError(f"未找到通用衍生批引擎: {engine_proc}")
    row = gov_store.query_one("SELECT * FROM metric_logic_scripts WHERE UPPER(proc_name)=?", (pn,))
    if not row:
        raise KeyError(f"本地脚本库中暂无引擎脚本: {pn}")

    src = (source_metric or "").strip().upper()
    tgt = (target_metric or "").strip().upper()
    snap = metric_info._get_snapshot(refresh=False)
    by_code = snap["by_code"]
    src_info = by_code.get(src) or gov_store.query_one("SELECT * FROM meta_metrics WHERE UPPER(metric_code)=?", (src,)) or {}
    tgt_info = by_code.get(tgt) or gov_store.query_one("SELECT * FROM meta_metrics WHERE UPPER(metric_code)=?", (tgt,)) or {}
    meta = _ENGINE_CATALOG[pn]

    src_name = str(src_info.get("metric_name") or src)
    eff_tgt_name = (target_name or "").strip() or str(tgt_info.get("metric_name") or "") or f"{src_name}{meta['suffix_hint']}"

    old_sql = str(row.get("sql_text") or "")
    new_sql, changes = _patch_generic_engine_sql(pn, old_sql, src, tgt, eff_tgt_name)
    parsed_new = parse_metric_sql(new_sql, proc_name=pn)
    lint = lint_metric_sql(
        new_sql,
        proc_name=pn,
        parsed=parsed_new,
        task_meta={"task_group_id": row.get("task_group_id"), "worker_group_id": row.get("worker_group_id")},
    )
    diff_lines = list(difflib.unified_diff(
        old_sql.splitlines(),
        new_sql.splitlines(),
        fromfile=f"{pn} (现网)",
        tofile=f"{pn} (挂接 {tgt} 后)",
        lineterm="",
        n=2,
    ))
    suggested_valid_dim = (
        str(src_info.get("valid_dim") or "")
        if meta["kind"] == "AVG_DAY"
        else ("LOAN_BIZ_CLASS" if meta["kind"] == "YTD_YOY" else "")
    )
    return {
        "engine_proc": pn,
        "engine_label": meta["label"],
        "engine_kind": meta["kind"],
        "target_table": meta["target_table"],
        "source_metric": src,
        "source_name": src_name,
        "target_metric": tgt,
        "target_name": eff_tgt_name,
        "target_exists_in_info": bool(tgt_info),
        "changes": changes,
        "diff_text": "\n".join(diff_lines),
        "new_sql": new_sql,
        "lint": lint,
        "mapped_count_before": len((json.loads(row["parsed_json"] or "{}")).get("engine_mappings") or {}),
        "mapped_count_after": len(parsed_new.get("engine_mappings") or {}),
        "suggested_spec": {
            "metric_code": tgt,
            "metric_name": eff_tgt_name,
            "lvl1_type": str(tgt_info.get("lvl1_type") or src_info.get("lvl1_type") or ""),
            "lvl2_type": str(tgt_info.get("lvl2_type") or src_info.get("lvl2_type") or ""),
            "lvl3_type": str(tgt_info.get("lvl3_type") or src_info.get("lvl3_type") or ""),
            "metric_unit": "%" if meta["kind"] in ("YOY", "MOM", "YTD_YOY") else str(src_info.get("metric_unit") or ""),
            "metric_freq": str(tgt_info.get("metric_freq") or src_info.get("metric_freq") or "日"),
            "source_table": meta["target_table"],
            "source_metric": src,
            "valid_dim": suggested_valid_dim,
            "metric_exp": f"经 {pn} ({meta['label']}) 基于 {src}({src_name}) 衍生计算：{meta['formula']}",
        },
    }


def apply_engine_attach(
    engine_proc: str,
    source_metric: str,
    target_metric: str,
    target_name: str = "",
    allow_update_online: bool = True,
    register_metric_info: bool = True,
    write_live_gbase_spec: bool = True,
    operator: str = "platform",
) -> dict[str, Any]:
    """执行通用衍生批引擎一键挂接：14项零P0校验 → ADMS 原子推调度 → 本地脚本刷新 → 联动口径登记与审计。"""
    prev = preview_engine_attach(engine_proc, source_metric, target_metric, target_name=target_name)
    if not prev["lint"]["passed"]:
        raise ValueError(
            "补丁后引擎 SQL 存在 P0 阻断红线，已禁止推送："
            + "; ".join(i["title"] for i in prev["lint"]["issues"] if i["sev"] == "P0")
        )

    pn = prev["engine_proc"]
    tgt = prev["target_metric"]
    src = prev["source_metric"]
    new_sql = prev["new_sql"]
    target_table = prev["target_table"]

    push_res = _adms_http(
        "POST",
        "/api/dsmp/push",
        {
            "workflow_name": pn,
            "sql_text": new_sql,
            "target_table": target_table,
            "description": f"[metricquery 通用衍生引擎挂接] {src} -> {tgt} by {operator}",
            "operator": operator,
            "allow_update_online": bool(allow_update_online),
        },
        timeout=30,
    )

    now = _now()
    parsed_new = parse_metric_sql(new_sql, proc_name=pn)
    lint_new = prev["lint"]
    gov_store.execute_write(
        """UPDATE metric_logic_scripts
           SET sql_text=?, parsed_json=?, lint_json=?, lint_score=?, sync_source='published', updated_at=?
         WHERE UPPER(proc_name)=?""",
        (
            new_sql,
            json.dumps(parsed_new, ensure_ascii=False),
            json.dumps(lint_new, ensure_ascii=False),
            int(lint_new["score"]),
            now,
            pn,
        ),
    )

    # 联动更新/登记指标口径元数据（口径即逻辑，逻辑即口径）
    spec_sync: dict[str, Any] = {"registered": False}
    if register_metric_info:
        sp = prev["suggested_spec"]
        if prev["target_exists_in_info"]:
            try:
                spec_sync = sync_logic_to_spec(
                    tgt,
                    overrides={"source_table": sp["source_table"], "source_metric": sp["source_metric"], "valid_dim": sp["valid_dim"]},
                    write_live_gbase=write_live_gbase_spec,
                    operator=operator,
                )
                spec_sync["registered"] = True
            except Exception as exc:
                spec_sync = {"registered": False, "error": str(exc)}
        else:
            # 本地 meta_metrics 新建元数据登记（并可选写入生产 dws_metric_info 仅在不存在时）
            today_str = datetime.now().strftime("%Y-%m-%d")
            gov_store.execute_write(
                """INSERT INTO meta_metrics (
                    metric_code, metric_name, lvl1_type, lvl2_type, lvl3_type,
                    metric_unit, metric_freq, metric_type, source_table, source_metric, metric_desc,
                    metric_exp, valid_dim, is_achieve, is_del, start_dt, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(metric_code) DO UPDATE SET
                    metric_name=excluded.metric_name,
                    source_table=excluded.source_table,
                    source_metric=excluded.source_metric,
                    valid_dim=excluded.valid_dim,
                    metric_exp=excluded.metric_exp,
                    updated_at=excluded.updated_at""",
                (
                    tgt, sp["metric_name"], sp["lvl1_type"], sp["lvl2_type"], sp["lvl3_type"],
                    sp["metric_unit"], sp["metric_freq"], "衍生指标", sp["source_table"], sp["source_metric"],
                    sp["metric_exp"], sp["metric_exp"], sp["valid_dim"], "1", "0", today_str, now,
                ),
            )
            spec_sync = {"registered": True, "local_created": True, "gbase_written": False}
            if write_live_gbase_spec:
                try:
                    exists_gb = db.fetch_all("SELECT COUNT(*) FROM dws.dws_metric_info WHERE metric_code = ?", (tgt,))
                    if not exists_gb or int(exists_gb[0][0] or 0) == 0:
                        db.execute(
                            "INSERT INTO dws.dws_metric_info "
                            "(metric_code, metric_name, lvl1_type, lvl2_type, lvl3_type, metric_unit, metric_freq, "
                            "metric_type, source_table, source_metric, metric_desc, metric_exp, valid_dim, is_achieve, is_del, start_dt) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, '衍生指标', ?, ?, ?, ?, ?, '1', '0', ?)",
                            (
                                tgt, sp["metric_name"], sp["lvl1_type"], sp["lvl2_type"], sp["lvl3_type"],
                                sp["metric_unit"], sp["metric_freq"], sp["source_table"], sp["source_metric"],
                                sp["metric_exp"], sp["metric_exp"], sp["valid_dim"], today_str,
                            ),
                        )
                        metric_info._get_snapshot(refresh=True)
                        spec_sync["gbase_written"] = True
                except Exception as exc:
                    spec_sync["gbase_note"] = f"本地已登记；生产 dws_metric_info 写入跳过（{exc}）"

    summary = f"通用引擎 {pn} 挂接 {src} -> {tgt} ({prev['target_name']})，DSMP v{push_res.get('task_version')}"
    gov_store.execute_write(
        """INSERT INTO metric_sync_audit (
            created_at, metric_code, direction, target_system, operator, parity_passed,
            before_json, after_json, diff_summary, status
        ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            now, tgt, "engine_attach", "dsmp_via_adms", operator, 1,
            json.dumps({"engine": pn, "source_metric": src}, ensure_ascii=False),
            json.dumps({"push": push_res, "changes": prev["changes"], "spec_sync": spec_sync}, ensure_ascii=False),
            summary, "success",
        ),
    )
    return {
        "ok": True,
        "engine_proc": pn,
        "source_metric": src,
        "target_metric": tgt,
        "target_name": prev["target_name"],
        "changes": prev["changes"],
        "diff_text": prev["diff_text"],
        "dsmp_push": push_res,
        "lint": lint_new,
        "spec_sync": spec_sync,
    }
