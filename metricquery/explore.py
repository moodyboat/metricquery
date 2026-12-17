# -*- coding: utf-8 -*-
"""明细拖拽自助分析引擎(面向生产 GBase 8a DWD/ADS/DIM/REC/RS/ODS 等任意业务表)。

设计原则:
1. 100% 实时只读查询 + 严防 SQL 注入:
   - schema 严格限定白名单 ALLOWED_SCHEMAS;
   - table 与所有列(select / group_by / metrics / filters / date_col / order_by)均须精确命中
     实时 information_schema.columns 返回的真实表与真实列集合;
   - 所有操作符严格白名单,所有筛选值全部 `?` 参数化;
   - 自动过滤密码/密钥类敏感列。
2. 零门槛 BI 拖拽体验:
   - 自动将字段分为「日期时间」「维度属性」「数值度量」三类,并融合数据标准底座补全中文名与 DM* 码表;
   - 明细模式:自由拖拽选列 + 筛选 + 排序 + 分页 + 码值释义翻译 + CSV 导出;
   - 汇总模式:拖入 1~2 个分组维度 + 1~6 个度量聚合(SUM/AVG/MAX/MIN/COUNT) + SQL GROUP BY 下推 + ECharts 可视化。
3. 千万级明细表安全护栏:
   - 自动探测表日期/批次列(ETL_DATE / DATA_DT 等)并提供默认安全 LIMIT(明细 <= 5000, 分组 <= 2000);
   - 遵守 GBase 8a 方言红线(无标量子查询、占位符统一 `?`)。
"""
from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass, field
from typing import Any, Optional

from . import db, governance

logger = logging.getLogger(__name__)

ALLOWED_SCHEMAS = frozenset({
    "dwd", "ads", "dim", "rec", "dws", "rs_dwd", "rs_app", "ods", "mig",
})
AGG_FUNCS = frozenset({"SUM", "AVG", "MAX", "MIN", "COUNT"})
FILTER_OPS = frozenset({
    "eq", "neq", "like", "gt", "gte", "lt", "lte", "between", "in", "is_null", "not_null",
})

MAX_DETAIL_LIMIT = 5000
DEFAULT_DETAIL_LIMIT = 200
MAX_GROUP_LIMIT = 2000
MAX_GROUP_COLS = 2
MAX_METRICS = 6
MAX_SELECT_COLS = 30

_NUM_TYPES = ("decimal", "numeric", "int", "bigint", "smallint", "tinyint", "double", "float")
_DATE_TYPES = ("date", "datetime", "timestamp")
_DATE_NAME_HINTS = (
    "data_dt", "etl_date", "biz_date", "trad_date", "tran_date", "tx_date",
    "open_date", "due_dt", "start_dt", "end_dt", "acct_dt", "report_date", "stat_dt",
)
_MEASURE_NAME_EXCLUDE = (
    "_id", "_no", "_code", "_cd", "_flag", "_type", "_sts", "_status", "_lvl",
    "_year", "_yr", "_seq", "ordinal", "version", "uscc", "acct_no", "cust_no",
)


def classify_column_role(name: str, col_type: str, has_code_set: bool = False) -> str:
    """将物理字段智能分类为 date / measure / dimension(纯函数,可单测)。"""
    nl = name.strip().lower()
    tl = (col_type or "").strip().lower().split("(")[0].strip()

    if tl in _DATE_TYPES or nl in _DATE_NAME_HINTS or nl.endswith(("_dt", "_date")):
        return "date"
    if has_code_set:
        return "dimension"
    if any(tl.startswith(nt) for nt in _NUM_TYPES):
        if any(nl.endswith(ex) or nl == ex.lstrip("_") for ex in _MEASURE_NAME_EXCLUDE):
            return "dimension"
        return "measure"
    return "dimension"


def pick_default_date_col(columns: list[dict[str, Any]]) -> Optional[str]:
    """按优先序为业务表选择主日期/批次筛选列(优先 DATA_DT / ETL_DATE)。"""
    by_lower = {c["name"].lower(): c["name"] for c in columns}
    for pref in ("data_dt", "etl_date", "trad_date", "tran_date", "biz_date", "stat_dt", "acct_dt"):
        if pref in by_lower:
            return by_lower[pref]
    for c in columns:
        if c.get("role") == "date":
            return c["name"]
    return None


def _q_ident(name: str) -> str:
    if not governance.is_safe_ident(name):
        raise ValueError(f"非法标识符: {name}")
    return f"`{name}`"


def _escape_like(v: str) -> str:
    return v.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@dataclass(frozen=True)
class ExploreQuery:
    schema: str
    table: str
    select_cols: tuple[str, ...] = ()
    group_by: tuple[str, ...] = ()
    metrics: tuple[dict[str, str], ...] = ()  # [{"col": "AMT" | "*", "agg": "SUM" | "COUNT"}]
    filters: tuple[dict[str, Any], ...] = ()  # [{"col": ..., "op": ..., "val": ..., "val2": ...}]
    date_col: Optional[str] = None
    start_dt: Optional[str] = None
    end_dt: Optional[str] = None
    date_compact: Optional[bool] = None
    order_by: Optional[str] = None
    order_dir: str = "DESC"
    limit: int = DEFAULT_DETAIL_LIMIT


def build_explore_sql(
    q: ExploreQuery,
    valid_cols: dict[str, dict[str, Any]],
    finance_scope: Optional[dict] = None,
) -> tuple[str, list[Any], list[dict[str, Any]], str]:
    """纯函数构造明细或汇总查询 SQL(全白名单校验 + `?` 参数化,无标量子查询)。

    valid_cols: {col_name_lower: {"name": actual_col_name, "cn": ..., "type": ..., "role": ...}}
    返回: (sql, params, result_columns_meta, mode['detail' | 'group'])
    """
    sl = q.schema.strip().lower()
    tl = q.table.strip()
    if sl not in ALLOWED_SCHEMAS:
        raise ValueError(f"不支持查询的库: {q.schema}")
    if not governance.is_safe_ident(tl):
        raise ValueError(f"非法表名: {q.table}")
    if not valid_cols:
        raise ValueError(f"未获取到表 {sl}.{tl} 的有效字段元数据")

    def _resolve(col: str) -> dict[str, Any]:
        c = valid_cols.get(col.strip().lower())
        if not c:
            raise ValueError(f"字段不存在或不允许查询: {col}")
        return c

    # 1. WHERE 条件(日期范围 + 动态筛选)
    conds: list[str] = []
    params: list[Any] = []

    if finance_scope:
        from .reconcile import finance_conditions
        if sl != "dwd" or tl.lower() != finance_scope["table"]:
            raise ValueError("对账规则的财务来源与当前表不一致")
        condition, values = finance_conditions(finance_scope)
        conds.append(condition)
        params.extend(values)
    elif q.date_col and (q.start_dt or q.end_dt):
        if q.start_dt and q.end_dt and q.start_dt.replace("-", "") > q.end_dt.replace("-", ""):
            raise ValueError("开始日期不能晚于结束日期")
        dc = _resolve(q.date_col)
        dc_sql = _q_ident(dc["name"])
        # 优先采用表实测格式(date_compact); 未提供时对 varchar 类型 ETL_DATE 默认 compact
        if q.date_compact is not None:
            is_compact = bool(q.date_compact)
        else:
            is_compact = dc["name"].lower() == "etl_date" and "varchar" in dc.get("type", "").lower()
        def _norm_dt(s: str) -> str:
            t = s.strip()
            if is_compact and len(t) == 10 and t[4] == "-" and t[7] == "-":
                return t.replace("-", "")
            return t
        if q.start_dt:
            conds.append(f"{dc_sql} >= ?")
            params.append(_norm_dt(q.start_dt))
        if q.end_dt:
            conds.append(f"{dc_sql} <= ?")
            params.append(_norm_dt(q.end_dt))

    for flt in q.filters:
        col_raw = str(flt.get("col") or "").strip()
        op = str(flt.get("op") or "eq").strip().lower()
        val = flt.get("val")
        val2 = flt.get("val2")
        if not col_raw or op not in FILTER_OPS:
            continue
        cm = _resolve(col_raw)
        csql = _q_ident(cm["name"])

        if op == "is_null":
            conds.append(f"({csql} IS NULL OR {csql} = '')")
        elif op == "not_null":
            conds.append(f"({csql} IS NOT NULL AND {csql} != '')")
        elif op == "eq" and val not in (None, ""):
            conds.append(f"{csql} = ?")
            params.append(str(val).strip())
        elif op == "neq" and val not in (None, ""):
            conds.append(f"{csql} != ?")
            params.append(str(val).strip())
        elif op == "like" and val not in (None, ""):
            conds.append(f"{csql} LIKE ?")
            params.append(f"%{_escape_like(str(val).strip())}%")
        elif op in ("gt", "gte", "lt", "lte") and val not in (None, ""):
            sym = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[op]
            conds.append(f"{csql} {sym} ?")
            params.append(str(val).strip())
        elif op == "between":
            if val not in (None, ""):
                conds.append(f"{csql} >= ?")
                params.append(str(val).strip())
            if val2 not in (None, ""):
                conds.append(f"{csql} <= ?")
                params.append(str(val2).strip())
        elif op == "in" and val not in (None, ""):
            parts = [x.strip() for x in (val if isinstance(val, list) else str(val).split(",")) if str(x).strip()]
            parts = parts[:50]
            if parts:
                conds.append(f"{csql} IN (" + ", ".join("?" * len(parts)) + ")")
                params.extend(parts)

    where_sql = (" WHERE " + " AND ".join(conds)) if conds else ""
    tbl_sql = f"{_q_ident(sl)}.{_q_ident(tl)}"

    # 2. 模式判断: 分组聚合模式 vs 原始明细模式
    groups = [_resolve(g) for g in q.group_by[:MAX_GROUP_COLS] if str(g).strip()]
    metrics_spec = list(q.metrics[:MAX_METRICS])
    is_group_mode = bool(groups or metrics_spec)

    if is_group_mode:
        if not metrics_spec:
            metrics_spec = [{"col": "*", "agg": "COUNT"}]
        sel_exprs: list[str] = []
        out_cols: list[dict[str, Any]] = []
        group_exprs: list[str] = []

        for idx, g in enumerate(groups):
            g_sql = _q_ident(g["name"])
            sel_exprs.append(f"{g_sql} AS `g{idx}`")
            group_exprs.append(g_sql)
            out_cols.append({
                "key": g["name"],
                "cn": g.get("cn") or g["name"],
                "role": "group",
                "code_set": g.get("code_set", ""),
            })

        for idx, ms in enumerate(metrics_spec):
            agg = str(ms.get("agg") or "SUM").upper()
            if agg not in AGG_FUNCS:
                agg = "SUM"
            mcol = str(ms.get("col") or "*").strip()
            if mcol == "*" or agg == "COUNT" and mcol in ("", "*"):
                sel_exprs.append(f"COUNT(*) AS `m{idx}`")
                out_cols.append({"key": "row_count", "cn": "记录数 (COUNT)", "role": "metric", "agg": "COUNT"})
            else:
                mc = _resolve(mcol)
                sel_exprs.append(f"{agg}({_q_ident(mc['name'])}) AS `m{idx}`")
                out_cols.append({
                    "key": f"{agg.lower()}_{mc['name']}",
                    "col": mc["name"],
                    "cn": f"{mc.get('cn') or mc['name']} ({agg})",
                    "role": "metric",
                    "agg": agg,
                })

        # 分组模式附带记录数方便核对
        if not any(c.get("key") == "row_count" for c in out_cols):
            sel_exprs.append("COUNT(*) AS `_cnt`")
            out_cols.append({"key": "_cnt", "cn": "明细行数", "role": "count"})

        gb_sql = (" GROUP BY " + ", ".join(group_exprs)) if group_exprs else ""
        # 排序:若首位分组是日期则按日期升序,否则按首个度量降序
        if groups and groups[0].get("role") == "date":
            ord_sql = " ORDER BY `g0` ASC"
        else:
            ord_sql = " ORDER BY `m0` DESC"
        lim = max(1, min(int(q.limit or MAX_GROUP_LIMIT), MAX_GROUP_LIMIT))
        sql = f"SELECT {', '.join(sel_exprs)} FROM {tbl_sql}{where_sql}{gb_sql}{ord_sql} LIMIT {lim}"
        return sql, params, out_cols, "group"

    # 明细模式
    chosen: list[dict[str, Any]] = []
    seen_c: set[str] = set()
    for sc in q.select_cols[:MAX_SELECT_COLS]:
        if not str(sc).strip():
            continue
        cm = _resolve(sc)
        if cm["name"].lower() not in seen_c:
            seen_c.add(cm["name"].lower())
            chosen.append(cm)
    if not chosen:
        chosen = list(valid_cols.values())[:18]

    sel_sql = ", ".join(_q_ident(c["name"]) for c in chosen)
    out_cols = [
        {
            "key": c["name"],
            "cn": c.get("cn") or c["name"],
            "type": c.get("type", ""),
            "role": c.get("role", "dimension"),
            "code_set": c.get("code_set", ""),
        }
        for c in chosen
    ]

    ord_sql = ""
    if q.order_by and q.order_by.strip().lower() in valid_cols:
        oc = valid_cols[q.order_by.strip().lower()]
        odir = "ASC" if str(q.order_dir or "").upper() == "ASC" else "DESC"
        ord_sql = f" ORDER BY {_q_ident(oc['name'])} {odir}"
    elif q.date_col and q.date_col.strip().lower() in valid_cols:
        oc = valid_cols[q.date_col.strip().lower()]
        ord_sql = f" ORDER BY {_q_ident(oc['name'])} DESC"

    lim = max(1, min(int(q.limit or DEFAULT_DETAIL_LIMIT), MAX_DETAIL_LIMIT))
    sql = f"SELECT {sel_sql} FROM {tbl_sql}{where_sql}{ord_sql} LIMIT {lim}"
    return sql, params, out_cols, "detail"


def display_sql(sql: str, params: list[Any]) -> str:
    out = sql
    for v in params:
        s = str(v).replace("'", "''")
        out = out.replace("?", f"'{s}'", 1)
    return out


# --------------------------------------------------------------- 运行时探索服务
def list_explorable_tables(layer: str = "all", kw: str = "", include_temp: bool = False) -> dict[str, Any]:
    """返回当前连通 GBase 8a 上可供明细自助分析的真实表清单(优先排序核心业务层)。"""
    res = governance.search_tables(
        layer=layer,
        kw=kw,
        include_temp=include_temp,
        only_live=True,
        page=1,
        page_size=200,
    )
    items = [t for t in res["items"] if t["schema"] in ALLOWED_SCHEMAS]
    # 统计当前实时可查分层计数
    live_map, live_ok = governance.get_live_tables()
    layer_cnt: dict[str, int] = {}
    for v in live_map.values():
        s = v["schema"]
        if s != "stg" and s in ALLOWED_SCHEMAS:
            tl = v["table"].lower()
            if not include_temp and any(tok in tl for tok in ("_bak", "_bk", "_tmp", "_temp", "_prev")):
                continue
            layer_cnt[s] = layer_cnt.get(s, 0) + 1
    return {
        "live_connected": live_ok,
        "total": len(items),
        "layer_counts": layer_cnt,
        "items": items,
    }


def get_table_schema(schema: str, table: str) -> dict[str, Any]:
    """获取表全部可拖拽字段(分 date/dimension/measure 角色)及默认日期范围。"""
    sl = schema.strip().lower()
    tl = table.strip()
    if sl not in ALLOWED_SCHEMAS or not governance.is_safe_ident(tl):
        raise ValueError(f"不支持探索该库表: {schema}.{table}")

    detail = governance.get_table_detail(sl, tl)
    cols_raw = [c for c in detail["columns"] if not governance.is_sensitive_col(c["name"])]
    if not cols_raw:
        raise ValueError(f"未获取到表 {sl}.{tl} 的列定义")

    cols: list[dict[str, Any]] = []
    for c in cols_raw:
        role = classify_column_role(c["name"], c.get("type", ""), has_code_set=bool(c.get("code_set")))
        cols.append({**c, "role": role})

    def_dt_col = pick_default_date_col(cols)
    dt_range: dict[str, Any] = {"min_dt": None, "max_dt": None, "date_compact": False}
    if def_dt_col and detail["table"].get("in_live"):
        try:
            r = db.fetch_all(
                f"SELECT MIN({_q_ident(def_dt_col)}), MAX({_q_ident(def_dt_col)}) "
                f"FROM {_q_ident(sl)}.{_q_ident(detail['table']['table'])}"
            )
            if r and r[0]:
                raw_min = db.norm_cell(r[0][0])
                raw_max = db.norm_cell(r[0][1])
                sample_raw = str(raw_max or raw_min or "").strip()
                dt_range["date_compact"] = bool(len(sample_raw) == 8 and sample_raw.isdigit())
                dt_range["min_dt"] = _fmt_date_str(raw_min)
                dt_range["max_dt"] = _fmt_date_str(raw_max)
        except Exception as exc:
            logger.debug("探测表日期边界跳过 %s.%s: %s", sl, tl, exc)

    return {
        "table": detail["table"],
        "columns": cols,
        "default_date_col": def_dt_col,
        "min_dt": dt_range["min_dt"],
        "max_dt": dt_range["max_dt"],
        "date_compact": dt_range["date_compact"],
    }


def _fmt_date_str(val: Any) -> Optional[str]:
    if val is None:
        return None
    s = str(val).strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return s or None


def get_column_values(schema: str, table: str, col: str) -> list[dict[str, Any]]:
    """拉取字段候选值(融合标准码表释义 + 实时库抽样)。"""
    sl = schema.strip().lower()
    tl = table.strip()
    if sl not in ALLOWED_SCHEMAS or not governance.is_safe_ident(tl):
        raise ValueError("非法的库或表")
    schema_info = get_table_schema(sl, tl)
    cmap = {c["name"].lower(): c for c in schema_info["columns"]}
    cm = cmap.get(col.strip().lower())
    if not cm:
        raise ValueError(f"字段不存在: {col}")

    # 码值释义字典
    label_map: dict[str, str] = {}
    cs_no = (cm.get("code_set") or "").strip().upper()
    if cs_no:
        label_map = governance.get_code_value_map(cs_no, limit=600)

    # 实时抽样前 120 个不重复取值(若表有最新日则限定最新日加速)
    actual_tbl = schema_info["table"]["table"]
    cond = f"{_q_ident(cm['name'])} IS NOT NULL AND {_q_ident(cm['name'])} != ''"
    params: list[Any] = []
    if schema_info.get("default_date_col") and schema_info.get("max_dt"):
        dc = cmap.get(schema_info["default_date_col"].lower())
        if dc:
            max_v = schema_info["max_dt"]
            if schema_info.get("date_compact"):
                max_v = max_v.replace("-", "")
            cond = f"{_q_ident(dc['name'])} = ? AND {cond}"
            params.append(max_v)

    vals: list[str] = []
    try:
        rows = db.fetch_all(
            f"SELECT DISTINCT {_q_ident(cm['name'])} FROM {_q_ident(sl)}.{_q_ident(actual_tbl)} "
            f"WHERE {cond} LIMIT 120",
            params,
        )
        vals = sorted({str(db.norm_cell(r[0])) for r in rows if r and r[0] not in (None, "")})
    except Exception as exc:
        logger.debug("字段值采样回退标准码表: %s", exc)

    if not vals and label_map:
        return [{"code": k, "name": v} for k, v in list(label_map.items())[:120]]
    return [{"code": v, "name": label_map.get(v, "")} for v in vals]


def run_explore(payload: dict[str, Any]) -> dict[str, Any]:
    """执行明细或分组聚合自助查询并返回结构化结果与码值释义。"""
    schema = str(payload.get("schema") or "").strip().lower()
    table = str(payload.get("table") or "").strip()
    if schema not in ALLOWED_SCHEMAS or not governance.is_safe_ident(table):
        raise ValueError(f"不支持查询的库表: {schema}.{table}")

    # 必须基于实时库校验表和列
    live_cols, ok = governance.get_live_columns(schema, table)
    if not ok or not live_cols:
        raise ValueError(f"当前数据源中不存在表 {schema}.{table} 或连接不可用")

    # 融合元数据中文名与码表
    detail = governance.get_table_detail(schema, table)
    meta_by_col = {c["name"].lower(): c for c in detail["columns"]}
    valid_cols: dict[str, dict[str, Any]] = {}
    for lc in live_cols:
        if governance.is_sensitive_col(lc["name"]):
            continue
        mc = meta_by_col.get(lc["name"].lower(), {})
        cs_no = mc.get("code_set", "")
        valid_cols[lc["name"].lower()] = {
            "name": lc["name"],
            "cn": lc["cn"] or mc.get("cn", ""),
            "type": lc["type"],
            "code_set": cs_no,
            "role": classify_column_role(lc["name"], lc["type"], has_code_set=bool(cs_no)),
        }

    q = ExploreQuery(
        schema=schema,
        table=detail["table"]["table"],
        select_cols=tuple(payload.get("select_cols") or ()),
        group_by=tuple(payload.get("group_by") or ()),
        metrics=tuple(payload.get("metrics") or ()),
        filters=tuple(payload.get("filters") or ()),
        date_col=payload.get("date_col") or None,
        start_dt=payload.get("start_dt") or None,
        end_dt=payload.get("end_dt") or None,
        date_compact=payload.get("date_compact") if "date_compact" in payload else None,
        order_by=payload.get("order_by") or None,
        order_dir=str(payload.get("order_dir") or "DESC"),
        limit=int(payload.get("limit") or (MAX_GROUP_LIMIT if (payload.get("group_by") or payload.get("metrics")) else DEFAULT_DETAIL_LIMIT)),
    )
    scope = None
    if payload.get("reconcile"):
        from .reconcile import resolve_finance_context
        scope = resolve_finance_context(payload["reconcile"])
    sql, params, out_cols, mode = build_explore_sql(q, valid_cols, scope)

    t0 = time.time()
    raw = db.fetch_all(sql, params)
    rows = [[db.norm_cell(v) for v in r] for r in raw]
    elapsed_ms = int((time.time() - t0) * 1000)

    # 收集输出列绑定的码值字典(供前端自动呈现中文释义)
    code_labels: dict[str, dict[str, str]] = {}
    for oc in out_cols:
        cs = (oc.get("code_set") or "").strip().upper()
        if cs and cs not in code_labels:
            cmap_vals = governance.get_code_value_map(cs, limit=600)
            if cmap_vals:
                code_labels[cs] = cmap_vals

    return {
        "mode": mode,
        "schema": schema,
        "table": detail["table"]["table"],
        "table_cn": detail["table"].get("cn", ""),
        "columns": out_cols,
        "rows": rows,
        "code_labels": code_labels,
        "sql": display_sql(sql, params),
        "elapsed_ms": elapsed_ms,
        "truncated": len(rows) >= (MAX_GROUP_LIMIT if mode == "group" else q.limit),
    }
