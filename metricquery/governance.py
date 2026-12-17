# -*- coding: utf-8 -*-
"""数据资产目录、数据标准、本体知识、元数据与全链路血缘分析引擎。

架构原则(v2.1.0 动态治理形态):
1. 全部统计指标、目录、标准、本体、血缘均从本地持久化 SQLite 治理库 `data/governance.db`
   动态查询与实时计算,零硬编码文案、零一次性只读 JSON 依赖。
2. 支持随时一键重跑数据库只读采集与重算:
   - 元数据采集(扫描 GBase information_schema 并生成变更审计日志)
   - 标准同步(同步 GBase dim.* 码表与落标映射并动态重算落标率)
   - 血缘重算(从 dws_metric_info / 物理视图 / BI 视图 SQL 自动重算并保留手工血缘)
3. 支持在线配置维护(表/字段业务注释与落标绑定、数据元/值域/码值/口径增删改、
   BI 视图新增并自动解析血缘、本体维护、SQL 解析入图与手工血缘登记)。
4. 严守生产数据库只读红线:绝不写生产 GBase; 所有配置维护仅写入本地 `data/governance.db`。
"""
from __future__ import annotations

import csv
import io
import json
import logging
import re
import threading
import time
from collections import Counter, deque
from typing import Any, Optional

from . import asset_enums, db, dim_codes, gov_store, monitor, xlsx_writer

logger = logging.getLogger(__name__)

ALLOWED_LIVE_SCHEMAS = frozenset(gov_store.ALLOWED_LIVE_SCHEMAS)
_CATALOG_SCHEMA_SQL = (
    "LOWER(schema_name) NOT IN ('stg', 'mig', 'bf', 'tmp') "
    "AND LOWER(schema_name) NOT LIKE 'rs\\_%' ESCAPE '\\'"
)


def is_catalog_excluded_schema(schema: str) -> bool:
    """资产目录默认过滤 STG、MIG、BF(备份库)、TMP 与 RS_* 分层。"""
    sl = (schema or "").strip().lower()
    return sl in ("stg", "mig", "bf", "tmp") or sl.startswith("rs_")
_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_SENSITIVE_COL_TOKENS = ("password", "passwd", "pwd", "secret", "token", "private_key", "app_key")

_load_lock = threading.RLock()
_bundles: dict[str, Any] = {}  # 兼容占位
_indexes: dict[str, Any] = {}

_live_lock = threading.Lock()
_live_tables_cache: tuple[float, dict[str, dict[str, str]]] | None = None
_live_cols_cache: dict[tuple[str, str], tuple[float, list[dict[str, Any]]]] = {}
_live_std_stats_cache: tuple[float, dict[str, Any]] | None = None
_LIVE_TTL = 300.0


def clear_caches() -> None:
    """清空内存缓存(同步重算、配置写入或单测时使用)。"""
    global _live_tables_cache, _live_std_stats_cache
    dim_codes.invalidate()
    with _live_lock:
        _live_tables_cache = None
        _live_cols_cache.clear()
        _live_std_stats_cache = None
    with _load_lock:
        _indexes.clear()
        _bundles.clear()


def _invalidate_lineage_index() -> None:
    with _load_lock:
        _indexes.pop("lineage", None)


def is_safe_ident(name: str) -> bool:
    return bool(name and isinstance(name, str) and _IDENT_RE.match(name.strip()))


def is_sensitive_col(name: str) -> bool:
    nl = (name or "").lower()
    return any(tok in nl for tok in _SENSITIVE_COL_TOKENS)


def _node_layer_key(n: dict[str, Any]) -> str:
    nt = str(n.get("node_type") or "table").lower()
    if nt == "metric":
        return "metric"
    if nt == "bi_view":
        return "bi"
    return str(n.get("schema") or "").lower()


def _safe_json_obj(raw: Any, default: Any) -> Any:
    if isinstance(raw, (dict, list)):
        return raw
    if not raw:
        return default
    try:
        v = json.loads(str(raw))
        return v if isinstance(v, type(default)) else default
    except Exception:
        return default


# --------------------------------------------------------------- 血缘邻接索引(基于 SQLite 动态构建)
def _get_lineage_index() -> dict[str, Any]:
    if "lineage" in _indexes:
        return _indexes["lineage"]
    with _load_lock:
        if "lineage" in _indexes:
            return _indexes["lineage"]
        raw_nodes = gov_store.query_all(
            "SELECT id, schema_name, name, cn, layer_rank, layer_label, node_type, meta_json FROM lineage_nodes"
        )
        raw_edges = gov_store.query_all(
            "SELECT src, tgt, origin, job, col_count, verify, edge_level, detail_json FROM lineage_edges"
        )
        core_all = set(gov_store.CORE_LINEAGE_ALL_LAYERS)
        nodes: dict[str, dict[str, Any]] = {}
        layer_counts: Counter[str] = Counter()
        for r in raw_nodes:
            meta = _safe_json_obj(r.get("meta_json"), {})
            n = {
                "id": r["id"],
                "schema": r["schema_name"],
                "name": r["name"],
                "cn": r["cn"],
                "layer_rank": int(r["layer_rank"]),
                "layer_label": r["layer_label"],
                "node_type": r["node_type"],
                "meta": meta,
            }
            lk = _node_layer_key(n)
            n["layer_key"] = lk
            n["is_core"] = lk in core_all
            nodes[n["id"]] = n
            layer_counts[lk] += 1

        out_edges: dict[str, list[dict[str, Any]]] = {}
        in_edges: dict[str, list[dict[str, Any]]] = {}
        pure_table_edges: list[dict[str, Any]] = []
        metric_edge_count = 0
        for e in raw_edges:
            elvl = e.get("edge_level") or ("metric" if str(e["src"]).startswith("metric.") and str(e["tgt"]).startswith("bi.") else "table")
            detail = _safe_json_obj(e.get("detail_json"), {})
            edge = {
                "src": e["src"],
                "tgt": e["tgt"],
                "origin": e["origin"],
                "job": e["job"],
                "col_count": int(e["col_count"] or 0),
                "verify": e["verify"],
                "edge_level": elvl,
                "detail": detail,
            }
            sn = nodes.get(edge["src"], {})
            tn = nodes.get(edge["tgt"], {})
            is_metric_rel = (
                elvl == "metric"
                or sn.get("node_type") == "metric"
                or tn.get("node_type") == "metric"
            )
            if is_metric_rel:
                metric_edge_count += 1
            else:
                pure_table_edges.append(edge)
            out_edges.setdefault(edge["src"], []).append(edge)
            in_edges.setdefault(edge["tgt"], []).append(edge)

        node_list: list[dict[str, Any]] = []
        for nid, n in nodes.items():
            in_list = in_edges.get(nid, [])
            out_list = out_edges.get(nid, [])
            up_n = len(in_list)
            dn_n = len(out_list)
            tbl_up = sum(
                1 for e in in_list
                if e["edge_level"] != "metric" and nodes.get(e["src"], {}).get("node_type") != "metric"
            )
            tbl_dn = sum(
                1 for e in out_list
                if e["edge_level"] != "metric" and nodes.get(e["tgt"], {}).get("node_type") != "metric"
            )
            m_up = sum(1 for e in in_list if str(e["src"]).startswith("metric."))
            bi_dn = sum(1 for e in out_list if str(e["tgt"]).startswith("bi."))
            node_list.append({
                **n,
                "up_count": up_n,
                "down_count": dn_n,
                "table_up_count": tbl_up,
                "table_down_count": tbl_dn,
                "degree": up_n + dn_n,
                "table_degree": tbl_up + tbl_dn,
                "metric_up_count": m_up,
                "bi_down_count": bi_dn,
                "hub_metric_count": m_up if nid.lower() in gov_store.DWS_METRIC_HUB_TABLES else 0,
            })

        idx = {
            "nodes": nodes,
            "node_list": node_list,
            "out_edges": out_edges,
            "in_edges": in_edges,
            "pure_table_edges": pure_table_edges,
            "edge_count": len(raw_edges),
            "metric_edge_count": metric_edge_count,
            "table_edge_count": len(pure_table_edges),
            "layer_counts": dict(layer_counts),
            "core_node_count": sum(1 for n in nodes.values() if n["is_core"]),
        }
        _indexes["lineage"] = idx
        return idx


# --------------------------------------------------------------- 实时 GBase 只读探测(带缓存与优雅降级)
def get_live_tables(refresh: bool = False) -> tuple[dict[str, dict[str, str]], bool]:
    """探测当前连接 GBase 8a 实例的真实业务库表集合,返回 ({schema.table: {schema,table,type,comment}}, ok)。"""
    global _live_tables_cache
    now = time.time()
    if not refresh:
        with _live_lock:
            if _live_tables_cache and (now - _live_tables_cache[0]) < _LIVE_TTL:
                return _live_tables_cache[1], True
    try:
        schemas = sorted(ALLOWED_LIVE_SCHEMAS)
        ph = ", ".join("?" * len(schemas))
        rows = db.fetch_all(
            f"SELECT table_schema, table_name, table_type, table_comment "
            f"FROM information_schema.tables WHERE table_schema IN ({ph})",
            schemas,
        )
        out: dict[str, dict[str, str]] = {}
        for sch, tn, tt, cmt in rows:
            s = str(sch).lower()
            t = str(tn)
            out[f"{s}.{t.lower()}"] = {
                "schema": s,
                "table": t,
                "type": "VIEW" if "VIEW" in str(tt or "").upper() else "TABLE",
                "comment": str(cmt or ""),
            }
        with _live_lock:
            _live_tables_cache = (now, out)
        return out, True
    except Exception as exc:
        logger.debug("实时表探测跳过(降级治理库): %s", exc)
        return {}, False


def get_live_columns(schema: str, table: str, *, refresh: bool = False) -> tuple[list[dict[str, Any]], bool]:
    """实时查询当前 GBase 单表字段结构(5分钟缓存)。"""
    sl = schema.strip().lower()
    tl = table.strip()
    if sl not in ALLOWED_LIVE_SCHEMAS or not is_safe_ident(tl):
        return [], False
    key = (sl, tl.lower())
    now = time.time()
    with _live_lock:
        hit = _live_cols_cache.get(key)
        if not refresh and hit and (now - hit[0]) < _LIVE_TTL:
            return hit[1], True
    try:
        rows = db.fetch_all(
            "SELECT ordinal_position, column_name, column_type, is_nullable, column_comment "
            "FROM information_schema.columns "
            "WHERE LOWER(table_schema) = ? AND LOWER(table_name) = ? "
            "ORDER BY ordinal_position",
            (sl, tl.lower()),
        )
        cols = [
            {
                "pos": int(str(r[0])) if r[0] is not None else i + 1,
                "name": str(r[1]),
                "type": str(r[2] or ""),
                "nullable": str(r[3] or ""),
                "cn": str(r[4] or ""),
            }
            for i, r in enumerate(rows)
        ]
        if cols:
            with _live_lock:
                _live_cols_cache[key] = (now, cols)
            return cols, True
        return [], False
    except Exception as exc:
        logger.debug("实时列探测跳过 %s.%s: %s", sl, tl, exc)
        return [], False


def _live_standard_counts() -> dict[str, Any]:
    """探测当前 GBase dim.* 标准落表实时行数(容错降级)。"""
    global _live_std_stats_cache
    now = time.time()
    with _live_lock:
        if _live_std_stats_cache and (now - _live_std_stats_cache[0]) < _LIVE_TTL:
            return _live_std_stats_cache[1]
    res: dict[str, Any] = {"live": False}
    targets = [
        ("dw_standard_code", "dim.dim_dw_standard_code"),
        ("code_ods2dw", "dim.dim_code_ods2dw"),
        ("dwd_standard_map", "dim.dim_dwd_standard_map"),
        ("v_dw_code_dict", "dim.v_dw_code_dict"),
    ]
    any_ok = False
    for k, tbl in targets:
        try:
            r = db.fetch_all(f"SELECT COUNT(*) FROM {tbl}")
            res[k] = int(str(r[0][0])) if r and r[0][0] is not None else 0
            any_ok = True
        except Exception:
            res[k] = None
    res["live"] = any_ok
    with _live_lock:
        _live_std_stats_cache = (now, res)
    return res


def get_code_value_map(code_set_no: str, limit: int = 600) -> dict[str, str]:
    """供明细分析等模块查询标准码值释义字典(直接查动态 SQLite)。"""
    no = (code_set_no or "").strip().upper()
    if not no:
        return {}
    rows = gov_store.query_all(
        "SELECT code, label FROM std_code_values WHERE code_set = ? LIMIT ?",
        (no, limit),
    )
    return {str(r["code"]): str(r["label"]) for r in rows}


def _row_to_table_dict(r: dict[str, Any]) -> dict[str, Any]:
    cn = r.get("custom_cn") or r.get("db_comment") or ""
    return {
        "id": r["id"],
        "schema": r["schema_name"],
        "table": r["table_name"],
        "cn": cn,
        "db_comment": r.get("db_comment", ""),
        "custom_cn": r.get("custom_cn", ""),
        "type": r.get("table_type", "TABLE"),
        "layer": r["layer"],
        "domain": r.get("domain", ""),
        "source_sys": r.get("source_sys", ""),
        "pk": r.get("pk_cols", ""),
        "load_strategy": r.get("load_strategy", ""),
        "owner_dept": r.get("owner_dept", ""),
        "biz_desc": r.get("biz_desc", ""),
        "col_count": int(r.get("col_count") or 0),
        "cn_col_count": int(r.get("cn_col_count") or 0),
        "std_col_count": int(r.get("std_col_count") or 0),
        "row_count_ref": int(r.get("row_count_ref") or 0),
        "verify_status": r.get("verify_status", ""),
        "is_temp": bool(r.get("is_temp")),
        "in_live": bool(r.get("in_live")),
        "queryable": (r["schema_name"] in ALLOWED_LIVE_SCHEMAS) and not bool(r.get("is_temp")),
        "updated_at": r.get("updated_at", ""),
    }


def _last_sync_map() -> dict[str, str]:
    out: dict[str, str] = {}
    for t in ("metadata", "standards", "lineage"):
        r = gov_store.query_one(
            "SELECT finished_at FROM sync_runs WHERE task_type=? AND status='ok' ORDER BY id DESC LIMIT 1",
            (t,),
        )
        if r:
            out[t] = r["finished_at"]
    return out


# --------------------------------------------------------------- 0. 动态同步重算控制面
def trigger_sync(scope: str = "all", include_ods_cols: bool = False) -> dict[str, Any]:
    """触发从当前连接数据库的只读重新采集与动态重算。"""
    res = gov_store.run_sync(scope=scope, include_ods_cols=include_ods_cols)
    clear_caches()
    res["history"] = gov_store.get_sync_history(limit=15)
    return res


def get_sync_history(limit: int = 20) -> dict[str, Any]:
    return gov_store.get_sync_history(limit=limit)


# --------------------------------------------------------------- 1. 数据资产目录与本体 API 服务
_DWD_COMMENT_CHUNK = 120


def dwd_comment_coverage(live_tables):
    """按实际 DWD 物理表核对中文名，包含空表；沿用现有表目录缓存。

    GBase 8a 的 information_schema.columns 只按 table_schema 过滤会扫描全库元数据（实测约 16s），
    带上 table_name IN (...) 后走元数据索引（整批约 60ms），因此按实库 DWD 表名分批查询。
    """
    tables = {k: v for k, v in live_tables.items() if v["schema"] == "dwd" and v["type"] == "TABLE"}
    names = sorted({v["table"] for v in tables.values()})
    rows = []
    try:
        for i in range(0, len(names), _DWD_COMMENT_CHUNK):
            chunk = names[i:i + _DWD_COMMENT_CHUNK]
            ph = ",".join("?" for _ in chunk)
            rows.extend(db.fetch_all(
                "SELECT table_name,column_comment FROM information_schema.columns "
                f"WHERE table_schema='dwd' AND table_name IN ({ph})",
                chunk,
            ))
    except Exception:
        logger.info("DWD 实库字段覆盖率暂不可用", exc_info=True)
        return None
    chinese = re.compile(r"[\u3400-\u9fff]")
    comments = [str(c or "") for t, c in rows if f"dwd.{str(t).lower()}" in tables]
    return {"tables": len(tables), "named_tables": sum(bool(chinese.search(t["comment"])) for t in tables.values()),
            "columns": len(comments), "named_columns": sum(bool(chinese.search(c)) for c in comments)}


def catalog_overview() -> dict[str, Any]:
    live_map, live_ok = get_live_tables()
    live_map = {k: v for k, v in live_map.items() if not is_catalog_excluded_schema(v["schema"])}
    live_by_layer = Counter(v["schema"] for v in live_map.values())

    # 1. 全部分层动态汇总（过滤 STG / MIG / RS_*）
    layer_rows = gov_store.query_all(f"""
        SELECT layer,
               COUNT(*) AS table_count,
               SUM(CASE WHEN is_temp=0 THEN 1 ELSE 0 END) AS active_count,
               SUM(CASE WHEN is_temp=0 AND COALESCE(NULLIF(custom_cn,''), NULLIF(db_comment,'')) IS NOT NULL THEN 1 ELSE 0 END) AS cn_count,
               SUM(CASE WHEN is_temp=0 THEN col_count ELSE 0 END) AS col_count
        FROM meta_tables WHERE {_CATALOG_SCHEMA_SQL}
        GROUP BY layer
    """)
    layer_stats = {r["layer"]: r for r in layer_rows}
    layers = []
    for ldef in gov_store.LAYER_DEFS:
        lid = ldef["id"]
        if is_catalog_excluded_schema(lid):
            continue
        st = layer_stats.get(lid) or {}
        layers.append({
            **ldef,
            "table_count": int(st.get("table_count") or 0),
            "active_count": int(st.get("active_count") or 0),
            "cn_count": int(st.get("cn_count") or 0),
            "col_count": int(st.get("col_count") or 0),
            "live_count": live_by_layer.get(lid, 0) if live_ok else None,
        })

    # 2. 动态统计 ODS 源系统分布
    ods_rows = gov_store.query_all("SELECT table_name FROM meta_tables WHERE layer='ods' AND is_temp=0")
    ods_cnt = Counter()
    for r in ods_rows:
        tl = r["table_name"].lower()
        parts = tl.split("_")
        pref = parts[1] if len(parts) >= 3 and parts[0] == "ods" else "other"
        if pref not in gov_store.ODS_SYS_LABELS:
            pref = "other"
        ods_cnt[pref] += 1
    ods_systems = []
    for pref, cnt in ods_cnt.most_common():
        nm, cd = gov_store.ODS_SYS_LABELS.get(pref, ("其他贴源系统", "OTHER"))
        ods_systems.append({"prefix": pref, "code": cd, "name": nm, "count": cnt})

    # 3. 动态统计业务主题分布
    dom_rows = gov_store.query_all(f"""
        SELECT COALESCE(NULLIF(domain,''), '未分类') AS name, COUNT(*) AS count
        FROM meta_tables WHERE {_CATALOG_SCHEMA_SQL} AND is_temp=0
        GROUP BY COALESCE(NULLIF(domain,''), '未分类')
        ORDER BY count DESC
    """)

    tot = gov_store.query_one(f"""
        SELECT COUNT(*) AS total_tables,
               SUM(CASE WHEN is_temp=0 THEN 1 ELSE 0 END) AS active_tables,
               SUM(CASE WHEN is_temp=1 THEN 1 ELSE 0 END) AS temp_tables,
               SUM(col_count) AS total_columns,
               SUM(CASE WHEN layer='ods' THEN col_count ELSE 0 END) AS ods_columns,
               SUM(CASE WHEN layer!='ods' THEN col_count ELSE 0 END) AS core_columns
        FROM meta_tables WHERE {_CATALOG_SCHEMA_SQL}
    """) or {}

    std_tot = gov_store.query_one("""
        SELECT (SELECT COUNT(*) FROM std_elements) AS element_count,
               (SELECT COUNT(*) FROM std_codesets) AS code_set_count,
               (SELECT COUNT(*) FROM std_code_values) AS code_value_count,
               (SELECT COUNT(*) FROM std_field_mappings) AS field_mapping_count
    """) or {}

    lin_tot = gov_store.query_one("""
        SELECT (SELECT COUNT(*) FROM lineage_nodes WHERE schema_name != 'stg') AS node_count,
               (SELECT COUNT(*) FROM lineage_edges WHERE src NOT LIKE 'stg.%' AND tgt NOT LIKE 'stg.%') AS edge_count,
               (SELECT COUNT(*) FROM lineage_col_edges WHERE src_table NOT LIKE 'stg.%' AND tgt_table NOT LIKE 'stg.%') AS col_lineage_count,
               (SELECT COUNT(*) FROM lineage_bi_metrics) AS bi_metric_count
    """) or {}

    ont_tot = gov_store.query_one("""
        SELECT (SELECT COUNT(*) FROM ont_systems) AS systems,
               (SELECT COUNT(*) FROM ont_identifications) AS identifications,
               (SELECT COUNT(*) FROM ont_relations) AS relations,
               (SELECT COUNT(*) FROM ont_dimensions) AS dimensions,
               (SELECT COUNT(*) FROM ont_glossary) AS glossary,
               (SELECT COUNT(*) FROM ont_topo_relations) AS topo_relations,
               (SELECT COUNT(*) FROM bi_views) AS bi_views,
               (SELECT COUNT(*) FROM reg_mappings) AS regulatory_tables,
               (SELECT COUNT(*) FROM ont_bl_tables) AS bl_tables
    """) or {}

    chg_cnt = (gov_store.query_one(f"SELECT COUNT(*) AS c FROM meta_change_log WHERE {_CATALOG_SCHEMA_SQL}") or {}).get("c", 0)
    alert_sum = monitor.cached_summary()

    return {
        "meta": {
            "total_tables": int(tot.get("total_tables") or 0),
            "active_tables": int(tot.get("active_tables") or 0),
            "temp_tables": int(tot.get("temp_tables") or 0),
            "total_columns": int(tot.get("total_columns") or 0),
            "ods_columns": int(tot.get("ods_columns") or 0),
            "core_columns": int(tot.get("core_columns") or 0),
            "change_log_count": int(chg_cnt or 0),
        },
        "last_sync": _last_sync_map(),
        "live_connected": live_ok,
        "live_table_count": len(live_map),
        "dwd_comments": dwd_comment_coverage(live_map) if live_ok else None,
        "layers": layers,
        "ods_systems": ods_systems,
        "domains": dom_rows,
        "standards_meta": std_tot,
        "lineage_meta": lin_tot,
        "ontology_counts": ont_tot,
        "quality_summary": alert_sum,
    }


def _query_catalog_tables(
    *,
    layer: str = "all",
    domain: str = "all",
    source_sys: str = "all",
    kw: str = "",
    include_temp: bool = False,
    only_live: bool = False,
    only_missing_enum: bool = False,
    table_ids: Optional[list[str]] = None,
) -> tuple[list[dict[str, Any]], bool]:
    lin_idx = _get_lineage_index()
    live_map, live_ok = get_live_tables()
    live_map = {k: v for k, v in live_map.items() if not is_catalog_excluded_schema(v["schema"])}
    try:
        from . import enum_workflow
        missing_map = enum_workflow.get_table_missing_counts()
    except Exception:
        missing_map = {}

    conds: list[str] = [_CATALOG_SCHEMA_SQL]
    params: list[Any] = []
    layer_raw = (layer or "all").strip().lower()
    layer_set: set[str] | None = None
    if layer_raw and layer_raw != "all":
        parts = [p.strip() for p in layer_raw.split(",") if p.strip()]
        valid_layers = [p for p in parts if not is_catalog_excluded_schema(p)]
        if not valid_layers:
            return [], live_ok
        layer_set = set(valid_layers)
        placeholders = ",".join("?" for _ in valid_layers)
        conds.append(f"LOWER(layer) IN ({placeholders})")
        params.extend(valid_layers)

    wanted_ids: set[str] | None = None
    if table_ids:
        cleaned = [
            tid.strip().lower()
            for tid in table_ids
            if tid and "." in tid and not is_catalog_excluded_schema(tid.split(".", 1)[0])
        ]
        if not cleaned:
            return [], live_ok
        wanted_ids = set(cleaned)

    dom_l = (domain or "all").strip()
    sys_l = (source_sys or "all").strip()
    kw_l = (kw or "").strip().lower()

    if not include_temp and wanted_ids is None:
        conds.append("is_temp = 0")
    if dom_l != "all" and wanted_ids is None:
        conds.append("domain = ?")
        params.append(dom_l)
    if sys_l != "all" and wanted_ids is None:
        conds.append("source_sys LIKE ?")
        params.append(f"%{sys_l}%")
    if kw_l and wanted_ids is None:
        conds.append("(LOWER(id) LIKE ? OR LOWER(table_name) LIKE ? OR LOWER(db_comment) LIKE ? OR LOWER(custom_cn) LIKE ? OR LOWER(domain) LIKE ? OR LOWER(source_sys) LIKE ? OR LOWER(pk_cols) LIKE ?)")
        lk = f"%{kw_l}%"
        params.extend([lk] * 7)

    where_sql = (" WHERE " + " AND ".join(conds)) if conds else ""
    rows = gov_store.query_all(f"SELECT * FROM meta_tables{where_sql}", params)

    items: list[dict[str, Any]] = []
    known_ids: set[str] = set()
    for r in rows:
        t = _row_to_table_dict(r)
        tid = t["id"]
        if is_catalog_excluded_schema(t["schema"]) or is_catalog_excluded_schema(t["layer"]):
            continue
        known_ids.add(tid)
        if wanted_ids is not None and tid not in wanted_ids:
            continue
        if gov_store._is_temp_name(t["table"]):
            if not include_temp and wanted_ids is None:
                continue
            t["is_temp"] = True
        in_live = (tid in live_map) if live_ok else t["in_live"]
        if only_live and not (tid in live_map if live_ok else False):
            continue
        t["in_live"] = in_live
        t["up_count"] = sum(not e["src"].lower().startswith("stg.") for e in lin_idx["in_edges"].get(tid, []))
        t["down_count"] = sum(not e["tgt"].lower().startswith("stg.") for e in lin_idx["out_edges"].get(tid, []))
        m_info = missing_map.get(tid.lower())
        t["missing_enum_cnt"] = m_info["missing_codes"] if m_info else 0
        t["missing_enum_fields"] = m_info["missing_fields"] if m_info else 0
        if only_missing_enum and wanted_ids is None and not t["missing_enum_cnt"]:
            continue
        items.append(t)

    # 若实时库有尚未采集入库的新表，也即时合并展示
    if live_ok:
        for lid, lv in live_map.items():
            if lid in known_ids:
                continue
            if wanted_ids is not None and lid not in wanted_ids:
                continue
            tl = lv["table"].lower()
            is_tmp = bool(gov_store._is_temp_name(tl))
            if not include_temp and wanted_ids is None and is_tmp:
                continue
            if layer_set is not None and lv["schema"] not in layer_set:
                continue
            if wanted_ids is None and dom_l not in ("all", "自动发现"):
                continue
            if wanted_ids is None and kw_l and kw_l not in f"{lid} {lv['comment']}".lower():
                continue
            m_info = missing_map.get(lid.lower())
            m_cnt = m_info["missing_codes"] if m_info else 0
            if only_missing_enum and wanted_ids is None and not m_cnt:
                continue
            items.append({
                "id": lid, "schema": lv["schema"], "table": lv["table"],
                "cn": lv["comment"], "db_comment": lv["comment"], "custom_cn": "",
                "type": lv["type"], "layer": lv["schema"], "domain": "自动发现",
                "source_sys": "", "pk": "", "load_strategy": "", "owner_dept": "", "biz_desc": "",
                "col_count": 0, "cn_col_count": 0, "std_col_count": 0, "row_count_ref": 0,
                "verify_status": "实时发现", "is_temp": is_tmp, "in_live": True,
                "queryable": not is_tmp, "updated_at": "",
                "up_count": sum(not e["src"].lower().startswith("stg.") for e in lin_idx["in_edges"].get(lid, [])),
                "down_count": sum(not e["tgt"].lower().startswith("stg.") for e in lin_idx["out_edges"].get(lid, [])),
                "missing_enum_cnt": m_cnt,
                "missing_enum_fields": m_info["missing_fields"] if m_info else 0,
            })

    order_rank = {
        "dwd": 0, "dws": 1, "dim": 2, "ads": 3, "jg_dm": 4, "rec": 5, "ods": 6,
    }
    items.sort(key=lambda x: (
        order_rank.get(x.get("layer", ""), 99),
        -(x.get("up_count", 0) + x.get("down_count", 0)),
        x.get("table", "").lower(),
    ))
    return items, live_ok


def search_tables(
    layer: str = "all",
    domain: str = "all",
    source_sys: str = "all",
    kw: str = "",
    include_temp: bool = False,
    only_live: bool = False,
    only_missing_enum: bool = False,
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    items, live_ok = _query_catalog_tables(
        layer=layer, domain=domain, source_sys=source_sys, kw=kw,
        include_temp=include_temp, only_live=only_live,
        only_missing_enum=only_missing_enum,
    )
    total = len(items)
    ps = max(10, min(int(page_size or 50), 200))
    pg = max(1, int(page or 1))
    start = (pg - 1) * ps
    return {
        "total": total,
        "page": pg,
        "page_size": ps,
        "live_connected": live_ok,
        "items": items[start:start + ps],
    }


def _fetch_live_columns_batch(pairs: list[tuple[str, str]]) -> dict[str, list[dict[str, Any]]]:
    """对 meta_columns 尚未缓存的实库表，按 schema 批量拉取字段定义（只读）。"""
    if not pairs:
        return {}
    by_schema: dict[str, list[str]] = {}
    for sch, tbl in pairs:
        sl = sch.strip().lower()
        if sl in ALLOWED_LIVE_SCHEMAS and not is_catalog_excluded_schema(sl):
            by_schema.setdefault(sl, []).append(tbl.strip().lower())
    out: dict[str, list[dict[str, Any]]] = {}
    for sch, tbls in by_schema.items():
        # 分批 IN 查询避免过长 SQL
        for i in range(0, len(tbls), 120):
            chunk = tbls[i:i + 120]
            ph = ",".join("?" for _ in chunk)
            try:
                rows = db.fetch_all(
                    f"SELECT LOWER(table_name), ordinal_position, column_name, column_type, "
                    f"is_nullable, column_key, COALESCE(column_comment, '') "
                    f"FROM information_schema.columns "
                    f"WHERE LOWER(table_schema) = ? AND LOWER(table_name) IN ({ph}) "
                    f"ORDER BY LOWER(table_name), ordinal_position",
                    [sch] + chunk,
                )
            except Exception:
                logger.warning("批量读取 %s 实库列定义失败，跳过补全", sch, exc_info=True)
                continue
            for r in rows:
                tid = f"{sch}.{str(r[0]).lower()}"
                out.setdefault(tid, []).append({
                    "ordinal_pos": int(str(r[1])) if r[1] is not None else 0,
                    "column_name": str(r[2] or ""),
                    "data_type": str(r[3] or ""),
                    "is_nullable": str(r[4] or ""),
                    "is_pk": 1 if str(r[5] or "").upper() == "PRI" else 0,
                    "db_comment": str(r[6] or ""),
                    "custom_cn": "",
                    "de_code": "",
                    "code_set": "",
                    "code_set_name": "",
                    "col_desc": "",
                    "issue_note": "",
                })
    return out


def export_catalog_assets(
    *,
    content: str = "both",
    fmt: str = "xlsx",
    layer: str = "all",
    domain: str = "all",
    source_sys: str = "all",
    kw: str = "",
    include_temp: bool = False,
    only_live: bool = False,
    only_missing_enum: bool = False,
    table_ids: Optional[list[str]] = None,
) -> tuple[bytes, str, str, dict[str, int]]:
    """批量导出资产目录的表清单与/或表结构（支持 .xlsx 与 .csv，自动排除 STG/MIG/RS_*）。"""
    content_l = (content or "both").strip().lower()
    if content_l not in ("both", "tables", "columns"):
        raise ValueError("导出内容仅支持 both / tables / columns")
    fmt_l = (fmt or "xlsx").strip().lower()
    if fmt_l not in ("xlsx", "csv"):
        raise ValueError("导出格式仅支持 xlsx / csv")
    if content_l == "both" and fmt_l == "csv":
        fmt_l = "xlsx"

    items, live_ok = _query_catalog_tables(
        layer=layer, domain=domain, source_sys=source_sys, kw=kw,
        include_temp=include_temp, only_live=only_live,
        only_missing_enum=only_missing_enum, table_ids=table_ids,
    )
    if not items:
        raise ValueError("当前条件或勾选项下没有可导出的数据表")

    # 统一按 分层 -> 表名 排序，方便清单与结构对应查阅
    order_rank = {"dim": 0, "dwd": 1, "dws": 2, "ads": 3, "rec": 4, "ods": 5, "jg_dm": 6}
    items.sort(key=lambda x: (order_rank.get(x.get("layer", ""), 99), x.get("table", "").lower()))

    # 批量读取字段定义（如需导出表结构，或用于补充字段计数）
    cols_by_tid: dict[str, list[dict[str, Any]]] = {}
    tids = [t["id"] for t in items]
    for i in range(0, len(tids), 400):
        chunk = tids[i:i + 400]
        ph = ",".join("?" for _ in chunk)
        crows = gov_store.query_all(
            f"SELECT table_id, ordinal_pos, column_name, data_type, is_nullable, "
            f"db_comment, custom_cn, is_pk, de_code, code_set, code_set_name, issue_note, col_desc "
            f"FROM meta_columns WHERE table_id IN ({ph}) ORDER BY table_id, ordinal_pos",
            chunk,
        )
        for cr in crows:
            cols_by_tid.setdefault(cr["table_id"], []).append(dict(cr))

    # 对缺少缓存列定义的实库表，补充一次实库批量查询
    if live_ok and content_l in ("both", "columns"):
        missing_pairs = [
            (t["schema"], t["table"])
            for t in items
            if t.get("in_live") and not cols_by_tid.get(t["id"])
        ]
        if missing_pairs:
            live_cols_map = _fetch_live_columns_batch(missing_pairs)
            for tid, clist in live_cols_map.items():
                if clist:
                    cols_by_tid[tid] = clist

    table_headers = [
        "序号", "分层", "对象类型", "表英文名", "全限定表名", "表中文名",
        "数据库原注释", "业务主题", "来源系统", "字段数", "中文注释列数",
        "落标列数", "逻辑主键", "加载策略", "责任部门", "状态", "业务说明",
    ]
    table_rows: list[list[Any]] = []
    for idx, t in enumerate(items, start=1):
        tid = t["id"]
        c_list = cols_by_tid.get(tid) or []
        col_cnt = len(c_list) if c_list else int(t.get("col_count") or 0)
        cn_name = (t.get("custom_cn") or t.get("cn") or t.get("db_comment") or "").strip()
        db_cmt = "" if (t.get("db_comment") or "").strip().upper() == "VIEW" else (t.get("db_comment") or "").strip()
        obj_type = "视图(VIEW)" if str(t.get("type") or "").upper() == "VIEW" else "物理表(TABLE)"
        status_txt = "在线" if t.get("in_live") else "已收录"
        if t.get("is_temp"):
            status_txt += " / 临时表"
        table_rows.append([
            idx,
            str(t.get("layer") or t.get("schema") or "").upper(),
            obj_type,
            t.get("table", ""),
            f"{t.get('schema', '')}.{t.get('table', '')}",
            cn_name,
            db_cmt,
            t.get("domain", ""),
            t.get("source_sys", ""),
            col_cnt,
            int(t.get("cn_col_count") or 0),
            int(t.get("std_col_count") or 0),
            t.get("pk", ""),
            t.get("load_strategy", ""),
            t.get("owner_dept", ""),
            status_txt,
            t.get("biz_desc", ""),
        ])

    col_headers = [
        "分层", "表英文名", "表中文名", "字段序号", "字段英文名", "字段中文名",
        "数据库原注释", "数据类型", "是否可空", "主键", "数据元编号",
        "代码集编号", "代码集名称", "说明",
    ]
    col_rows: list[list[Any]] = []
    if content_l in ("both", "columns"):
        for t in items:
            tid = t["id"]
            t_cn = (t.get("custom_cn") or t.get("cn") or t.get("db_comment") or "").strip()
            layer_u = str(t.get("layer") or t.get("schema") or "").upper()
            for pos_i, c in enumerate(cols_by_tid.get(tid) or [], start=1):
                c_cn = (c.get("custom_cn") or c.get("db_comment") or "").strip()
                col_rows.append([
                    layer_u,
                    t.get("table", ""),
                    t_cn,
                    int(c.get("ordinal_pos") or pos_i),
                    c.get("column_name", ""),
                    c_cn,
                    c.get("db_comment") or "",
                    c.get("data_type") or "",
                    c.get("is_nullable") or "",
                    "PK" if c.get("is_pk") else "",
                    c.get("de_code") or "",
                    c.get("code_set") or "",
                    c.get("code_set_name") or "",
                    c.get("col_desc") or c.get("issue_note") or "",
                ])

    stamp = time.strftime("%Y%m%d")
    if table_ids and len(items) == 1:
        prefix = f"{items[0]['schema']}_{items[0]['table']}"
    elif layer and layer.strip().lower() != "all" and not table_ids:
        prefix = "_".join(p.strip().upper() for p in layer.split(",") if p.strip())
    else:
        prefix = "数据资产目录"

    kind_label = {"both": "表清单与表结构", "tables": "表清单", "columns": "表结构"}[content_l]
    stats = {"tables": len(items), "columns": len(col_rows)}

    if fmt_l == "csv":
        buf = io.StringIO()
        w = csv.writer(buf)
        if content_l == "tables":
            w.writerow(table_headers)
            w.writerows(table_rows)
        else:
            w.writerow(col_headers)
            w.writerows(col_rows)
        data_bytes = ("\ufeff" + buf.getvalue()).encode("utf-8")
        return data_bytes, f"{prefix}_{kind_label}_{stamp}.csv", "text/csv; charset=utf-8", stats

    sheets: list[dict[str, Any]] = []
    if content_l in ("both", "tables"):
        sheets.append({
            "name": "表清单",
            "headers": table_headers,
            "rows": table_rows,
            "widths": [7, 10, 15, 32, 36, 30, 30, 16, 18, 9, 12, 10, 22, 14, 14, 14, 34],
            "int_cols": {0, 9, 10, 11},
        })
    if content_l in ("both", "columns"):
        sheets.append({
            "name": "表结构",
            "headers": col_headers,
            "rows": col_rows,
            "widths": [10, 32, 28, 10, 28, 28, 28, 18, 10, 8, 14, 14, 20, 30],
            "int_cols": {3},
        })
    xlsx_bytes = xlsx_writer.build_xlsx(sheets)
    return (
        xlsx_bytes,
        f"{prefix}_{kind_label}_{stamp}.xlsx",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        stats,
    )


def get_table_detail(schema: str, table: str, *, refresh: bool = False) -> dict[str, Any]:
    sl = schema.strip().lower()
    tl = table.strip().lower()
    tid = f"{sl}.{tl}"
    lin_idx = _get_lineage_index()

    live_map, live_ok = get_live_tables(refresh=True) if refresh else get_live_tables()
    if refresh and sl in ALLOWED_LIVE_SCHEMAS and not live_ok:
        raise RuntimeError("无法连接数据库读取最新表结构")
    live_entry = live_map.get(tid)
    row = gov_store.query_one("SELECT * FROM meta_tables WHERE id = ?", (tid,))
    if row is None and live_entry is None:
        raise KeyError(f"未找到数据表: {schema}.{table}")

    meta = _row_to_table_dict(row) if row else {
        "id": tid, "schema": sl, "table": live_entry["table"],
        "cn": live_entry["comment"], "db_comment": live_entry["comment"], "custom_cn": "",
        "type": live_entry["type"], "layer": sl, "domain": "自动发现",
        "source_sys": "", "pk": "", "load_strategy": "", "owner_dept": "", "biz_desc": "",
        "col_count": 0, "cn_col_count": 0, "std_col_count": 0, "row_count_ref": 0,
        "verify_status": "实时发现", "is_temp": False, "in_live": True,
        "queryable": sl in ALLOWED_LIVE_SCHEMAS, "updated_at": "",
    }
    if live_entry:
        meta["db_comment"] = live_entry["comment"]
        meta["cn"] = meta.get("custom_cn") or live_entry["comment"]
    meta["in_live"] = bool(live_entry) if live_ok else meta["in_live"]

    stored_cols = gov_store.query_all(
        "SELECT * FROM meta_columns WHERE table_id = ? ORDER BY ordinal_pos, column_name",
        (tid,),
    )
    base_cols = [
        {
            "pos": int(c["ordinal_pos"] or (i + 1)),
            "name": c["column_name"],
            "cn": c["custom_cn"] or c["db_comment"] or "",
            "db_comment": c["db_comment"] or "",
            "custom_cn": c["custom_cn"] or "",
            "type": c["data_type"] or "",
            "nullable": c["is_nullable"] or "",
            "pk": bool(c["is_pk"]),
            "de_code": c["de_code"] or "",
            "code_set": c["code_set"] or "",
            "code_set_name": c["code_set_name"] or "",
            "issue": c["issue_note"] or "",
            "desc": c["col_desc"] or "",
        }
        for i, c in enumerate(stored_cols)
    ]

    live_cols, cols_live = [], False
    if sl in ALLOWED_LIVE_SCHEMAS and (not refresh or live_entry):
        live_cols, cols_live = (get_live_columns(sl, meta["table"], refresh=True) if refresh
                                else get_live_columns(sl, meta["table"]))
        if refresh and not cols_live:
            raise RuntimeError("无法从数据库读取该表的最新字段")
    if live_cols:
        base_by_name = {c["name"].upper(): c for c in base_cols}
        merged_cols: list[dict[str, Any]] = []
        for lc in live_cols:
            bc = base_by_name.get(lc["name"].upper(), {})
            # 用户维护的 custom_cn 优先于数据库注释
            cn_val = bc.get("custom_cn") or lc["cn"]
            merged_cols.append({
                "pos": lc["pos"],
                "name": lc["name"],
                "cn": cn_val,
                "db_comment": lc["cn"],
                "custom_cn": bc.get("custom_cn", ""),
                "type": lc["type"] or bc.get("type", ""),
                "nullable": lc["nullable"] or bc.get("nullable", ""),
                "pk": bool(bc.get("pk")),
                "de_code": bc.get("de_code", ""),
                "code_set": bc.get("code_set", ""),
                "code_set_name": bc.get("code_set_name", ""),
                "issue": bc.get("issue", ""),
                "desc": bc.get("desc", ""),
            })
        columns = merged_cols
    else:
        columns = base_cols

    meta["col_count"] = len(columns)
    meta["cn_col_count"] = sum(1 for c in columns if c.get("cn"))
    meta["std_col_count"] = sum(1 for c in columns if c.get("code_set") or c.get("de_code"))
    meta["cols_live"] = cols_live

    nodes = lin_idx["nodes"]
    upstream = [
        {
            "id": e["src"],
            "name": (nodes.get(e["src"]) or {}).get("name", e["src"]),
            "cn": (nodes.get(e["src"]) or {}).get("cn", ""),
            "layer": (nodes.get(e["src"]) or {}).get("layer_label", ""),
            "origin": e["origin"],
            "job": e["job"],
            "col_count": e["col_count"],
        }
        for e in lin_idx["in_edges"].get(tid, [])
    ]
    downstream = [
        {
            "id": e["tgt"],
            "name": (nodes.get(e["tgt"]) or {}).get("name", e["tgt"]),
            "cn": (nodes.get(e["tgt"]) or {}).get("cn", ""),
            "layer": (nodes.get(e["tgt"]) or {}).get("layer_label", ""),
            "node_type": (nodes.get(e["tgt"]) or {}).get("node_type", "table"),
            "origin": e["origin"],
            "job": e["job"],
            "col_count": e["col_count"],
        }
        for e in lin_idx["out_edges"].get(tid, [])
    ]

    reg_info = None
    if sl == "jg_dm":
        reg_info = gov_store.query_one("SELECT * FROM reg_mappings WHERE UPPER(jg_table) = ?", (meta["table"].upper(),))

    fm_cnt = (gov_store.query_one(
        "SELECT COUNT(*) AS c FROM std_field_mappings WHERE LOWER(schema_name)=? AND LOWER(table_name)=?",
        (sl, tl),
    ) or {}).get("c", 0)

    return {
        "table": meta,
        "columns": columns,
        "upstream": upstream,
        "downstream": downstream,
        "regulatory": reg_info,
        "standard_mappings_count": int(fm_cnt or 0),
    }


def catalog_table_detail(schema, table, *, refresh=False):
    if refresh:
        asset_enums.refresh_dictionaries()
    detail = get_table_detail(schema, table, refresh=refresh)
    for direction in ("upstream", "downstream"):
        detail[direction] = [n for n in detail.get(direction,[]) if not n["id"].lower().startswith("stg.")]
    t = detail["table"]
    if t.get("cols_live"):
        t["cn_col_count"] = sum(bool(re.search(r"[\u3400-\u9fff]", c["db_comment"])) for c in detail["columns"])
    cols = [c for c in detail["columns"] if is_safe_ident(c["name"]) and not is_sensitive_col(c["name"])]
    try:
        detail["reference_warning"] = asset_enums.describe_fields(t["schema"], t["table"], cols, t.get("cols_live", False))
    except Exception:
        logger.warning("在线码表映射查询失败 %s.%s", t["schema"], t["table"], exc_info=True)
        detail["enum_warning"] = "在线码表映射暂不可用，当前仅显示可从字段注释识别的枚举。"
        asset_enums.describe_fields(t["schema"], t["table"], cols, False)
    if t["schema"] in ("ods","dwd"):
        for col in detail["columns"]:
            info = col.get("enum_info", {})
            col["code_set"] = "/".join(info.get("sets", [])) if info.get("registered") else ""
            col["code_set_name"] = ""
        t["std_col_count"] = sum(bool(c.get("code_set") or c.get("de_code")) for c in detail["columns"])
    return detail


def catalog_field_distribution(schema, table, column):
    if not all(is_safe_ident(n) and n == n.strip() for n in (schema, table, column)) or is_sensitive_col(column):
        raise ValueError("无效的库、表或字段")
    detail = catalog_table_detail(schema, table)
    t = detail["table"]
    col = next((c for c in detail["columns"] if c["name"].upper() == column.upper()), None)
    if not col or not col.get("enum_info"):
        raise ValueError("此字段未识别为码值字段，可在字段详情中维护值域标准")
    live = bool(t.get("cols_live")) and t["schema"] in ALLOWED_LIVE_SCHEMAS
    if live and detail.get("enum_warning"):
        raise RuntimeError("在线码表映射暂不可用")
    return asset_enums.distribution(t["schema"], t["table"], col, live)


def update_table_annotation(schema: str, table: str, data: dict[str, Any]) -> dict[str, Any]:
    """在线维护表的业务中文名、主题域、来源系统、主键、加载策略与负责人(写入本地 governance.db)。"""
    sl = schema.strip().lower()
    tl = table.strip()
    tid = f"{sl}.{tl.lower()}"
    gov_store.ensure_initialized()
    now = gov_store._now()
    conn = gov_store._connect()
    try:
        ex = conn.execute("SELECT id FROM meta_tables WHERE id=?", (tid,)).fetchone()
        custom_cn = str(data.get("custom_cn") or "").strip()
        domain = str(data.get("domain") or "").strip()
        source_sys = str(data.get("source_sys") or "").strip()
        pk_cols = str(data.get("pk") if "pk" in data else (data.get("pk_cols") or "")).strip()
        load_strategy = str(data.get("load_strategy") or "").strip()
        owner_dept = str(data.get("owner_dept") or "").strip()
        biz_desc = str(data.get("biz_desc") or "").strip()

        if ex is None:
            conn.execute(
                "INSERT INTO meta_tables(id,schema_name,table_name,table_type,layer,custom_cn,domain,source_sys,pk_cols,load_strategy,owner_dept,biz_desc,is_temp,in_live,verify_status,updated_at) "
                "VALUES (?,?,?,'TABLE',?,?,?,?,?,?,?,?,0,1,'人工维护',?)",
                (tid, sl, tl, sl, custom_cn, domain, source_sys, pk_cols, load_strategy, owner_dept, biz_desc, now),
            )
        else:
            conn.execute(
                "UPDATE meta_tables SET custom_cn=?, domain=?, source_sys=?, pk_cols=?, load_strategy=?, owner_dept=?, biz_desc=?, updated_at=? WHERE id=?",
                (custom_cn, domain, source_sys, pk_cols, load_strategy, owner_dept, biz_desc, now, tid),
            )
        if custom_cn:
            conn.execute("UPDATE lineage_nodes SET cn=? WHERE id=?", (custom_cn, tid))
        conn.commit()
    finally:
        conn.close()
    _invalidate_lineage_index()
    return catalog_table_detail(sl, tl)


def update_column_annotation(schema: str, table: str, col: str, data: dict[str, Any]) -> dict[str, Any]:
    """在线维护字段业务中文名、主键标记、数据元(DE-*)与值域码表(DM*/JG*)并实时重算表落标率。"""
    sl = schema.strip().lower()
    tl = table.strip()
    tid = f"{sl}.{tl.lower()}"
    cname = col.strip()
    if sl in ("ods", "dwd") and "code_set" in data:
        raise ValueError("请在资产目录的 DIM 码表维护中调整字段绑定")
    if not cname:
        raise ValueError("字段名不能为空")

    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        custom_cn = str(data.get("custom_cn") or "").strip()
        de_code = str(data.get("de_code") or "").strip().upper()
        code_set = str(data.get("code_set") or "").strip().upper()
        is_pk = 1 if data.get("pk") else 0
        issue_note = str(data.get("issue") or "").strip()
        col_desc = str(data.get("desc") or "").strip()

        ex = conn.execute(
            "SELECT column_name, data_type, code_set, de_code FROM meta_columns WHERE table_id=? AND UPPER(column_name)=?",
            (tid, cname.upper()),
        ).fetchone()
        old_cs = ex["code_set"] if ex else ""
        if "code_set" not in data:
            code_set = old_cs
        cs_name = ""
        if code_set:
            csr = conn.execute("SELECT name FROM std_codesets WHERE no=?", (code_set,)).fetchone()
            cs_name = csr["name"] if csr else ""
        de_name = ""
        if de_code:
            der = conn.execute("SELECT name FROM std_elements WHERE code=?", (de_code,)).fetchone()
            de_name = der["name"] if der else ""

        old_de = ex["de_code"] if ex else ""
        ctype = ex["data_type"] if ex else str(data.get("type") or "")

        if ex is None:
            conn.execute(
                "INSERT INTO meta_columns(table_id,ordinal_pos,column_name,data_type,is_nullable,custom_cn,is_pk,de_code,code_set,code_set_name,issue_note,col_desc) "
                "VALUES (?,999,?,?,'YES',?,?,?,?,?,?,?)",
                (tid, cname, ctype, custom_cn, is_pk, de_code, code_set, cs_name, issue_note, col_desc),
            )
        else:
            conn.execute(
                "UPDATE meta_columns SET custom_cn=?, is_pk=?, de_code=?, code_set=?, code_set_name=?, issue_note=?, col_desc=? "
                "WHERE table_id=? AND UPPER(column_name)=?",
                (custom_cn, is_pk, de_code, code_set, cs_name, issue_note, col_desc, tid, cname.upper()),
            )

        # 同步 std_field_mappings 落标台账
        conn.execute(
            "DELETE FROM std_field_mappings WHERE LOWER(schema_name)=? AND LOWER(table_name)=? AND UPPER(column_name)=? AND origin='manual'",
            (sl, tl.lower(), cname.upper()),
        )
        if de_code or code_set:
            trow = conn.execute("SELECT custom_cn, db_comment FROM meta_tables WHERE id=?", (tid,)).fetchone()
            tcn = (trow["custom_cn"] or trow["db_comment"]) if trow else ""
            side = "监管" if sl == "jg_dm" else "中台"
            conn.execute(
                "INSERT OR REPLACE INTO std_field_mappings(de_code,de_name,side,schema_name,table_name,column_name,col_cn,col_type,is_pk,code_set,code_set_name,table_cn,issue,origin) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,'manual')",
                (de_code, de_name or custom_cn, side, sl, tl, cname, custom_cn, ctype, is_pk, code_set, cs_name, tcn, issue_note),
            )

        gov_store.recompute_table_stats(conn, tid)
        for cs_to_re in {x for x in (old_cs, code_set) if x}:
            gov_store.recompute_codeset_stats(conn, cs_to_re)
        for de_to_re in {x for x in (old_de, de_code) if x}:
            gov_store.recompute_element_stats(conn, de_to_re)
        conn.commit()
    finally:
        conn.close()
    return catalog_table_detail(sl, tl)


def preview_table(schema: str, table: str, limit: int = 20) -> dict[str, Any]:
    """安全只读实时抽样预览 GBase 表前 N 行(自动剔除敏感字段)。"""
    sl = schema.strip().lower()
    tl = table.strip()
    if sl not in ALLOWED_LIVE_SCHEMAS or not is_safe_ident(tl):
        raise ValueError(f"不支持预览该库表: {schema}.{table}")
    lim = max(1, min(int(limit or 20), 100))

    live_cols, ok = get_live_columns(sl, tl)
    if not ok or not live_cols:
        raise ValueError(f"当前数据源中未找到表 {sl}.{tl} 或连接不可用")

    safe_cols = [c for c in live_cols if not is_sensitive_col(c["name"])][:40]
    if not safe_cols:
        raise ValueError("该表无可展示的非敏感列")

    col_sql = ", ".join(f"`{c['name']}`" for c in safe_cols)
    source = f"`{sl}`.`{tl}`"
    batch_col = next((c["name"] for c in live_cols if c["name"].upper() == "ETL_DATE"), None)
    scope = (f" JOIN (SELECT MAX(`{batch_col}`) AS latest_batch FROM {source}) latest"
             f" ON sample.`{batch_col}` = latest.latest_batch") if batch_col else ""
    sql = f"SELECT {col_sql} FROM {source} sample{scope} LIMIT {lim}"
    t0 = time.time()
    raw = db.fetch_all(sql)
    rows = [[db.norm_cell(v) for v in r] for r in raw]

    stored = gov_store.query_all(
        "SELECT column_name, custom_cn, db_comment FROM meta_columns WHERE table_id=?",
        (f"{sl}.{tl.lower()}",),
    )
    cn_map = {r["column_name"].upper(): (r["custom_cn"] or r["db_comment"] or "") for r in stored}
    headers = [
        {
            "name": c["name"],
            "cn": cn_map.get(c["name"].upper()) or c["cn"],
            "type": c["type"],
        }
        for c in safe_cols
    ]
    return {
        "schema": sl,
        "table": tl,
        "headers": headers,
        "rows": rows,
        "sql": sql,
        "elapsed_ms": int((time.time() - t0) * 1000),
        "sample_scope": "最新 ETL_DATE 批次" if batch_col else "未限定批次",
        "truncated_cols": len(live_cols) > len(safe_cols),
    }


def get_ontology() -> dict[str, Any]:
    systems = [
        {"id": r["id"], "layer": r["layer"], "entity": r["entity"], "members": r["members"], "desc": r["desc_txt"], "status": r["status"]}
        for r in gov_store.query_all("SELECT * FROM ont_systems ORDER BY id")
    ]
    identifications = [
        {"id": r["id"], "name": r["name"], "sample": r["sample"], "location": r["location"], "system": r["system_name"], "semantic": r["semantic"], "status": r["status"]}
        for r in gov_store.query_all("SELECT * FROM ont_identifications ORDER BY id")
    ]
    relations = [
        {"id": r["id"], "source": r["source_ent"], "relation": r["relation"], "target": r["target_ent"], "evidence": r["evidence"], "status": r["status"]}
        for r in gov_store.query_all("SELECT * FROM ont_relations ORDER BY id")
    ]
    dimensions = [
        {
            "id": r["id"], "name": r["name"], "business_name": r["business_name"], "dim_type": r["dim_type"],
            "source_schema": r["source_schema"], "source_table": r["source_table"], "source_column": r["source_column"],
            "description": r["description"], "sort_order": r["sort_order"],
        }
        for r in gov_store.query_all("SELECT * FROM ont_dimensions ORDER BY sort_order ASC, id ASC")
    ]
    glossary = [
        {
            "id": r["id"], "term": r["term"], "category": r["category"], "mapped_table": r["mapped_table"],
            "definition": r["definition"], "status": r["status"], "sort_order": r["sort_order"],
        }
        for r in gov_store.query_all(
            "SELECT * FROM ont_glossary ORDER BY CASE WHEN category='方法论' THEN 0 ELSE 1 END, sort_order ASC, id ASC"
        )
    ]
    topo_relations = [
        {
            "id": r["id"], "src_domain": r["src_domain"], "src_table": r["src_table"], "src_col": r["src_col"],
            "tgt_domain": r["tgt_domain"], "tgt_table": r["tgt_table"], "tgt_col": r["tgt_col"],
            "rel_label": r["rel_label"], "rel_kind": r["rel_kind"], "status": r["status"],
            "evidence": r["evidence"], "origin": r["origin"],
        }
        for r in gov_store.query_all("SELECT * FROM ont_topo_relations ORDER BY id ASC")
    ]
    field_summary = [
        {"id": r["id"], "group": r["grp_name"], "file": r["file_name"], "total": r["total"], "verified": r["verified"], "partial": r["partial"], "todo": r["todo"]}
        for r in gov_store.query_all("SELECT * FROM ont_field_summary ORDER BY id")
    ]
    bl_tables = [
        {"table": r["table_name"], "cols": r["col_cnt"], "note": r["note"]}
        for r in gov_store.query_all("SELECT * FROM ont_bl_tables ORDER BY table_name")
    ]
    reg_mappings = [
        {
            "jg_table": r["jg_table"], "cn": r["cn"], "existing_dw": r["existing_dw"],
            "need_new_dw": r["need_new_dw"], "desc": r["desc_txt"], "other_dw": r["other_dw"],
            "final_mapping": r["final_mapping"], "grade": r["grade"], "row_count": r["row_count"],
            "source_sys": r["source_sys"], "load_strategy": r["load_strategy"],
        }
        for r in gov_store.query_all("SELECT * FROM reg_mappings ORDER BY jg_table")
    ]
    return {
        "systems": systems,
        "identifications": identifications,
        "relations": relations,
        "dimensions": dimensions,
        "glossary": glossary,
        "topo_relations": topo_relations,
        "field_summary": field_summary,
        "bl_tables": bl_tables,
        "regulatory_mappings": reg_mappings,
    }


_ONT_DOMAIN_META = {
    "ODS": {"id": "ODS", "label": "核心原库 ODS", "schema": "ods", "order": 0, "desc": "源系统贴源原库层，供溯源与补表设计"},
    "DWD": {"id": "DWD", "label": "中台明细 DWD", "schema": "dwd", "order": 1, "desc": "标准化主题明细与协议状态出数主层"},
    "BL": {"id": "BL", "label": "业务补录 BL", "schema": "bl", "order": 2, "desc": "债券、同业、回购、基金等人工补录台账层"},
    "DM": {"id": "DM", "label": "监管集市 DM", "schema": "jg_dm", "order": 3, "desc": "39 张监管报送目标表与定档矩阵"},
    "DWS": {"id": "DWS", "label": "轻汇指标 DWS", "schema": "dws", "order": 4, "desc": "财务公司与司库统一轻汇指标汇总层"},
    "DIM": {"id": "DIM", "label": "公共维度 DIM", "schema": "dim", "order": 5, "desc": "标准码表、机构树、汇率与科目维表"},
    "ADS": {"id": "ADS", "label": "应用集市 ADS", "schema": "ads", "order": 6, "desc": "面向业务部门台账与分析应用集市层"},
}


def _domain_to_schema(domain: str, table_name: str = "") -> str:
    du = (domain or "").strip().upper()
    if du in _ONT_DOMAIN_META:
        return _ONT_DOMAIN_META[du]["schema"]
    tl = (table_name or "").strip().lower()
    if tl.startswith("dm_"):
        return "jg_dm"
    if tl.startswith("bl_"):
        return "bl"
    for pref in ("ods_", "dwd_", "dws_", "dim_", "ads_", "rec_", "stg_", "mig_"):
        if tl.startswith(pref):
            return pref[:-1]
    return du.lower() or "dwd"


def _grade_to_status(grade: str) -> str:
    g = str(grade or "")
    if "✅" in g or "已验证" in g or "锁定" in g:
        return "VERIFIED"
    if "◐" in g or "部分" in g or "候选" in g:
        return "CANDIDATE"
    return "PENDING"


_BIZ_CLUSTER_DEFS = [
    {"id": "存款与账户", "color": "#2563eb", "desc": "存款分户、协议、账户主档及交易流水"},
    {"id": "客户与主体", "color": "#0891b2", "desc": "法人客户档案、同业客户及关联方主体"},
    {"id": "信贷与担保", "color": "#7c3aed", "desc": "自营贷款、委托贷款、授信额度、担保与还款"},
    {"id": "财务与总账", "color": "#0f766e", "desc": "会计科目树、总账余额上卷及内部户核算"},
    {"id": "票据与保理", "color": "#d97706", "desc": "司库应收应付票据、电票及保理贸易融资"},
    {"id": "资金与投资", "color": "#be185d", "desc": "债券持仓、基金、回购、非债投资与同业资金"},
    {"id": "轻汇指标", "color": "#4338ca", "desc": "财务公司与司库统一轻汇指标汇总层"},
]
_BIZ_CLUSTER_ORDER = {c["id"]: i for i, c in enumerate(_BIZ_CLUSTER_DEFS)}
_BIZ_CLUSTER_COLOR = {c["id"]: c["color"] for c in _BIZ_CLUSTER_DEFS}


def _infer_biz_cluster(domain: str, table_name: str, cn: str = "", biz_domain: str = "") -> str:
    du = (domain or "").upper()
    tl = (table_name or "").lower()
    txt = f"{tl} {cn} {biz_domain}".lower()
    if du == "DWS" or tl.startswith("dws_metric"):
        return "轻汇指标"
    if any(k in txt for k in ("clt_", "gskh", "tykh", "zygd", "客户", "法人", "股东")):
        return "客户与主体"
    if any(k in txt for k in ("_dep", "zhxx", "zhjy", "jszhzd", "trad_seq", "存款", "账户")):
        return "存款与账户"
    if any(k in txt for k in ("_crd_", "dm_dk", "dm_wt", "dm_ed", "dm_db", "dm_bzr", "dm_dzy", "dm_hk", "dm_xdf", "dm_xm", "dm_yt", "贷款", "委贷", "授信", "担保", "还款", "核销", "抵质押")):
        return "信贷与担保"
    if any(k in txt for k in ("bill", "pjjb", "fact", "myrz", "票据", "保理", "贸易融资")):
        return "票据与保理"
    if any(k in txt for k in ("subj", "zzhb", "nbfhz", "dm_hl", "科目", "总账", "汇率", "内部户")):
        return "财务与总账"
    if any(k in txt for k in ("zq", "gmjj", "fztz", "fbtz", "hgqk", "hgyw", "jrgj", "tycf", "tyzj", "zjjy", "jxjx", "kjzj", "fzctb", "债券", "基金", "回购", "投资", "同业", "金融工具", "资金")):
        return "资金与投资"
    return "财务与总账"


def get_ontology_graph() -> dict[str, Any]:
    """构建动态融合的本体拓扑图谱(物理表级关联 + 监管39表 + 维度/编号挂载 + 实时治理库元数据)."""
    gov_store.ensure_initialized()
    lin_idx = _get_lineage_index()
    live_map, live_ok = get_live_tables()

    topo_rels = gov_store.query_all("SELECT * FROM ont_topo_relations ORDER BY id ASC")
    reg_rows = gov_store.query_all("SELECT * FROM reg_mappings ORDER BY jg_table ASC")
    dim_rows = gov_store.query_all("SELECT * FROM ont_dimensions ORDER BY sort_order ASC, id ASC")
    id_rows = gov_store.query_all("SELECT * FROM ont_identifications ORDER BY id ASC")
    bl_rows = gov_store.query_all("SELECT * FROM ont_bl_tables ORDER BY table_name ASC")

    notes_row = gov_store.query_one("SELECT v FROM kv_meta WHERE k='ont_topo_notes'")
    topo_notes: dict[str, str] = {}
    if notes_row:
        try:
            topo_notes = json.loads(notes_row["v"])
        except Exception:
            topo_notes = {}
    notes_ci = {k.lower(): v for k, v in topo_notes.items()}

    # 统计各层实时库表与指标规模
    layer_cnts = {
        r["layer"]: int(r["c"] or 0)
        for r in gov_store.query_all("SELECT layer, COUNT(*) AS c FROM meta_tables WHERE is_temp=0 GROUP BY layer")
    }
    stats_row = gov_store.query_one("""
        SELECT (SELECT COUNT(*) FROM ont_systems) AS systems,
               (SELECT COUNT(*) FROM ont_identifications) AS identifications,
               (SELECT COUNT(*) FROM ont_relations) AS entity_relations,
               (SELECT COUNT(*) FROM ont_dimensions) AS dimensions,
               (SELECT COUNT(*) FROM ont_glossary) AS glossary,
               (SELECT COUNT(*) FROM std_code_values) AS code_values,
               (SELECT COUNT(*) FROM meta_metrics) AS metrics,
               (SELECT COUNT(*) FROM bi_views) AS bi_views,
               (SELECT COUNT(*) FROM ont_bl_tables) AS bl_tables,
               (SELECT COUNT(*) FROM reg_mappings) AS reg_tables
    """) or {}

    reg_by_name = {r["jg_table"].upper(): r for r in reg_rows}
    bl_by_name = {r["table_name"].upper(): r for r in bl_rows}
    metrics_by_code = {
        r["metric_code"].upper(): r
        for r in gov_store.query_all("SELECT metric_code, metric_name, lvl1_type, metric_unit, metric_freq, metric_desc FROM meta_metrics")
    }

    # 收集所有参与本体图谱的表(关联表 + 维度源表 + 39张监管表)
    table_specs: dict[tuple[str, str], dict[str, Any]] = {}

    def _register_table(domain: str, tbl: str, has_rel: bool = False, status_hint: str = "") -> tuple[str, str]:
        du = (domain or "DWD").strip().upper()
        tn = (tbl or "").strip()
        key = (du, tn.lower())
        cur = table_specs.get(key)
        if cur is None:
            cur = {
                "domain": du,
                "table": tn,
                "has_rel": has_rel,
                "statuses": set(),
            }
            table_specs[key] = cur
        if has_rel:
            cur["has_rel"] = True
        if status_hint:
            cur["statuses"].add(status_hint.upper())
        return key

    for r in topo_rels:
        st = (r["status"] or "VERIFIED").upper()
        _register_table(r["src_domain"], r["src_table"], has_rel=True, status_hint=st)
        _register_table(r["tgt_domain"], r["tgt_table"], has_rel=True, status_hint=st)

    for d in dim_rows:
        stbl = (d["source_table"] or "").strip()
        if stbl:
            dom = "DM" if stbl.upper().startswith("DM_") else ("ODS" if stbl.lower().startswith("ods_") else "DWD")
            _register_table(dom, stbl, has_rel=False, status_hint="VERIFIED")

    for r in reg_rows:
        _register_table("DM", r["jg_table"], has_rel=False, status_hint=_grade_to_status(r["grade"]))

    # 批量查 meta_tables & meta_columns(一次查询避免 N+1)
    cat_ids: list[str] = []
    for (du, tl), spec in table_specs.items():
        sch = _domain_to_schema(du, spec["table"])
        cid = f"{sch}.{tl}"
        spec["schema"] = sch
        spec["catalog_id"] = cid
        cat_ids.append(cid)

    meta_by_id: dict[str, dict[str, Any]] = {}
    cols_by_id: dict[str, list[dict[str, Any]]] = {}
    if cat_ids:
        uniq_ids = list(dict.fromkeys(cat_ids))
        ph = ", ".join("?" * len(uniq_ids))
        for r in gov_store.query_all(f"SELECT * FROM meta_tables WHERE id IN ({ph})", uniq_ids):
            meta_by_id[r["id"]] = r
        for c in gov_store.query_all(
            f"SELECT table_id, ordinal_pos, column_name, data_type, db_comment, custom_cn, is_pk, de_code, code_set, code_set_name "
            f"FROM meta_columns WHERE table_id IN ({ph}) ORDER BY is_pk DESC, (code_set != '' OR de_code != '') DESC, ordinal_pos ASC",
            uniq_ids,
        ):
            lst = cols_by_id.setdefault(c["table_id"], [])
            if len(lst) < 16:
                lst.append({
                    "name": c["column_name"],
                    "cn": c["custom_cn"] or c["db_comment"] or "",
                    "type": c["data_type"] or "",
                    "pk": bool(c["is_pk"]),
                    "de_code": c["de_code"] or "",
                    "code_set": c["code_set"] or "",
                    "code_set_name": c["code_set_name"] or "",
                })

    # 构建 DATASOURCE -> SYSTEM -> TABLE 节点与结构边
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []

    root_id = "ds:ROOT"
    nodes.append({
        "id": root_id,
        "key": "ROOT",
        "type": "DATASOURCE",
        "domain": "ALL",
        "label": "企业数据本体链路",
        "sub": "企业数仓 × 监管集市",
        "parent_id": "",
        "status": "VERIFIED",
        "note": "融合生产元数据库、实测编号体系、维度模型与监管39表定档",
    })

    used_domains = sorted(
        {du for (du, _) in table_specs.keys()} | {"ODS", "DWD", "BL", "DM", "DWS"},
        key=lambda d: (_ONT_DOMAIN_META.get(d, {}).get("order", 99), d),
    )
    domain_sub_map = {
        "ODS": f"{layer_cnts.get('ods', 0)} 张活跃贴源表",
        "DWD": f"{layer_cnts.get('dwd', 0)} 张主题明细表",
        "BL": f"{int(stats_row.get('bl_tables') or 0)} 张补录台账表",
        "DM": f"{int(stats_row.get('reg_tables') or 0)} 张监管报送表",
        "DWS": f"{int(stats_row.get('metrics') or 0)} 项轻汇指标",
    }
    domains_out: list[dict[str, Any]] = []
    sys_node_id: dict[str, str] = {}
    for d in used_domains:
        dm = _ONT_DOMAIN_META.get(d, {"id": d, "label": f"{d} 层", "schema": d.lower(), "desc": f"{d} 数据域"})
        nid = f"sys:{d}"
        sys_node_id[d] = nid
        t_in_dom = sum(1 for (du, _) in table_specs if du == d)
        rel_in_dom = sum(1 for (du, _), sp in table_specs.items() if du == d and sp["has_rel"])
        domains_out.append({
            "id": d,
            "label": dm["label"],
            "schema": dm["schema"],
            "desc": dm["desc"],
            "sub": domain_sub_map.get(d, f"{t_in_dom} 张表"),
            "table_count": t_in_dom,
            "core_count": rel_in_dom,
        })
        nodes.append({
            "id": nid,
            "key": d,
            "type": "SYSTEM",
            "domain": d,
            "label": dm["label"],
            "sub": domain_sub_map.get(d, f"{t_in_dom} 张表"),
            "parent_id": root_id,
            "status": "VERIFIED",
            "note": dm["desc"],
            "table_count": t_in_dom,
            "core_count": rel_in_dom,
        })
        edges.append({
            "id": f"struct:root->{d}",
            "source": root_id,
            "target": nid,
            "kind": "STRUCTURE",
            "status": "VERIFIED",
            "label": "",
        })

    # 生成表节点
    tbl_node_id: dict[tuple[str, str], str] = {}
    sorted_specs = sorted(
        table_specs.items(),
        key=lambda kv: (
            _ONT_DOMAIN_META.get(kv[0][0], {}).get("order", 99),
            0 if kv[1]["has_rel"] else 1,
            kv[0][1],
        ),
    )
    for (du, tl), spec in sorted_specs:
        tn = spec["table"]
        sch = spec["schema"]
        cid = spec["catalog_id"]
        nid = f"tbl:{du}:{tl}"
        tbl_node_id[(du, tl)] = nid

        mt = meta_by_id.get(cid)
        reg = reg_by_name.get(tn.upper()) if du == "DM" else None
        bl = bl_by_name.get(tn.upper()) if du == "BL" else None

        cn = ""
        if mt:
            cn = mt.get("custom_cn") or mt.get("db_comment") or ""
        if tl == "dws_metric_val_st" and cn in ("", "轻汇层_指标结果表"):
            cn = "轻汇层_司库指标结果表"
        if not cn and reg:
            cn = reg.get("cn") or ""
        if not cn and bl:
            cn = bl.get("note") or ""

        note = notes_ci.get(tl) or (f"{reg['final_mapping']} · {reg['grade']}" if reg and reg.get("final_mapping") else (reg["grade"] if reg else ""))
        if reg:
            status = _grade_to_status(reg.get("grade", ""))
        elif "VERIFIED" in spec["statuses"]:
            status = "VERIFIED"
        elif "CANDIDATE" in spec["statuses"]:
            status = "CANDIDATE"
        elif "PENDING" in spec["statuses"]:
            status = "PENDING"
        else:
            status = "VERIFIED"

        # 挂载维度与编号体系
        linked_dims = [
            {
                "id": d["id"], "name": d["name"], "business_name": d["business_name"],
                "dim_type": d["dim_type"], "source_column": d["source_column"], "description": d["description"],
            }
            for d in dim_rows
            if (d["source_table"] or "").strip().lower() == tl
        ]
        linked_ids = [
            {
                "id": x["id"], "name": x["name"], "sample": x["sample"],
                "location": x["location"], "system": x["system_name"], "status": x["status"],
            }
            for x in id_rows
            if tl in (x["location"] or "").lower() or (len(tl) >= 5 and tl.replace("dm_", "") in (x["location"] or "").lower() and du == "DM")
        ][:8]

        up_edges = lin_idx["in_edges"].get(cid, [])
        dn_edges = lin_idx["out_edges"].get(cid, [])
        linked_metrics = []
        for e in dn_edges:
            if str(e["tgt"]).startswith("metric."):
                mc = str(e["tgt"])[7:].upper()
                mm = metrics_by_code.get(mc) or {}
                linked_metrics.append({
                    "code": mc,
                    "name": mm.get("metric_name") or (lin_idx["nodes"].get(e["tgt"]) or {}).get("cn") or mc,
                    "unit": mm.get("metric_unit") or "",
                    "freq": mm.get("metric_freq") or "",
                })
        metric_dn_cnt = len(linked_metrics)
        in_live = (cid in live_map) if live_ok else bool(mt and mt.get("in_live"))
        b_dom = (mt.get("domain") or "") if mt else du
        cluster = _infer_biz_cluster(du, tn, cn, b_dom)

        nodes.append({
            "id": nid,
            "key": tn,
            "type": "TABLE",
            "domain": du,
            "biz_cluster": cluster,
            "cluster_color": _BIZ_CLUSTER_COLOR.get(cluster, "#475569"),
            "schema": sch,
            "table": tn,
            "catalog_id": cid if mt else "",
            "label": cn or tn,
            "sub": tn,
            "parent_id": sys_node_id[du],
            "status": status,
            "has_rel": bool(spec["has_rel"]),
            "has_dim": bool(linked_dims),
            "rel_degree": 0,
            "note": note,
            "grade": reg["grade"] if reg else "",
            "pk": (mt.get("pk_cols") or "") if mt else "",
            "biz_domain": b_dom,
            "source_sys": (mt.get("source_sys") or "") if mt else (reg.get("source_sys", "") if reg else ""),
            "col_count": int(mt["col_count"]) if mt else (int(bl["col_cnt"]) if bl else 0),
            "cn_col_count": int(mt["cn_col_count"]) if mt else 0,
            "std_col_count": int(mt["std_col_count"]) if mt else 0,
            "row_count_ref": int(reg["row_count"]) if reg else (int(mt["row_count_ref"]) if mt else 0),
            "in_live": in_live,
            "queryable": bool(mt and sch in ALLOWED_LIVE_SCHEMAS and not mt.get("is_temp")),
            "up_count": len(up_edges),
            "down_count": len(dn_edges),
            "metric_count": metric_dn_cnt,
            "linked_metrics": linked_metrics[:12],
            "linked_dims": linked_dims,
            "linked_ids": linked_ids,
            "key_columns": cols_by_id.get(cid, []),
        })
        edges.append({
            "id": f"struct:{du}->{tl}",
            "source": sys_node_id[du],
            "target": nid,
            "kind": "STRUCTURE",
            "status": "VERIFIED",
            "label": "",
        })

    # 生成业务关系边
    biz_edges_cnt = 0
    verified_biz_cnt = 0
    for r in topo_rels:
        sk = ((r["src_domain"] or "DWD").strip().upper(), r["src_table"].strip().lower())
        tk = ((r["tgt_domain"] or "DM").strip().upper(), r["tgt_table"].strip().lower())
        sid = tbl_node_id.get(sk)
        tid = tbl_node_id.get(tk)
        if not (sid and tid):
            continue
        st = (r["status"] or "VERIFIED").upper()
        biz_edges_cnt += 1
        if st == "VERIFIED":
            verified_biz_cnt += 1
        edges.append({
            "id": f"rel:{r['id']}",
            "db_id": r["id"],
            "source": sid,
            "target": tid,
            "src_domain": sk[0],
            "src_table": r["src_table"],
            "src_col": r["src_col"] or "",
            "tgt_domain": tk[0],
            "tgt_table": r["tgt_table"],
            "tgt_col": r["tgt_col"] or "",
            "label": r["rel_label"] or r["src_col"] or "关联",
            "kind": (r["rel_kind"] or "IDENTITY_JOIN").upper(),
            "status": st,
            "evidence": r["evidence"] or "",
            "origin": r["origin"] or "seed",
        })

    table_nodes = [n for n in nodes if n["type"] == "TABLE"]
    node_by_id = {n["id"]: n for n in table_nodes}
    for e in edges:
        if e.get("kind") != "STRUCTURE":
            if e["source"] in node_by_id:
                node_by_id[e["source"]]["rel_degree"] += 1
            if e["target"] in node_by_id:
                node_by_id[e["target"]]["rel_degree"] += 1

    core_tables_cnt = sum(1 for n in table_nodes if n.get("has_rel"))
    clusters_out = []
    for cdef in _BIZ_CLUSTER_DEFS:
        cid_name = cdef["id"]
        c_nodes = [n for n in table_nodes if n.get("biz_cluster") == cid_name]
        if c_nodes:
            clusters_out.append({
                "id": cid_name,
                "color": cdef["color"],
                "desc": cdef["desc"],
                "total": len(c_nodes),
                "core": sum(1 for n in c_nodes if n.get("has_rel") or n.get("has_dim")),
                "col_total": sum(int(n.get("col_count") or 0) for n in c_nodes),
                "metric_total": sum(int(n.get("metric_count") or 0) for n in c_nodes),
            })

    return {
        "meta": {
            "name": "企业金融本体图谱",
            "schema_align": "SQ_ONTOLOGY_*",
            "domain_count": len(domains_out),
            "cluster_count": len(clusters_out),
            "table_count": len(table_nodes),
            "core_table_count": core_tables_cnt,
            "topo_relation_count": biz_edges_cnt,
            "verified_relation_count": verified_biz_cnt,
            "systems": int(stats_row.get("systems") or 0),
            "entity_relations": int(stats_row.get("entity_relations") or 0),
            "identifications": int(stats_row.get("identifications") or 0),
            "dimensions": int(stats_row.get("dimensions") or 0),
            "glossary": int(stats_row.get("glossary") or 0),
            "code_values": int(stats_row.get("code_values") or 0),
            "metrics": int(stats_row.get("metrics") or 0),
            "bi_views": int(stats_row.get("bi_views") or 0),
            "reg_tables": int(stats_row.get("reg_tables") or 0),
            "bl_tables": int(stats_row.get("bl_tables") or 0),
            "live_connected": live_ok,
        },
        "domains": domains_out,
        "clusters": clusters_out,
        "nodes": nodes,
        "edges": edges,
    }


def get_ontology_entity_detail(schema: str, table: str) -> dict[str, Any]:
    """获取单个本体实体的完整视图(全量字段属性、衍生轻汇指标、语义关系、维度与编号锚点)。"""
    gov_store.ensure_initialized()
    sl = (schema or "dwd").strip().lower()
    tl = (table or "").strip().lower()
    tid = f"{sl}.{tl}"
    lin_idx = _get_lineage_index()

    mt = gov_store.query_one("SELECT * FROM meta_tables WHERE id=?", (tid,))
    reg = gov_store.query_one("SELECT * FROM reg_mappings WHERE UPPER(jg_table)=?", (tl.upper(),)) if sl == "jg_dm" else None
    bl = gov_store.query_one("SELECT * FROM ont_bl_tables WHERE UPPER(table_name)=?", (tl.upper(),)) if sl == "bl" else None
    if not mt and not reg and not bl:
        # 仍检查是否登记在 ont_topo_relations 中
        has_tr = gov_store.query_one(
            "SELECT 1 FROM ont_topo_relations WHERE LOWER(src_table)=? OR LOWER(tgt_table)=? LIMIT 1",
            (tl, tl),
        )
        if not has_tr:
            raise KeyError(f"未找到本体实体: {schema}.{table}")

    cols = [
        {
            "pos": int(c["ordinal_pos"] or (i + 1)),
            "name": c["column_name"],
            "cn": c["custom_cn"] or c["db_comment"] or "",
            "type": c["data_type"] or "",
            "nullable": c["is_nullable"] or "",
            "pk": bool(c["is_pk"]),
            "de_code": c["de_code"] or "",
            "code_set": c["code_set"] or "",
            "code_set_name": c["code_set_name"] or "",
            "desc": c["col_desc"] or c["issue_note"] or "",
        }
        for i, c in enumerate(
            gov_store.query_all("SELECT * FROM meta_columns WHERE table_id=? ORDER BY ordinal_pos ASC, column_name ASC", (tid,))
        )
    ]

    # 若实时在线则合并实时列结构(优雅降级)
    live_cols, cols_live = get_live_columns(sl, (mt["table_name"] if mt else table)) if sl in ALLOWED_LIVE_SCHEMAS else ([], False)
    if live_cols:
        by_name = {c["name"].upper(): c for c in cols}
        cols = [
            {
                "pos": lc["pos"],
                "name": lc["name"],
                "cn": (by_name.get(lc["name"].upper()) or {}).get("cn") or lc["cn"],
                "type": lc["type"] or (by_name.get(lc["name"].upper()) or {}).get("type", ""),
                "nullable": lc["nullable"],
                "pk": bool((by_name.get(lc["name"].upper()) or {}).get("pk")),
                "de_code": (by_name.get(lc["name"].upper()) or {}).get("de_code", ""),
                "code_set": (by_name.get(lc["name"].upper()) or {}).get("code_set", ""),
                "code_set_name": (by_name.get(lc["name"].upper()) or {}).get("code_set_name", ""),
                "desc": (by_name.get(lc["name"].upper()) or {}).get("desc", ""),
            }
            for lc in live_cols
        ]

    rels_out = gov_store.query_all(
        "SELECT * FROM ont_topo_relations WHERE LOWER(src_table)=? OR LOWER(tgt_table)=? ORDER BY id ASC",
        (tl, tl),
    )
    dims = gov_store.query_all(
        "SELECT * FROM ont_dimensions WHERE LOWER(source_table)=? ORDER BY sort_order ASC, id ASC",
        (tl,),
    )
    id_rows = gov_store.query_all("SELECT * FROM ont_identifications ORDER BY id ASC")
    linked_ids = [
        {
            "id": x["id"], "name": x["name"], "sample": x["sample"],
            "location": x["location"], "system": x["system_name"], "semantic": x["semantic"], "status": x["status"],
        }
        for x in id_rows
        if tl in (x["location"] or "").lower() or (sl == "jg_dm" and len(tl) >= 5 and tl.replace("dm_", "") in (x["location"] or "").lower())
    ]

    # 衍生/关联的轻汇指标(来自血缘下游或 dws_metric_val 主表归属)
    dn_edges = lin_idx["out_edges"].get(tid, [])
    up_edges = lin_idx["in_edges"].get(tid, [])
    metric_codes = [str(e["tgt"])[7:].upper() for e in dn_edges if str(e["tgt"]).startswith("metric.")]
    if not metric_codes and tl in ("dws_metric_val", "dws_metric_val_st"):
        metric_codes = [str(e["src"])[7:].upper() for e in up_edges if str(e["src"]).startswith("metric.")][:40]
    metrics_list: list[dict[str, Any]] = []
    if metric_codes:
        uniq_mc = list(dict.fromkeys(metric_codes))[:60]
        ph = ", ".join("?" * len(uniq_mc))
        m_map = {
            r["metric_code"].upper(): r
            for r in gov_store.query_all(f"SELECT * FROM meta_metrics WHERE UPPER(metric_code) IN ({ph})", uniq_mc)
        }
        for mc in uniq_mc:
            mm = m_map.get(mc) or {}
            metrics_list.append({
                "metric_code": mc,
                "metric_name": mm.get("metric_name") or (lin_idx["nodes"].get(f"metric.{mc}") or {}).get("cn") or mc,
                "lvl1_type": mm.get("lvl1_type", ""),
                "lvl2_type": mm.get("lvl2_type", ""),
                "metric_unit": mm.get("metric_unit", ""),
                "metric_freq": mm.get("metric_freq", ""),
                "metric_desc": mm.get("metric_desc", ""),
                "source_table": mm.get("source_table", ""),
            })

    cn = (mt.get("custom_cn") or mt.get("db_comment") or "") if mt else ((reg.get("cn") or "") if reg else ((bl.get("note") or "") if bl else ""))
    if tl == "dws_metric_val_st" and cn in ("", "轻汇层_指标结果表"):
        cn = "轻汇层_司库指标结果表"
    dom_tag = "DM" if sl == "jg_dm" else ("BL" if sl == "bl" else sl.upper())
    return {
        "entity": {
            "id": f"tbl:{dom_tag}:{tl}",
            "schema": sl,
            "table": mt["table_name"] if mt else (reg["jg_table"] if reg else table),
            "catalog_id": tid if mt else "",
            "domain": dom_tag,
            "biz_cluster": _infer_biz_cluster(dom_tag, tl, cn, (mt.get("domain") or "") if mt else ""),
            "cn": cn or table,
            "biz_domain": (mt.get("domain") or "") if mt else dom_tag,
            "pk": (mt.get("pk_cols") or "") if mt else "",
            "source_sys": (mt.get("source_sys") or "") if mt else (reg.get("source_sys", "") if reg else ""),
            "load_strategy": (mt.get("load_strategy") or "") if mt else (reg.get("load_strategy", "") if reg else ""),
            "biz_desc": (mt.get("biz_desc") or "") if mt else (reg.get("desc_txt", "") if reg else ""),
            "row_count_ref": int(reg["row_count"]) if reg else (int(mt["row_count_ref"]) if mt else 0),
            "grade": reg["grade"] if reg else "",
            "final_mapping": reg["final_mapping"] if reg else "",
            "queryable": bool(mt and sl in ALLOWED_LIVE_SCHEMAS and not mt.get("is_temp")),
            "cols_live": cols_live,
            "col_count": len(cols),
            "cn_col_count": sum(1 for c in cols if c.get("cn")),
            "std_col_count": sum(1 for c in cols if c.get("code_set") or c.get("de_code")),
            "up_count": len(up_edges),
            "down_count": len(dn_edges),
        },
        "columns": cols,
        "relations": rels_out,
        "dimensions": dims,
        "identifications": linked_ids,
        "metrics": metrics_list,
    }


def search_ontology(kw: str = "", limit: int = 20) -> dict[str, Any]:
    """跨本体全对象统一检索(实体表 / 核心字段属性 / 表级与概念关系 / 权威维度 / 编号体系 / 术语公理)。"""
    q = (kw or "").strip().lower()
    cap = max(5, min(int(limit or 20), 60))
    if not q:
        return {"kw": "", "total": 0, "entities": [], "columns": [], "relations": [], "dimensions": [], "identifications": [], "glossary": []}

    graph = get_ontology_graph()
    tbl_nodes = [n for n in graph["nodes"] if n["type"] == "TABLE"]
    entities = [
        {
            "id": n["id"], "schema": n["schema"], "table": n["table"], "label": n["label"],
            "domain": n["domain"], "biz_cluster": n["biz_cluster"], "status": n["status"],
            "col_count": n["col_count"], "rel_degree": n["rel_degree"], "note": n["note"],
        }
        for n in tbl_nodes
        if q in f"{n['label']} {n['sub']} {n['note']} {n['biz_cluster']} {n['pk']} {n['biz_domain']}".lower()
    ][:cap]

    # 在本体涉及表的列中检索属性
    ont_cids = [n["catalog_id"] for n in tbl_nodes if n.get("catalog_id")]
    columns: list[dict[str, Any]] = []
    if ont_cids:
        ph = ", ".join("?" * len(ont_cids))
        lk = f"%{q}%"
        col_rows = gov_store.query_all(
            f"""
            SELECT table_id, column_name, data_type, COALESCE(NULLIF(custom_cn,''), db_comment) AS cn,
                   is_pk, de_code, code_set, code_set_name
            FROM meta_columns
            WHERE table_id IN ({ph})
              AND (LOWER(column_name) LIKE ? OR LOWER(custom_cn) LIKE ? OR LOWER(db_comment) LIKE ? OR LOWER(code_set) LIKE ? OR LOWER(de_code) LIKE ?)
            ORDER BY is_pk DESC, (code_set != '') DESC, table_id ASC
            LIMIT ?
            """,
            [*ont_cids, lk, lk, lk, lk, lk, cap],
        )
        node_by_cid = {n["catalog_id"]: n for n in tbl_nodes if n.get("catalog_id")}
        for r in col_rows:
            nd = node_by_cid.get(r["table_id"])
            columns.append({
                "node_id": nd["id"] if nd else "",
                "schema": nd["schema"] if nd else r["table_id"].split(".")[0],
                "table": nd["table"] if nd else r["table_id"].split(".")[-1],
                "table_cn": nd["label"] if nd else r["table_id"],
                "column": r["column_name"],
                "cn": r["cn"] or "",
                "type": r["data_type"] or "",
                "pk": bool(r["is_pk"]),
                "de_code": r["de_code"] or "",
                "code_set": r["code_set"] or "",
                "code_set_name": r["code_set_name"] or "",
            })

    lk = f"%{q}%"
    topo_rels = gov_store.query_all(
        "SELECT * FROM ont_topo_relations WHERE LOWER(src_table) LIKE ? OR LOWER(tgt_table) LIKE ? OR LOWER(rel_label) LIKE ? OR LOWER(src_col) LIKE ? OR LOWER(tgt_col) LIKE ? OR LOWER(evidence) LIKE ? LIMIT ?",
        (lk, lk, lk, lk, lk, lk, cap),
    )
    relations = [
        {
            "edge_id": f"rel:{r['id']}", "src_domain": r["src_domain"], "src_table": r["src_table"],
            "tgt_domain": r["tgt_domain"], "tgt_table": r["tgt_table"], "label": r["rel_label"],
            "kind": r["rel_kind"], "status": r["status"], "evidence": r["evidence"],
        }
        for r in topo_rels
    ]
    dimensions = gov_store.query_all(
        "SELECT * FROM ont_dimensions WHERE LOWER(name) LIKE ? OR LOWER(business_name) LIKE ? OR LOWER(source_table) LIKE ? OR LOWER(source_column) LIKE ? OR LOWER(description) LIKE ? LIMIT ?",
        (lk, lk, lk, lk, lk, cap),
    )
    identifications = gov_store.query_all(
        "SELECT * FROM ont_identifications WHERE LOWER(name) LIKE ? OR LOWER(sample) LIKE ? OR LOWER(location) LIKE ? OR LOWER(system_name) LIKE ? OR LOWER(semantic) LIKE ? LIMIT ?",
        (lk, lk, lk, lk, lk, cap),
    )
    glossary = gov_store.query_all(
        "SELECT * FROM ont_glossary WHERE LOWER(term) LIKE ? OR LOWER(category) LIKE ? OR LOWER(definition) LIKE ? LIMIT ?",
        (lk, lk, lk, cap),
    )
    total = len(entities) + len(columns) + len(relations) + len(dimensions) + len(identifications) + len(glossary)
    return {
        "kw": kw.strip(),
        "total": total,
        "entities": entities,
        "columns": columns,
        "relations": relations,
        "dimensions": dimensions,
        "identifications": identifications,
        "glossary": glossary,
    }


def export_ontology_bundle() -> dict[str, Any]:
    """导出对齐智慧监督 SQ_ONTOLOGY_* 规范的完整本体 JSON 包(维度/术语/关系/编号/表拓扑)。"""
    ont = get_ontology()
    graph = get_ontology_graph()
    return {
        "meta": {
            **graph["meta"],
            "exported_at": gov_store._now(),
            "maps_to": ["SQ_ONTOLOGY_DIMENSION", "SQ_ONTOLOGY_GLOSSARY", "SQ_TOPOLOGY_RELATION", "SQ_ONTOLOGY_IDENTIFICATION"],
        },
        "SQ_ONTOLOGY_DIMENSION": ont["dimensions"],
        "SQ_ONTOLOGY_GLOSSARY": ont["glossary"],
        "SQ_TOPOLOGY_RELATION": ont["topo_relations"],
        "SQ_ONTOLOGY_IDENTIFICATION": ont["identifications"],
        "systems": ont["systems"],
        "entity_relations": ont["relations"],
        "regulatory_mappings": ont["regulatory_mappings"],
        "graph": {"domains": graph["domains"], "nodes": graph["nodes"], "edges": graph["edges"]},
    }


# ==============================================================================
# 金融行业三层本体模型 (对齐 EDM Council FIBO × Palantir Foundry × MCP 协议)
# L1 概念语义层 (FIBO Domains / Object Types / Link Types / Shared Dimensions)
# L2 物理映射层 (权威物理表 / 标准属性字典 / 值域码表 / 衍生指标 / 监管映射)
# L3 语义服务层 (MCP JSON-RPC 2.0 / Foundry Schema JSON / W3C JSON-LD / AI Prompt)
# ==============================================================================

_FIBO_DOMAINS: list[dict[str, Any]] = [
    {"id": "BE", "name": "主体与组织", "en": "Business Entities", "fibo": "fibo-be", "color": "#3b5998", "desc": "法人客户、股东及关联方、同业金融机构与内部组织架构"},
    {"id": "FBC", "name": "账户与结算", "en": "Accounts & Payments", "fibo": "fibo-fbc", "color": "#2f6f73", "desc": "存款分户、存款协议、账户交易流水与司库银行账户"},
    {"id": "LOAN", "name": "信贷与担保", "en": "Lending & Collateral", "fibo": "fibo-loan", "color": "#5b528c", "desc": "授信额度、自营贷款、贷款借据、委托贷款、放还款与担保抵质押"},
    {"id": "BILL", "name": "票据与贸融", "en": "Bills & Trade Finance", "fibo": "fibo-fbc-fi", "color": "#8f6a3c", "desc": "司库应收应付商业汇票、银行承兑汇票与保理贸易融资"},
    {"id": "SEC", "name": "证券与同业", "en": "Securities & Treasury", "fibo": "fibo-sec", "color": "#824963", "desc": "债券持仓、基金资管投资、债券回购合约与同业资金往来"},
    {"id": "FND", "name": "财务与总账", "en": "Ledger & Accounting", "fibo": "fibo-fnd", "color": "#475569", "desc": "会计科目体系树、总账科目余额与内部核算分户账"},
    {"id": "IND", "name": "指标与监管", "en": "Metrics & Reporting", "fibo": "fibo-ind", "color": "#1e293b", "desc": "财务公司与司库统一轻汇经营指标及监管报送映射"},
]
_FIBO_DOMAIN_BY_ID = {d["id"]: d for d in _FIBO_DOMAINS}

_FIN_OBJECT_TYPES: list[dict[str, Any]] = [
    # BE: 主体与组织 (6)
    {
        "id": "CorporateCustomer", "name": "法人客户", "domain": "BE", "fibo_class": "fibo-be-le-cb:Corporation",
        "primary_key": "CUST_ID", "primary_table": "dwd.dwd_clt_sng_corp_bsc_stas",
        "backing_tables": ["dwd.dwd_clt_sng_corp_bsc_stas", "ads.ads_jds_dm_gskhxx", "jg_dm.DM_GSKHXX"],
        "regulatory_tables": ["DM_GSKHXX"],
        "description": "集团成员单位及对公法人客户主档，沉淀统一客户编码、机构类型、二级母体继承、行业分类、企业规模与资信属性。",
    },
    {
        "id": "RelatedParty", "name": "股东与关联方", "domain": "BE", "fibo_class": "fibo-be-oac-cctl:CorporateControl",
        "primary_key": "CUST_ID, REL_TYPE", "primary_table": "dwd.dwd_org_shdr_corlt_pty_info",
        "backing_tables": ["dwd.dwd_org_shdr_corlt_pty_info", "ads.ads_jds_dm_zygdjgl", "jg_dm.DM_ZYGDJGL"],
        "regulatory_tables": ["DM_ZYGDJGL"],
        "description": "法人客户的股权结构、重要股东及集团关联关系档案，支撑集中度与关联交易识别。",
    },
    {
        "id": "FinancialInstitution", "name": "同业金融机构", "domain": "BE", "fibo_class": "fibo-fbc-fct-fse:FinancialInstitution",
        "primary_key": "INT_BANK_CUST_ID", "primary_table": "dwd.dwd_clt_int_bank_info",
        "backing_tables": ["dwd.dwd_clt_int_bank_info", "ads.ads_jds_dm_tykhxx", "jg_dm.DM_TYKHXX"],
        "regulatory_tables": ["DM_TYKHXX"],
        "description": "商业银行、证券、基金、信托等金融同业交易对手标准化主档，贯通人行支付行号、金融许可证与内部评级。",
    },
    {
        "id": "Organization", "name": "内部组织机构", "domain": "BE", "fibo_class": "fibo-be-le-fbo:Organization",
        "primary_key": "ORG_ID", "primary_table": "dwd.dwd_org_info",
        "backing_tables": ["dwd.dwd_org_info", "dim.dim_tms_adminorganization"],
        "regulatory_tables": [],
        "description": "财务公司及集团多级组织机构树，作为核算归属、权限隔离与业务汇总的权威组织维度。",
    },
    {
        "id": "GroupMasterData", "name": "集团主数据体系", "domain": "BE", "fibo_class": "fibo-be-le-fbo:FormallyConstitutedOrganization",
        "primary_key": "HTORGANIZATION_ID", "primary_table": "ods.ods_mdm_htorganization",
        "backing_tables": [
            "ods.ods_mdm_htorganization", "ods.ods_mdm_htemployee", "ods.ods_mdm_htstation",
            "ods.ods_mdm_htaccount", "ods.ods_mdm_htaccountbook", "ods.ods_mdm_htacctitle",
            "ods.ods_mdm_htbank", "ods.ods_mdm_htbanktype", "ods.ods_mdm_htcurrency", "ods.ods_mdm_htcodeitems",
        ],
        "regulatory_tables": [],
        "description": "集团统一主数据落地与转发层，覆盖行政组织、人员、岗位、核算组织、账簿、会计科目、银行机构与币种 13 类权威主数据。",
    },
    {
        "id": "ExternalEnterpriseCredit", "name": "外部企业征信主体", "domain": "BE", "fibo_class": "fibo-be-le-lp:LegalEntity",
        "primary_key": "EID", "primary_table": "ods.ods_qxb_t_enterprise",
        "backing_tables": ["ods.ods_qxb_t_enterprise", "rec.rec_qxb_eid_keyname"],
        "regulatory_tables": [],
        "description": "基于 13 张源表汇总的外部交易对手与成员单位工商征信档案，提供统一社会信用代码、行政区划、成员及非法人实体识别。",
    },
    # FBC: 账户与结算 (6)
    {
        "id": "DepositAccount", "name": "存款分户账户", "domain": "FBC", "fibo_class": "fibo-fbc-pas-caa:DepositAccount",
        "primary_key": "SUB_ACCT_NO, CURR_CD, ETL_DATE", "primary_table": "dwd.dwd_sts_dep",
        "backing_tables": ["dwd.dwd_sts_dep", "ads.ads_jds_dm_zhxx", "jg_dm.DM_ZHXX"],
        "regulatory_tables": ["DM_ZHXX", "DM_NBFHZ"],
        "description": "成员单位在财务公司开立的活期、定期、通知及保证金存款分户日终余额、应付利息与账户状态。",
    },
    {
        "id": "DepositAgreement", "name": "存款协议", "domain": "FBC", "fibo_class": "fibo-fbc-pas-fpas:FinancialServiceAgreement",
        "primary_key": "DPST_AGMT_ID, SUB_ACCT_NO", "primary_table": "dwd.dwd_agr_dep",
        "backing_tables": ["dwd.dwd_agr_dep", "ads.ads_jds_dm_zhxx"],
        "regulatory_tables": ["DM_ZHXX"],
        "description": "约定存款产品类型、存单内码、起息日、到期日、利率定价与自动转存条款的存款合约主档。",
    },
    {
        "id": "CustomerAccountMaster", "name": "客户内部账户主档", "domain": "FBC", "fibo_class": "fibo-fbc-pas-caa:Account",
        "primary_key": "ACCT_NO, CUST_NO", "primary_table": "dwd.dwd_agr_cust_acct_info",
        "backing_tables": ["dwd.dwd_agr_cust_acct_info", "ads.ads_jds_dm_zhxx", "ads.ads_jds_dm_nbfhz"],
        "regulatory_tables": ["DM_ZHXX", "DM_NBFHZ"],
        "description": "客户内部账户开销户属性、协定存款协议利率与额度、冻结状态及银行账户性质的统一协议主档。",
    },
    {
        "id": "AccountTransaction", "name": "账户交易流水", "domain": "FBC", "fibo_class": "fibo-fbc-pas-caa:AccountTransaction",
        "primary_key": "TRAD_SEQ_ID", "primary_table": "dwd.dwd_trad_oth_trad_seq",
        "backing_tables": ["dwd.dwd_trad_oth_trad_seq", "ads.ads_jds_dm_zhjy", "ads.ads_jds_dm_nbfhzjy", "jg_dm.DM_ZHJY"],
        "regulatory_tables": ["DM_ZHJY", "DM_NBFHZJY"],
        "description": "账户资金收付、内部转账与外部结算的逐笔明细交易流水，贯通核心流水与监管账户交易报送。",
    },
    {
        "id": "TreasuryBankAccount", "name": "司库银行账户", "domain": "FBC", "fibo_class": "fibo-fbc-pas-caa:BankAccount",
        "primary_key": "ACCOUNT_NO, OPENUNITCODE, CRNCYCODE, DAYIDX", "primary_table": "dwd.dwd_sts_tms_clt_bnk_acct",
        "backing_tables": ["dwd.dwd_sts_tms_clt_bnk_acct"],
        "regulatory_tables": [],
        "description": "集团成员单位在外部商业银行开立的司库直联银行账户余额、境内外归属、资金归集与中文报送范围分类视图。",
    },
    {
        "id": "TreasuryBankTransaction", "name": "司库银行交易流水", "domain": "FBC", "fibo_class": "fibo-fbc-pas-caa:LedgerEntry",
        "primary_key": "ACCOUNTNO, ACNTMCODE, TRANSDATE", "primary_table": "dwd.dwd_trd_tms_clt_bnk_acct",
        "backing_tables": ["dwd.dwd_trd_tms_clt_bnk_acct"],
        "regulatory_tables": [],
        "description": "集团成员单位外部银行账户的收付款明细流水，承载国资委报送范围、收付方向、结算路径与对方归属分析。",
    },
    # LOAN: 信贷与担保 (10)
    {
        "id": "CreditFacility", "name": "授信额度协议", "domain": "LOAN", "fibo_class": "fibo-loan-ln-ln:CreditFacility",
        "primary_key": "CRDT_GRTN_ID, CUST_ID", "primary_table": "dwd.dwd_agr_crd_crdt_grtn",
        "backing_tables": ["dwd.dwd_agr_crd_crdt_grtn", "ads.ads_jds_dm_edxx", "jg_dm.DM_EDXX"],
        "regulatory_tables": ["DM_EDXX", "DM_EDZYSFMX"],
        "description": "面向集团成员单位核定的综合授信额度、共享授信品种及用信客户生效注销状态管理。",
    },
    {
        "id": "CreditUsageEvent", "name": "授信额度占用明细", "domain": "LOAN", "fibo_class": "fibo-loan-ln-ln:CommitmentToFund",
        "primary_key": "CRDT_AGMT_ID, PROM_NOTE_ID, ETL_DATE", "primary_table": "dwd.dwd_sts_crd_crdt_grtn_detail",
        "backing_tables": ["dwd.dwd_sts_crd_crdt_grtn_detail", "ads.ads_jds_dm_edzysfmx", "jg_dm.DM_EDZYSFMX"],
        "regulatory_tables": ["DM_EDZYSFMX", "DM_EDXX"],
        "description": "授信品种明细项下借据、承兑与保函的滚存额度占用、释放事件及未动拨额度台账。",
    },
    {
        "id": "LoanContract", "name": "自营贷款协议", "domain": "LOAN", "fibo_class": "fibo-loan-ln-ln:Loan",
        "primary_key": "LOAN_AGMT_ID", "primary_table": "dwd.dwd_agr_crd_loan",
        "backing_tables": ["dwd.dwd_agr_crd_loan", "ads.ads_jds_dm_dkhtxx", "jg_dm.DM_DKHTXX"],
        "regulatory_tables": ["DM_DKHTXX"],
        "description": "流动资金贷款、固定资产贷款等自营信贷主合同，涵盖合同金额、期限、利率产品生效日、担保方式与合同注销终止日。",
    },
    {
        "id": "LoanReceipt", "name": "贷款借据台账", "domain": "LOAN", "fibo_class": "fibo-loan-ln-ln:LoanDrawdown",
        "primary_key": "LOAN_AGMT_ID, PROM_NOTE_ID, ETL_DATE", "primary_table": "dwd.dwd_sts_crd_loan_prom_note",
        "backing_tables": ["dwd.dwd_sts_crd_loan_prom_note", "ads.ads_jds_dm_dkbnmx", "ads.ads_jds_dm_dkhx", "jg_dm.DM_DKBNMX"],
        "regulatory_tables": ["DM_DKBNMX", "DM_XDFHZXX", "DM_DKHX"],
        "description": "贷款合同项下每笔提款借据的每日余额、五级分类、受托支付、减值准备、逾期欠息与核销状态。",
    },
    {
        "id": "EntrustedLoan", "name": "委托贷款协议", "domain": "LOAN", "fibo_class": "fibo-loan-ln-ln:SyndicatedLoan",
        "primary_key": "CMT_LOAN_AGMT_ID, PROM_NOTE_ID", "primary_table": "dwd.dwd_agr_crd_cmt_loan",
        "backing_tables": ["dwd.dwd_agr_crd_cmt_loan", "ads.ads_jds_dm_wtywxx", "jg_dm.DM_WTYWXX"],
        "regulatory_tables": ["DM_WTYWXX"],
        "description": "集团成员单位委托财务公司发放的委托贷款合约、委托人/借款人关系、实收手续费及表外余额。",
    },
    {
        "id": "LoanTransaction", "name": "信贷放还款流水", "domain": "LOAN", "fibo_class": "fibo-loan-ln-ln:LoanPaymentSchedule",
        "primary_key": "TRD_ID, PROM_NOTE_ID", "primary_table": "dwd.dwd_trd_crd_loan",
        "backing_tables": ["dwd.dwd_trd_crd_loan", "dwd.dwd_sts_crd_paybk", "ads.ads_jds_dm_hkmx", "jg_dm.DM_HKMX"],
        "regulatory_tables": ["DM_HKMX"],
        "description": "信贷放款发放、本金归还、结息扣款及还款申请核销关联记录。",
    },
    {
        "id": "GuaranteeCollateral", "name": "担保与抵质押", "domain": "LOAN", "fibo_class": "fibo-loan-ln-ln:Collateral",
        "primary_key": "GUART_AGMT_ID, CLATRL_ID", "primary_table": "dwd.dwd_agr_crd_loan_guart",
        "backing_tables": [
            "dwd.dwd_agr_crd_loan_guart", "dwd.dwd_rsc_clatrl_clatrl",
            "ads.ads_jds_dm_dbhtxx", "ads.ads_jds_dm_dzymx", "ads.ads_jds_dm_bzrmx", "jg_dm.DM_DBHTXX",
        ],
        "regulatory_tables": ["DM_DBHTXX", "DM_DZYMX", "DM_BZRMX"],
        "description": "以 AC 从合同为枢纽的保证合同、保证人明细、抵押物与质押品估值及风险缓释覆盖关系。",
    },
    {
        "id": "GuaranteeLetter", "name": "保函业务协议", "domain": "LOAN", "fibo_class": "fibo-fbc-dae-gty:Guarantee",
        "primary_key": "BIZ_NO", "primary_table": "dwd.dwd_agr_crd_guart",
        "backing_tables": ["dwd.dwd_agr_crd_guart", "ads.ads_jds_dm_edxx", "ads.ads_jds_dm_dkbwmx"],
        "regulatory_tables": ["DM_EDXX", "DM_DKBWMX"],
        "description": "融资性保函与非融资性保函协议主档，区分单项与授信项下额度占用及实收保函手续费。",
    },
    {
        "id": "FinancialLease", "name": "融资租赁与租金计划", "domain": "LOAN", "fibo_class": "fibo-fbc-dae-dbt:Lease",
        "primary_key": "PYMT_PLAN_NUM, CONT_CODE", "primary_table": "dwd.dwd_sts_fnls_pymt_plan",
        "backing_tables": ["dwd.dwd_sts_fnls_pymt_plan", "ads.ads_jds_dm_hkjhb", "jg_dm.DM_HKJHB"],
        "regulatory_tables": ["DM_HKJHB"],
        "description": "融资租赁合同及分期租金支付计划，覆盖期次、应还本息、起息日与到期日。",
    },
    {
        "id": "InsuranceAgencyPolicy", "name": "保险代理保单", "domain": "LOAN", "fibo_class": "fibo-fbc-fi-fi:FinancialInstrument",
        "primary_key": "PLCY_NO", "primary_table": "dwd.dwd_agr_ins_agcy_plcy",
        "backing_tables": ["dwd.dwd_agr_ins_agcy_plcy", "ads.ads_jds_dm_dkbwmx"],
        "regulatory_tables": ["DM_DKBWMX"],
        "description": "保单代理业务主档，记录保单实际签发日、承保期限及关联表外信贷业务明细。",
    },
    # BILL: 票据与贸融 (3)
    {
        "id": "CommercialBill", "name": "司库商业汇票", "domain": "BILL", "fibo_class": "fibo-fbc-fi-fi:PromissoryNote",
        "primary_key": "BILL_NO, SUB_RANGE, ETL_DATE", "primary_table": "dwd.dwd_sts_tms_bill_rcvb",
        "backing_tables": ["dwd.dwd_sts_tms_bill_rcvb", "dwd.dwd_sts_tms_bill_pybl"],
        "regulatory_tables": [],
        "description": "集团司库统一纳管的应收票据与应付票据持仓状态、票面金额与到期结构。",
    },
    {
        "id": "AcceptanceBill", "name": "承兑汇票协议", "domain": "BILL", "fibo_class": "fibo-fbc-fi-fi:NegotiableInstrument",
        "primary_key": "BILL_NO, SUB_RANGE", "primary_table": "dwd.dwd_agr_crd_acpt",
        "backing_tables": ["dwd.dwd_agr_crd_acpt", "dwd.dwd_sts_crd_bill", "ads.ads_jds_dm_dkbwmx", "ads.ads_jds_dm_pjjbxx", "jg_dm.DM_DKBWMX"],
        "regulatory_tables": ["DM_DKBWMX", "DM_PJJBXX"],
        "description": "财务公司承兑开立的商业汇票协议、保证金比例、电票结清与节假日顺延及表外风险敞口。",
    },
    {
        "id": "FactoringContract", "name": "保理与贸易融资", "domain": "BILL", "fibo_class": "fibo-fbc-dae-dbt:CreditAgreement",
        "primary_key": "FACT_ID", "primary_table": "dwd.dwd_agr_ti_fact",
        "backing_tables": ["dwd.dwd_agr_ti_fact", "ods.ods_ftms_ti_factinfo", "ads.ads_jds_dm_myrzxx", "jg_dm.DM_MYRZXX"],
        "regulatory_tables": ["DM_MYRZXX"],
        "description": "基于应收账款转让的国内买卖方保理及贸易融资协议、买方信用代码与融资回款管理。",
    },
    # SEC: 证券与同业 (6)
    {
        "id": "BondInstrument", "name": "债券与存单工具", "domain": "SEC", "fibo_class": "fibo-sec-dbt-bnd:DebtInstrument",
        "primary_key": "BOND_CD", "primary_table": "dwd.dwd_prd_mkt_bond_bsc_info",
        "backing_tables": [
            "dwd.dwd_prd_mkt_bond_bsc_info", "dwd.dwd_prd_mkt_fin_instrm",
            "ads.ads_jds_dm_zqjcxx", "ads.ads_jds_dm_jrgjxx",
        ],
        "regulatory_tables": ["DM_ZQJCXX", "DM_JRGJXX"],
        "description": "债券、同业存单及公募基金等金融市场工具统一主档，涵盖发行人、评级、期限与票息要素。",
    },
    {
        "id": "BondHolding", "name": "债券投资持仓", "domain": "SEC", "fibo_class": "fibo-sec-dbt-bnd:Bond",
        "primary_key": "BOND_CD, ETL_DATE", "primary_table": "dwd.dwd_sts_mkt_bond_pos",
        "backing_tables": ["dwd.dwd_sts_mkt_bond_pos", "ads.ads_jds_dm_cyzqtcmx", "jg_dm.DM_CYZQTCMX"],
        "regulatory_tables": ["DM_CYZQTCMX"],
        "description": "财务公司自营债券投资头寸、账面余额、公允价值、票面利率与久期持仓明细。",
    },
    {
        "id": "FundInvestment", "name": "基金与非债投资", "domain": "SEC", "fibo_class": "fibo-sec-fund-fund:InvestmentFund",
        "primary_key": "BIZ_NO, ETL_DATE", "primary_table": "dwd.dwd_sts_mkt_non_bond_invmt",
        "backing_tables": ["dwd.dwd_sts_mkt_non_bond_invmt", "dwd.dwd_prd_mkt_fin_instrm", "ads.ads_jds_dm_fztzmx", "jg_dm.DM_FZTZMX"],
        "regulatory_tables": ["DM_FZTZMX"],
        "description": "货币基金、债券基金、权益及其他非债金融工具投资份额、账面净值与损益持仓。",
    },
    {
        "id": "RepoContract", "name": "债券回购合约", "domain": "SEC", "fibo_class": "fibo-sec-dbt-dbti:RepurchaseAgreement",
        "primary_key": "BIZ_NO, ETL_DATE", "primary_table": "dwd.dwd_sts_mkt_repo",
        "backing_tables": ["dwd.dwd_sts_mkt_repo", "ads.ads_jds_dm_hgywmx", "jg_dm.DM_HGYWMX"],
        "regulatory_tables": ["DM_HGYWMX"],
        "description": "银行间市场质押式与买断式回购成交合约、质押券、对手方、起息到期日与回购利率。",
    },
    {
        "id": "InterbankPlacement", "name": "同业资金往来", "domain": "SEC", "fibo_class": "fibo-fbc-pas-caa:InterbankDeposit",
        "primary_key": "BIZ_NO, ETL_DATE", "primary_table": "dwd.dwd_sts_mkt_int_bank_fund",
        "backing_tables": ["dwd.dwd_sts_mkt_int_bank_fund", "ads.ads_jds_dm_tyzjywmx", "jg_dm.DM_TYZJYWMX"],
        "regulatory_tables": ["DM_TYZJYWMX", "DM_NBFHZ"],
        "description": "同业存单、存放同业、同业拆借与同业银行账户的统一流动性头寸、减值准备与计息明细。",
    },
    {
        "id": "MarketFundTransaction", "name": "资金与市场交易流水", "domain": "SEC", "fibo_class": "fibo-fbc-pas-caa:TransactionEvent",
        "primary_key": "TRAD_NO", "primary_table": "dwd.dwd_trd_mkt_fund",
        "backing_tables": ["dwd.dwd_trd_mkt_fund", "ads.ads_jds_dm_zjjy", "ads.ads_jds_dm_nbfhzjy"],
        "regulatory_tables": ["DM_ZJJY", "DM_NBFHZJY"],
        "description": "金融市场自营资金交易、存单与基金申赎及内部户资金往来逐笔交易流水。",
    },
    # FND: 财务与总账 (5)
    {
        "id": "LedgerSubject", "name": "会计科目体系", "domain": "FND", "fibo_class": "fibo-fnd-acc-aeq:AccountingAccount",
        "primary_key": "ORG_ID, SUBJ_ID", "primary_table": "dwd.dwd_fin_subj_info",
        "backing_tables": ["dwd.dwd_fin_subj_info"],
        "regulatory_tables": [],
        "description": "多级树状会计科目字典，定义上下级科目归属、余额方向与资产负债损益分类。",
    },
    {
        "id": "LedgerBalance", "name": "总账与分户余额", "domain": "FND", "fibo_class": "fibo-fnd-acc-cur:MonetaryAmount",
        "primary_key": "SUBJ_ID, ETL_DATE", "primary_table": "dwd.dwd_fin_subj_bal",
        "backing_tables": ["dwd.dwd_fin_subj_bal", "dwd.dwd_fin_genr_ldgr_acont_asb", "ads.ads_jds_dm_zzhb", "jg_dm.DM_ZZHB"],
        "regulatory_tables": ["DM_ZZHB", "DM_NBFHZ"],
        "description": "日终总账科目汇总余额与内部核算分户账，支撑财务报表、监管总账核对与业财总分勾稽。",
    },
    {
        "id": "InterestAccrual", "name": "每日计提与结息", "domain": "FND", "fibo_class": "fibo-fbc-dae-dbt:Interest",
        "primary_key": "INTR_REC_ID", "primary_table": "dwd.dwd_trad_fin_intr_accr",
        "backing_tables": ["dwd.dwd_trad_fin_intr_accr", "ads.ads_jds_dm_jxjxmx"],
        "regulatory_tables": ["DM_JXJXMX"],
        "description": "存款计提、存款结息与贷款计提结息四源统一流水，贯通 JT/LX/JX 单号与利息收支核算。",
    },
    {
        "id": "AccountingVoucher", "name": "总账凭证与分录", "domain": "FND", "fibo_class": "fibo-fnd-acc-aeq:AccountingTransaction",
        "primary_key": "VCHR_NO, ETL_DATE", "primary_table": "dwd.dwd_trad_oth_vchr_daily",
        "backing_tables": ["dwd.dwd_trad_oth_vchr_daily", "dwd.dwd_trad_oth_vchr_entry", "ads.ads_jds_dm_xdfhzmx"],
        "regulatory_tables": ["DM_XDFHZMX"],
        "description": "总账业务凭证主表与借贷分录明细，支撑信贷分户账流水溯源与日备付金资金流入流出加工。",
    },
    {
        "id": "ExchangeRatePricing", "name": "汇率与市场定价基准", "domain": "FND", "fibo_class": "fibo-fnd-acc-cur:ExchangeRate",
        "primary_key": "ORIG_CURR, CVRT_CURR, ETL_DATE", "primary_table": "dim.dim_exch_rate",
        "backing_tables": ["dim.dim_exch_rate", "dwd.dwd_prd_prc", "ods.ods_mkt_market_rates"],
        "regulatory_tables": ["DM_HL"],
        "description": "外管局汇率中间价、LPR 与 SHIBOR 等外部市场利率及产品定价基准表，支撑外币折算与贷款定价分析。",
    },
    # IND: 指标、预警与监管 (4)
    {
        "id": "FinanceMetric", "name": "财司经营指标", "domain": "IND", "fibo_class": "fibo-ind-ind-ind:FinancialIndicator",
        "primary_key": "METRIC_CODE, DATA_DT", "primary_table": "dws.dws_metric_val",
        "backing_tables": ["dws.dws_metric_val", "dws.dws_metric_info"],
        "regulatory_tables": [],
        "description": "面向财务公司经营管理与监管监测的统一轻汇指标结果层与指标定义目录，支持多维动态切片。",
    },
    {
        "id": "TreasuryMetric", "name": "司库经营指标", "domain": "IND", "fibo_class": "fibo-ind-ind-ind:EconomicIndicator",
        "primary_key": "METRIC_CODE, DATA_DT", "primary_table": "dws.dws_metric_val_st",
        "backing_tables": ["dws.dws_metric_val_st", "dws.dws_metric_info"],
        "regulatory_tables": [],
        "description": "面向集团司库资金归集、银行账户、票据与债务融资的统一指标结果层与口径目录。",
    },
    {
        "id": "PaymentRiskEvent", "name": "支付风险预警事件", "domain": "IND", "fibo_class": "fibo-fnd-arr-asmt:AssessmentEvent",
        "primary_key": "EVENT_KEY", "primary_table": "ads.ads_risk_event",
        "backing_tables": ["ads.ads_risk_event", "ads.ads_risk_metric"],
        "regulatory_tables": [],
        "description": "覆盖 23 条支付风险规则与 208 项监测指标的异常支付预警事件与规则命中台账。",
    },
    {
        "id": "LiquidityForecast", "name": "流动性流出预测", "domain": "IND", "fibo_class": "fibo-ind-ind-ind:MarketRate",
        "primary_key": "ETL_DATE, PRED_MONTH", "primary_table": "ads.ads_tfd_liquidity_pred",
        "backing_tables": ["ads.ads_tfd_liquidity_pred", "ads.ads_tfd_daily_liquidity"],
        "regulatory_tables": [],
        "description": "基于总账分录日备付金底稿与高斯核密度估计产出的滚动 12 个月大额资金流出预测结果。",
    },
]
_FIN_OBJECT_BY_ID = {o["id"]: o for o in _FIN_OBJECT_TYPES}

_FIN_LINK_TYPES: list[dict[str, Any]] = [
    # 组织与主数据关联
    {"id": "org_customer", "source": "Organization", "target": "CorporateCustomer", "predicate": "manages", "label": "管辖客户", "cardinality": "1:N", "join_key": "ORG_ID", "kind": "ASSOCIATION"},
    {"id": "org_mdm", "source": "GroupMasterData", "target": "Organization", "predicate": "standardizes", "label": "主数据同步组织", "cardinality": "1:1", "join_key": "HTORGANIZATION_CODE", "kind": "ASSOCIATION"},
    {"id": "org_subject", "source": "Organization", "target": "LedgerSubject", "predicate": "definesAccount", "label": "设置科目", "cardinality": "1:N", "join_key": "ORG_ID", "kind": "ASSOCIATION"},
    {"id": "org_fund", "source": "Organization", "target": "FundInvestment", "predicate": "investsIn", "label": "持有基金投资", "cardinality": "1:N", "join_key": "ORG_ID", "kind": "ASSOCIATION"},
    {"id": "cust_rel", "source": "CorporateCustomer", "target": "RelatedParty", "predicate": "hasRelatedParty", "label": "股权与关联方", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "cust_ext_credit", "source": "CorporateCustomer", "target": "ExternalEnterpriseCredit", "predicate": "enrichedBy", "label": "工商征信映射", "cardinality": "1:1", "join_key": "UNFY_SCTY_CRDT_CODE", "kind": "ASSOCIATION"},
    # 客户与账户/结算关联
    {"id": "cust_acct_master", "source": "CorporateCustomer", "target": "CustomerAccountMaster", "predicate": "opensAccount", "label": "开立内部账户", "cardinality": "1:N", "join_key": "CUST_NO", "kind": "ASSOCIATION"},
    {"id": "cust_dep", "source": "CorporateCustomer", "target": "DepositAccount", "predicate": "holdsAccount", "label": "持有存款分户", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "acct_master_dep", "source": "CustomerAccountMaster", "target": "DepositAccount", "predicate": "governsBalance", "label": "主档对应分户", "cardinality": "1:N", "join_key": "ACCT_NO", "kind": "ASSOCIATION"},
    {"id": "cust_bank", "source": "CorporateCustomer", "target": "TreasuryBankAccount", "predicate": "holdsBankAccount", "label": "持有银行账户", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "bank_acct_tx", "source": "TreasuryBankAccount", "target": "TreasuryBankTransaction", "predicate": "generatesBankFlow", "label": "银行账户流水", "cardinality": "1:N", "join_key": "ACCOUNT_NO", "kind": "ASSOCIATION"},
    {"id": "dep_agmt", "source": "DepositAccount", "target": "DepositAgreement", "predicate": "governedBy", "label": "适用存款协议", "cardinality": "N:1", "join_key": "DPST_AGMT_ID", "kind": "ASSOCIATION"},
    {"id": "dep_tx", "source": "DepositAccount", "target": "AccountTransaction", "predicate": "generates", "label": "产生交易流水", "cardinality": "1:N", "join_key": "SUB_ACCT_NO", "kind": "ASSOCIATION"},
    {"id": "dep_subj", "source": "DepositAccount", "target": "LedgerSubject", "predicate": "postsTo", "label": "归属会计科目", "cardinality": "N:1", "join_key": "SUBJ_ID", "kind": "ASSOCIATION"},
    {"id": "dep_intr", "source": "DepositAccount", "target": "InterestAccrual", "predicate": "accruesInterest", "label": "存款计提结息", "cardinality": "1:N", "join_key": "SUB_ACCT_NO", "kind": "ASSOCIATION"},
    # 客户与信贷/担保/保函/租赁/保单关联
    {"id": "cust_facility", "source": "CorporateCustomer", "target": "CreditFacility", "predicate": "grantedFacility", "label": "获批授信", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "facility_usage", "source": "CreditFacility", "target": "CreditUsageEvent", "predicate": "tracksUsage", "label": "授信占用明细", "cardinality": "1:N", "join_key": "CRDT_AGMT_ID", "kind": "ASSOCIATION"},
    {"id": "cust_loan", "source": "CorporateCustomer", "target": "LoanContract", "predicate": "borrowsVia", "label": "签署贷款协议", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "cust_cmt_loan", "source": "CorporateCustomer", "target": "EntrustedLoan", "predicate": "entrustsLoan", "label": "委托贷款关系", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "cust_guart_letter", "source": "CorporateCustomer", "target": "GuaranteeLetter", "predicate": "appliesGuarantee", "label": "申请保函协议", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "cust_lease", "source": "CorporateCustomer", "target": "FinancialLease", "predicate": "leasesVia", "label": "融资租赁合同", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "cust_ins_plcy", "source": "CorporateCustomer", "target": "InsuranceAgencyPolicy", "predicate": "insuresVia", "label": "投保代理保单", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "facility_loan", "source": "CreditFacility", "target": "LoanContract", "predicate": "authorizes", "label": "占用授信额度", "cardinality": "1:N", "join_key": "CRDT_GRTN_ID", "kind": "ASSOCIATION"},
    {"id": "facility_acpt", "source": "CreditFacility", "target": "AcceptanceBill", "predicate": "authorizes", "label": "占用承兑额度", "cardinality": "1:N", "join_key": "CRDT_GRTN_ID", "kind": "ASSOCIATION"},
    {"id": "facility_guart_letter", "source": "CreditFacility", "target": "GuaranteeLetter", "predicate": "authorizesGuarantee", "label": "占用保函额度", "cardinality": "1:N", "join_key": "CRDT_GRTN_ID", "kind": "ASSOCIATION"},
    {"id": "loan_receipt", "source": "LoanContract", "target": "LoanReceipt", "predicate": "executesAs", "label": "放款形成借据", "cardinality": "1:N", "join_key": "LOAN_AGMT_ID", "kind": "ASSOCIATION"},
    {"id": "loan_guart", "source": "LoanContract", "target": "GuaranteeCollateral", "predicate": "securedBy", "label": "关联担保押品", "cardinality": "1:N", "join_key": "LOAN_AGMT_ID", "kind": "ASSOCIATION"},
    {"id": "receipt_tx", "source": "LoanReceipt", "target": "LoanTransaction", "predicate": "recordsFlow", "label": "放还款流水", "cardinality": "1:N", "join_key": "PROM_NOTE_ID", "kind": "ASSOCIATION"},
    {"id": "receipt_intr", "source": "LoanReceipt", "target": "InterestAccrual", "predicate": "accruesLoanInterest", "label": "贷款计提结息", "cardinality": "1:N", "join_key": "PROM_NOTE_ID", "kind": "ASSOCIATION"},
    {"id": "loan_pricing", "source": "ExchangeRatePricing", "target": "LoanContract", "predicate": "benchmarksRate", "label": "LPR定价基准", "cardinality": "1:N", "join_key": "PRICE_STRUCT", "kind": "ASSOCIATION"},
    # 票据与保理关联
    {"id": "cust_bill", "source": "CorporateCustomer", "target": "CommercialBill", "predicate": "holdsBill", "label": "持有商业汇票", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    {"id": "cust_factoring", "source": "CorporateCustomer", "target": "FactoringContract", "predicate": "financesVia", "label": "办理保理融资", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "ASSOCIATION"},
    # 证券与同业金融市场关联
    {"id": "fi_interbank", "source": "FinancialInstitution", "target": "InterbankPlacement", "predicate": "counterpartyOf", "label": "同业资金对手", "cardinality": "1:N", "join_key": "INT_BANK_CUST_ID", "kind": "ASSOCIATION"},
    {"id": "fi_repo", "source": "FinancialInstitution", "target": "RepoContract", "predicate": "counterpartyOf", "label": "回购交易对手", "cardinality": "1:N", "join_key": "INT_BANK_CUST_ID", "kind": "ASSOCIATION"},
    {"id": "fi_bond_instrm", "source": "FinancialInstitution", "target": "BondInstrument", "predicate": "issuesInstrument", "label": "发行债券存单", "cardinality": "1:N", "join_key": "INT_BANK_CUST_ID", "kind": "ASSOCIATION"},
    {"id": "instrm_bond_pos", "source": "BondInstrument", "target": "BondHolding", "predicate": "heldAsPosition", "label": "形成债券持仓", "cardinality": "1:N", "join_key": "BOND_CD", "kind": "ASSOCIATION"},
    {"id": "instrm_fund_pos", "source": "BondInstrument", "target": "FundInvestment", "predicate": "heldAsFund", "label": "形成非债投资", "cardinality": "1:N", "join_key": "FIN_INSTRM_CD", "kind": "ASSOCIATION"},
    {"id": "bond_repo", "source": "BondHolding", "target": "RepoContract", "predicate": "pledgedIn", "label": "质押用于回购", "cardinality": "1:N", "join_key": "BOND_CD", "kind": "ASSOCIATION"},
    {"id": "interbank_mkt_tx", "source": "InterbankPlacement", "target": "MarketFundTransaction", "predicate": "settlesVia", "label": "资金交割流水", "cardinality": "1:N", "join_key": "BIZ_NO", "kind": "ASSOCIATION"},
    {"id": "bond_mkt_tx", "source": "BondHolding", "target": "MarketFundTransaction", "predicate": "tradesVia", "label": "债券交易流水", "cardinality": "1:N", "join_key": "BOND_CD", "kind": "ASSOCIATION"},
    # 财务总账与凭证/汇率关联
    {"id": "subj_bal", "source": "LedgerSubject", "target": "LedgerBalance", "predicate": "summarizesTo", "label": "层级上卷余额", "cardinality": "1:N", "join_key": "SUBJ_ID", "kind": "AGGREGATE"},
    {"id": "voucher_bal", "source": "AccountingVoucher", "target": "LedgerBalance", "predicate": "postsBalance", "label": "凭证过账总账", "cardinality": "N:1", "join_key": "SUBJ_ID", "kind": "AGGREGATE"},
    {"id": "fx_bal", "source": "ExchangeRatePricing", "target": "LedgerBalance", "predicate": "convertsCurrency", "label": "外币折算汇率", "cardinality": "1:N", "join_key": "ORIG_CURR", "kind": "ASSOCIATION"},
    {"id": "voucher_liq", "source": "AccountingVoucher", "target": "LiquidityForecast", "predicate": "drivesForecast", "label": "备付金驱动预测", "cardinality": "N:1", "join_key": "VCHR_DT", "kind": "AGGREGATE"},
    # 经营指标与风险监控汇总关联
    {"id": "tx_pay_risk", "source": "AccountTransaction", "target": "PaymentRiskEvent", "predicate": "triggersAlert", "label": "触发支付预警", "cardinality": "N:1", "join_key": "CUST_ACC_CODE", "kind": "AGGREGATE"},
    {"id": "dep_fmetric", "source": "DepositAccount", "target": "FinanceMetric", "predicate": "aggregatesTo", "label": "汇总存款指标", "cardinality": "N:1", "join_key": "FC-DEP-*", "kind": "AGGREGATE"},
    {"id": "loan_fmetric", "source": "LoanContract", "target": "FinanceMetric", "predicate": "aggregatesTo", "label": "汇总信贷指标", "cardinality": "N:1", "join_key": "FC-CRD-*", "kind": "AGGREGATE"},
    {"id": "cmt_fmetric", "source": "EntrustedLoan", "target": "FinanceMetric", "predicate": "aggregatesTo", "label": "汇总委贷指标", "cardinality": "N:1", "join_key": "FC-CRD-*", "kind": "AGGREGATE"},
    {"id": "acpt_fmetric", "source": "AcceptanceBill", "target": "FinanceMetric", "predicate": "aggregatesTo", "label": "汇总承兑指标", "cardinality": "N:1", "join_key": "FC-CRD-*", "kind": "AGGREGATE"},
    {"id": "interbank_fmetric", "source": "InterbankPlacement", "target": "FinanceMetric", "predicate": "aggregatesTo", "label": "汇总资金资产指标", "cardinality": "N:1", "join_key": "FC-AST-*", "kind": "AGGREGATE"},
    {"id": "bal_fmetric", "source": "LedgerBalance", "target": "FinanceMetric", "predicate": "aggregatesTo", "label": "汇总财务指标", "cardinality": "N:1", "join_key": "FC-FNS-*", "kind": "AGGREGATE"},
    {"id": "cust_fmetric", "source": "CorporateCustomer", "target": "FinanceMetric", "predicate": "slicesMetric", "label": "客户维度切片", "cardinality": "1:N", "join_key": "CUST_ID", "kind": "AGGREGATE"},
    {"id": "bill_tmetric", "source": "CommercialBill", "target": "TreasuryMetric", "predicate": "aggregatesTo", "label": "汇总票据指标", "cardinality": "N:1", "join_key": "ST-BIL-*", "kind": "AGGREGATE"},
    {"id": "bank_tmetric", "source": "TreasuryBankAccount", "target": "TreasuryMetric", "predicate": "aggregatesTo", "label": "汇总账户指标", "cardinality": "N:1", "join_key": "ST-ACS-*", "kind": "AGGREGATE"},
    {"id": "bank_tx_tmetric", "source": "TreasuryBankTransaction", "target": "TreasuryMetric", "predicate": "aggregatesTo", "label": "汇总结算流量指标", "cardinality": "N:1", "join_key": "ST-ACS-*", "kind": "AGGREGATE"},
    {"id": "bond_fmetric", "source": "BondHolding", "target": "FinanceMetric", "predicate": "aggregatesTo", "label": "汇总债券投资指标", "cardinality": "N:1", "join_key": "FC-AST-*", "kind": "AGGREGATE"},
]

_FIN_SHARED_DIMENSIONS: list[dict[str, Any]] = [
    {"id": "cust_id", "name": "统一客户标识", "dim_type": "ENTITY", "column": "CUST_ID", "source_table": "dwd.dwd_clt_sng_corp_bsc_stas", "code_set": "", "description": "贯通法人客户主档、存款账户、授信、贷款、票据与经营指标的唯一主体标识。"},
    {"id": "int_bank_cust_id", "name": "同业金融机构标识", "dim_type": "ENTITY", "column": "INT_BANK_CUST_ID", "source_table": "dwd.dwd_clt_int_bank_info", "code_set": "", "description": "贯通银行、券商、基金、信托同业客户档案、债券发行、回购及同业资金往来的统一同业编号。"},
    {"id": "org_id", "name": "组织机构维度", "dim_type": "ENTITY", "column": "ORG_ID", "source_table": "dwd.dwd_org_info", "code_set": "", "description": "多级组织机构树与业务归属口径，用于核算单元汇总与跨机构对比分析。"},
    {"id": "sub_acct_no", "name": "存款分户账号", "dim_type": "ENTITY", "column": "SUB_ACCT_NO", "source_table": "dwd.dwd_sts_dep", "code_set": "", "description": "财务公司内部账户唯一编号，关联存款分户、存款协议、账户流水、计提结息与总分核对。"},
    {"id": "bond_cd", "name": "债券与存单代码", "dim_type": "ENTITY", "column": "BOND_CD", "source_table": "dwd.dwd_prd_mkt_bond_bsc_info", "code_set": "", "description": "统一标识债券与同业存单的基础金融工具编码，贯通发行信息、自营持仓、质押回购与资金交易。"},
    {"id": "subj_id", "name": "会计科目维度", "dim_type": "HIERARCHY", "column": "SUBJ_ID", "source_table": "dwd.dwd_fin_subj_info", "code_set": "", "description": "支持父级科目自动上卷与资产/负债/权益/损益方向判定的标准树形科目体系。"},
    {"id": "curr_cd", "name": "币种代码维度", "dim_type": "CODE", "column": "CURR_CD", "source_table": "dwd.dwd_sts_dep", "code_set": "DM0029", "description": "ISO 三位标准币种编码（CNY/USD/EUR/HKD 等），用于多币种余额折算与分币种核算。"},
    {"id": "etl_date", "name": "业务切片日期", "dim_type": "TIME", "column": "ETL_DATE", "source_table": "dwd.dwd_fin_subj_bal", "code_set": "", "description": "全库统一日终数据切片键（YYYYMMDD / YYYY-MM-DD），保证时点余额与期间流量口径一致。"},
]


def _is_bound_enum_std(std_txt: str) -> bool:
    st = (std_txt or "").strip()
    return bool(st) and st not in ("待引用", "未绑定", "无", "-", "—")


def _load_enum_governance_summary() -> dict[str, Any]:
    row = gov_store.query_one("SELECT v FROM kv_meta WHERE k='ont_enum_summary'")
    if row and row.get("v"):
        try:
            return json.loads(row["v"])
        except Exception:
            pass
    st_row = gov_store.query_one(
        "SELECT COUNT(*) AS fcnt, COUNT(DISTINCT table_id) AS tcnt, "
        "SUM(CASE WHEN direct_std != '' AND direct_std != '待引用' THEN 1 ELSE 0 END) AS bcnt, "
        "SUM(missing_cnt) AS mcnt FROM ont_field_enum_stats"
    ) or {}
    fcnt = int(st_row.get("fcnt") or 0)
    bcnt = int(st_row.get("bcnt") or 0)
    return {
        "snapshot_date": "2026-12-11",
        "dwd_tables": int(st_row.get("tcnt") or 0),
        "enum_fields": fcnt,
        "bound_fields": bcnt,
        "unbound_fields": max(0, fcnt - bcnt),
        "binding_rate": round(bcnt / fcnt * 100, 2) if fcnt else 0.0,
        "missing_label_groups": int(st_row.get("mcnt") or 0),
    }


def _collect_object_metric_codes(
    backing_tables: list[str],
    lin_idx: dict[str, Any],
    metrics_by_table: dict[str, list[str]],
) -> list[str]:
    """同时从血缘边与 meta_metrics.source_table 汇聚对象关联指标（去重保序）。"""
    seen: set[str] = set()
    out: list[str] = []

    def _add(code: str) -> None:
        c = code.strip().upper()
        if c and c not in seen:
            seen.add(c)
            out.append(c)

    for bt in backing_tables:
        bt_l = bt.lower()
        short = bt_l.split(".", 1)[-1]
        for e in lin_idx["out_edges"].get(bt_l, []):
            if str(e["tgt"]).startswith("metric."):
                _add(str(e["tgt"])[7:])
        if bt_l in ("dws.dws_metric_val", "dws.dws_metric_val_st"):
            for e in lin_idx["in_edges"].get(bt_l, []):
                if str(e["src"]).startswith("metric."):
                    _add(str(e["src"])[7:])
        for mc in metrics_by_table.get(bt_l, []):
            _add(mc)
        for mc in metrics_by_table.get(short, []):
            _add(mc)
    return out


def get_ontology_model() -> dict[str, Any]:
    """构建规范化三层金融本体模型 v3.0(L1 FIBO概念本体 -> L2 物理表/指标定义/DWD码值分析 -> L3 MCP/JSON-LD服务)。"""
    gov_store.ensure_initialized()
    lin_idx = _get_lineage_index()
    live_map, live_ok = get_live_tables()

    all_tids: list[str] = []
    for o in _FIN_OBJECT_TYPES:
        all_tids.extend(o["backing_tables"])
    uniq_tids = list(dict.fromkeys(t.lower() for t in all_tids))

    meta_by_id: dict[str, dict[str, Any]] = {}
    cols_by_id: dict[str, list[dict[str, Any]]] = {}
    enum_stats_by_tbl: dict[str, dict[str, int]] = {}
    if uniq_tids:
        ph = ", ".join("?" * len(uniq_tids))
        for r in gov_store.query_all(f"SELECT * FROM meta_tables WHERE id IN ({ph})", uniq_tids):
            meta_by_id[r["id"]] = r
        for c in gov_store.query_all(
            f"SELECT table_id, ordinal_pos, column_name, data_type, db_comment, custom_cn, is_pk, de_code, code_set, code_set_name "
            f"FROM meta_columns WHERE table_id IN ({ph}) ORDER BY is_pk DESC, (code_set != '' OR de_code != '') DESC, ordinal_pos ASC",
            uniq_tids,
        ):
            lst = cols_by_id.setdefault(c["table_id"], [])
            if len(lst) < 12:
                lst.append({
                    "name": c["column_name"],
                    "cn": c["custom_cn"] or c["db_comment"] or "",
                    "type": c["data_type"] or "",
                    "pk": bool(c["is_pk"]),
                    "de_code": c["de_code"] or "",
                    "code_set": c["code_set"] or "",
                    "code_set_name": c["code_set_name"] or "",
                })
        for er in gov_store.query_all(
            f"SELECT table_id, COUNT(*) AS fcnt, "
            f"SUM(CASE WHEN direct_std != '' AND direct_std != '待引用' THEN 1 ELSE 0 END) AS bcnt, "
            f"SUM(distinct_cnt) AS dcnt, SUM(verified_cnt) AS vcnt, SUM(missing_cnt) AS mcnt "
            f"FROM ont_field_enum_stats WHERE table_id IN ({ph}) GROUP BY table_id",
            uniq_tids,
        ):
            enum_stats_by_tbl[er["table_id"]] = {
                "field_count": int(er["fcnt"] or 0),
                "bound_count": int(er["bcnt"] or 0),
                "distinct_values": int(er["dcnt"] or 0),
                "verified_values": int(er["vcnt"] or 0),
                "missing_values": int(er["mcnt"] or 0),
            }

    bi_cnt_by_metric: dict[str, int] = {
        r["metric_code"].upper(): int(r["cnt"] or 0)
        for r in gov_store.query_all("SELECT UPPER(metric_code) AS metric_code, COUNT(*) AS cnt FROM lineage_bi_metrics GROUP BY UPPER(metric_code)")
    }
    metrics_by_code: dict[str, dict[str, Any]] = {}
    metrics_by_table: dict[str, list[str]] = {}
    for r in gov_store.query_all(
        "SELECT metric_code, metric_name, lvl1_type, lvl2_type, metric_unit, metric_freq, source_table, metric_desc, metric_exp, valid_dim, is_del "
        "FROM meta_metrics"
    ):
        mc = r["metric_code"].upper()
        metrics_by_code[mc] = r
        st = (r["source_table"] or "").strip().lower()
        if st:
            for tbl_tok in re.findall(r"\b(?:[a-z0-9_]+\.)?[a-z0-9_]+\b", st):
                metrics_by_table.setdefault(tbl_tok, []).append(mc)
                if "." in tbl_tok:
                    metrics_by_table.setdefault(tbl_tok.split(".", 1)[1], []).append(mc)

    stats_row = gov_store.query_one("""
        SELECT (SELECT COUNT(*) FROM meta_metrics) AS metrics,
               (SELECT COUNT(*) FROM meta_metrics WHERE COALESCE(is_del,'0') != '1') AS active_metrics,
               (SELECT COUNT(*) FROM std_elements) AS std_elements,
               (SELECT COUNT(*) FROM std_code_values) AS code_values,
               (SELECT COUNT(*) FROM reg_mappings) AS reg_tables,
               (SELECT COUNT(*) FROM bi_views) AS bi_views,
               (SELECT COUNT(*) FROM ont_identifications) AS identifications,
               (SELECT COUNT(*) FROM ont_relations) AS verified_relations
    """) or {}
    enum_gov = _load_enum_governance_summary()

    deg_map: dict[str, int] = {o["id"]: 0 for o in _FIN_OBJECT_TYPES}
    for lk in _FIN_LINK_TYPES:
        deg_map[lk["source"]] = deg_map.get(lk["source"], 0) + 1
        deg_map[lk["target"]] = deg_map.get(lk["target"], 0) + 1

    objects_out: list[dict[str, Any]] = []
    for o in _FIN_OBJECT_TYPES:
        pt_id = o["primary_table"].lower()
        mt = meta_by_id.get(pt_id) or {}
        dom_info = _FIBO_DOMAIN_BY_ID[o["domain"]]

        mc_all = _collect_object_metric_codes(o["backing_tables"], lin_idx, metrics_by_table)
        # 优先排现行有效指标、被 BI 引用多且口径完整的指标
        mc_active = [mc for mc in mc_all if (metrics_by_code.get(mc) or {}).get("is_del", "0") != "1"]
        mc_ranked = sorted(
            mc_active or mc_all,
            key=lambda mc: (
                -bi_cnt_by_metric.get(mc, 0),
                0 if (metrics_by_code.get(mc) or {}).get("metric_desc") else 1,
                mc,
            ),
        )

        linked_metrics = []
        for mc in mc_ranked[:12]:
            mm = metrics_by_code.get(mc) or {}
            linked_metrics.append({
                "code": mc,
                "name": mm.get("metric_name") or (lin_idx["nodes"].get(f"metric.{mc}") or {}).get("cn") or mc,
                "lvl1_type": mm.get("lvl1_type") or "",
                "lvl2_type": mm.get("lvl2_type") or "",
                "unit": mm.get("metric_unit") or "",
                "freq": mm.get("metric_freq") or "",
                "desc": (mm.get("metric_desc") or "")[:120],
                "valid_dim": mm.get("valid_dim") or "",
                "bi_view_count": bi_cnt_by_metric.get(mc, 0),
            })

        col_cnt = int(mt.get("col_count") or 0)
        std_cnt = int(mt.get("std_col_count") or 0)
        est = enum_stats_by_tbl.get(pt_id) or {"field_count": 0, "bound_count": 0, "distinct_values": 0, "verified_values": 0, "missing_values": 0}
        # 若主表无枚举统计则汇总 backing_tables 中 DWD 表的码值覆盖
        if est["field_count"] == 0:
            for bt in o["backing_tables"]:
                sub_e = enum_stats_by_tbl.get(bt.lower())
                if sub_e and sub_e["field_count"] > 0:
                    est = {k: est[k] + sub_e[k] for k in est}
        eff_std_cnt = max(std_cnt, est["bound_count"])
        in_live = (pt_id in live_map) if live_ok else bool(mt.get("in_live"))
        sch = pt_id.split(".")[0] if "." in pt_id else "dwd"
        tbl_short = pt_id.split(".", 1)[1] if "." in pt_id else pt_id

        objects_out.append({
            "id": o["id"],
            "name": o["name"],
            "domain": o["domain"],
            "domain_name": dom_info["name"],
            "domain_en": dom_info["en"],
            "domain_color": dom_info["color"],
            "fibo_class": o["fibo_class"],
            "primary_key": o["primary_key"],
            "primary_table": o["primary_table"],
            "primary_schema": sch,
            "primary_table_name": tbl_short,
            "backing_tables": o["backing_tables"],
            "regulatory_tables": o["regulatory_tables"],
            "description": o["description"],
            "col_count": col_cnt,
            "std_col_count": eff_std_cnt,
            "std_rate": min(100, round(eff_std_cnt / col_cnt * 100)) if col_cnt else 0,
            "enum_field_count": est["field_count"],
            "enum_bound_count": est["bound_count"],
            "enum_verified_values": est["verified_values"],
            "enum_missing_values": est["missing_values"],
            "rel_degree": deg_map.get(o["id"], 0),
            "metric_count": len(mc_active) if mc_active else len(mc_all),
            "linked_metrics": linked_metrics,
            "key_properties": cols_by_id.get(pt_id, []),
            "in_live": in_live,
            "queryable": bool(mt and sch in ALLOWED_LIVE_SCHEMAS and not mt.get("is_temp")),
        })

    domains_out = []
    for d in _FIBO_DOMAINS:
        d_objs = [x for x in objects_out if x["domain"] == d["id"]]
        domains_out.append({
            **d,
            "object_count": len(d_objs),
            "property_count": sum(x["col_count"] for x in d_objs),
            "metric_count": sum(x["metric_count"] for x in d_objs),
            "enum_field_count": sum(x["enum_field_count"] for x in d_objs),
        })

    return {
        "meta": {
            "name": "企业金融本体模型",
            "namespace": "https://ascf.internal/ontology#",
            "version": "3.0.0",
            "standard_alignment": ["EDM Council FIBO", "Palantir Foundry Ontology", "W3C JSON-LD", "MCP 2024-11-05"],
            "layers": [
                {"code": "L1", "name": "概念语义层", "en": "Conceptual Ontology", "desc": "对齐 FIBO 的 7 大金融业务域、40 类业务对象、56 条语义关系与 8 项共享维度"},
                {"code": "L2", "name": "物理映射与治理层", "en": "Physical Binding & Governance", "desc": "贯通中台 DWD/DWS/ADS/MDM 物理表、全量指标口径定义及 754 项资产目录实测码值分析"},
                {"code": "L3", "name": "语义服务层", "en": "Ontology Service", "desc": "提供 MCP JSON-RPC 2.0、JSON Schema、W3C JSON-LD 与跨端 AI 智能体上下文服务"},
            ],
            "domain_count": len(domains_out),
            "object_count": len(objects_out),
            "link_count": len(_FIN_LINK_TYPES),
            "dimension_count": len(_FIN_SHARED_DIMENSIONS),
            "property_count": sum(x["col_count"] for x in objects_out),
            "metric_count": int(stats_row.get("metrics") or 0),
            "active_metric_count": int(stats_row.get("active_metrics") or 0),
            "std_element_count": int(stats_row.get("std_elements") or 0),
            "code_value_count": int(stats_row.get("code_values") or 0),
            "reg_table_count": int(stats_row.get("reg_tables") or 0),
            "bi_view_count": int(stats_row.get("bi_views") or 0),
            "identification_count": int(stats_row.get("identifications") or 0),
            "verified_relation_count": int(stats_row.get("verified_relations") or 0),
            "enum_field_count": int(enum_gov.get("enum_fields") or 0),
            "enum_bound_count": int(enum_gov.get("bound_fields") or 0),
            "enum_binding_rate": float(enum_gov.get("binding_rate") or 0.0),
            "enum_verified_rate": float(enum_gov.get("verified_rate") or 0.0),
            "live_connected": live_ok,
        },
        "domains": domains_out,
        "objects": objects_out,
        "links": _FIN_LINK_TYPES,
        "dimensions": _FIN_SHARED_DIMENSIONS,
        "enum_governance": enum_gov,
        "service": {
            "mcp_endpoint": "/api/ontology/mcp",
            "model_endpoint": "/api/ontology/model",
            "jsonld_endpoint": "/api/ontology/jsonld",
            "object_endpoint": "/api/ontology/object/{object_id}",
            "field_enums_endpoint": "/api/ontology/field-enums",
            "metrics_endpoint": "/api/ontology/metrics",
            "mcp_server_name": "ascf-financial-ontology",
            "mcp_tools": [
                {"name": "list_ontology_objects", "desc": "按金融域列出 40 类业务对象、主表、指标数与码值覆盖率"},
                {"name": "get_object_schema", "desc": "查询对象的属性字典、实测枚举分布、数据标准、语义关系与指标定义"},
                {"name": "find_join_path", "desc": "推导任意两个金融对象或物理表之间的最短标准关联路径与连接键"},
                {"name": "search_ontology", "desc": "跨业务对象、物理属性、关系、维度、编号体系与术语检索语义定义"},
                {"name": "get_codeset_values", "desc": "查询标准值域代码集（如 DM0029）的码值列表"},
                {"name": "get_field_enum_analysis", "desc": "查询资产目录 DWD 字段实测枚举分布、占比、标准绑定与转码参考"},
                {"name": "query_metric_definitions", "desc": "检索全量 DWS/财司/司库指标定义、口径说明、计算表达式与允许维度"},
            ],
            "mcp_resources": [
                {"uri": "ontology://ascf/model", "name": "完整金融本体模型 v3.0 (JSON)"},
                {"uri": "ontology://ascf/jsonld", "name": "W3C JSON-LD 语义图谱"},
                {"uri": "ontology://ascf/domains", "name": "FIBO 金融业务域分层"},
                {"uri": "ontology://ascf/dimensions", "name": "共享基准维度标准"},
                {"uri": "ontology://ascf/enum-governance", "name": "资产目录 DWD 码值治理总览"},
                {"uri": "ontology://ascf/metrics", "name": "全量现行指标定义目录"},
            ],
        },
    }


def get_ontology_object_detail(object_id: str) -> dict[str, Any]:
    """获取单个金融本体对象的完整规格(L1语义 + L2属性字典/实测码值分析/关联/指标定义 + JSON Schema)。"""
    oid = (object_id or "").strip()
    obj_def = _FIN_OBJECT_BY_ID.get(oid)
    if obj_def is None:
        ol = oid.lower()
        for o in _FIN_OBJECT_TYPES:
            if (
                o["id"].lower() == ol
                or o["name"] == oid
                or o["primary_table"].lower() == ol
                or o["primary_table"].lower().endswith("." + ol)
                or any(bt.lower() == ol or bt.lower().endswith("." + ol) for bt in o["backing_tables"])
            ):
                obj_def = o
                break
    if obj_def is None:
        raise KeyError(f"未找到本体对象: {object_id}")

    model = get_ontology_model()
    obj_summary = next(x for x in model["objects"] if x["id"] == obj_def["id"])
    pt = obj_def["primary_table"].lower()
    sch, tbl = pt.split(".", 1)

    # 读取该对象主表（及关联 DWD 表）的资产目录码值分析统计与生产分布
    backing_l = [bt.lower() for bt in obj_def["backing_tables"]]
    enum_stat_by_col: dict[str, dict[str, Any]] = {}
    enum_vals_by_col: dict[str, list[dict[str, Any]]] = {}
    all_enum_fields: list[dict[str, Any]] = []
    if backing_l:
        ph_b = ", ".join("?" * len(backing_l))
        for sr in gov_store.query_all(
            f"SELECT * FROM ont_field_enum_stats WHERE table_id IN ({ph_b}) ORDER BY table_id ASC, column_name ASC",
            backing_l,
        ):
            rec = {
                "table_id": sr["table_id"],
                "column": sr["column_name"],
                "col_cn": sr["col_cn"],
                "direct_std": sr["direct_std"],
                "is_bound": _is_bound_enum_std(sr["direct_std"]),
                "reg_basis": sr["reg_basis"],
                "bi_view_cnt": int(sr["bi_view_cnt"] or 0),
                "script_ver": sr["script_ver"],
                "total_rows": int(sr["total_rows"] or 0),
                "non_null_rows": int(sr["non_null_rows"] or 0),
                "distinct_cnt": int(sr["distinct_cnt"] or 0),
                "verified_cnt": int(sr["verified_cnt"] or 0),
                "conflict_cnt": int(sr["conflict_cnt"] or 0),
                "missing_cnt": int(sr["missing_cnt"] or 0),
            }
            all_enum_fields.append(rec)
            if sr["table_id"] == pt:
                enum_stat_by_col[sr["column_name"].upper()] = rec
        for vr in gov_store.query_all(
            "SELECT column_name, val_kind, raw_code, cn_label, row_cnt, pct, verify_status, direct_std, transcode_ref, evidence "
            "FROM ont_field_enum_values WHERE table_id=? AND val_kind='VALUE' ORDER BY row_cnt DESC",
            (pt,),
        ):
            lst = enum_vals_by_col.setdefault(vr["column_name"].upper(), [])
            if len(lst) < 8:
                lst.append({
                    "code": vr["raw_code"],
                    "label": vr["cn_label"],
                    "row_cnt": int(vr["row_cnt"] or 0),
                    "pct": round(float(vr["pct"] or 0.0), 2),
                    "verify_status": vr["verify_status"],
                    "transcode_ref": vr["transcode_ref"],
                })

    # 读取主表完整物理列字典（附加实测枚举分析）
    cols = []
    for i, c in enumerate(
        gov_store.query_all("SELECT * FROM meta_columns WHERE table_id=? ORDER BY ordinal_pos ASC, column_name ASC", (pt,))
    ):
        cname_u = c["column_name"].upper()
        est = enum_stat_by_col.get(cname_u)
        eff_cs = c["code_set"] or (est["direct_std"] if est and est["is_bound"] else "")
        col_item: dict[str, Any] = {
            "pos": int(c["ordinal_pos"] or (i + 1)),
            "name": c["column_name"],
            "cn": c["custom_cn"] or c["db_comment"] or (est["col_cn"] if est else "") or "",
            "type": c["data_type"] or "",
            "nullable": c["is_nullable"] or "",
            "pk": bool(c["is_pk"]),
            "de_code": c["de_code"] or "",
            "code_set": eff_cs,
            "code_set_name": c["code_set_name"] or "",
        }
        if est:
            col_item["enum_profile"] = {
                "direct_std": est["direct_std"],
                "is_bound": est["is_bound"],
                "distinct_cnt": est["distinct_cnt"],
                "verified_cnt": est["verified_cnt"],
                "missing_cnt": est["missing_cnt"],
                "conflict_cnt": est["conflict_cnt"],
                "bi_view_cnt": est["bi_view_cnt"],
                "top_values": enum_vals_by_col.get(cname_u, []),
            }
        cols.append(col_item)

    # 汇总关联语义边
    links_out = []
    for lk in _FIN_LINK_TYPES:
        if lk["source"] == obj_def["id"] or lk["target"] == obj_def["id"]:
            is_out = lk["source"] == obj_def["id"]
            peer_id = lk["target"] if is_out else lk["source"]
            peer = _FIN_OBJECT_BY_ID.get(peer_id) or {}
            links_out.append({
                **lk,
                "direction": "out" if is_out else "in",
                "peer_id": peer_id,
                "peer_name": peer.get("name", peer_id),
                "peer_domain": peer.get("domain", ""),
            })

    # 汇总所有绑定物理表下的轻汇指标完整定义（血缘 + source_table 双源，过滤有效优先）
    lin_idx = _get_lineage_index()
    metrics_by_table: dict[str, list[str]] = {}
    for mr in gov_store.query_all("SELECT metric_code, source_table FROM meta_metrics WHERE TRIM(COALESCE(source_table,''))!=''"):
        mc_u = mr["metric_code"].upper()
        for tbl_tok in re.findall(r"\b(?:[a-z0-9_]+\.)?[a-z0-9_]+\b", mr["source_table"].lower()):
            metrics_by_table.setdefault(tbl_tok, []).append(mc_u)
            if "." in tbl_tok:
                metrics_by_table.setdefault(tbl_tok.split(".", 1)[1], []).append(mc_u)
    mc_list = _collect_object_metric_codes(obj_def["backing_tables"], lin_idx, metrics_by_table)

    metrics_out: list[dict[str, Any]] = []
    if mc_list:
        ph = ", ".join("?" * len(mc_list))
        mm_map = {
            r["metric_code"].upper(): r
            for r in gov_store.query_all(f"SELECT * FROM meta_metrics WHERE UPPER(metric_code) IN ({ph})", mc_list)
        }
        bi_map = {
            r["metric_code"].upper(): int(r["cnt"] or 0)
            for r in gov_store.query_all(
                f"SELECT UPPER(metric_code) AS metric_code, COUNT(*) AS cnt FROM lineage_bi_metrics WHERE UPPER(metric_code) IN ({ph}) GROUP BY UPPER(metric_code)",
                mc_list,
            )
        }
        ranked = sorted(
            mc_list,
            key=lambda mc: (
                (mm_map.get(mc) or {}).get("is_del", "0") == "1",
                -bi_map.get(mc, 0),
                0 if (mm_map.get(mc) or {}).get("metric_desc") else 1,
                mc,
            ),
        )
        for mc in ranked[:60]:
            mm = mm_map.get(mc) or {}
            metrics_out.append({
                "metric_code": mc,
                "metric_name": mm.get("metric_name") or (lin_idx["nodes"].get(f"metric.{mc}") or {}).get("cn") or mc,
                "lvl1_type": mm.get("lvl1_type", ""),
                "lvl2_type": mm.get("lvl2_type", ""),
                "metric_unit": mm.get("metric_unit", ""),
                "metric_freq": mm.get("metric_freq", ""),
                "source_table": mm.get("source_table", ""),
                "metric_desc": mm.get("metric_desc", ""),
                "metric_exp": mm.get("metric_exp", ""),
                "valid_dim": mm.get("valid_dim", ""),
                "is_del": mm.get("is_del", "0") or "0",
                "bi_view_count": bi_map.get(mc, 0),
            })

    enum_summary_obj = {
        "field_count": len(all_enum_fields),
        "bound_count": sum(1 for x in all_enum_fields if x["is_bound"]),
        "distinct_values": sum(x["distinct_cnt"] for x in all_enum_fields),
        "verified_values": sum(x["verified_cnt"] for x in all_enum_fields),
        "missing_values": sum(x["missing_cnt"] for x in all_enum_fields),
        "fields": all_enum_fields[:40],
    }

    export_schema = {
        "objectType": obj_def["id"],
        "displayName": obj_def["name"],
        "domain": {"id": obj_def["domain"], "name": obj_summary["domain_name"], "fiboClass": obj_def["fibo_class"]},
        "description": obj_def["description"],
        "primaryKey": [k.strip() for k in obj_def["primary_key"].split(",") if k.strip()],
        "backingTables": obj_def["backing_tables"],
        "regulatoryReports": obj_def["regulatory_tables"],
        "properties": [
            {
                "name": c["name"],
                "displayName": c["cn"] or c["name"],
                "type": c["type"],
                "isPrimaryKey": c["pk"],
                **({"standardElement": c["de_code"]} if c["de_code"] else {}),
                **({"codeSet": c["code_set"]} if c["code_set"] else {}),
                **({"enumTopValues": c["enum_profile"]["top_values"][:5]} if c.get("enum_profile") and c["enum_profile"].get("top_values") else {}),
            }
            for c in cols
        ],
        "links": [
            {
                "predicate": lk["predicate"],
                "label": lk["label"],
                "direction": lk["direction"],
                "targetObject": lk["peer_id"],
                "cardinality": lk["cardinality"],
                "joinKey": lk["join_key"],
            }
            for lk in links_out
        ],
        "metrics": [
            {
                "code": m["metric_code"],
                "name": m["metric_name"],
                "unit": m["metric_unit"],
                "freq": m["metric_freq"],
                **({"validDim": m["valid_dim"]} if m.get("valid_dim") else {}),
                **({"desc": m["metric_desc"]} if m.get("metric_desc") else {}),
            }
            for m in metrics_out[:25]
        ],
        "enumGovernance": {
            "enumFields": enum_summary_obj["field_count"],
            "boundFields": enum_summary_obj["bound_count"],
            "verifiedValues": enum_summary_obj["verified_values"],
            "missingValues": enum_summary_obj["missing_values"],
        },
    }

    return {
        "object": obj_summary,
        "primary_schema": sch,
        "primary_table": tbl,
        "properties": cols,
        "links": links_out,
        "metrics": metrics_out,
        "enum_analysis": enum_summary_obj,
        "schema_json": export_schema,
    }


def get_ontology_field_enums(
    table: str = "",
    column: str = "",
    kw: str = "",
    only_issues: bool = False,
    limit: int = 50,
) -> dict[str, Any]:
    """查询资产目录 DWD 字段实测码值分析（字段绑定状态 + 生产全历史枚举分布 + 同码多义冲突）。"""
    gov_store.ensure_initialized()
    cap = max(1, min(int(limit or 50), 200))
    clauses = ["1=1"]
    params: list[Any] = []
    if table:
        tl = table.strip().lower()
        if not tl.startswith("dwd."):
            tl = f"dwd.{tl}"
        clauses.append("table_id = ?")
        params.append(tl)
    if column:
        clauses.append("UPPER(column_name) = ?")
        params.append(column.strip().upper())
    if kw:
        lk = f"%{kw.strip().lower()}%"
        clauses.append("(LOWER(table_id) LIKE ? OR LOWER(column_name) LIKE ? OR LOWER(col_cn) LIKE ? OR LOWER(direct_std) LIKE ? OR LOWER(reg_basis) LIKE ?)")
        params.extend([lk, lk, lk, lk, lk])
    if only_issues:
        clauses.append("(direct_std = '' OR direct_std = '待引用' OR missing_cnt > 0 OR conflict_cnt > 0)")

    where_sql = " AND ".join(clauses)
    total = int((gov_store.query_one(f"SELECT COUNT(*) AS c FROM ont_field_enum_stats WHERE {where_sql}", params) or {}).get("c") or 0)
    rows = gov_store.query_all(
        f"SELECT * FROM ont_field_enum_stats WHERE {where_sql} ORDER BY missing_cnt DESC, bi_view_cnt DESC, table_id ASC, column_name ASC LIMIT ?",
        [*params, cap],
    )

    items: list[dict[str, Any]] = []
    for r in rows:
        vals = gov_store.query_all(
            "SELECT val_kind, raw_code, cn_label, row_cnt, pct, verify_status, direct_std, transcode_ref, evidence "
            "FROM ont_field_enum_values WHERE table_id=? AND column_name=? ORDER BY CASE WHEN val_kind='VALUE' THEN 0 ELSE 1 END, row_cnt DESC LIMIT 30",
            (r["table_id"], r["column_name"]),
        )
        items.append({
            "table_id": r["table_id"],
            "column": r["column_name"],
            "col_cn": r["col_cn"],
            "direct_std": r["direct_std"],
            "is_bound": _is_bound_enum_std(r["direct_std"]),
            "reg_basis": r["reg_basis"],
            "bi_view_cnt": int(r["bi_view_cnt"] or 0),
            "bi_views": r["bi_views"],
            "script_ver": r["script_ver"],
            "total_rows": int(r["total_rows"] or 0),
            "non_null_rows": int(r["non_null_rows"] or 0),
            "distinct_cnt": int(r["distinct_cnt"] or 0),
            "verified_cnt": int(r["verified_cnt"] or 0),
            "conflict_cnt": int(r["conflict_cnt"] or 0),
            "missing_cnt": int(r["missing_cnt"] or 0),
            "values": [
                {
                    "val_kind": v["val_kind"],
                    "code": v["raw_code"],
                    "label": v["cn_label"],
                    "row_cnt": int(v["row_cnt"] or 0),
                    "pct": round(float(v["pct"] or 0.0), 4),
                    "verify_status": v["verify_status"],
                    "transcode_ref": v["transcode_ref"],
                    "evidence": v["evidence"],
                }
                for v in vals
            ],
        })

    conflicts: list[dict[str, Any]] = []
    c_row = gov_store.query_one("SELECT v FROM kv_meta WHERE k='ont_multi_conflicts'")
    if c_row and c_row.get("v"):
        try:
            conflicts = json.loads(c_row["v"])
        except Exception:
            conflicts = []

    return {
        "summary": _load_enum_governance_summary(),
        "total": total,
        "items": items,
        "multi_meaning_conflicts": conflicts,
    }


def get_ontology_metrics(
    kw: str = "",
    domain: str = "",
    object_id: str = "",
    active_only: bool = True,
    limit: int = 50,
) -> dict[str, Any]:
    """查询指标体系完整定义（支持按关键词、分类、FIBO 对象过滤，返回口径、计算表达式、允许维度与 BI 引用）。"""
    gov_store.ensure_initialized()
    cap = max(1, min(int(limit or 50), 200))
    clauses = ["1=1"]
    params: list[Any] = []
    if active_only:
        clauses.append("COALESCE(is_del, '0') != '1'")
    if domain:
        lk_d = f"%{domain.strip().lower()}%"
        clauses.append("(LOWER(lvl1_type) LIKE ? OR LOWER(lvl2_type) LIKE ? OR LOWER(lvl3_type) LIKE ?)")
        params.extend([lk_d, lk_d, lk_d])
    if kw:
        lk = f"%{kw.strip().lower()}%"
        clauses.append(
            "(LOWER(metric_code) LIKE ? OR LOWER(metric_name) LIKE ? OR LOWER(metric_desc) LIKE ? "
            "OR LOWER(metric_exp) LIKE ? OR LOWER(valid_dim) LIKE ? OR LOWER(source_table) LIKE ?)"
        )
        params.extend([lk, lk, lk, lk, lk, lk])
    if object_id:
        det = get_ontology_object_detail(object_id)
        obj_codes = [m["metric_code"].upper() for m in det.get("metrics") or []]
        if not obj_codes:
            return {"total": 0, "items": []}
        ph = ", ".join("?" * len(obj_codes))
        clauses.append(f"UPPER(metric_code) IN ({ph})")
        params.extend(obj_codes)

    where_sql = " AND ".join(clauses)
    total = int((gov_store.query_one(f"SELECT COUNT(*) AS c FROM meta_metrics WHERE {where_sql}", params) or {}).get("c") or 0)
    rows = gov_store.query_all(
        f"SELECT * FROM meta_metrics WHERE {where_sql} ORDER BY (TRIM(COALESCE(metric_desc,''))!='') DESC, metric_code ASC LIMIT ?",
        [*params, cap],
    )
    codes = [r["metric_code"].upper() for r in rows]
    bi_by_mc: dict[str, list[str]] = {}
    if codes:
        ph = ", ".join("?" * len(codes))
        for br in gov_store.query_all(
            f"SELECT UPPER(metric_code) AS mc, bi_view_name FROM lineage_bi_metrics WHERE UPPER(metric_code) IN ({ph}) ORDER BY bi_view_name",
            codes,
        ):
            bi_by_mc.setdefault(br["mc"], []).append(br["bi_view_name"])

    items = [
        {
            "metric_code": r["metric_code"],
            "metric_name": r["metric_name"],
            "lvl1_type": r["lvl1_type"],
            "lvl2_type": r["lvl2_type"],
            "lvl3_type": r["lvl3_type"],
            "metric_unit": r["metric_unit"],
            "metric_freq": r["metric_freq"],
            "metric_type": r["metric_type"],
            "source_table": r["source_table"],
            "metric_desc": r["metric_desc"],
            "metric_exp": r["metric_exp"],
            "valid_dim": r["valid_dim"],
            "is_del": r["is_del"] or "0",
            "start_dt": r["start_dt"],
            "end_dt": r["end_dt"],
            "bi_view_count": len(bi_by_mc.get(r["metric_code"].upper(), [])),
            "bi_views": bi_by_mc.get(r["metric_code"].upper(), [])[:8],
        }
        for r in rows
    ]
    return {"total": total, "items": items}


def build_ontology_jsonld() -> dict[str, Any]:
    """生成符合 W3C JSON-LD 与 EDM Council FIBO 命名空间的金融本体图谱文档。"""
    model = get_ontology_model()
    graph_nodes: list[dict[str, Any]] = []
    for d in model["domains"]:
        graph_nodes.append({
            "@id": f"ascf:domain/{d['id']}",
            "@type": "skos:ConceptScheme",
            "rdfs:label": d["name"],
            "schema:alternateName": d["en"],
            "rdfs:comment": d["desc"],
            "ascf:fiboModule": d["fibo"],
        })
    links_by_src: dict[str, list[dict[str, Any]]] = {}
    for lk in model["links"]:
        links_by_src.setdefault(lk["source"], []).append(lk)
    for o in model["objects"]:
        node: dict[str, Any] = {
            "@id": f"ascf:{o['id']}",
            "@type": ["owl:Class", o["fibo_class"]],
            "rdfs:label": o["name"],
            "rdfs:comment": o["description"],
            "skos:inScheme": {"@id": f"ascf:domain/{o['domain']}"},
            "ascf:primaryKey": o["primary_key"],
            "ascf:primaryTable": o["primary_table"],
            "ascf:backingTables": o["backing_tables"],
            "ascf:propertyCount": o["col_count"],
            "ascf:metricCount": o["metric_count"],
        }
        if o["regulatory_tables"]:
            node["ascf:regulatoryReports"] = o["regulatory_tables"]
        out_lks = links_by_src.get(o["id"], [])
        if out_lks:
            node["ascf:relations"] = [
                {
                    "ascf:predicate": lk["predicate"],
                    "rdfs:label": lk["label"],
                    "ascf:target": {"@id": f"ascf:{lk['target']}"},
                    "ascf:cardinality": lk["cardinality"],
                    "ascf:joinKey": lk["join_key"],
                }
                for lk in out_lks
            ]
        graph_nodes.append(node)
    return {
        "@context": {
            "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
            "owl": "http://www.w3.org/2002/07/owl#",
            "skos": "http://www.w3.org/2004/02/skos/core#",
            "schema": "https://schema.org/",
            "fibo": "https://spec.edmcouncil.org/fibo/ontology/",
            "ascf": "https://ascf.internal/ontology#",
        },
        "@id": "https://ascf.internal/ontology",
        "rdfs:label": model["meta"]["name"],
        "schema:version": model["meta"]["version"],
        "@graph": graph_nodes,
    }


def find_ontology_join_path(source_id: str, target_id: str) -> dict[str, Any]:
    """BFS 搜索两个金融本体对象之间的最短语义关联路径与标准连接键。"""
    def _resolve(raw: str) -> str:
        s = (raw or "").strip()
        if s in _FIN_OBJECT_BY_ID:
            return s
        sl = s.lower()
        for o in _FIN_OBJECT_TYPES:
            if (
                o["id"].lower() == sl
                or o["name"] == s
                or o["primary_table"].lower() == sl
                or o["primary_table"].lower().endswith("." + sl)
                or any(bt.lower() == sl or bt.lower().endswith("." + sl) for bt in o["backing_tables"])
            ):
                return o["id"]
        raise KeyError(f"未找到本体对象: {raw}")

    src = _resolve(source_id)
    tgt = _resolve(target_id)
    if src == tgt:
        return {"source": src, "target": tgt, "hops": 0, "path": [src], "steps": []}

    adj: dict[str, list[tuple[str, dict[str, Any], str]]] = {}
    for lk in _FIN_LINK_TYPES:
        adj.setdefault(lk["source"], []).append((lk["target"], lk, "out"))
        adj.setdefault(lk["target"], []).append((lk["source"], lk, "in"))

    visited = {src}
    queue: list[tuple[str, list[dict[str, Any]]]] = [(src, [])]
    while queue:
        cur, steps = queue.pop(0)
        for nxt, lk, direction in adj.get(cur, []):
            if nxt in visited:
                continue
            step = {
                "from": cur,
                "from_name": _FIN_OBJECT_BY_ID[cur]["name"],
                "from_table": _FIN_OBJECT_BY_ID[cur]["primary_table"],
                "to": nxt,
                "to_name": _FIN_OBJECT_BY_ID[nxt]["name"],
                "to_table": _FIN_OBJECT_BY_ID[nxt]["primary_table"],
                "predicate": lk["predicate"],
                "label": lk["label"],
                "direction": direction,
                "cardinality": lk["cardinality"],
                "join_key": lk["join_key"],
            }
            new_steps = [*steps, step]
            if nxt == tgt:
                return {
                    "source": src,
                    "target": tgt,
                    "hops": len(new_steps),
                    "path": [src, *[x["to"] for x in new_steps]],
                    "steps": new_steps,
                }
            visited.add(nxt)
            queue.append((nxt, new_steps))
    return {"source": src, "target": tgt, "hops": -1, "path": [], "steps": []}


def handle_ontology_mcp_rpc(payload: dict[str, Any]) -> dict[str, Any]:
    """标准 MCP JSON-RPC 2.0 处理器(Streamable HTTP): 暴露金融本体 Resources 与 Tools。"""
    rpc_id = payload.get("id")
    method = str(payload.get("method") or "").strip()
    params = payload.get("params") or {}

    def _ok(result: Any) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": rpc_id, "result": result}

    def _err(code: int, message: str) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": code, "message": message}}

    if method == "initialize":
        return _ok({
            "protocolVersion": "2024-11-05",
            "serverInfo": {"name": "ascf-financial-ontology", "version": "3.0.0"},
            "capabilities": {"resources": {"subscribe": False, "listChanged": False}, "tools": {"listChanged": False}},
        })
    if method in ("notifications/initialized", "ping"):
        return _ok({})
    if method == "resources/list":
        return _ok({
            "resources": [
                {"uri": "ontology://ascf/model", "name": "Financial Ontology Model v3.0", "description": "三层金融本体完整模型(40 FIBO对象/56关系/物理表/指标/码值治理)", "mimeType": "application/json"},
                {"uri": "ontology://ascf/jsonld", "name": "Financial Ontology JSON-LD", "description": "W3C JSON-LD 标准金融本体语义图谱", "mimeType": "application/ld+json"},
                {"uri": "ontology://ascf/domains", "name": "FIBO Financial Domains", "description": "FIBO 对齐的 7 大金融业务域分层目录", "mimeType": "application/json"},
                {"uri": "ontology://ascf/dimensions", "name": "Shared Dimensions", "description": "跨业务域 8 项共享权威维度定义", "mimeType": "application/json"},
                {"uri": "ontology://ascf/enum-governance", "name": "DWD Enum Governance Summary", "description": "资产目录 754 DWD 物理码值字段治理覆盖率与同码多义冲突清单", "mimeType": "application/json"},
                {"uri": "ontology://ascf/metrics", "name": "Active Metric Definitions", "description": "全量现行有效指标定义、口径说明、计算表达式与允许维度", "mimeType": "application/json"},
            ]
        })
    if method == "resources/read":
        uri = str(params.get("uri") or "").strip()
        if uri == "ontology://ascf/model":
            text = json.dumps(get_ontology_model(), ensure_ascii=False, indent=2)
            mime = "application/json"
        elif uri == "ontology://ascf/jsonld":
            text = json.dumps(build_ontology_jsonld(), ensure_ascii=False, indent=2)
            mime = "application/ld+json"
        elif uri == "ontology://ascf/domains":
            text = json.dumps(get_ontology_model()["domains"], ensure_ascii=False, indent=2)
            mime = "application/json"
        elif uri == "ontology://ascf/dimensions":
            text = json.dumps(_FIN_SHARED_DIMENSIONS, ensure_ascii=False, indent=2)
            mime = "application/json"
        elif uri == "ontology://ascf/enum-governance":
            text = json.dumps(get_ontology_field_enums(limit=200), ensure_ascii=False, indent=2)
            mime = "application/json"
        elif uri == "ontology://ascf/metrics":
            text = json.dumps(get_ontology_metrics(active_only=True, limit=200), ensure_ascii=False, indent=2)
            mime = "application/json"
        else:
            return _err(-32602, f"Unknown resource URI: {uri}")
        return _ok({"contents": [{"uri": uri, "mimeType": mime, "text": text}]})

    if method == "tools/list":
        return _ok({
            "tools": [
                {
                    "name": "list_ontology_objects",
                    "description": "列出 40 类金融本体业务对象、FIBO分类、主键、权威物理表、衍生指标数与码值覆盖率，可按金融域(BE/FBC/LOAN/BILL/SEC/FND/IND)过滤。",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"domain": {"type": "string", "description": "可选 FIBO 域编码，如 BE/FBC/LOAN/BILL/SEC/FND/IND"}},
                    },
                },
                {
                    "name": "get_object_schema",
                    "description": "获取单个金融业务对象的完整 Schema：属性字典、实测枚举分布、数据元/值域标准、语义关联与衍生经营指标定义。",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"object_id": {"type": "string", "description": "对象ID或物理表名，如 LoanContract / FinancialInstitution / dwd_clt_int_bank_info"}},
                        "required": ["object_id"],
                    },
                },
                {
                    "name": "find_join_path",
                    "description": "基于金融本体图谱计算两个业务对象或物理表之间的最短标准关联路径与关联键，用于 Text-to-SQL 与跨表分析。",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "source_object": {"type": "string", "description": "起点对象ID/名称/表名，如 CorporateCustomer"},
                            "target_object": {"type": "string", "description": "终点对象ID/名称/表名，如 GuaranteeCollateral"},
                        },
                        "required": ["source_object", "target_object"],
                    },
                },
                {
                    "name": "search_ontology",
                    "description": "跨本体对象、物理字段、关系、维度、编号体系与术语检索金融语义定义。",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"keyword": {"type": "string", "description": "检索关键词，如 CUST_ID / 存款 / 贷款 / DM0029"}},
                        "required": ["keyword"],
                    },
                },
                {
                    "name": "get_codeset_values",
                    "description": "查询指定标准值域代码集（如 DM0029 币种、DM0076 五级分类）的码值列表。",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"code_set": {"type": "string", "description": "代码集编号，如 DM0029"}},
                        "required": ["code_set"],
                    },
                },
                {
                    "name": "get_field_enum_analysis",
                    "description": "查询资产目录 DWD 物理字段实测码值分析：标准绑定状态、生产全历史值分布与占比、转码参考及同码多义冲突。",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "table": {"type": "string", "description": "可选 DWD 表名，如 dwd_agr_crd_acpt"},
                            "column": {"type": "string", "description": "可选字段名，如 ACPTER_TYPE"},
                            "keyword": {"type": "string", "description": "可选模糊关键词"},
                            "only_issues": {"type": "boolean", "description": "仅看未绑定或存在缺释义/冲突的字段"},
                        },
                    },
                },
                {
                    "name": "query_metric_definitions",
                    "description": "查询全量指标定义：编码、名称、分类、业务口径(metric_desc)、计算表达式(metric_exp)、允许维度(valid_dim)及 BI 报表引用。",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "keyword": {"type": "string", "description": "关键词或指标编码，如 存款 / FC-CRD"},
                            "domain": {"type": "string", "description": "分类过滤，如 财司 / 司库 / 信贷"},
                            "object_id": {"type": "string", "description": "按 FIBO 本体对象过滤关联指标"},
                            "active_only": {"type": "boolean", "description": "仅看现行有效指标（默认 true）"},
                        },
                    },
                },
            ]
        })

    if method == "tools/call":
        tname = str(params.get("name") or "").strip()
        args = params.get("arguments") or {}
        try:
            if tname == "list_ontology_objects":
                dom = str(args.get("domain") or "").strip().upper()
                objs = get_ontology_model()["objects"]
                if dom:
                    objs = [o for o in objs if o["domain"] == dom]
                res_obj = [
                    {
                        "id": o["id"], "name": o["name"], "domain": o["domain"], "fibo_class": o["fibo_class"],
                        "primary_key": o["primary_key"], "primary_table": o["primary_table"],
                        "col_count": o["col_count"], "metric_count": o["metric_count"],
                        "enum_field_count": o["enum_field_count"], "enum_bound_count": o["enum_bound_count"],
                        "description": o["description"],
                    }
                    for o in objs
                ]
            elif tname == "get_object_schema":
                det = get_ontology_object_detail(str(args.get("object_id") or ""))
                res_obj = det["schema_json"]
            elif tname == "find_join_path":
                res_obj = find_ontology_join_path(str(args.get("source_object") or ""), str(args.get("target_object") or ""))
            elif tname == "search_ontology":
                res_obj = search_ontology(str(args.get("keyword") or ""), limit=12)
            elif tname == "get_codeset_values":
                cs_no = str(args.get("code_set") or "").strip()
                cs = get_code_set_detail(cs_no, limit=120)
                res_obj = {"code_set": cs["code_set"]["no"], "name": cs["code_set"]["name"], "values": cs["values"]}
            elif tname == "get_field_enum_analysis":
                res_obj = get_ontology_field_enums(
                    table=str(args.get("table") or ""),
                    column=str(args.get("column") or ""),
                    kw=str(args.get("keyword") or ""),
                    only_issues=bool(args.get("only_issues")),
                    limit=20,
                )
            elif tname == "query_metric_definitions":
                res_obj = get_ontology_metrics(
                    kw=str(args.get("keyword") or ""),
                    domain=str(args.get("domain") or ""),
                    object_id=str(args.get("object_id") or ""),
                    active_only=bool(args.get("active_only", True)),
                    limit=30,
                )
            else:
                return _err(-32601, f"Unknown tool: {tname}")
            return _ok({"content": [{"type": "text", "text": json.dumps(res_obj, ensure_ascii=False, indent=2)}]})
        except KeyError as e:
            return _ok({"isError": True, "content": [{"type": "text", "text": str(e)}]})
        except Exception as e:  # noqa: BLE001
            return _err(-32000, str(e))

    return _err(-32601, f"Method not found: {method}")


def upsert_ontology_item(kind: str, data: dict[str, Any]) -> dict[str, Any]:
    k = (kind or "").strip().lower()
    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        item_id = data.get("id")
        if k == "systems":
            layer = str(data.get("layer") or "").strip()
            entity = str(data.get("entity") or "").strip()
            if not (layer and entity):
                raise ValueError("层级与实体/系统名称不能为空")
            vals = (
                layer, entity, str(data.get("members") or "").strip(),
                str(data.get("desc") or "").strip(), str(data.get("status") or "人工维护").strip(),
            )
            if item_id:
                conn.execute("UPDATE ont_systems SET layer=?,entity=?,members=?,desc_txt=?,status=? WHERE id=?", (*vals, int(item_id)))
            else:
                cur = conn.execute("INSERT INTO ont_systems(layer,entity,members,desc_txt,status) VALUES (?,?,?,?,?)", vals)
                item_id = cur.lastrowid
        elif k == "identifications":
            name = str(data.get("name") or "").strip()
            if not name:
                raise ValueError("编号体系名称不能为空")
            vals = (name, str(data.get("sample") or "").strip(), str(data.get("location") or "").strip(),
                    str(data.get("system") or "").strip(), str(data.get("semantic") or "").strip(),
                    str(data.get("status") or "人工维护").strip())
            if item_id:
                conn.execute("UPDATE ont_identifications SET name=?,sample=?,location=?,system_name=?,semantic=?,status=? WHERE id=?", (*vals, int(item_id)))
            else:
                cur = conn.execute("INSERT INTO ont_identifications(name,sample,location,system_name,semantic,status) VALUES (?,?,?,?,?,?)", vals)
                item_id = cur.lastrowid
        elif k == "relations":
            src = str(data.get("source") or "").strip()
            rel = str(data.get("relation") or "").strip()
            tgt = str(data.get("target") or "").strip()
            if not (src and rel and tgt):
                raise ValueError("源实体、关系与目标实体均不能为空")
            vals = (src, rel, tgt, str(data.get("evidence") or "").strip(), str(data.get("status") or "人工维护").strip())
            if item_id:
                conn.execute("UPDATE ont_relations SET source_ent=?,relation=?,target_ent=?,evidence=?,status=? WHERE id=?", (*vals, int(item_id)))
            else:
                cur = conn.execute("INSERT INTO ont_relations(source_ent,relation,target_ent,evidence,status) VALUES (?,?,?,?,?)", vals)
                item_id = cur.lastrowid
        elif k == "dimensions":
            name = str(data.get("name") or "").strip()
            bname = str(data.get("business_name") or "").strip()
            if not name:
                raise ValueError("维度英文标识不能为空")
            stbl = str(data.get("source_table") or "").strip()
            ssch = str(data.get("source_schema") or "").strip().lower() or _domain_to_schema("", stbl)
            vals = (
                name, bname or name, str(data.get("dim_type") or "ENTITY").strip().upper(),
                ssch, stbl, str(data.get("source_column") or "").strip(),
                str(data.get("description") or "").strip(), int(data.get("sort_order") or 99),
            )
            if item_id:
                conn.execute(
                    "UPDATE ont_dimensions SET name=?,business_name=?,dim_type=?,source_schema=?,source_table=?,source_column=?,description=?,sort_order=? WHERE id=?",
                    (*vals, int(item_id)),
                )
            else:
                cur = conn.execute(
                    "INSERT INTO ont_dimensions(name,business_name,dim_type,source_schema,source_table,source_column,description,sort_order) VALUES (?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(name) DO UPDATE SET business_name=excluded.business_name, dim_type=excluded.dim_type, "
                    "source_schema=excluded.source_schema, source_table=excluded.source_table, source_column=excluded.source_column, "
                    "description=excluded.description, sort_order=excluded.sort_order",
                    vals,
                )
                row = conn.execute("SELECT id FROM ont_dimensions WHERE name=?", (name,)).fetchone()
                item_id = row["id"] if row else cur.lastrowid
        elif k == "glossary":
            term = str(data.get("term") or "").strip()
            if not term:
                raise ValueError("术语/公理名称不能为空")
            vals = (
                term, str(data.get("category") or "业务术语").strip(),
                str(data.get("mapped_table") or "").strip(), str(data.get("definition") or "").strip(),
                str(data.get("status") or "人工维护").strip(), int(data.get("sort_order") or 50),
            )
            if item_id:
                conn.execute(
                    "UPDATE ont_glossary SET term=?,category=?,mapped_table=?,definition=?,status=?,sort_order=? WHERE id=?",
                    (*vals, int(item_id)),
                )
            else:
                cur = conn.execute(
                    "INSERT INTO ont_glossary(term,category,mapped_table,definition,status,sort_order) VALUES (?,?,?,?,?,?) "
                    "ON CONFLICT(term) DO UPDATE SET category=excluded.category, mapped_table=excluded.mapped_table, "
                    "definition=excluded.definition, status=excluded.status, sort_order=excluded.sort_order",
                    vals,
                )
                row = conn.execute("SELECT id FROM ont_glossary WHERE term=?", (term,)).fetchone()
                item_id = row["id"] if row else cur.lastrowid
        elif k == "topo_relations":
            sdom = str(data.get("src_domain") or "DWD").strip().upper()
            stbl = str(data.get("src_table") or "").strip()
            tdom = str(data.get("tgt_domain") or "DM").strip().upper()
            ttbl = str(data.get("tgt_table") or "").strip()
            if not (stbl and ttbl):
                raise ValueError("源表与目标表均不能为空")
            scol = str(data.get("src_col") or "").strip()
            tcol = str(data.get("tgt_col") or "").strip()
            rlbl = str(data.get("rel_label") or scol or "关联").strip()
            rkind = str(data.get("rel_kind") or "IDENTITY_JOIN").strip().upper()
            if rkind not in ("IDENTITY_JOIN", "AGGREGATE"):
                rkind = "IDENTITY_JOIN"
            status = str(data.get("status") or "VERIFIED").strip().upper()
            if status not in ("VERIFIED", "CANDIDATE", "PENDING"):
                status = "VERIFIED"
            ev = str(data.get("evidence") or "").strip()
            vals = (sdom, stbl, scol, tdom, ttbl, tcol, rlbl, rkind, status, ev)
            if item_id:
                conn.execute(
                    "UPDATE ont_topo_relations SET src_domain=?,src_table=?,src_col=?,tgt_domain=?,tgt_table=?,tgt_col=?,rel_label=?,rel_kind=?,status=?,evidence=? WHERE id=?",
                    (*vals, int(item_id)),
                )
            else:
                cur = conn.execute(
                    "INSERT INTO ont_topo_relations(src_domain,src_table,src_col,tgt_domain,tgt_table,tgt_col,rel_label,rel_kind,status,evidence,origin) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,'manual') "
                    "ON CONFLICT(src_domain,src_table,tgt_domain,tgt_table,rel_label) DO UPDATE SET "
                    "src_col=excluded.src_col, tgt_col=excluded.tgt_col, rel_kind=excluded.rel_kind, status=excluded.status, evidence=excluded.evidence",
                    vals,
                )
                row = conn.execute(
                    "SELECT id FROM ont_topo_relations WHERE src_domain=? AND src_table=? AND tgt_domain=? AND tgt_table=? AND rel_label=?",
                    (sdom, stbl, tdom, ttbl, rlbl),
                ).fetchone()
                item_id = row["id"] if row else cur.lastrowid
        else:
            raise ValueError(f"不支持的本体维护类型: {kind}")
        conn.commit()
        return {"id": item_id, "kind": k}
    finally:
        conn.close()


def delete_ontology_item(kind: str, item_id: int) -> dict[str, Any]:
    k = (kind or "").strip().lower()
    tbl = {
        "systems": "ont_systems",
        "identifications": "ont_identifications",
        "relations": "ont_relations",
        "dimensions": "ont_dimensions",
        "glossary": "ont_glossary",
        "topo_relations": "ont_topo_relations",
    }.get(k)
    if not tbl:
        raise ValueError(f"不支持的本体类型: {kind}")
    n = gov_store.execute_write(f"DELETE FROM {tbl} WHERE id=?", (int(item_id),))
    return {"deleted": n}


def search_bi_views(
    category: str = "all",
    kw: str = "",
    has_metrics: str = "all",
    page: int = 1,
    page_size: int = 40,
) -> dict[str, Any]:
    cats = gov_store.query_all("SELECT category AS name, COUNT(*) AS count FROM bi_views GROUP BY category ORDER BY count DESC")
    conds: list[str] = []
    params: list[Any] = []
    if category and category != "all":
        conds.append("category = ?")
        params.append(category.strip())
    hm = (has_metrics or "all").strip().lower()
    if hm in ("yes", "explicit"):
        conds.append("metric_mode = 'explicit'")
    elif hm == "wildcard":
        conds.append("metric_mode = 'wildcard'")
    elif hm in ("no", "table_only"):
        conds.append("metric_mode = 'table_only'")
    if kw and kw.strip():
        lk = f"%{kw.strip().lower()}%"
        conds.append(
            "(LOWER(name) LIKE ? OR LOWER(category) LIKE ? OR LOWER(folder_path) LIKE ? "
            "OR LOWER(source_tables_json) LIKE ? OR LOWER(source_metrics_json) LIKE ? OR LOWER(sql_preview) LIKE ? "
            "OR EXISTS (SELECT 1 FROM lineage_bi_metrics bm WHERE bm.bi_view_id = bi_views.id "
            "AND (LOWER(bm.metric_code) LIKE ? OR LOWER(bm.metric_name) LIKE ? OR LOWER(bm.usage_alias) LIKE ?)))"
        )
        params.extend([lk] * 9)
    where_sql = (" WHERE " + " AND ".join(conds)) if conds else ""
    total = (gov_store.query_one(f"SELECT COUNT(*) AS c FROM bi_views{where_sql}", params) or {}).get("c", 0)
    ps = max(10, min(int(page_size or 40), 200))
    pg = max(1, int(page or 1))
    rows = gov_store.query_all(
        f"SELECT * FROM bi_views{where_sql} ORDER BY CASE WHEN metric_mode='explicit' THEN 0 WHEN metric_mode='wildcard' THEN 1 ELSE 2 END, updated_at DESC, name ASC LIMIT ? OFFSET ?",
        [*params, ps, (pg - 1) * ps],
    )
    vids = [r["id"] for r in rows]
    metrics_by_vid: dict[str, list[dict[str, Any]]] = {}
    if vids:
        ph = ", ".join("?" * len(vids))
        for m in gov_store.query_all(
            f"SELECT bi_view_id, metric_code, metric_name, metric_domain, via_table, usage_type, usage_alias, origin "
            f"FROM lineage_bi_metrics WHERE bi_view_id IN ({ph}) ORDER BY metric_code ASC",
            vids,
        ):
            metrics_by_vid.setdefault(m["bi_view_id"], []).append({
                "metric_code": m["metric_code"],
                "metric_name": m["metric_name"] or m["metric_code"],
                "metric_domain": m["metric_domain"],
                "via_table": m["via_table"],
                "usage_type": m["usage_type"],
                "usage_alias": m["usage_alias"],
                "origin": m["origin"],
            })

    items = []
    for r in rows:
        try:
            st = json.loads(r.get("source_tables_json") or "[]")
        except Exception:
            st = []
        try:
            sm = json.loads(r.get("source_metrics_json") or "[]")
        except Exception:
            sm = []
        mdet = metrics_by_vid.get(r["id"], [])
        if not sm and mdet:
            sm = [x["metric_code"] for x in mdet]
        items.append({
            "id": r["id"],
            "name": r["name"],
            "category": r["category"],
            "folder_path": r.get("folder_path", ""),
            "source_tables": st,
            "source_metrics": sm,
            "source_metrics_detail": mdet,
            "metric_mode": r.get("metric_mode") or ("explicit" if sm else "table_only"),
            "sql_preview": r["sql_preview"],
            "updated_at": r.get("updated_at", ""),
        })
    return {"total": int(total), "page": pg, "page_size": ps, "categories": cats, "items": items}


def upsert_bi_view(data: dict[str, Any]) -> dict[str, Any]:
    """新增或编辑 BI 数据集(应用视图), 自动解析 SQL 依赖底表与指标并实时更新表级+指标级血缘。"""
    name = str(data.get("name") or "").strip()
    if not name:
        raise ValueError("视图名称不能为空")
    vid = str(data.get("id") or "").strip() or f"custom_{int(time.time() * 1000)}"
    category = str(data.get("category") or "综合分析").strip()
    folder_path = str(data.get("folder_path") or "").strip()
    sql_preview = str(data.get("sql_preview") or "").strip()

    gov_store.ensure_initialized()
    now = gov_store._now()
    conn = gov_store._connect()
    try:
        info = gov_store.sync_single_bi_view_lineage(conn, vid, name, category, sql_preview, folder_path=folder_path)
        srcs = info["source_tables"]
        mcodes = info["source_metrics"]
        mmode = info["metric_mode"]
        conn.execute(
            "INSERT OR REPLACE INTO bi_views(id,name,category,folder_path,source_tables_json,source_metrics_json,metric_mode,sql_preview,updated_at) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (
                vid, name, category, folder_path,
                json.dumps(srcs, ensure_ascii=False),
                json.dumps(mcodes, ensure_ascii=False),
                mmode, sql_preview, now,
            ),
        )
        conn.commit()
    finally:
        conn.close()
    _invalidate_lineage_index()
    mdet = gov_store.query_all(
        "SELECT metric_code, metric_name, metric_domain, via_table, usage_type, usage_alias, origin "
        "FROM lineage_bi_metrics WHERE bi_view_id=? ORDER BY metric_code ASC",
        (vid,),
    )
    return {
        "id": vid,
        "name": name,
        "category": category,
        "folder_path": folder_path,
        "source_tables": srcs,
        "source_metrics": mcodes,
        "source_metrics_detail": mdet,
        "metric_mode": mmode,
        "sql_preview": sql_preview,
    }


def delete_bi_view(vid: str) -> dict[str, Any]:
    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        cur = conn.execute("DELETE FROM bi_views WHERE id=?", (vid,))
        conn.execute("DELETE FROM lineage_bi_metrics WHERE bi_view_id=?", (vid,))
        bnid = f"bi.{vid}"
        conn.execute("DELETE FROM lineage_edges WHERE tgt=? OR src=?", (bnid, bnid))
        conn.execute("DELETE FROM lineage_nodes WHERE id=?", (bnid,))
        conn.commit()
        deleted = cur.rowcount
    finally:
        conn.close()
    _invalidate_lineage_index()
    return {"deleted": deleted}


# --------------------------------------------------------------- 2. 数据标准管理 API 服务
def standards_overview() -> dict[str, Any]:
    meta_row = gov_store.query_one("""
        SELECT
            (SELECT COUNT(*) FROM std_elements) AS element_count,
            (SELECT COUNT(DISTINCT domain) FROM std_elements WHERE domain != '') AS domain_count,
            (SELECT COUNT(*) FROM std_codesets) AS code_set_count,
            (SELECT COUNT(*) FROM std_codesets WHERE prod_registered = 1) AS dm_registered_standards,
            (SELECT COUNT(*) FROM std_code_values) AS code_value_count,
            (SELECT COUNT(*) FROM std_code_values WHERE source = '中台') AS dw_code_value_count,
            (SELECT COUNT(*) FROM std_code_values WHERE source = '监管') AS jg_code_value_count,
            (SELECT COUNT(*) FROM std_field_mappings) AS field_mapping_count,
            (SELECT COUNT(*) FROM std_field_mappings WHERE side = '中台') AS prod_dwd_std_map_count,
            (SELECT COUNT(*) FROM std_ods2dw_summary) AS prod_ods2dw_groups,
            (SELECT COUNT(*) FROM std_cross_maps) AS cross_map_count,
            (SELECT COUNT(*) FROM std_caliber) AS caliber_count,
            (SELECT COUNT(*) FROM std_quality_rules) AS quality_rule_count
    """) or {}
    domains = gov_store.query_all("""
        SELECT COALESCE(NULLIF(domain,''), '未分类') AS name, COUNT(*) AS count
        FROM std_elements
        GROUP BY COALESCE(NULLIF(domain,''), '未分类')
        ORDER BY count DESC
    """)
    return {
        "meta": {k: int(v or 0) for k, v in meta_row.items()},
        "domains": domains,
        "live_dim": _live_standard_counts(),
        "last_sync": _last_sync_map(),
    }


def search_elements(
    domain: str = "all",
    scope: str = "all",
    status: str = "all",
    has_issue: str = "all",
    kw: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    conds: list[str] = []
    params: list[Any] = []
    if domain != "all":
        conds.append("domain = ?")
        params.append(domain)
    if scope != "all":
        conds.append("scope = ?")
        params.append(scope)
    if status != "all":
        conds.append("status = ?")
        params.append(status)
    if has_issue == "yes":
        conds.append("issue != ''")
    elif has_issue == "no":
        conds.append("issue = ''")
    if kw and kw.strip():
        lk = f"%{kw.strip().lower()}%"
        conds.append("(LOWER(code) LIKE ? OR LOWER(name) LIKE ? OR LOWER(domain) LIKE ? OR LOWER(definition) LIKE ? OR LOWER(code_set) LIKE ? OR LOWER(pref_col) LIKE ? OR LOWER(dw_rep) LIKE ? OR LOWER(jg_rep) LIKE ?)")
        params.extend([lk] * 8)

    where_sql = (" WHERE " + " AND ".join(conds)) if conds else ""
    total = (gov_store.query_one(f"SELECT COUNT(*) AS c FROM std_elements{where_sql}", params) or {}).get("c", 0)
    ps = max(10, min(int(page_size or 50), 5000))
    pg = max(1, int(page or 1))
    rows = gov_store.query_all(
        f"SELECT * FROM std_elements{where_sql} ORDER BY code ASC LIMIT ? OFFSET ?",
        [*params, ps, (pg - 1) * ps],
    )
    items = [{**r, "format": r.get("fmt", "")} for r in rows]
    return {"total": int(total), "page": pg, "page_size": ps, "items": items}


def get_element_detail(code: str) -> dict[str, Any]:
    r = gov_store.query_one("SELECT * FROM std_elements WHERE code = ?", (code.strip(),))
    if not r:
        raise KeyError(f"未找到数据元标准: {code}")
    elem = {**r, "format": r.get("fmt", "")}
    fms = gov_store.query_all(
        "SELECT de_code, de_name, side, schema_name AS schema, table_name AS 'table', column_name AS 'column', "
        "col_cn, col_type, is_pk AS pk, code_set, code_set_name, table_cn, issue FROM std_field_mappings WHERE de_code = ?",
        (elem["code"],),
    )
    cs_tokens = list(dict.fromkeys(re.findall(r"(?:DM|JG)\d{3,5}", elem.get("code_set") or "")))
    cs_list = []
    if cs_tokens:
        ph = ", ".join("?" * len(cs_tokens))
        cs_list = gov_store.query_all(f"SELECT * FROM std_codesets WHERE no IN ({ph})", cs_tokens)
    q_tokens = list(dict.fromkeys(re.findall(r"Q\d{2}", elem.get("rule_ids") or "")))
    rules = []
    if q_tokens:
        ph = ", ".join("?" * len(q_tokens))
        rules = [
            {**x, "condition": x.get("condition_txt", "")}
            for x in gov_store.query_all(f"SELECT * FROM std_quality_rules WHERE id IN ({ph})", q_tokens)
        ]
    return {"element": elem, "field_mappings": fms, "code_sets": cs_list, "quality_rules": rules}


def upsert_element(data: dict[str, Any]) -> dict[str, Any]:
    code = str(data.get("code") or "").strip().upper()
    name = str(data.get("name") or "").strip()
    if not code or not name:
        raise ValueError("数据元编号与标准中文名不能为空")
    gov_store.ensure_initialized()
    now = gov_store._now()
    conn = gov_store._connect()
    try:
        ex = conn.execute("SELECT dw_cnt, jg_cnt FROM std_elements WHERE code=?", (code,)).fetchone()
        dw_cnt = ex["dw_cnt"] if ex else 0
        jg_cnt = ex["jg_cnt"] if ex else 0
        conn.execute(
            """
            INSERT OR REPLACE INTO std_elements(
                code,name,domain,obj,definition,logic_type,tech_spec,fmt,unit,code_set,scope,
                dw_cnt,jg_cnt,status,basis,rule_ids,pref_col,dw_rep,jg_rep,issue,jg_req,updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                code, name, str(data.get("domain") or "公共基础").strip(), str(data.get("obj") or "").strip(),
                str(data.get("definition") or "").strip(), str(data.get("logic_type") or "").strip(),
                str(data.get("tech_spec") or "").strip(), str(data.get("format") or data.get("fmt") or "").strip(),
                str(data.get("unit") or "").strip(), str(data.get("code_set") or "").strip().upper(),
                str(data.get("scope") or "仅中台").strip(), dw_cnt, jg_cnt,
                str(data.get("status") or "已维护").strip(), str(data.get("basis") or "").strip(),
                str(data.get("rule_ids") or "").strip(), str(data.get("pref_col") or "").strip(),
                str(data.get("dw_rep") or "").strip(), str(data.get("jg_rep") or "").strip(),
                str(data.get("issue") or "").strip(), str(data.get("jg_req") or "").strip(), now,
            ),
        )
        conn.commit()
    finally:
        conn.close()
    return get_element_detail(code)


def delete_element(code: str) -> dict[str, Any]:
    n = gov_store.execute_write("DELETE FROM std_elements WHERE code=?", (code.strip().upper(),))
    return {"deleted": n}


def search_code_sets(
    prefix: str = "all",
    registered_only: bool = False,
    kw: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    conds: list[str] = []
    params: list[Any] = []
    pref_u = (prefix or "all").strip().upper()
    if pref_u != "ALL":
        conds.append("UPPER(no) LIKE ?")
        params.append(f"{pref_u}%")
    if registered_only:
        conds.append("prod_registered = 1")
    if kw and kw.strip():
        lk = f"%{kw.strip().lower()}%"
        conds.append("(LOWER(no) LIKE ? OR LOWER(name) LIKE ? OR LOWER(busi_def) LIKE ? OR LOWER(sample) LIKE ? OR LOWER(dw_ref_sample) LIKE ? OR LOWER(jg_ref_sample) LIKE ?)")
        params.extend([lk] * 6)

    where_sql = (" WHERE " + " AND ".join(conds)) if conds else ""
    total = (gov_store.query_one(f"SELECT COUNT(*) AS c FROM std_codesets{where_sql}", params) or {}).get("c", 0)
    ps = max(10, min(int(page_size or 50), 200))
    pg = max(1, int(page or 1))
    rows = gov_store.query_all(
        f"SELECT * FROM std_codesets{where_sql} ORDER BY prod_registered DESC, (dw_ref_cnt + jg_ref_cnt) DESC, no ASC LIMIT ? OFFSET ?",
        [*params, ps, (pg - 1) * ps],
    )
    for r in rows:
        r["prod_registered"] = bool(r.get("prod_registered"))
    return {"total": int(total), "page": pg, "page_size": ps, "items": rows}


def get_code_set_detail(code_set_no: str, val_kw: str = "", limit: int = 300) -> dict[str, Any]:
    no = code_set_no.strip().upper()
    cs = gov_store.query_one("SELECT * FROM std_codesets WHERE no = ?", (no,))
    if not cs:
        raise KeyError(f"未找到值域标准: {code_set_no}")
    cs["prod_registered"] = bool(cs.get("prod_registered"))

    vconds = ["code_set = ?"]
    vparams: list[Any] = [no]
    if val_kw and val_kw.strip():
        lk = f"%{val_kw.strip().lower()}%"
        vconds.append("(LOWER(code) LIKE ? OR LOWER(label) LIKE ?)")
        vparams.extend([lk, lk])
    vwhere = " WHERE " + " AND ".join(vconds)
    total_vals = (gov_store.query_one(f"SELECT COUNT(*) AS c FROM std_code_values{vwhere}", vparams) or {}).get("c", 0)
    lim = max(50, min(int(limit or 300), 1000))
    vals = gov_store.query_all(
        f"SELECT code, label, source, prod_status, prod_hits, origin FROM std_code_values{vwhere} ORDER BY prod_hits DESC, code ASC LIMIT ?",
        [*vparams, lim],
    )

    live_ods2dw: list[dict[str, Any]] = []
    live_std_cnt: Optional[int] = None
    if no.startswith("DM"):
        try:
            cnt_r = db.fetch_all("SELECT COUNT(*) FROM dim.dim_dw_standard_code WHERE UPPER(standard_no) = ?", (no,))
            live_std_cnt = int(str(cnt_r[0][0])) if cnt_r else 0
        except Exception:
            live_std_cnt = None
        try:
            rows = db.fetch_all(
                "SELECT ODS_SYS, ODS_TABLE, ODS_COLUMN, ODS_CODE, ODS_COMMENT, DWD_CODE, DWD_COMMENT "
                "FROM dim.dim_code_ods2dw WHERE UPPER(STANDARD_NO) = ? LIMIT 80",
                (no,),
            )
            live_ods2dw = [
                {
                    "ods_sys": str(r[0] or ""), "ods_table": str(r[1] or ""), "ods_col": str(r[2] or ""),
                    "ods_code": str(r[3] or ""), "ods_comment": str(r[4] or ""),
                    "dwd_code": str(r[5] or ""), "dwd_comment": str(r[6] or ""),
                }
                for r in rows
            ]
        except Exception:
            live_ods2dw = []

    ods2dw_summary = gov_store.query_all(
        "SELECT * FROM std_ods2dw_summary WHERE UPPER(standard_no) = ? ORDER BY code_cnt DESC",
        (no,),
    )
    cross = gov_store.query_all(
        "SELECT dw_set, dw_set_name, dw_code, dw_label, jg_set, jg_set_name, jg_code, jg_label, result, condition_txt AS 'condition' "
        "FROM std_cross_maps WHERE UPPER(dw_set) = ? OR UPPER(jg_set) = ?",
        (no, no),
    )
    ref_fields = gov_store.query_all(
        "SELECT de_code, de_name, side, schema_name AS schema, table_name AS 'table', column_name AS 'column', col_cn, col_type, table_cn "
        "FROM std_field_mappings WHERE code_set = ? LIMIT 100",
        (no,),
    )
    return {
        "code_set": cs,
        "total_values": int(total_vals),
        "values": vals,
        "live_std_cnt": live_std_cnt,
        "live_ods2dw": live_ods2dw,
        "ods2dw_summary": ods2dw_summary,
        "cross_maps": cross,
        "ref_fields": ref_fields,
    }


def upsert_codeset(data: dict[str, Any]) -> dict[str, Any]:
    no = str(data.get("no") or "").strip().upper()
    name = str(data.get("name") or "").strip()
    if not no or not name:
        raise ValueError("值域编号与名称不能为空")
    gov_store.ensure_initialized()
    now = gov_store._now()
    conn = gov_store._connect()
    try:
        ex = conn.execute("SELECT no FROM std_codesets WHERE no=?", (no,)).fetchone()
        if ex:
            conn.execute(
                "UPDATE std_codesets SET name=?, status=?, busi_def=?, basis=?, classify=?, prod_registered=?, updated_at=? WHERE no=?",
                (name, str(data.get("status") or "已维护"), str(data.get("busi_def") or ""),
                 str(data.get("basis") or ""), str(data.get("classify") or ""),
                 1 if data.get("prod_registered") else 0, now, no),
            )
        else:
            conn.execute(
                "INSERT INTO std_codesets(no,name,status,busi_def,basis,classify,prod_registered,updated_at) VALUES (?,?,?,?,?,?,?,?)",
                (no, name, str(data.get("status") or "已维护"), str(data.get("busi_def") or ""),
                 str(data.get("basis") or ""), str(data.get("classify") or ""),
                 1 if data.get("prod_registered") else 0, now),
            )
        gov_store.recompute_codeset_stats(conn, no)
        conn.commit()
    finally:
        conn.close()
    return get_code_set_detail(no)


def upsert_code_value(code_set_no: str, data: dict[str, Any]) -> dict[str, Any]:
    no = code_set_no.strip().upper()
    code = str(data.get("code") or "").strip()
    label = str(data.get("label") or "").strip()
    source = str(data.get("source") or "中台").strip()
    if not no or not code:
        raise ValueError("值域编号与码值不能为空")
    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        conn.execute(
            "INSERT OR REPLACE INTO std_code_values(code_set,code,label,source,prod_status,prod_hits,origin) VALUES (?,?,?,?,'人工维护',0,'manual')",
            (no, code, label, source),
        )
        gov_store.recompute_codeset_stats(conn, no)
        conn.commit()
    finally:
        conn.close()
    return get_code_set_detail(no)


def delete_code_value(code_set_no: str, code: str, source: str = "中台") -> dict[str, Any]:
    no = code_set_no.strip().upper()
    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        cur = conn.execute("DELETE FROM std_code_values WHERE code_set=? AND code=? AND source=?", (no, code.strip(), source.strip()))
        gov_store.recompute_codeset_stats(conn, no)
        conn.commit()
        deleted = cur.rowcount
    finally:
        conn.close()
    return {"deleted": deleted}


def search_field_mappings(
    side: str = "all",
    schema: str = "all",
    kw: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    conds: list[str] = []
    params: list[Any] = []
    if side != "all":
        conds.append("side = ?")
        params.append(side)
    if schema != "all":
        conds.append("LOWER(schema_name) = ?")
        params.append(schema.strip().lower())
    if kw and kw.strip():
        lk = f"%{kw.strip().lower()}%"
        conds.append("(LOWER(de_code) LIKE ? OR LOWER(de_name) LIKE ? OR LOWER(table_name) LIKE ? OR LOWER(column_name) LIKE ? OR LOWER(col_cn) LIKE ? OR LOWER(table_cn) LIKE ? OR LOWER(code_set) LIKE ?)")
        params.extend([lk] * 7)
    where_sql = (" WHERE " + " AND ".join(conds)) if conds else ""
    total = (gov_store.query_one(f"SELECT COUNT(*) AS c FROM std_field_mappings{where_sql}", params) or {}).get("c", 0)
    ps = max(10, min(int(page_size or 50), 200))
    pg = max(1, int(page or 1))
    rows = gov_store.query_all(
        f"SELECT id, de_code, de_name, side, schema_name AS schema, table_name AS 'table', column_name AS 'column', "
        f"col_cn, col_type, is_pk AS pk, code_set, code_set_name, table_cn, issue, origin "
        f"FROM std_field_mappings{where_sql} ORDER BY id DESC LIMIT ? OFFSET ?",
        [*params, ps, (pg - 1) * ps],
    )
    return {"total": int(total), "page": pg, "page_size": ps, "items": rows}


def get_standards_extras(kw: str = "") -> dict[str, Any]:
    kw_l = (kw or "").strip().lower()
    cross = gov_store.query_all(
        "SELECT id, dw_set, dw_set_name, dw_code, dw_label, jg_set, jg_set_name, jg_code, jg_label, result, condition_txt AS 'condition' FROM std_cross_maps ORDER BY id"
    )
    caliber = gov_store.query_all("SELECT * FROM std_caliber ORDER BY id DESC")
    vcr = [
        {"id": r["id"], "jg_field": r["jg_field"], "domain": r["domain"], "jg_vals": r["jg_vals"], "dw_col": r["dw_col"], "rule": r["rule_txt"], "status": r["status"]}
        for r in gov_store.query_all("SELECT * FROM std_verified_rules ORDER BY id")
    ]
    qrs = [
        {**r, "condition": r.get("condition_txt", "")}
        for r in gov_store.query_all("SELECT * FROM std_quality_rules ORDER BY id")
    ]
    if kw_l:
        cross = [x for x in cross if kw_l in json.dumps(x, ensure_ascii=False).lower()]
        caliber = [x for x in caliber if kw_l in json.dumps(x, ensure_ascii=False).lower()]
    return {
        "cross_code_maps": cross,
        "verified_code_rules": vcr,
        "caliber_notes": caliber,
        "quality_rules": qrs,
    }


def upsert_caliber(data: dict[str, Any]) -> dict[str, Any]:
    domain = str(data.get("domain") or "公共基础").strip()
    topic = str(data.get("topic") or "").strip()
    if not topic:
        raise ValueError("口径主题不能为空")
    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        cid = data.get("id")
        vals = (
            domain, topic, str(data.get("evidence") or "").strip(), str(data.get("handling") or "").strip(),
            str(data.get("std_codes") or "").strip(), str(data.get("dw_fields") or "").strip(),
            str(data.get("jg_fields") or "").strip(), str(data.get("code_sets") or "").strip(),
        )
        if cid:
            conn.execute(
                "UPDATE std_caliber SET domain=?,topic=?,evidence=?,handling=?,std_codes=?,dw_fields=?,jg_fields=?,code_sets=? WHERE id=?",
                (*vals, int(cid)),
            )
        else:
            cur = conn.execute(
                "INSERT INTO std_caliber(domain,topic,evidence,handling,std_codes,dw_fields,jg_fields,code_sets) VALUES (?,?,?,?,?,?,?,?)",
                vals,
            )
            cid = cur.lastrowid
        conn.commit()
        return {"id": cid}
    finally:
        conn.close()


def delete_caliber(cid: int) -> dict[str, Any]:
    n = gov_store.execute_write("DELETE FROM std_caliber WHERE id=?", (int(cid),))
    return {"deleted": n}


# --------------------------------------------------------------- 3. 元数据与血缘分析 API 服务
def lineage_overview() -> dict[str, Any]:
    idx = _get_lineage_index()
    col_cnt = (gov_store.query_one("SELECT COUNT(*) AS c FROM lineage_col_edges") or {}).get("c", 0)
    bm_stat = gov_store.query_one("""
        SELECT COUNT(*) AS link_cnt,
               COUNT(DISTINCT bi_view_id) AS view_cnt,
               COUNT(DISTINCT metric_code) AS metric_cnt
        FROM lineage_bi_metrics
    """) or {}
    bv_stat = gov_store.query_one("""
        SELECT COUNT(*) AS total_views,
               SUM(CASE WHEN metric_mode='wildcard' THEN 1 ELSE 0 END) AS wildcard_views
        FROM bi_views
    """) or {}
    origin_rows = gov_store.query_all("SELECT origin, COUNT(*) AS c FROM lineage_edges GROUP BY origin")
    flow_row = gov_store.query_one("SELECT v FROM kv_meta WHERE k='flow_summary'")
    flow_summary = json.loads(flow_row["v"]) if flow_row else []
    v40_row = gov_store.query_one("SELECT v FROM kv_meta WHERE k='lineage_v40_meta'")
    v40_meta = _safe_json_obj(v40_row["v"], {}) if v40_row else {}

    # 实时计算分层统计与 7 层纯表级流向矩阵
    lc = dict(idx["layer_counts"])
    core_keys = set(gov_store.CORE_LINEAGE_ALL_LAYERS)
    ext_count = sum(v for k, v in lc.items() if k not in core_keys)
    lc["ext"] = ext_count

    core_tbl_keys = set(gov_store.CORE_LINEAGE_TABLE_LAYERS)
    core_flow_ctr: Counter[tuple[str, str]] = Counter()
    all_flow_ctr: Counter[tuple[str, str]] = Counter()
    for e in idx["pure_table_edges"]:
        sn = idx["nodes"].get(e["src"])
        tn = idx["nodes"].get(e["tgt"])
        if not sn or not tn:
            continue
        all_flow_ctr[(sn["layer_label"], tn["layer_label"])] += 1
        if sn["layer_key"] in core_tbl_keys and tn["layer_key"] in core_tbl_keys:
            core_flow_ctr[(sn["layer_label"], tn["layer_label"])] += 1

    # DWS 指标级精确汇总（现行/有数/原子/派生均只统计现行有效指标，避免已下线历史节点抬高口径）
    metric_nodes = [n for n in idx["node_list"] if n["node_type"] == "metric"]
    active_nodes = [
        n for n in metric_nodes
        if str((n.get("meta") or {}).get("is_del", "0")) != "1"
    ]
    live_m = sum(1 for n in active_nodes if (n.get("meta") or {}).get("is_live"))
    active_m = len(active_nodes)
    derived_m = sum(1 for n in active_nodes if (n.get("meta") or {}).get("metric_kind") == "派生指标")
    base_m = sum(1 for n in active_nodes if (n.get("meta") or {}).get("metric_kind") == "原子指标")

    # 热门节点优先展示核心 7 层（含 DWS 指标表与高频指标/BI）
    hot = sorted(
        [n for n in idx["node_list"] if n["degree"] >= 3],
        key=lambda x: (0 if x["is_core"] else 1, -x["degree"], x["layer_rank"], x["id"]),
    )[:40]
    return {
        "meta": {
            "version": v40_meta.get("version", "4.0.0"),
            "collected_at": v40_meta.get("collected_at", ""),
            "generated_at": v40_meta.get("generated_at", ""),
            "node_count": len(idx["nodes"]),
            "core_node_count": idx["core_node_count"],
            "edge_count": idx["edge_count"],
            "table_edge_count": idx["table_edge_count"],
            "metric_edge_count": idx["metric_edge_count"],
            "col_lineage_count": int(col_cnt or 0),
            "bi_metric_count": int(bm_stat.get("link_cnt") or 0),
            "bi_views_with_metrics": int(bm_stat.get("view_cnt") or 0),
            "metrics_used_by_bi": int(bm_stat.get("metric_cnt") or 0),
            "bi_views_total": int(bv_stat.get("total_views") or 0),
            "bi_views_wildcard": int(bv_stat.get("wildcard_views") or 0),
            "layer_counts": lc,
            "dws_summary": {
                "dws_table_count": lc.get("dws", 0),
                "total_metric_nodes": len(metric_nodes),
                "active_metrics": active_m,
                "live_metrics": live_m,
                "base_metrics": base_m,
                "derived_metrics": derived_m,
            },
            "core_flow_matrix": [
                {"from": k[0], "to": k[1], "count": v}
                for k, v in core_flow_ctr.most_common(40)
            ],
            "all_flow_matrix": [
                {"from": k[0], "to": k[1], "count": v}
                for k, v in all_flow_ctr.most_common(60)
            ],
            "origin_counts": {r["origin"]: int(r["c"]) for r in origin_rows},
            "dm_flow_summary": flow_summary,
        },
        "last_sync": _last_sync_map(),
        "hot_nodes": hot,
    }


def search_lineage_nodes(
    node_type: str = "all",
    layer: str = "all",
    kw: str = "",
    limit: int = 80,
    scope: str = "all",
) -> list[dict[str, Any]]:
    idx = _get_lineage_index()
    kw_l = (kw or "").strip().lower()
    nt_l = (node_type or "all").strip().lower()
    ly_l = (layer or "all").strip().lower()
    sc_l = (scope or "all").strip().lower()
    out = []
    for n in idx["node_list"]:
        if nt_l != "all" and n.get("node_type") != nt_l:
            continue
        if ly_l == "ext":
            if n.get("is_core"):
                continue
        elif ly_l != "all":
            if n.get("layer_key") != ly_l and n.get("schema") != ly_l and n.get("layer_label", "").lower() != ly_l:
                continue
        elif sc_l == "core" and not kw_l and not n.get("is_core"):
            continue
        if kw_l:
            meta = n.get("meta") or {}
            hay = (
                f"{n['id']} {n['name']} {n.get('cn', '')} {n.get('layer_label', '')} "
                f"{meta.get('domain', '')} {meta.get('category', '')} {meta.get('folder_path', '')}"
            ).lower()
            if kw_l not in hay:
                continue
        out.append(n)
    out.sort(key=lambda x: (0 if x.get("is_core") else 1, -x["degree"], x["layer_rank"], x["id"]))
    return out[:max(10, min(int(limit or 80), 400))]


def _is_metric_hub_node(nid: str) -> bool:
    nl = (nid or "").lower()
    return gov_store._is_metric_hub_table(nl) or nl == "dws.dws_metric_info"


def trace_lineage_graph(
    nodes_map: dict[str, dict[str, Any]],
    in_edges: dict[str, list[dict[str, Any]]],
    out_edges: dict[str, list[dict[str, Any]]],
    focus_id: str,
    direction: str = "both",
    depth: int = 3,
    max_nodes: int = 90,
    level: str = "all",
    layers: Optional[set[str]] = None,
    include_ext: bool = True,
) -> dict[str, Any]:
    """纯函数 BFS 双向血缘子图追踪算法(支持 7 层纯表级、表+DWS指标融合、DWS指标穿透及精确防扩散)。"""
    fid = focus_id.strip()
    if fid not in nodes_map:
        fl = fid.lower()
        match = next(
            (nid for nid, n in nodes_map.items() if nid.lower() == fl or n["name"].lower() == fl),
            None,
        )
        if not match:
            raise KeyError(f"未找到血缘节点: {focus_id}")
        fid = match

    max_d = max(1, min(int(depth or 3), 8))
    cap = max(10, min(int(max_nodes or 90), 260))
    dir_l = (direction or "both").lower()
    lvl_l = (level or "all").strip().lower()
    if lvl_l not in ("all", "table", "metric"):
        lvl_l = "all"

    core_all = set(gov_store.CORE_LINEAGE_ALL_LAYERS)
    allowed_layers = {x.strip().lower() for x in (layers or set()) if x and x.strip()}
    focus_node = nodes_map[fid]
    focus_is_metric = focus_node.get("node_type") == "metric"

    def _edge_level(e: dict[str, Any]) -> str:
        el = e.get("edge_level")
        if el:
            return str(el)
        if str(e.get("src", "")).startswith("metric.") and str(e.get("tgt", "")).startswith("bi."):
            return "metric"
        return "table"

    def _edge_metrics(e: dict[str, Any]) -> set[str]:
        det = e.get("detail") or {}
        ms = det.get("metrics") if isinstance(det, dict) else None
        return {str(x).upper() for x in ms} if ms else set()

    def _expand_metric_closure(seed_codes: set[str], go_up: bool) -> set[str]:
        """在指标派生 DAG 上递归扩展基础/派生指标集合，使纯表级穿透 DWS 指标主表时 100% 精确。"""
        acc = set(seed_codes)
        stack = list(seed_codes)
        while stack:
            mc = stack.pop()
            mnid = f"metric.{mc}"
            elist = in_edges.get(mnid, []) if go_up else out_edges.get(mnid, [])
            for me in elist:
                other = me["src"] if go_up else me["tgt"]
                if str(other).startswith("metric."):
                    oc = str(other)[7:].upper()
                    if oc not in acc:
                        acc.add(oc)
                        stack.append(oc)
        return acc

    def _node_allowed(nid: str) -> bool:
        if nid == fid:
            return True
        n = nodes_map.get(nid)
        if not n:
            return False
        lk = _node_layer_key(n)
        if not include_ext and lk not in core_all:
            return False
        if allowed_layers and lk not in allowed_layers:
            return False
        if lvl_l == "table" and not focus_is_metric and n.get("node_type") == "metric":
            return False
        if lvl_l == "metric" and _is_metric_hub_node(nid) and nid != fid:
            return False
        return True

    # 标记已拥有明确指标级上游的 BI 数据集，避免通过 dws_metric_val 多路复用主表发生虚假笛卡尔扩散
    bi_with_metrics: set[str] = {
        nid
        for nid, n in nodes_map.items()
        if n.get("node_type") == "bi_view"
        and any(_edge_level(e) == "metric" for e in in_edges.get(nid, []))
    }

    def _allow_edge(e: dict[str, Any]) -> bool:
        el = _edge_level(e)
        sn = nodes_map.get(e["src"], {})
        tn = nodes_map.get(e["tgt"], {})
        if lvl_l == "table":
            if el == "metric":
                return False
            if not focus_is_metric and (sn.get("node_type") == "metric" or tn.get("node_type") == "metric"):
                return False
            return True
        if lvl_l == "metric":
            # 指标穿透视角: 穿透 dws_metric_val(_st) 主表，对指标型 BI 隐藏直连表边，保留 源表→原子指标→派生指标→ADS/BI 全链路
            if tn.get("node_type") == "bi_view" and el != "metric":
                if e["tgt"] in bi_with_metrics or _is_metric_hub_node(e["src"]):
                    return False
            if (_is_metric_hub_node(e["src"]) and e["src"] != fid) or (_is_metric_hub_node(e["tgt"]) and e["tgt"] != fid):
                return False
            return True
        return True

    visited_dist: dict[str, int] = {fid: 0}
    visited_side: dict[str, str] = {fid: "focus"}
    selected_edges: dict[tuple[str, str], dict[str, Any]] = {}
    truncated = False

    def _bfs(go_up: bool) -> None:
        nonlocal truncated
        q: deque[tuple[str, int]] = deque([(fid, 0)])
        seen_local = {fid}
        # 纯表级模式穿透 DWS 指标主表时的精确指标作用域: hub_id -> set[metric_code] | None(不限)
        hub_scope: dict[str, Optional[set[str]]] = {}
        while q:
            cur, dist = q.popleft()
            if dist >= max_d:
                continue
            raw_list = in_edges.get(cur, []) if go_up else out_edges.get(cur, [])
            # 指标级边优先，其次核心层节点，避免高扇出非核心边提前耗尽节点配额
            elist = sorted(
                raw_list,
                key=lambda x: (
                    0 if _edge_level(x) == "metric" else 1,
                    0 if _node_layer_key(nodes_map.get(x["src"] if go_up else x["tgt"], {})) in core_all else 1,
                    x["src"],
                    x["tgt"],
                ),
            )
            cur_is_hub = (cur != fid) and _is_metric_hub_node(cur)
            for e in elist:
                if not _allow_edge(e):
                    continue
                nxt = e["src"] if go_up else e["tgt"]
                if not _node_allowed(nxt):
                    continue
                nxt_node = nodes_map[nxt]

                # 多路复用指标主表防虚假扩散(仅当主表本身不是焦点节点时生效):
                if cur_is_hub:
                    if lvl_l == "all":
                        # 融合模式下: BI/表节点已通过 metric.* 精确连接，绝不经由 dws_metric_val(_st) 向无关表/指标/BI 扩散
                        if go_up:
                            continue
                        if nxt_node.get("node_type") == "metric" or nxt in bi_with_metrics:
                            continue
                        if focus_is_metric and nxt_node.get("node_type") == "bi_view":
                            continue
                        sc = hub_scope.get(cur)
                        em = _edge_metrics(e)
                        if isinstance(sc, set) and sc and em and not (em & sc):
                            continue
                    elif lvl_l == "table":
                        # 纯表级模式下: 仅沿支撑同一批指标的物理表边穿透 dws_metric_val(_st)，杜绝笛卡尔爆炸
                        sc = hub_scope.get(cur)
                        em = _edge_metrics(e)
                        if isinstance(sc, set) and sc:
                            # 有精确指标范围时，向上只走有指标归属的边。
                            # 只记录调度任务的公共表边不能证明某个指标引用了它。
                            if (go_up or em) and not (em & sc):
                                continue
                            # 对有指标清单的下游 BI/表要求必须交集命中（通配符 BI 无 em 时保留）
                            if not em and nxt in bi_with_metrics:
                                continue

                if nxt not in visited_dist and len(visited_dist) >= cap:
                    truncated = True
                    continue

                # 记录进入指标主表时携带的精确指标集合（并沿派生指标链做闭包扩展）
                if _is_metric_hub_node(nxt) and nxt != fid:
                    em = _edge_metrics(e)
                    if em:
                        closure = _expand_metric_closure(em, go_up=go_up)
                        prev_sc = hub_scope.get(nxt)
                        if prev_sc is None and nxt in hub_scope:
                            pass  # 已有通配入口，保持开放
                        elif isinstance(prev_sc, set):
                            prev_sc.update(closure)
                        else:
                            hub_scope[nxt] = closure
                    elif nxt not in hub_scope:
                        hub_scope[nxt] = None

                selected_edges[(e["src"], e["tgt"])] = {**e, "edge_level": _edge_level(e)}
                if nxt not in visited_dist:
                    visited_dist[nxt] = -(dist + 1) if go_up else (dist + 1)
                    visited_side[nxt] = "upstream" if go_up else "downstream"
                if nxt not in seen_local:
                    seen_local.add(nxt)
                    q.append((nxt, dist + 1))

    if dir_l in ("both", "up", "upstream"):
        _bfs(go_up=True)
    if dir_l in ("both", "down", "downstream"):
        _bfs(go_up=False)

    sub_nodes = []
    for nid, hop in visited_dist.items():
        n = nodes_map[nid]
        sub_nodes.append({
            **n,
            "hop": hop,
            "side": visited_side[nid],
            "is_focus": nid == fid,
            "up_count": len(in_edges.get(nid, [])),
            "down_count": len(out_edges.get(nid, [])),
        })
    sub_nodes.sort(key=lambda x: (x["layer_rank"], x["hop"], x["id"]))

    edges_out = list(selected_edges.values())
    pure_tbl_cnt = sum(
        1 for e in edges_out
        if e.get("edge_level") != "metric"
        and nodes_map.get(e["src"], {}).get("node_type") != "metric"
        and nodes_map.get(e["tgt"], {}).get("node_type") != "metric"
    )
    return {
        "focus": nodes_map[fid],
        "focus_id": fid,
        "direction": dir_l,
        "depth": max_d,
        "level": lvl_l,
        "include_ext": include_ext,
        "layers": sorted(allowed_layers) if allowed_layers else [],
        "truncated": truncated,
        "nodes": sub_nodes,
        "edges": edges_out,
        "upstream_count": sum(1 for s in visited_side.values() if s == "upstream"),
        "downstream_count": sum(1 for s in visited_side.values() if s == "downstream"),
        "metric_edge_count": sum(1 for e in edges_out if e.get("edge_level") == "metric"),
        "table_edge_count": sum(1 for e in edges_out if e.get("edge_level") != "metric"),
        "pure_table_edge_count": pure_tbl_cnt,
    }


def _collect_metric_root_tables(
    idx: dict[str, Any],
    mcode: str,
) -> list[dict[str, Any]]:
    """递归追溯派生指标底层所依赖的全部物理源表。"""
    visited_m = {mcode}
    stack = [mcode]
    root_tbls: dict[str, dict[str, Any]] = {}
    while stack:
        cur = stack.pop()
        for e in idx["in_edges"].get(f"metric.{cur}", []):
            sn = idx["nodes"].get(e["src"])
            if not sn:
                continue
            if sn["node_type"] == "metric":
                oc = str(sn["name"]).upper()
                if oc not in visited_m:
                    visited_m.add(oc)
                    stack.append(oc)
            else:
                root_tbls[sn["id"]] = {
                    "id": sn["id"],
                    "name": sn["name"],
                    "cn": sn["cn"],
                    "layer_label": sn["layer_label"],
                    "layer_key": sn["layer_key"],
                }
    return sorted(root_tbls.values(), key=lambda x: (idx["nodes"][x["id"]]["layer_rank"], x["id"]))


def _table_metrics(idx, fid):
    direct_ms = []
    seen_dm: set[str] = set()
    for e in idx["out_edges"].get(fid, []):
        tn = idx["nodes"].get(e["tgt"])
        if tn and tn["node_type"] == "metric" and tn["name"] not in seen_dm:
            seen_dm.add(tn["name"])
            meta = tn.get("meta") or {}
            direct_ms.append({
                "metric_code": tn["name"],
                "metric_name": tn["cn"],
                "node_id": tn["id"],
                "relation": "产指标",
                "domain": meta.get("domain", ""),
                "metric_kind": meta.get("metric_kind", ""),
                "hub_table": meta.get("hub_table", ""),
                "bi_count": sum(1 for x in idx["out_edges"].get(tn["id"], []) if str(x["tgt"]).startswith("bi.")),
            })
    for e in idx["in_edges"].get(fid, []):
        sn = idx["nodes"].get(e["src"])
        if sn and sn["node_type"] == "metric" and sn["name"] not in seen_dm:
            seen_dm.add(sn["name"])
            meta = sn.get("meta") or {}
            direct_ms.append({
                "metric_code": sn["name"],
                "metric_name": sn["cn"],
                "node_id": sn["id"],
                "relation": "用指标",
                "domain": meta.get("domain", ""),
                "metric_kind": meta.get("metric_kind", ""),
                "hub_table": meta.get("hub_table", ""),
                "bi_count": sum(1 for x in idx["out_edges"].get(sn["id"], []) if str(x["tgt"]).startswith("bi.")),
            })
    direct_ms.sort(key=lambda x: (-x["bi_count"], x["metric_code"]))
    return direct_ms


def table_outputs(tables: list[str]):
    """一次获取同一份血缘索引。巡检仅需直接产出，避免逐表加载字段和子图。"""
    idx = _get_lineage_index()
    nodes = idx["nodes"]
    folded = {key.lower(): key for key in nodes} if any(key not in nodes for key in tables) else {}
    for table in tables:
        key = table if table in nodes else folded.get(table.lower())
        if key is None:
            yield table, None, []
            continue
        yield table, nodes[key], [m for m in _table_metrics(idx, key) if m["relation"] == "产指标"]


def trace_lineage(
    node_id: str,
    direction: str = "both",
    depth: int = 3,
    max_nodes: int = 90,
    level: str = "all",
    layers: str = "",
    include_ext: bool = True,
) -> dict[str, Any]:
    idx = _get_lineage_index()
    layer_set = {x.strip().lower() for x in (layers or "").split(",") if x.strip()} if layers else None
    graph = trace_lineage_graph(
        idx["nodes"], idx["in_edges"], idx["out_edges"],
        focus_id=node_id, direction=direction, depth=depth, max_nodes=max_nodes, level=level,
        layers=layer_set, include_ext=include_ext,
    )
    fid = graph["focus_id"]
    fid_l = fid.lower()
    direct_cols = gov_store.query_all(
        "SELECT src_table, src_col, tgt_table, tgt_col, expr, origin FROM lineage_col_edges "
        "WHERE LOWER(src_table)=? OR LOWER(tgt_table)=? LIMIT 200",
        (fid_l, fid_l),
    )
    tot_direct = (gov_store.query_one(
        "SELECT COUNT(*) AS c FROM lineage_col_edges WHERE LOWER(src_table)=? OR LOWER(tgt_table)=?",
        (fid_l, fid_l),
    ) or {}).get("c", 0)
    graph["column_lineage"] = direct_cols
    graph["column_lineage_total"] = int(tot_direct or len(direct_cols))

    if "." in fid_l and not fid_l.startswith(("metric.", "bi.")):
        fields = gov_store.query_all("""
            SELECT UPPER(c.column_name) AS field, e.field AS source_field
            FROM meta_columns c LEFT JOIN (
                SELECT DISTINCT UPPER(tgt_col) AS field FROM lineage_col_edges
                WHERE LOWER(tgt_table)=? AND src_col IS NOT NULL AND TRIM(src_col) NOT IN ('','*')
            ) e ON e.field=UPPER(c.column_name) WHERE c.table_id=?
        """, (fid_l, fid_l))
        rules = gov_store.verified_generated_fields(fid_l)
        graph["field_coverage"] = {
            "registered": len(fields),
            "with_source": sum(1 for field in fields if field["source_field"]),
            "generated": {field["field"]: rules[field["field"]] for field in fields
                          if not field["source_field"] and field["field"] in rules},
        }

    focus = graph["focus"]
    if focus.get("node_type") == "bi_view" and fid.startswith("bi."):
        vid = fid[3:]
        bv = gov_store.query_one("SELECT * FROM bi_views WHERE id=?", (vid,))
        if bv:
            st = _safe_json_obj(bv.get("source_tables_json"), [])
            dashes = _safe_json_obj(bv.get("dashboards_json"), [])
            graph["bi_view"] = {
                "id": bv["id"],
                "name": bv["name"],
                "category": bv["category"],
                "folder_path": bv.get("folder_path", ""),
                "dashboards": dashes,
                "metric_mode": bv.get("metric_mode", "table_only"),
                "source_tables": st,
                "sql_preview": bv.get("sql_preview", ""),
            }
        graph["bi_metrics"] = gov_store.query_all(
            """
            SELECT bm.metric_code, bm.metric_name, bm.metric_domain, bm.via_table,
                   bm.usage_type, bm.usage_alias, bm.origin,
                   COALESCE(mm.source_table, '') AS source_table,
                   COALESCE(mm.metric_unit, '') AS metric_unit,
                   COALESCE(mm.metric_freq, '') AS metric_freq
            FROM lineage_bi_metrics bm
            LEFT JOIN meta_metrics mm ON mm.metric_code = bm.metric_code
            WHERE bm.bi_view_id = ?
            ORDER BY bm.metric_code ASC
            """,
            (vid,),
        )
    elif focus.get("node_type") == "metric":
        mcode = str(focus.get("name") or "").strip().upper()
        mm = gov_store.query_one("SELECT * FROM meta_metrics WHERE metric_code=?", (mcode,))
        if mm:
            graph["metric_meta"] = mm
        up_tbls = []
        up_ms = []
        dn_ms = []
        dn_tbls = []
        tasks: set[str] = set()
        sql_snip = ""
        for e in idx["in_edges"].get(fid, []):
            sn = idx["nodes"].get(e["src"])
            if not sn:
                continue
            det = e.get("detail") or {}
            for jb in (det.get("jobs") or []):
                tasks.add(jb)
            if not sql_snip and det.get("sql_snippet"):
                sql_snip = str(det["sql_snippet"])
            if sn["node_type"] == "metric":
                up_ms.append({"code": sn["name"], "name": sn["cn"], "id": sn["id"]})
            else:
                up_tbls.append({"id": sn["id"], "name": sn["name"], "cn": sn["cn"], "layer_label": sn["layer_label"]})
        for e in idx["out_edges"].get(fid, []):
            tn = idx["nodes"].get(e["tgt"])
            if not tn:
                continue
            det = e.get("detail") or {}
            if tn["node_type"] == "metric":
                dn_ms.append({"code": tn["name"], "name": tn["cn"], "id": tn["id"]})
            elif tn["node_type"] != "bi_view":
                if not sql_snip and det.get("sql_snippet"):
                    sql_snip = str(det["sql_snippet"])
                if not _is_metric_hub_node(tn["id"]):
                    dn_tbls.append({"id": tn["id"], "name": tn["name"], "cn": tn["cn"], "layer_label": tn["layer_label"]})
        graph["metric_detail"] = {
            "metric_code": mcode,
            "hub_table": (focus.get("meta") or {}).get("hub_table", ""),
            "metric_kind": (focus.get("meta") or {}).get("metric_kind", ""),
            "domain": (focus.get("meta") or {}).get("domain", ""),
            "is_live": bool((focus.get("meta") or {}).get("is_live")),
            "is_del": str((focus.get("meta") or {}).get("is_del", "0")),
            "row_cnt": int((focus.get("meta") or {}).get("row_cnt") or 0),
            "max_dt": (focus.get("meta") or {}).get("max_dt", ""),
            "tasks": sorted(tasks or set((focus.get("meta") or {}).get("tasks") or [])),
            "upstream_tables": up_tbls,
            "upstream_metrics": up_ms,
            "root_tables": _collect_metric_root_tables(idx, mcode),
            "downstream_metrics": dn_ms,
            "downstream_tables": dn_tbls,
            "sql_snippet": sql_snip,
        }
        graph["bi_consumers"] = gov_store.query_all(
            """
            SELECT bi_view_id, bi_view_name, bi_category, bi_folder, via_table,
                   usage_type, usage_alias, origin
            FROM lineage_bi_metrics
            WHERE UPPER(metric_code) = ?
            ORDER BY bi_category ASC, bi_view_name ASC
            """,
            (mcode,),
        )
    elif fid_l in gov_store.DWS_METRIC_HUB_TABLES:
        # DWS 指标结果主表: 返回落在该表中的全部 DWS 指标清单(含上下游度数与实库数据状态)
        hub_ms = []
        for e in idx["in_edges"].get(fid, []):
            sn = idx["nodes"].get(e["src"])
            if not sn or sn["node_type"] != "metric":
                continue
            meta = sn.get("meta") or {}
            in_m = idx["in_edges"].get(sn["id"], [])
            out_m = idx["out_edges"].get(sn["id"], [])
            hub_ms.append({
                "metric_code": sn["name"],
                "metric_name": sn["cn"],
                "node_id": sn["id"],
                "domain": meta.get("domain", ""),
                "metric_kind": meta.get("metric_kind", ""),
                "is_live": bool(meta.get("is_live")),
                "is_del": str(meta.get("is_del", "0")),
                "row_cnt": int(meta.get("row_cnt") or 0),
                "max_dt": meta.get("max_dt", ""),
                "src_table_count": sum(1 for x in in_m if idx["nodes"].get(x["src"], {}).get("node_type") != "metric"),
                "src_metric_count": sum(1 for x in in_m if idx["nodes"].get(x["src"], {}).get("node_type") == "metric"),
                "derived_count": sum(1 for x in out_m if idx["nodes"].get(x["tgt"], {}).get("node_type") == "metric"),
                "bi_count": sum(1 for x in out_m if idx["nodes"].get(x["tgt"], {}).get("node_type") == "bi_view"),
            })
        hub_ms.sort(key=lambda x: (-x["bi_count"], -x["derived_count"], x["metric_code"]))
        graph["hub_metrics"] = hub_ms
    else:
        # 常规物理表(ODS/REC/DIM/DWD/DWS汇总/ADS): 附加该表直接参与计算的 DWS 指标清单
        graph["direct_metrics"] = _table_metrics(idx, fid)
    return graph


def search_table_lineage(
    src_layer: str = "all",
    tgt_layer: str = "all",
    src_kw: str = "",
    tgt_kw: str = "",
    kw: str = "",
    include_ext: bool = False,
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    """查询最新纯表级血缘清单与 7×7 分层流向矩阵（ODS/REC/DIM/DWD/DWS/ADS/BI数据集）。"""
    idx = _get_lineage_index()
    nodes = idx["nodes"]
    core_tbl_keys = set(gov_store.CORE_LINEAGE_TABLE_LAYERS)
    layer_order = ["ods", "rec", "dim", "dwd", "dws", "ads", "bi"]
    layer_labels = {
        "ods": "ODS", "rec": "REC", "dim": "DIM", "dwd": "DWD",
        "dws": "DWS", "ads": "ADS", "bi": "BI数据集",
    }

    sl_f = (src_layer or "all").strip().lower()
    tl_f = (tgt_layer or "all").strip().lower()
    sk_f = (src_kw or "").strip().lower()
    tk_f = (tgt_kw or "").strip().lower()
    kw_l = (kw or "").strip().lower()
    ps = max(10, min(int(page_size or 50), 2000))
    pg = max(1, int(page or 1))

    core_edges = 0
    ext_edges = 0
    dws_hub_edges = 0
    matrix_counts: dict[str, int] = {}
    all_rows: list[dict[str, Any]] = []
    src_set: set[str] = set()
    tgt_set: set[str] = set()

    for e in idx["pure_table_edges"]:
        sn = nodes.get(e["src"])
        tn = nodes.get(e["tgt"])
        if not sn or not tn:
            continue
        sk = sn["layer_key"]
        tk = tn["layer_key"]
        is_both_core = (sk in core_tbl_keys) and (tk in core_tbl_keys)
        if is_both_core:
            core_edges += 1
            mk = f"{sk}->{tk}"
            matrix_counts[mk] = matrix_counts.get(mk, 0) + 1
        else:
            ext_edges += 1
        if (e["src"].lower() in gov_store.DWS_METRIC_HUB_TABLES) or (e["tgt"].lower() in gov_store.DWS_METRIC_HUB_TABLES):
            dws_hub_edges += 1

        if not include_ext and not is_both_core:
            continue
        if sl_f != "all":
            if sl_f == "ext":
                if sk in core_tbl_keys:
                    continue
            elif sk != sl_f and sn["layer_label"].lower() != sl_f:
                continue
        if tl_f != "all":
            if tl_f == "ext":
                if tk in core_tbl_keys:
                    continue
            elif tk != tl_f and tn["layer_label"].lower() != tl_f:
                continue
        if sk_f and sk_f not in f"{sn['id']} {sn['name']} {sn['cn']}".lower():
            continue
        if tk_f and tk_f not in f"{tn['id']} {tn['name']} {tn['cn']}".lower():
            continue

        det = e.get("detail") or {}
        jobs = list(det.get("jobs") or ([] if not e.get("job") else [e["job"]]))
        metrics = list(det.get("metrics") or [])
        dashes = list(det.get("dashboards") or [])
        snip = str(det.get("sql_snippet") or "")
        if kw_l:
            hay = (
                f"{sn['id']} {sn['cn']} {tn['id']} {tn['cn']} {e.get('job', '')} "
                f"{e.get('origin', '')} {' '.join(jobs[:10])} {' '.join(metrics[:20])}"
            ).lower()
            if kw_l not in hay:
                continue

        src_set.add(sn["id"])
        tgt_set.add(tn["id"])
        all_rows.append({
            "src": sn["id"],
            "src_name": sn["name"],
            "src_cn": sn["cn"],
            "src_layer": sk,
            "src_layer_label": sn["layer_label"],
            "src_rank": sn["layer_rank"],
            "tgt": tn["id"],
            "tgt_name": tn["name"],
            "tgt_cn": tn["cn"],
            "tgt_layer": tk,
            "tgt_layer_label": tn["layer_label"],
            "tgt_rank": tn["layer_rank"],
            "origin": e.get("origin", ""),
            "job": e.get("job", ""),
            "verify": e.get("verify", ""),
            "col_count": int(e.get("col_count") or 0),
            "jobs": jobs,
            "job_count": int(det.get("job_count") or len(jobs)),
            "metrics": metrics,
            "metric_count": int(det.get("metric_count") or len(metrics)),
            "dashboards": dashes,
            "has_sql": bool(snip),
            "sql_snippet": snip,
        })

    all_rows.sort(key=lambda x: (x["src_rank"], x["tgt_rank"], -x["metric_count"], x["src"], x["tgt"]))
    total = len(all_rows)
    start = (pg - 1) * ps
    return {
        "total": total,
        "page": pg,
        "page_size": ps,
        "summary": {
            "total_edges": core_edges + ext_edges,
            "core_edges": core_edges,
            "ext_edges": ext_edges,
            "dws_hub_edges": dws_hub_edges,
            "matched_src_tables": len(src_set),
            "matched_tgt_tables": len(tgt_set),
        },
        "matrix": {
            "layers": [{"key": k, "label": layer_labels[k]} for k in layer_order],
            "cells": matrix_counts,
        },
        "items": all_rows[start:start + ps],
    }


def search_dws_metric_lineage(
    mode: str = "by_metric",
    metric: str = "",
    src_table: str = "",
    bi_view: str = "",
    hub_table: str = "all",
    domain: str = "all",
    metric_kind: str = "all",
    active_only: bool = True,
    kw: str = "",
    page: int = 1,
    page_size: int = 40,
) -> dict[str, Any]:
    """DWS 指标级全链路血缘查询（精确贯穿：上游物理表 -> 原子指标 -> 派生指标 -> 落表 -> 下游表/BI数据集）。"""
    idx = _get_lineage_index()
    nodes = idx["nodes"]
    m_mode = (mode or "by_metric").strip().lower()
    if m_mode not in ("by_metric", "by_source"):
        m_mode = "by_metric"

    mm_map = {
        str(r["metric_code"]).upper(): r
        for r in gov_store.query_all("SELECT * FROM meta_metrics")
    }
    bm_by_code: dict[str, list[dict[str, Any]]] = {}
    for r in gov_store.query_all(
        "SELECT bi_view_id, bi_view_name, bi_category, bi_folder, metric_code, via_table, usage_type, usage_alias "
        "FROM lineage_bi_metrics ORDER BY bi_category ASC, bi_view_name ASC"
    ):
        bm_by_code.setdefault(str(r["metric_code"]).upper(), []).append(r)

    records: list[dict[str, Any]] = []
    domain_ctr: Counter[str] = Counter()
    hub_ctr: Counter[str] = Counter()
    kind_ctr: Counter[str] = Counter()
    total_active = 0
    total_live = 0
    total_derived = 0
    total_with_bi = 0

    for n in idx["node_list"]:
        if n["node_type"] != "metric":
            continue
        mc = str(n["name"]).upper()
        meta = n.get("meta") or {}
        mm = mm_map.get(mc) or {}
        is_del = str(meta.get("is_del", mm.get("is_del", "0")) or "0") == "1"
        is_live = bool(meta.get("is_live"))
        hub = str(meta.get("hub_table") or ("dws.dws_metric_val_st" if mc.startswith("ST-") else "dws.dws_metric_val"))
        dom = str(meta.get("domain") or gov_store.infer_metric_domain(mc, mm.get("lvl1_type", ""), mm.get("lvl2_type", "")))
        mkind = str(meta.get("metric_kind") or "原子指标")

        if not is_del:
            total_active += 1
            if is_live:
                total_live += 1
            if mkind == "派生指标":
                total_derived += 1

        up_tbls = []
        up_ms = []
        tasks: set[str] = set(meta.get("tasks") or [])
        sql_snip = ""
        for e in idx["in_edges"].get(n["id"], []):
            sn = nodes.get(e["src"])
            if not sn:
                continue
            det = e.get("detail") or {}
            for jb in (det.get("jobs") or []):
                tasks.add(jb)
            if not sql_snip and det.get("sql_snippet"):
                sql_snip = str(det["sql_snippet"])
            if sn["node_type"] == "metric":
                up_ms.append({"code": sn["name"], "name": sn["cn"]})
            else:
                up_tbls.append({"id": sn["id"], "name": sn["name"], "cn": sn["cn"], "layer_label": sn["layer_label"], "layer_key": sn["layer_key"]})

        dn_ms = []
        dn_tbls = []
        for e in idx["out_edges"].get(n["id"], []):
            tn = nodes.get(e["tgt"])
            if not tn:
                continue
            det = e.get("detail") or {}
            if not sql_snip and det.get("sql_snippet"):
                sql_snip = str(det["sql_snippet"])
            if tn["node_type"] == "metric":
                dn_ms.append({"code": tn["name"], "name": tn["cn"]})
            elif tn["node_type"] != "bi_view" and not _is_metric_hub_node(tn["id"]):
                dn_tbls.append({"id": tn["id"], "name": tn["name"], "cn": tn["cn"], "layer_label": tn["layer_label"]})

        bvs = bm_by_code.get(mc, [])
        if bvs and not is_del:
            total_with_bi += 1
        if not is_del:
            domain_ctr[dom] += 1
            hub_ctr[hub] += 1
            kind_ctr[mkind] += 1

        root_tbls = _collect_metric_root_tables(idx, mc) if up_ms else up_tbls
        records.append({
            "metric_code": mc,
            "node_id": n["id"],
            "metric_name": n["cn"] or mm.get("metric_name") or mc,
            "domain": dom,
            "hub_table": hub,
            "metric_kind": mkind,
            "is_live": is_live,
            "is_del": is_del,
            "metric_freq": str(meta.get("freq") or mm.get("metric_freq") or ""),
            "metric_unit": str(meta.get("unit") or mm.get("metric_unit") or ""),
            "row_cnt": int(meta.get("row_cnt") or 0),
            "max_dt": str(meta.get("max_dt") or ""),
            "metric_desc": str(mm.get("metric_desc") or ""),
            "metric_exp": str(mm.get("metric_exp") or ""),
            "valid_dim": str(mm.get("valid_dim") or ""),
            "tasks": sorted(tasks),
            "upstream_tables": up_tbls,
            "upstream_metrics": up_ms,
            "root_tables": root_tbls,
            "downstream_metrics": dn_ms,
            "downstream_tables": dn_tbls,
            "bi_views": bvs,
            "bi_count": len(bvs),
            "sql_snippet": sql_snip,
        })

    # 过滤
    m_kw = (metric or "").strip().lower()
    s_kw = (src_table or "").strip().lower()
    b_kw = (bi_view or "").strip().lower()
    h_f = (hub_table or "all").strip().lower()
    d_f = (domain or "all").strip()
    k_f = (metric_kind or "all").strip()
    kw_l = (kw or "").strip().lower()
    ps = max(10, min(int(page_size or 40), 2000))
    pg = max(1, int(page or 1))

    filtered: list[dict[str, Any]] = []
    for r in records:
        if active_only and r["is_del"]:
            continue
        if h_f != "all" and r["hub_table"].lower() != h_f:
            continue
        if d_f != "all" and r["domain"] != d_f:
            continue
        if k_f != "all" and r["metric_kind"] != k_f:
            continue
        if m_kw and m_kw not in f"{r['metric_code']} {r['metric_name']} {r['domain']}".lower():
            continue
        if s_kw:
            st_hay = " ".join(f"{t['id']} {t['cn']}" for t in (r["upstream_tables"] + r["root_tables"])).lower()
            if s_kw not in st_hay:
                continue
        if b_kw:
            bv_hay = " ".join(f"{v['bi_view_name']} {v['bi_category']} {v['bi_folder']}" for v in r["bi_views"]).lower()
            if b_kw not in bv_hay:
                continue
        if kw_l:
            hay = (
                f"{r['metric_code']} {r['metric_name']} {r['domain']} {r['hub_table']} "
                + " ".join(t["id"] + " " + t["cn"] for t in r["root_tables"])
                + " "
                + " ".join(v["bi_view_name"] for v in r["bi_views"])
                + " "
                + " ".join(r["tasks"])
            ).lower()
            if kw_l not in hay:
                continue
        filtered.append(r)

    summary = {
        "total_metrics": len(records),
        "active_metrics": total_active,
        "live_metrics": total_live,
        "derived_metrics": total_derived,
        "base_metrics": total_active - total_derived,
        "metrics_with_bi": total_with_bi,
    }
    facets = {
        "domains": [{"name": k, "count": v} for k, v in domain_ctr.most_common()],
        "hub_tables": [{"name": k, "count": v} for k, v in hub_ctr.most_common()],
        "kinds": [{"name": k, "count": v} for k, v in kind_ctr.most_common()],
    }

    if m_mode == "by_source":
        by_src: dict[str, dict[str, Any]] = {}
        for r in filtered:
            seen_t: set[str] = set()
            for t in (r["upstream_tables"] + r["root_tables"]):
                tid = t["id"]
                if tid in seen_t:
                    continue
                seen_t.add(tid)
                is_direct = any(x["id"] == tid for x in r["upstream_tables"])
                g = by_src.setdefault(tid, {
                    "table_id": tid,
                    "table_name": t["name"],
                    "table_cn": t["cn"],
                    "layer_label": t["layer_label"],
                    "layer_key": t.get("layer_key", ""),
                    "hub_tables": set(),
                    "metrics": [],
                    "bi_view_ids": set(),
                })
                g["hub_tables"].add(r["hub_table"])
                g["metrics"].append({
                    "metric_code": r["metric_code"],
                    "metric_name": r["metric_name"],
                    "metric_kind": r["metric_kind"],
                    "hub_table": r["hub_table"],
                    "domain": r["domain"],
                    "is_direct": is_direct,
                    "bi_count": r["bi_count"],
                })
                for bv in r["bi_views"]:
                    g["bi_view_ids"].add(bv["bi_view_id"])
        src_items = []
        for g in by_src.values():
            g["metrics"].sort(key=lambda x: (0 if x["is_direct"] else 1, -x["bi_count"], x["metric_code"]))
            src_items.append({
                "table_id": g["table_id"],
                "table_name": g["table_name"],
                "table_cn": g["table_cn"],
                "layer_label": g["layer_label"],
                "layer_key": g["layer_key"],
                "hub_tables": sorted(g["hub_tables"]),
                "metric_count": len(g["metrics"]),
                "direct_metric_count": sum(1 for x in g["metrics"] if x["is_direct"]),
                "bi_count": len(g["bi_view_ids"]),
                "metrics": g["metrics"],
            })
        src_items.sort(key=lambda x: (-x["metric_count"], -x["bi_count"], x["table_id"]))
        total = len(src_items)
        start = (pg - 1) * ps
        return {
            "mode": m_mode, "total": total, "page": pg, "page_size": ps,
            "summary": summary, **facets,
            "items": src_items[start:start + ps],
        }

    filtered.sort(key=lambda x: (0 if not x["is_del"] else 1, 0 if x["is_live"] else 1, -x["bi_count"], -len(x["downstream_metrics"]), x["metric_code"]))
    total = len(filtered)
    start = (pg - 1) * ps
    return {
        "mode": m_mode, "total": total, "page": pg, "page_size": ps,
        "summary": summary, **facets,
        "items": filtered[start:start + ps],
    }


def _ensure_node_from_id(conn: Any, nid: str) -> str:
    raw = nid.strip()
    if "." not in raw:
        raise ValueError(f"节点标识须为 schema.name 格式（如 dwd.dwd_agr_crd_loan 或 metric.FC-CRD-02-0001-B 或 bi.视图ID）：{nid}")
    s_raw, t_raw = raw.split(".", 1)
    s = s_raw.strip().lower()
    t_str = t_raw.strip()
    if not s or not t_str:
        raise ValueError(f"非法节点标识：{nid}")

    if s == "metric":
        code = t_str.upper()
        clean = f"metric.{code}"
        mrow = conn.execute("SELECT metric_name FROM meta_metrics WHERE metric_code=?", (code,)).fetchone()
        cn = (mrow["metric_name"] if mrow and mrow["metric_name"] else code)
        gov_store.upsert_lineage_node(conn, clean, "metric", code, cn, "metric")
        return clean
    if s == "bi":
        clean = f"bi.{t_str}"
        brow = conn.execute("SELECT name, category FROM bi_views WHERE id=?", (t_str,)).fetchone()
        bname = brow["name"] if brow else t_str
        cn = f"[{brow['category']}] {bname}" if brow else bname
        gov_store.upsert_lineage_node(conn, clean, "bi", bname, cn, "bi_view")
        return clean

    clean = f"{s}.{t_str.lower()}"
    ntype = "regulatory" if s == "jg_dm" else ("bl" if s == "bl" else "table")
    trow = conn.execute("SELECT custom_cn, db_comment FROM meta_tables WHERE id=?", (clean,)).fetchone()
    cn = (trow["custom_cn"] or trow["db_comment"]) if trow else ""
    gov_store.upsert_lineage_node(conn, clean, s, t_str.lower(), cn, ntype)
    return clean


def _sync_bi_view_metrics_json(conn: Any, vid: str) -> None:
    """根据 lineage_bi_metrics 同步刷新 bi_views.source_metrics_json 与 metric_mode。"""
    brow = conn.execute("SELECT id, source_tables_json FROM bi_views WHERE id=?", (vid,)).fetchone()
    if not brow:
        return
    codes = [
        r["metric_code"]
        for r in conn.execute("SELECT metric_code FROM lineage_bi_metrics WHERE bi_view_id=? ORDER BY metric_code", (vid,)).fetchall()
    ]
    try:
        st = json.loads(brow["source_tables_json"] or "[]")
    except Exception:
        st = []
    if codes:
        mode = "explicit"
    elif any(gov_store._is_metric_hub_table(t) for t in st):
        mode = "wildcard"
    else:
        mode = "table_only"
    conn.execute(
        "UPDATE bi_views SET source_metrics_json=?, metric_mode=? WHERE id=?",
        (json.dumps(codes, ensure_ascii=False), mode, vid),
    )


def add_lineage_edge(src: str, tgt: str, job: str = "", verify: str = "人工登记") -> dict[str, Any]:
    if not src or not tgt or src.strip().lower() == tgt.strip().lower():
        raise ValueError("上游源对象与下游目标对象不能为空且不能相同")
    gov_store.ensure_initialized()
    now = gov_store._now()
    conn = gov_store._connect()
    try:
        sid = _ensure_node_from_id(conn, src)
        tid = _ensure_node_from_id(conn, tgt)
        elvl = "metric" if (sid.startswith("metric.") and tid.startswith("bi.")) else "table"
        conn.execute(
            "INSERT OR REPLACE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,'manual',?,0,?,?)",
            (sid, tid, str(job or "手工登记").strip(), str(verify or "人工登记").strip(), elvl),
        )
        if elvl == "metric":
            mcode = sid[7:]
            vid = tid[3:]
            brow = conn.execute("SELECT name, category, folder_path FROM bi_views WHERE id=?", (vid,)).fetchone()
            mrow = conn.execute("SELECT metric_name, lvl1_type, lvl2_type FROM meta_metrics WHERE metric_code=?", (mcode,)).fetchone()
            bname = brow["name"] if brow else vid
            bcat = brow["category"] if brow else (str(job or "手工登记").strip())
            bfolder = brow["folder_path"] if brow else ""
            mname = (mrow["metric_name"] if mrow and mrow["metric_name"] else mcode)
            mdom = gov_store.infer_metric_domain(
                mcode,
                mrow["lvl1_type"] if mrow else "",
                mrow["lvl2_type"] if mrow else "",
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO lineage_bi_metrics(
                    bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
                    metric_domain,via_table,usage_type,usage_alias,origin,updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (vid, bname, bcat, bfolder, mcode, mname, mdom, "", "manual", str(job or "").strip(), "manual", now),
            )
            _sync_bi_view_metrics_json(conn, vid)
        conn.commit()
    finally:
        conn.close()
    _invalidate_lineage_index()
    return {"src": sid, "tgt": tid, "edge_level": elvl}


def delete_lineage_edge(src: str, tgt: str) -> dict[str, Any]:
    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        cur = conn.execute(
            "DELETE FROM lineage_edges WHERE LOWER(src)=? AND LOWER(tgt)=?",
            (src.strip().lower(), tgt.strip().lower()),
        )
        n = cur.rowcount
        if src.strip().lower().startswith("metric.") and tgt.strip().lower().startswith("bi."):
            mcode = src.strip().split(".", 1)[1].upper()
            vid = tgt.strip().split(".", 1)[1]
            conn.execute(
                "DELETE FROM lineage_bi_metrics WHERE LOWER(bi_view_id)=? AND UPPER(metric_code)=?",
                (vid.lower(), mcode),
            )
            _sync_bi_view_metrics_json(conn, vid)
        conn.commit()
    finally:
        conn.close()
    _invalidate_lineage_index()
    return {"deleted": n}


def parse_sql_to_lineage(
    sql_text: str,
    target_node: str = "",
    job_name: str = "SQL自动解析",
    save: bool = False,
) -> dict[str, Any]:
    """解析任意加工 SQL 文本为表级 + 指标级血缘边；save=True 时直接写入血缘图谱与 BI 指标血缘台账。"""
    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        by_code, name_to_code = gov_store._load_metric_lookup(conn)
        parsed = gov_store.parse_sql_lineage(sql_text, default_target=target_node, metric_name_to_code=name_to_code)
        # 为预览补齐指标中文名与归属域
        enriched_metrics = []
        for m in parsed["metrics"]:
            c = m["metric_code"]
            meta = by_code.get(c) or {}
            enriched_metrics.append({
                **m,
                "metric_name": meta.get("name") or m.get("inferred_name") or c,
                "metric_domain": meta.get("domain") or gov_store.infer_metric_domain(c),
            })
        parsed["metrics"] = enriched_metrics

        saved_edges = 0
        saved_metric_edges = 0
        now = gov_store._now()
        if save and (parsed["edges"] or parsed["metric_edges"]):
            for e in parsed["edges"]:
                sid = _ensure_node_from_id(conn, e["src"])
                tid = _ensure_node_from_id(conn, e["tgt"])
                conn.execute(
                    "INSERT OR REPLACE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,'manual_sql',?,0,'SQL解析入图','table')",
                    (sid, tid, str(job_name or "SQL自动解析").strip()),
                )
                saved_edges += 1
            metrics_by_code = {m["metric_code"]: m for m in enriched_metrics}
            for me in parsed["metric_edges"]:
                sid = _ensure_node_from_id(conn, me["src"])
                tid = _ensure_node_from_id(conn, me["tgt"])
                conn.execute(
                    "INSERT OR REPLACE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,'manual_sql',?,0,'SQL指标解析入图','metric')",
                    (sid, tid, str(job_name or "SQL自动解析").strip()),
                )
                saved_edges += 1
                saved_metric_edges += 1
                if tid.startswith("bi."):
                    vid = tid[3:]
                    mcode = sid[7:]
                    mi = metrics_by_code.get(mcode, {})
                    brow = conn.execute("SELECT name, category, folder_path FROM bi_views WHERE id=?", (vid,)).fetchone()
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO lineage_bi_metrics(
                            bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
                            metric_domain,via_table,usage_type,usage_alias,origin,updated_at
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                        """,
                        (
                            vid,
                            brow["name"] if brow else vid,
                            brow["category"] if brow else str(job_name or "SQL自动解析").strip(),
                            brow["folder_path"] if brow else "",
                            mcode,
                            mi.get("metric_name", mcode),
                            mi.get("metric_domain", gov_store.infer_metric_domain(mcode)),
                            mi.get("via_table", ""),
                            mi.get("usage_type", "sql_ref"),
                            mi.get("usage_alias", ""),
                            "manual_sql",
                            now,
                        ),
                    )
                    _sync_bi_view_metrics_json(conn, vid)
            conn.commit()
            _invalidate_lineage_index()
    finally:
        conn.close()
    return {**parsed, "saved": save, "saved_edges": saved_edges, "saved_metric_edges": saved_metric_edges}


def search_bi_metric_lineage(
    mode: str = "by_view",
    bi_view: str = "",
    metric: str = "",
    category: str = "all",
    domain: str = "all",
    via_table: str = "all",
    metric_mode: str = "explicit",
    kw: str = "",
    page: int = 1,
    page_size: int = 40,
) -> dict[str, Any]:
    """查询 BI 数据集与指标之间的指标级血缘。

    支持 3 种查询视角:
      - by_view   : 按 BI 数据集聚合(正查: 某 BI 数据集用了哪些指标和哪些表)
      - by_metric : 按指标聚合(反查: 某指标被哪些 BI 数据集使用)
      - detail    : 扁平明细清单(每行一条 BI数据集 ↔ 指标 血缘记录, 支持导出 CSV)
    """
    m_mode = (mode or "by_view").strip().lower()
    if m_mode not in ("by_view", "by_metric", "detail"):
        m_mode = "by_view"

    summary_bv = gov_store.query_one("""
        SELECT COUNT(*) AS total_bi_views,
               SUM(CASE WHEN metric_mode='explicit' THEN 1 ELSE 0 END) AS views_with_metrics,
               SUM(CASE WHEN metric_mode='wildcard' THEN 1 ELSE 0 END) AS views_wildcard,
               SUM(CASE WHEN metric_mode='table_only' THEN 1 ELSE 0 END) AS views_table_only
        FROM bi_views
    """) or {}
    summary_bm = gov_store.query_one("""
        SELECT COUNT(*) AS total_metric_links,
               COUNT(DISTINCT bi_view_id) AS linked_views,
               COUNT(DISTINCT metric_code) AS distinct_metrics_used
        FROM lineage_bi_metrics
    """) or {}
    summary = {
        "total_bi_views": int(summary_bv.get("total_bi_views") or 0),
        "views_with_metrics": int(summary_bm.get("linked_views") or summary_bv.get("views_with_metrics") or 0),
        "views_wildcard": int(summary_bv.get("views_wildcard") or 0),
        "views_table_only": int(summary_bv.get("views_table_only") or 0),
        "distinct_metrics_used": int(summary_bm.get("distinct_metrics_used") or 0),
        "total_metric_links": int(summary_bm.get("total_metric_links") or 0),
    }

    categories = gov_store.query_all(
        "SELECT bi_category AS name, COUNT(DISTINCT bi_view_id) AS view_count, COUNT(*) AS count "
        "FROM lineage_bi_metrics WHERE bi_category != '' GROUP BY bi_category ORDER BY count DESC"
    )
    domains = gov_store.query_all(
        "SELECT metric_domain AS name, COUNT(DISTINCT metric_code) AS metric_count, COUNT(*) AS count "
        "FROM lineage_bi_metrics WHERE metric_domain != '' GROUP BY metric_domain ORDER BY count DESC"
    )
    via_tables = gov_store.query_all(
        "SELECT via_table AS name, COUNT(*) AS count "
        "FROM lineage_bi_metrics WHERE via_table != '' GROUP BY via_table ORDER BY count DESC"
    )

    bv_kw = (bi_view or "").strip().lower()
    mt_kw = (metric or "").strip().lower()
    cat_f = (category or "all").strip()
    dom_f = (domain or "all").strip()
    vt_f = (via_table or "all").strip().lower()
    kw_l = (kw or "").strip().lower()
    ps = max(10, min(int(page_size or 40), 2000))
    pg = max(1, int(page or 1))

    # 共享明细行过滤条件(供 detail 和 by_metric 使用)
    def _build_bm_where() -> tuple[str, list[Any]]:
        conds: list[str] = []
        params: list[Any] = []
        if cat_f and cat_f != "all":
            conds.append("bm.bi_category = ?")
            params.append(cat_f)
        if dom_f and dom_f != "all":
            conds.append("bm.metric_domain = ?")
            params.append(dom_f)
        if vt_f and vt_f != "all":
            conds.append("LOWER(bm.via_table) LIKE ?")
            params.append(f"%{vt_f}%")
        if bv_kw:
            lk = f"%{bv_kw}%"
            conds.append("(LOWER(bm.bi_view_id) LIKE ? OR LOWER(bm.bi_view_name) LIKE ? OR LOWER(bm.bi_folder) LIKE ?)")
            params.extend([lk, lk, lk])
        if mt_kw:
            lk = f"%{mt_kw}%"
            conds.append("(LOWER(bm.metric_code) LIKE ? OR LOWER(bm.metric_name) LIKE ? OR LOWER(bm.usage_alias) LIKE ?)")
            params.extend([lk, lk, lk])
        if kw_l:
            lk = f"%{kw_l}%"
            conds.append(
                "(LOWER(bm.bi_view_name) LIKE ? OR LOWER(bm.bi_folder) LIKE ? OR LOWER(bm.bi_category) LIKE ? "
                "OR LOWER(bm.metric_code) LIKE ? OR LOWER(bm.metric_name) LIKE ? OR LOWER(bm.usage_alias) LIKE ? "
                "OR LOWER(bm.via_table) LIKE ? OR LOWER(COALESCE(mm.source_table,'')) LIKE ?)"
            )
            params.extend([lk] * 8)
        return ((" WHERE " + " AND ".join(conds)) if conds else ""), params

    if m_mode == "detail":
        where_sql, params = _build_bm_where()
        total = (gov_store.query_one(
            f"SELECT COUNT(*) AS c FROM lineage_bi_metrics bm LEFT JOIN meta_metrics mm ON mm.metric_code = bm.metric_code{where_sql}",
            params,
        ) or {}).get("c", 0)
        items = gov_store.query_all(
            f"""
            SELECT bm.bi_view_id, bm.bi_view_name, bm.bi_category, bm.bi_folder,
                   bm.metric_code, bm.metric_name, bm.metric_domain, bm.via_table,
                   bm.usage_type, bm.usage_alias, bm.origin,
                   COALESCE(mm.source_table, '') AS source_table,
                   COALESCE(mm.metric_unit, '') AS metric_unit,
                   COALESCE(mm.metric_freq, '') AS metric_freq
            FROM lineage_bi_metrics bm
            LEFT JOIN meta_metrics mm ON mm.metric_code = bm.metric_code
            {where_sql}
            ORDER BY bm.bi_category ASC, bm.bi_view_name ASC, bm.metric_code ASC
            LIMIT ? OFFSET ?
            """,
            [*params, ps, (pg - 1) * ps],
        )
        return {
            "mode": m_mode, "total": int(total), "page": pg, "page_size": ps,
            "summary": summary, "categories": categories, "domains": domains, "via_tables": via_tables,
            "items": items,
        }

    if m_mode == "by_metric":
        where_sql, params = _build_bm_where()
        raw_rows = gov_store.query_all(
            f"""
            SELECT bm.metric_code, bm.metric_name, bm.metric_domain, bm.via_table,
                   bm.bi_view_id, bm.bi_view_name, bm.bi_category, bm.bi_folder,
                   bm.usage_type, bm.usage_alias, bm.origin,
                   COALESCE(mm.source_table, '') AS source_table,
                   COALESCE(mm.metric_unit, '') AS metric_unit,
                   COALESCE(mm.metric_freq, '') AS metric_freq
            FROM lineage_bi_metrics bm
            LEFT JOIN meta_metrics mm ON mm.metric_code = bm.metric_code
            {where_sql}
            ORDER BY bm.metric_code ASC, bm.bi_view_name ASC
            """,
            params,
        )
        grouped: dict[str, dict[str, Any]] = {}
        for r in raw_rows:
            mc = r["metric_code"]
            g = grouped.get(mc)
            if g is None:
                g = {
                    "metric_code": mc,
                    "metric_name": r["metric_name"] or mc,
                    "metric_domain": r["metric_domain"] or gov_store.infer_metric_domain(mc),
                    "source_table": r["source_table"],
                    "metric_unit": r["metric_unit"],
                    "metric_freq": r["metric_freq"],
                    "via_tables": [],
                    "bi_views": [],
                }
                grouped[mc] = g
            for vt in (r["via_table"] or "").split(","):
                vt = vt.strip()
                if vt and vt not in g["via_tables"]:
                    g["via_tables"].append(vt)
            g["bi_views"].append({
                "bi_view_id": r["bi_view_id"],
                "bi_view_name": r["bi_view_name"],
                "bi_category": r["bi_category"],
                "bi_folder": r["bi_folder"],
                "usage_type": r["usage_type"],
                "usage_alias": r["usage_alias"],
                "origin": r["origin"],
            })
        all_items = list(grouped.values())
        for g in all_items:
            g["bi_count"] = len(g["bi_views"])
        all_items.sort(key=lambda x: (-x["bi_count"], x["metric_code"]))
        total = len(all_items)
        start = (pg - 1) * ps
        return {
            "mode": m_mode, "total": total, "page": pg, "page_size": ps,
            "summary": summary, "categories": categories, "domains": domains, "via_tables": via_tables,
            "items": all_items[start:start + ps],
        }

    # mode == "by_view": 按 BI 数据集正查用了哪些指标和表
    v_conds: list[str] = []
    v_params: list[Any] = []
    mm_filter = (metric_mode or "explicit").strip().lower()
    # 当用户输入了指标/指标域/存储表过滤条件时，自动限定到含匹配指标的数据集
    has_metric_constraint = bool(mt_kw or (dom_f and dom_f != "all") or (vt_f and vt_f != "all"))
    if mm_filter in ("explicit", "wildcard", "table_only") and not has_metric_constraint:
        v_conds.append("v.metric_mode = ?")
        v_params.append(mm_filter)
    elif has_metric_constraint:
        bm_sub: list[str] = ["bm.bi_view_id = v.id"]
        if mt_kw:
            lk = f"%{mt_kw}%"
            bm_sub.append("(LOWER(bm.metric_code) LIKE ? OR LOWER(bm.metric_name) LIKE ? OR LOWER(bm.usage_alias) LIKE ?)")
            v_params.extend([lk, lk, lk])
        if dom_f and dom_f != "all":
            bm_sub.append("bm.metric_domain = ?")
            v_params.append(dom_f)
        if vt_f and vt_f != "all":
            bm_sub.append("LOWER(bm.via_table) LIKE ?")
            v_params.append(f"%{vt_f}%")
        v_conds.append(f"EXISTS (SELECT 1 FROM lineage_bi_metrics bm WHERE {' AND '.join(bm_sub)})")

    if cat_f and cat_f != "all":
        v_conds.append("v.category = ?")
        v_params.append(cat_f)
    if bv_kw:
        lk = f"%{bv_kw}%"
        v_conds.append("(LOWER(v.id) LIKE ? OR LOWER(v.name) LIKE ? OR LOWER(v.folder_path) LIKE ?)")
        v_params.extend([lk, lk, lk])
    if kw_l:
        lk = f"%{kw_l}%"
        v_conds.append(
            "(LOWER(v.name) LIKE ? OR LOWER(v.category) LIKE ? OR LOWER(v.folder_path) LIKE ? "
            "OR LOWER(v.source_tables_json) LIKE ? OR LOWER(v.source_metrics_json) LIKE ? "
            "OR EXISTS (SELECT 1 FROM lineage_bi_metrics bm WHERE bm.bi_view_id = v.id "
            "AND (LOWER(bm.metric_code) LIKE ? OR LOWER(bm.metric_name) LIKE ? OR LOWER(bm.usage_alias) LIKE ?)))"
        )
        v_params.extend([lk] * 8)

    v_where = (" WHERE " + " AND ".join(v_conds)) if v_conds else ""
    total = (gov_store.query_one(f"SELECT COUNT(*) AS c FROM bi_views v{v_where}", v_params) or {}).get("c", 0)
    v_rows = gov_store.query_all(
        f"""
        SELECT v.id, v.name, v.category, v.folder_path, v.source_tables_json, v.source_metrics_json, v.metric_mode,
               (SELECT COUNT(*) FROM lineage_bi_metrics bm WHERE bm.bi_view_id = v.id) AS m_cnt
        FROM bi_views v
        {v_where}
        ORDER BY m_cnt DESC, CASE WHEN v.metric_mode='wildcard' THEN 0 ELSE 1 END, v.category ASC, v.name ASC
        LIMIT ? OFFSET ?
        """,
        [*v_params, ps, (pg - 1) * ps],
    )
    vids = [r["id"] for r in v_rows]
    bm_by_vid: dict[str, list[dict[str, Any]]] = {}
    if vids:
        ph = ", ".join("?" * len(vids))
        for bm in gov_store.query_all(
            f"""
            SELECT bm.bi_view_id, bm.metric_code, bm.metric_name, bm.metric_domain, bm.via_table,
                   bm.usage_type, bm.usage_alias, bm.origin,
                   COALESCE(mm.source_table, '') AS source_table
            FROM lineage_bi_metrics bm
            LEFT JOIN meta_metrics mm ON mm.metric_code = bm.metric_code
            WHERE bm.bi_view_id IN ({ph})
            ORDER BY bm.metric_code ASC
            """,
            vids,
        ):
            bm_by_vid.setdefault(bm["bi_view_id"], []).append({
                "metric_code": bm["metric_code"],
                "metric_name": bm["metric_name"] or bm["metric_code"],
                "metric_domain": bm["metric_domain"],
                "via_table": bm["via_table"],
                "usage_type": bm["usage_type"],
                "usage_alias": bm["usage_alias"],
                "origin": bm["origin"],
                "source_table": bm["source_table"],
            })

    items = []
    for r in v_rows:
        try:
            st = json.loads(r.get("source_tables_json") or "[]")
        except Exception:
            st = []
        mlist = bm_by_vid.get(r["id"], [])
        items.append({
            "bi_view_id": r["id"],
            "bi_view_name": r["name"],
            "bi_category": r["category"],
            "bi_folder": r.get("folder_path", ""),
            "metric_mode": r.get("metric_mode") or ("explicit" if mlist else "table_only"),
            "source_tables": st,
            "table_count": len(st),
            "metric_count": len(mlist),
            "metrics": mlist,
        })
    return {
        "mode": m_mode, "total": int(total), "page": pg, "page_size": ps,
        "summary": summary, "categories": categories, "domains": domains, "via_tables": via_tables,
        "items": items,
    }


def search_column_lineage(
    table: str = "",
    col: str = "",
    origin: str = "all",
    kw: str = "",
    page: int = 1,
    page_size: int = 60,
    exact: bool = False,
) -> dict[str, Any]:
    origins = gov_store.query_all("SELECT origin AS name, COUNT(*) AS count FROM lineage_col_edges GROUP BY origin ORDER BY count DESC")
    conds: list[str] = []
    params: list[Any] = []
    if origin and origin != "all":
        conds.append("origin = ?")
        params.append(origin.strip())
    if exact and table and col:
        # 表与字段必须在同一端匹配。点击目录字段时不能混入对端同名字段。
        conds.append("((LOWER(src_table)=? AND UPPER(src_col)=?) OR (LOWER(tgt_table)=? AND UPPER(tgt_col)=?))")
        params.extend([table.strip().lower(), col.strip().upper()] * 2)
    else:
        if table and table.strip():
            lk = f"%{table.strip().lower()}%"
            conds.append("(LOWER(src_table) LIKE ? OR LOWER(tgt_table) LIKE ?)")
            params.extend([lk, lk])
        if col and col.strip():
            lk = f"%{col.strip().lower()}%"
            conds.append("(LOWER(src_col) LIKE ? OR LOWER(tgt_col) LIKE ?)")
            params.extend([lk, lk])
    if kw and kw.strip():
        lk = f"%{kw.strip().lower()}%"
        conds.append("(LOWER(src_table) LIKE ? OR LOWER(src_col) LIKE ? OR LOWER(tgt_table) LIKE ? OR LOWER(tgt_col) LIKE ? OR LOWER(expr) LIKE ?)")
        params.extend([lk] * 5)
    where_sql = (" WHERE " + " AND ".join(conds)) if conds else ""
    total = (gov_store.query_one(f"SELECT COUNT(*) AS c FROM lineage_col_edges{where_sql}", params) or {}).get("c", 0)
    ps = max(10, min(int(page_size or 60), 200))
    pg = max(1, int(page or 1))
    items = gov_store.query_all(
        f"SELECT src_table, src_col, tgt_table, tgt_col, expr, origin FROM lineage_col_edges{where_sql} ORDER BY id DESC LIMIT ? OFFSET ?",
        [*params, ps, (pg - 1) * ps],
    )
    generation = ""
    if exact and table and col and not kw.strip() and origin in ("", "all"):
        generation = gov_store.verified_generated_fields(table).get(col.strip().upper(), "")
    return {"total": int(total), "page": pg, "page_size": ps, "origins": origins, "items": items, "generation": generation}


_FIELD_LAYER_META = {
    "gbase_report": (0, "补录源"),
    "stg": (0, "STG"),
    "ods": (1, "ODS"),
    "rec": (2, "REC"),
    "dim": (3, "DIM"),
    "dwd": (4, "DWD"),
    "rs_dwd": (4, "RS_DWD"),
    "dws_summary": (5, "DWS汇总"),
    "metric": (6, "DWS指标行"),
    "dws": (7, "DWS指标表"),
    "ads": (8, "ADS"),
    "rs_app": (8, "RS_APP"),
    "mig": (8, "MIG"),
    "recon": (8, "RECON"),
    "bi": (9, "BI数据集"),
}


def _resolve_field_node_meta(table: str, col: str, nodes_map: dict[str, dict], metric_meta: dict[str, dict]) -> dict[str, Any]:
    tl = table.lower()
    sch = tl.split(".", 1)[0] if "." in tl else ""
    if tl in ("dws.dws_bal_fetch", "dws.dws_pl_fetch"):
        layer = "dws_summary"
    else:
        layer = sch
    rank, label = _FIELD_LAYER_META.get(layer, (4, sch.upper() or "表"))
    nobj = nodes_map.get(table) or nodes_map.get(tl) or {}
    cn = str(nobj.get("cn") or "")
    hub_table = ""
    row_filter = ""
    field_kind = "column"
    if sch == "metric":
        mc = table.split(".", 1)[1].upper()
        mm = metric_meta.get(mc) or {}
        nmeta = _safe_json_obj(nobj.get("meta_json"), {}) if isinstance(nobj, dict) else {}
        cn = str(mm.get("metric_name") or cn or mc)
        hub_table = str(nmeta.get("hub_table") or ("dws.dws_metric_val_st" if mc.startswith("ST-") else "dws.dws_metric_val"))
        if col.upper() == "VAL":
            field_kind = "metric_val"
            row_filter = f"{hub_table} WHERE metric_code = '{mc}' → val"
        elif col.upper() == "DATA_DT":
            field_kind = "metric_dt"
            row_filter = f"{hub_table} WHERE metric_code = '{mc}' → data_dt"
        elif col.upper().startswith("DIM."):
            dim_k = col[4:]
            field_kind = "metric_dim"
            row_filter = f"{hub_table} WHERE metric_code = '{mc}' → dim['$.{dim_k}']"
        else:
            field_kind = "metric_row"
            row_filter = f"{hub_table} WHERE metric_code = '{mc}' → {col}"
    elif sch == "bi":
        field_kind = "bi_output"
    return {
        "id": f"{table}::{col}",
        "table": table,
        "col": col,
        "layer": layer,
        "layer_rank": rank,
        "layer_label": label,
        "node_type": "metric" if sch == "metric" else ("bi_view" if sch == "bi" else "table"),
        "cn": cn,
        "hub_table": hub_table,
        "row_filter": row_filter,
        "field_kind": field_kind,
    }


def list_lineage_node_fields(table: str = "") -> dict[str, Any]:
    """列出指定节点（物理表 / DWS 指标行 / BI 数据集）已登记字段级血缘的全部字段与维度键。"""
    t_raw = (table or "").strip()
    if not t_raw:
        return {"table": "", "fields": []}
    tl = t_raw.lower()
    in_rows = gov_store.query_all(
        "SELECT tgt_table, tgt_col AS col, COUNT(*) AS in_cnt FROM lineage_col_edges WHERE LOWER(tgt_table)=? GROUP BY tgt_table, tgt_col",
        (tl,),
    )
    out_rows = gov_store.query_all(
        "SELECT src_table, src_col AS col, COUNT(*) AS out_cnt FROM lineage_col_edges WHERE LOWER(src_table)=? GROUP BY src_table, src_col",
        (tl,),
    )
    canonical_table = t_raw
    agg: dict[str, dict[str, Any]] = {}
    for r in in_rows:
        canonical_table = r["tgt_table"]
        c = str(r["col"])
        agg.setdefault(c, {"col": c, "in_cnt": 0, "out_cnt": 0})["in_cnt"] += int(r["in_cnt"] or 0)
    for r in out_rows:
        canonical_table = r["src_table"]
        c = str(r["col"])
        agg.setdefault(c, {"col": c, "in_cnt": 0, "out_cnt": 0})["out_cnt"] += int(r["out_cnt"] or 0)

    def _sort_key(item: dict[str, Any]):
        c = item["col"].upper()
        prio = 0 if c == "VAL" else (1 if c == "DATA_DT" else (2 if c.startswith("DIM.") else 3))
        return (prio, -(item["in_cnt"] + item["out_cnt"]), c)

    fields = sorted(agg.values(), key=_sort_key)
    for f in fields:
        cu = f["col"].upper()
        f["kind"] = (
            "metric_val" if canonical_table.startswith("metric.") and cu == "VAL"
            else "metric_dim" if canonical_table.startswith("metric.") and cu.startswith("DIM.")
            else "metric_dt" if canonical_table.startswith("metric.") and cu == "DATA_DT"
            else "bi_output" if canonical_table.startswith("bi.")
            else "column"
        )
    return {"table": canonical_table, "total": len(fields), "fields": fields}


def trace_field_lineage_chain(
    table: str,
    col: str,
    direction: str = "both",
    depth: int = 8,
    max_nodes: int = 120,
) -> dict[str, Any]:
    """ODS <-> DWD <-> DWS(指标行: VAL/DIM.*/DATA_DT) <-> ADS <-> BI数据集输出字段 全链路字段/行级血缘穿透。"""
    t_in = (table or "").strip()
    c_in = (col or "").strip()
    if not t_in or not c_in:
        return {"focus": None, "nodes": [], "edges": [], "ods_roots": [], "metric_hops": [], "bi_targets": [], "truncated": False}

    # Resolve canonical casing from lineage_col_edges
    tl, cu = t_in.lower(), c_in.upper()
    hit = gov_store.query_one(
        "SELECT src_table AS t, src_col AS c FROM lineage_col_edges WHERE LOWER(src_table)=? AND UPPER(src_col)=? "
        "UNION ALL SELECT tgt_table AS t, tgt_col AS c FROM lineage_col_edges WHERE LOWER(tgt_table)=? AND UPPER(tgt_col)=? LIMIT 1",
        (tl, cu, tl, cu),
    )
    focus_t = hit["t"] if hit else t_in
    focus_c = hit["c"] if hit else cu
    focus_key = (focus_t.lower(), focus_c.upper())

    max_d = max(1, min(int(depth or 8), 12))
    cap = max(20, min(int(max_nodes or 120), 260))
    dir_mode = (direction or "both").strip().lower()
    if dir_mode not in ("both", "upstream", "downstream"):
        dir_mode = "both"

    visited: dict[tuple[str, str], tuple[str, str, int]] = {focus_key: (focus_t, focus_c, 0)}
    edges_map: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    truncated = False

    def _expand(want_up: bool):
        nonlocal truncated
        frontier = [focus_key]
        seen_dir = {focus_key}
        for step in range(1, max_d + 1):
            if not frontier or len(visited) >= cap:
                if frontier and len(visited) >= cap:
                    truncated = True
                break
            nxt_frontier: list[tuple[str, str]] = []
            # 单个字段可能关联数百个指标或输出列，统一由可见的节点上限控制。
            for fk_t, fk_c in frontier:
                if want_up:
                    rows = gov_store.query_all(
                        "SELECT src_table, src_col, tgt_table, tgt_col, expr, origin FROM lineage_col_edges "
                        "WHERE LOWER(tgt_table)=? AND UPPER(tgt_col)=? ORDER BY id",
                        (fk_t, fk_c),
                    )
                else:
                    rows = gov_store.query_all(
                        "SELECT src_table, src_col, tgt_table, tgt_col, expr, origin FROM lineage_col_edges "
                        "WHERE LOWER(src_table)=? AND UPPER(src_col)=? ORDER BY id",
                        (fk_t, fk_c),
                    )
                for r in rows:
                    st, sc = r["src_table"], r["src_col"]
                    tt, tc = r["tgt_table"], r["tgt_col"]
                    ek = (st.lower(), sc.upper(), tt.lower(), tc.upper())
                    edges_map[ek] = {
                        "src": f"{st}::{sc}",
                        "tgt": f"{tt}::{tc}",
                        "src_table": st,
                        "src_col": sc,
                        "tgt_table": tt,
                        "tgt_col": tc,
                        "expr": r["expr"] or "",
                        "origin": r["origin"] or "",
                        "is_row_level": st.startswith("metric.") or tt.startswith("metric."),
                    }
                    nk = (st.lower(), sc.upper()) if want_up else (tt.lower(), tc.upper())
                    nt, nc = (st, sc) if want_up else (tt, tc)
                    if nk not in visited:
                        if len(visited) >= cap:
                            truncated = True
                            continue
                        visited[nk] = (nt, nc, -step if want_up else step)
                    if nk not in seen_dir:
                        seen_dir.add(nk)
                        nxt_frontier.append(nk)
            frontier = nxt_frontier

    if dir_mode in ("both", "upstream"):
        _expand(True)
    if dir_mode in ("both", "downstream"):
        _expand(False)

    # Enrich node metadata (cn + metric hub_table)
    all_tables = sorted({v[0] for v in visited.values()})
    nodes_map: dict[str, dict] = {}
    if all_tables:
        ph = ",".join("?" for _ in all_tables)
        for r in gov_store.query_all(f"SELECT id, cn, node_type, meta_json FROM lineage_nodes WHERE id IN ({ph})", all_tables):
            nodes_map[r["id"]] = r
            nodes_map[r["id"].lower()] = r
    metric_codes = sorted({v[0].split(".", 1)[1].upper() for v in visited.values() if v[0].startswith("metric.")})
    metric_meta: dict[str, dict] = {}
    if metric_codes:
        ph = ",".join("?" for _ in metric_codes)
        for r in gov_store.query_all(f"SELECT metric_code, metric_name, valid_dim, metric_freq FROM meta_metrics WHERE metric_code IN ({ph})", metric_codes):
            metric_meta[str(r["metric_code"]).upper()] = r

    # Only keep edges whose both endpoints are in visited
    nodes_list = []
    valid_ids = set()
    for nk, (nt, nc, hop) in visited.items():
        meta = _resolve_field_node_meta(nt, nc, nodes_map, metric_meta)
        meta["hop"] = hop
        meta["is_focus"] = (nk == focus_key)
        nodes_list.append(meta)
        valid_ids.add(meta["id"])
    nodes_list.sort(key=lambda x: (x["layer_rank"], x["hop"], x["table"], x["col"]))

    edges_list = [e for e in edges_map.values() if e["src"] in valid_ids and e["tgt"] in valid_ids]
    ods_roots = [n for n in nodes_list if n["layer"] in ("ods", "gbase_report", "rec")]
    metric_hops = [n for n in nodes_list if n["node_type"] == "metric"]
    bi_targets = [n for n in nodes_list if n["node_type"] == "bi_view"]
    focus_obj = next((n for n in nodes_list if n["is_focus"]), None)

    return {
        "focus": focus_obj,
        "direction": dir_mode,
        "depth": max_d,
        "truncated": truncated,
        "node_count": len(nodes_list),
        "edge_count": len(edges_list),
        "nodes": nodes_list,
        "edges": edges_list,
        "ods_roots": ods_roots,
        "metric_hops": metric_hops,
        "bi_targets": bi_targets,
    }


def metadata_health() -> dict[str, Any]:
    """元数据健康度全景(全部由 SQLite 动态实时计算 + 变更审计流水)。"""
    live_map, live_ok = get_live_tables()
    live_by_layer = Counter(v["schema"] for v in live_map.values())

    rows = gov_store.query_all("""
        SELECT layer,
               COUNT(*) AS total_tables,
               SUM(CASE WHEN is_temp=0 THEN 1 ELSE 0 END) AS active_tables,
               SUM(CASE WHEN is_temp=1 THEN 1 ELSE 0 END) AS temp_tables,
               SUM(CASE WHEN is_temp=0 AND COALESCE(NULLIF(custom_cn,''), NULLIF(db_comment,'')) IS NOT NULL THEN 1 ELSE 0 END) AS cn_tables,
               SUM(CASE WHEN is_temp=0 THEN col_count ELSE 0 END) AS col_count,
               SUM(CASE WHEN is_temp=0 THEN cn_col_count ELSE 0 END) AS col_cn_count,
               SUM(CASE WHEN is_temp=0 THEN std_col_count ELSE 0 END) AS col_std_count
        FROM meta_tables
        GROUP BY layer
    """)
    by_layer = {r["layer"]: r for r in rows}

    layer_health = []
    for lm in gov_store.LAYER_DEFS:
        lid = lm["id"]
        st = by_layer.get(lid) or {}
        active = int(st.get("active_tables") or 0)
        col_tot = int(st.get("col_count") or 0)
        layer_health.append({
            "layer": lid,
            "name": lm["name"],
            "short": lm["short"],
            "total_tables": int(st.get("total_tables") or 0),
            "active_tables": active,
            "temp_tables": int(st.get("temp_tables") or 0),
            "table_cn_rate": round(int(st.get("cn_tables") or 0) / active * 100, 1) if active else 0.0,
            "col_count": col_tot,
            "col_cn_rate": round(int(st.get("col_cn_count") or 0) / col_tot * 100, 1) if col_tot else 0.0,
            "std_rate": round(int(st.get("col_std_count") or 0) / col_tot * 100, 1) if col_tot else 0.0,
            "live_tables": live_by_layer.get(lid, 0) if live_ok else None,
        })

    temp_tables = gov_store.query_all(
        "SELECT id, schema_name AS schema, table_name AS 'table', COALESCE(NULLIF(custom_cn,''), db_comment) AS cn, col_count "
        "FROM meta_tables WHERE is_temp=1 ORDER BY schema_name, table_name LIMIT 120"
    )
    temp_total = (gov_store.query_one("SELECT COUNT(*) AS c FROM meta_tables WHERE is_temp=1") or {}).get("c", 0)

    missing_cn_core = gov_store.query_all(
        "SELECT id, schema_name AS schema, table_name AS 'table', layer, col_count "
        "FROM meta_tables WHERE is_temp=0 AND COALESCE(NULLIF(custom_cn,''), NULLIF(db_comment,'')) IS NULL "
        "AND layer IN ('dwd','dws','dim','ads','rs_dwd','rs_app','rec') ORDER BY layer, table_name LIMIT 120"
    )
    missing_cn_total = (gov_store.query_one(
        "SELECT COUNT(*) AS c FROM meta_tables WHERE is_temp=0 AND COALESCE(NULLIF(custom_cn,''), NULLIF(db_comment,'')) IS NULL "
        "AND layer IN ('dwd','dws','dim','ads','rs_dwd','rs_app','rec')"
    ) or {}).get("c", 0)

    tot = gov_store.query_one("SELECT COUNT(*) AS total_tables, SUM(col_count) AS total_columns FROM meta_tables") or {}
    std_ov = standards_overview()["meta"]
    hist = gov_store.get_sync_history(limit=15)

    findings = [
        {
            "level": "P1",
            "title": "临时 / 备份物理表定期治理",
            "detail": f"当前元数据仓库共识别 {int(temp_total)} 张含 _bak/_bk/_tmp/日期后缀的表，建议定期归档清理。",
        },
        {
            "level": "P1",
            "title": "核心活跃表缺失中文业务注释",
            "detail": f"DWD/DWS/DIM/ADS/RS/REC 核心层当前仍有 {int(missing_cn_total)} 张活跃表缺中文注释，可直接在资产目录在线补充并实时生效。",
        },
        {
            "level": "P2",
            "title": "数据标准落标与口径收敛",
            "detail": f"当前纳管 {std_ov['element_count']:,} 项数据元、{std_ov['code_set_count']} 套值域、{std_ov['field_mapping_count']:,} 条落标映射及 {std_ov['caliber_count']} 项口径规则，支持一键从生产 dim.* 重跑同步。",
        },
        {
            "level": "P2",
            "title": "元数据变更自动审计",
            "detail": f"已累计记录 {len(hist['changes'])} 条近期结构变更（表新增/下线、列新增/类型变更），重跑元数据采集后自动对比入账。",
        },
    ]

    return {
        "live_connected": live_ok,
        "meta": {
            "total_tables": int(tot.get("total_tables") or 0),
            "total_columns": int(tot.get("total_columns") or 0),
        },
        "standards_meta": std_ov,
        "layer_health": layer_health,
        "temp_tables": temp_tables,
        "temp_tables_total": int(temp_total),
        "missing_cn_core": missing_cn_core,
        "missing_cn_total": int(missing_cn_total),
        "findings": findings,
        "change_logs": hist["changes"],
        "sync_runs": hist["runs"],
        "last_sync": hist["last_sync"],
    }
