# -*- coding: utf-8 -*-
"""集团主数据在线浏览、层级树穿透与数据服务平台转发接口联动引擎。

设计原则:
1. 严格只读 + 复用既有连接池 (`db.fetch_all` / `db.fetch_one` / `db.norm_cell`), 绝不写生产库。
2. 全量标识白名单校验 + `?` 参数化绑定 (兼容 GBase 8a JDBC 与 pymysql, 无标量子查询)。
3. 人员敏感字段 (`htemployee_papernumber` / `htemployee_mobile` / `htemployee_emailperson`) 在明细、详情、导出与在线接口调测中默认脱敏。
4. 关联源启 DAS V4.2「中台常用服务-集团主数据转发」12 个已发布接口规格, 支持一键复制请求报文与只读在线调测 (白名单端点, 严防 SSRF)。
5. 生产 GBase 8a 不可达时优雅降级展示静态目录与转发接口文档。
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from . import db, governance

logger = logging.getLogger(__name__)

DATA_FILE = Path(__file__).resolve().parent / "data" / "mdm_services.json"
DEFAULT_DAS_TOKENS_FILE = Path(__file__).resolve().parent.parent / "config" / "mdm_das_tokens.json"
TOKEN_PLACEHOLDER = "<请从服务端 config/mdm_das_tokens.json 获取授权 Token>"

_lock = threading.Lock()
_services_cache: Optional[dict[str, Any]] = None
_das_tokens_cache: Optional[dict[str, str]] = None
_overview_cache: Optional[tuple[float, dict[str, Any]]] = None
_lookup_cache: Optional[tuple[float, dict[str, dict[str, str]]]] = None
_facet_cache: dict[tuple[str, str], tuple[float, list[dict[str, Any]]]] = {}

_OVERVIEW_TTL = 180.0
_LOOKUP_TTL = 300.0
_FACET_TTL = 180.0

MAX_PAGE_SIZE = 200
DEFAULT_PAGE_SIZE = 50
MAX_EXPORT_ROWS = 10000
MAX_TREE_ROWS = 5000

_DEFAULT_DAS_URLS = (
    "https://api.data-platform.local/das/apiCallByWorkFlow",
    "https://api-standby.data-platform.local/das/apiCallByWorkFlow",
)

# 小体量外键译码规则: (entity_code, col_name) -> (lookup_bucket, label_title)
_FK_ENRICH_RULES: dict[tuple[str, str], tuple[str, str]] = {
    ("HTEMPLOYEE", "htemployee_unitid"): ("org", "所属单位"),
    ("HTEMPLOYEE", "htemployee_departmentid"): ("org", "所属部门"),
    ("HTEMPLOYEEPT", "htemployeept_unitid"): ("org", "兼借挂派单位"),
    ("HTEMPLOYEEPT", "htemployeept_departmentid"): ("org", "兼借挂派部门"),
    ("HTSTATION", "htstation_unitid"): ("org", "所属单位"),
    ("HTSTATION", "htstation_departmentid"): ("org", "所属部门"),
    ("HTACCOUNT", "htaccount_htorgid"): ("org", "关联行政组织"),
    ("HTACCOUNTUNION", "htaccountunion_systemid"): ("system", "科目体系"),
    ("HTACCOUNTUNION", "htaccountunion_currencyid"): ("currency", "本位币"),
    ("HTACCTITLE", "htacctitle_systemid"): ("system", "科目体系"),
    ("HTBANK", "htbank_banktypeid"): ("banktype", "银行行别"),
}

_STATUS_VALUE_LABELS: dict[str, dict[str, str]] = {
    "htorganization_status": {"1": "启用", "2": "停用/历史"},
    "htorganization_type": {"1": "单位", "2": "部门"},
    "htstation_enable": {"1": "启用", "2": "停用"},
    "htbank_state": {"1": "启用", "0": "停用"},
    "htaccount_status": {"0": "启用/正常", "1": "停用/其他"},
    "htaccountbook_status": {"1": "启用", "0": "停用"},
    "htemployee_genderid": {"1": "男", "2": "女"},
    "htacctitle_surplusid": {"1": "借方", "2": "贷方", "-1": "贷方"},
    "htacctitle_isdetail": {"1": "明细", "0": "非明细"},
    "isdelete": {"0": "有效", "1": "已删"},
}


def clear_caches() -> None:
    global _overview_cache, _lookup_cache, _das_tokens_cache
    with _lock:
        _overview_cache = None
        _lookup_cache = None
        _das_tokens_cache = None
        _facet_cache.clear()


def _das_tokens_path() -> Path:
    custom = os.environ.get("MQ_MDM_TOKENS_FILE", "").strip()
    return Path(custom) if custom else DEFAULT_DAS_TOKENS_FILE


def _load_das_tokens() -> dict[str, str]:
    """从服务端 0600 配置文件读取 DAS 转发接口授权 Token（按 api_id 或 entity_code 索引）。"""
    global _das_tokens_cache
    with _lock:
        if _das_tokens_cache is not None:
            return _das_tokens_cache
        tokens: dict[str, str] = {}
        p = _das_tokens_path()
        if p.is_file():
            try:
                raw = p.read_text(encoding="utf-8").strip()
                if raw.startswith("{"):
                    obj = json.loads(raw)
                    if isinstance(obj, dict):
                        for k, v in obj.items():
                            if str(k).startswith("_") or not isinstance(v, str):
                                continue
                            sv = v.strip()
                            if sv and not (sv.startswith("<") and sv.endswith(">")):
                                tokens[str(k).strip()] = sv
                else:
                    for ln in raw.splitlines():
                        line = ln.strip()
                        if not line or line.startswith("#") or "=" not in line:
                            continue
                        k, v = line.split("=", 1)
                        k, v = k.strip(), v.strip().strip("'\"")
                        if k and v:
                            tokens[k] = v
            except (OSError, ValueError) as e:
                logger.warning("读取 DAS Token 配置文件失败 (%s): %s", p, e)
        _das_tokens_cache = tokens
        return _das_tokens_cache


def _resolve_das_token(ent: dict[str, Any]) -> tuple[str, bool]:
    das = ent.get("das_api") or {}
    api_id = str(das.get("api_id") or "").strip()
    ec = str(ent.get("entity_code") or "").strip().upper()
    tokens = _load_das_tokens()
    tok = (
        tokens.get(api_id)
        or tokens.get(ec)
        or tokens.get(ec.lower())
        or os.environ.get(f"MQ_DAS_TOKEN_{ec}", "").strip()
        or str(das.get("token") or "").strip()
    )
    if tok and not (tok.startswith("<") and tok.endswith(">")):
        return tok, True
    return TOKEN_PLACEHOLDER, False


def _load_services() -> dict[str, Any]:
    global _services_cache
    with _lock:
        if _services_cache is None:
            _services_cache = json.loads(DATA_FILE.read_text(encoding="utf-8"))
        return _services_cache


def _entity_map() -> dict[str, dict[str, Any]]:
    svc = _load_services()
    return {e["entity_code"].upper(): e for e in svc.get("entities") or []}


def _pending_map() -> dict[str, dict[str, Any]]:
    svc = _load_services()
    return {e["entity_code"].upper(): e for e in svc.get("pending_entities") or []}


def _escape_like(v: str) -> str:
    return v.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _q_ident(name: str) -> str:
    if not governance.is_safe_ident(name):
        raise ValueError(f"非法标识符: {name}")
    return f"`{name}`"


def _fetch_one(sql: str, params: tuple[Any, ...] = ()) -> Optional[tuple]:
    rows = db.fetch_all(sql, params)
    return rows[0] if rows else None


def mask_pii_value(col_name: str, val: Any) -> Any:
    """对人员证件号、手机号、个人邮箱做不可逆界面脱敏（纯函数）。"""
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return s
    cl = col_name.lower()
    if "papernumber" in cl:
        if len(s) >= 10:
            return s[:4] + "*" * (len(s) - 8) + s[-4:]
        if len(s) > 4:
            return s[:2] + "****" + s[-2:]
        return "****"
    if "mobile" in cl:
        if len(s) >= 7:
            return s[:3] + "****" + s[-4:]
        return "****"
    if "emailperson" in cl:
        if "@" in s:
            local, dom = s.split("@", 1)
            prefix = local[:2] if len(local) >= 2 else local[:1]
            return f"{prefix}***@{dom}"
        return "***"
    return s


def _mask_row(row: dict[str, Any], pii_cols: set[str]) -> dict[str, Any]:
    if not pii_cols:
        return row
    out = dict(row)
    for col in pii_cols:
        if col in out and out[col] is not None:
            out[col] = mask_pii_value(col, out[col])
    return out


def _get_lookups() -> dict[str, dict[str, str]]:
    """缓存 4 张小维表的 ID -> 中文名映射，供外键译码与筛选下拉使用。"""
    global _lookup_cache
    now = time.time()
    with _lock:
        if _lookup_cache is not None and (now - _lookup_cache[0]) < _LOOKUP_TTL:
            return _lookup_cache[1]

    lookups: dict[str, dict[str, str]] = {"org": {}, "system": {}, "currency": {}, "banktype": {}}
    queries = [
        ("org", "SELECT htorganization_id, COALESCE(NULLIF(htorganization_nameout, ''), htorganization_code) FROM ods.ods_mdm_htorganization"),
        ("system", "SELECT htsystem_id, htsystem_name FROM ods.ods_mdm_htsystem"),
        ("currency", "SELECT htcurrency_id, CONCAT(htcurrency_code, ' · ', htcurrency_name) FROM ods.ods_mdm_htcurrency"),
        ("banktype", "SELECT htbanktype_id, htbanktype_name FROM ods.ods_mdm_htbanktype"),
    ]
    for bucket, sql in queries:
        try:
            for k, v in db.fetch_all(sql):
                ks = str(db.norm_cell(k) or "").strip()
                vs = str(db.norm_cell(v) or "").strip()
                if ks and vs:
                    lookups[bucket][ks] = vs
        except Exception as e:  # noqa: BLE001
            logger.debug("MDM lookup %s skipped: %s", bucket, e)

    with _lock:
        _lookup_cache = (time.time(), lookups)
    return lookups


def _enrich_row(entity_code: str, row: dict[str, Any], lookups: dict[str, dict[str, str]]) -> dict[str, Any]:
    out = dict(row)
    ec = entity_code.upper()
    for (r_ec, col), (bucket, _) in _FK_ENRICH_RULES.items():
        if r_ec != ec:
            continue
        raw = str(out.get(col) or "").strip()
        if raw:
            resolved = lookups.get(bucket, {}).get(raw)
            if resolved:
                out[f"{col}__label"] = resolved
    return out


def _probe_live_entity(ent: dict[str, Any]) -> dict[str, Any]:
    """只读探测单张 ods.ods_mdm_* 表的实时行数、有效数、最新批次与最后变更时间。"""
    tshort = ent["table_short"]
    prof = ent["profile"]
    tbl_sql = f"ods.{_q_ident(tshort)}"

    total_rows = 0
    latest_etl = ""
    etl_dates: list[str] = []
    active_rows = 0
    last_changed = ""

    # 1. 各批次计数 (按最新日期倒序)
    dt_rows = db.fetch_all(
        f"SELECT etl_date, COUNT(*) FROM {tbl_sql} GROUP BY etl_date ORDER BY etl_date DESC"
    )
    for dt_v, cnt_v in dt_rows:
        ds = str(db.norm_cell(dt_v) or "").strip()
        c = int(cnt_v or 0)
        if ds:
            etl_dates.append(ds)
        total_rows += c
    latest_etl = etl_dates[0] if etl_dates else ""

    # 2. 最新批次行数与有效数
    latest_rows = int(dt_rows[0][1]) if dt_rows else 0
    active_sql = prof.get("active_sql") or "1=1"
    if latest_etl:
        if active_sql == "1=1":
            active_rows = latest_rows
        else:
            r = _fetch_one(
                f"SELECT COUNT(*) FROM {tbl_sql} WHERE etl_date = ? AND ({active_sql})",
                (latest_etl,),
            )
            active_rows = int((r[0] if r else 0) or 0)

    # 3. 最大业务变更时间
    chg_col = prof.get("changed_col") or ""
    if chg_col and latest_etl:
        r = _fetch_one(
            f"SELECT MAX({_q_ident(chg_col)}) FROM {tbl_sql} WHERE etl_date = ?",
            (latest_etl,),
        )
        last_changed = str(db.norm_cell(r[0]) or "") if r else ""

    return {
        "live": True,
        "total_rows": total_rows,
        "latest_rows": latest_rows,
        "active_rows": active_rows,
        "inactive_rows": max(0, latest_rows - active_rows),
        "latest_etl_date": latest_etl,
        "etl_dates": etl_dates,
        "last_changed_max": last_changed,
    }


def get_overview(refresh: bool = False) -> dict[str, Any]:
    """返回主数据中心全景统计、12 个已接入实体（含实时库指标）与待接入诊断列表。"""
    global _overview_cache
    now = time.time()
    if not refresh:
        with _lock:
            if _overview_cache is not None and (now - _overview_cache[0]) < _OVERVIEW_TTL:
                return _overview_cache[1]

    t0 = time.time()
    svc = _load_services()
    live_ok = False
    live_err = ""
    live_ods_tables: set[str] = set()
    live_stg_tables: set[str] = set()

    try:
        for (tn,) in db.fetch_all(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'ods' AND table_name LIKE 'ods_mdm_%'"
        ):
            live_ods_tables.add(str(db.norm_cell(tn) or "").lower())
        for (tn,) in db.fetch_all(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'stg' AND table_name LIKE 'stg_mdm_%'"
        ):
            live_stg_tables.add(str(db.norm_cell(tn) or "").lower())
        live_ok = True
    except Exception as e:  # noqa: BLE001
        live_err = str(e)
        logger.warning("MDM 实库探测降级（仅显示元数据与接口目录）: %s", e)

    entities_out: list[dict[str, Any]] = []
    domain_counts: Counter[str] = Counter()
    total_latest_rows = 0
    latest_etl_global = ""

    for ent in svc.get("entities") or []:
        tshort = ent["table_short"].lower()
        stats = {
            "live": False,
            "total_rows": 0,
            "latest_rows": 0,
            "active_rows": 0,
            "inactive_rows": 0,
            "latest_etl_date": "",
            "etl_dates": [],
            "last_changed_max": "",
        }
        if live_ok and tshort in live_ods_tables:
            try:
                stats = _probe_live_entity(ent)
            except Exception as e:  # noqa: BLE001
                logger.warning("探测 %s 失败: %s", tshort, e)

        total_latest_rows += stats["latest_rows"]
        if stats["latest_etl_date"] and stats["latest_etl_date"] > latest_etl_global:
            latest_etl_global = stats["latest_etl_date"]

        domain = ent["domain"]
        domain_counts[domain] += 1
        das = ent.get("das_api") or {}
        prof = ent["profile"]

        entities_out.append({
            "seq": ent["seq"],
            "entity_code": ent["entity_code"],
            "entity_cn": ent["entity_cn"],
            "domain": domain,
            "table": ent["table"],
            "table_short": ent["table_short"],
            "stg_table": ent["stg_table"],
            "status": "ready" if live_ok and tshort in live_ods_tables else "missing",
            "col_count": len(ent["columns"]),
            "has_tree": bool(prof.get("has_tree")),
            "has_pii": bool(prof.get("pii_cols")),
            "pii_cols": list(prof.get("pii_cols") or []),
            "has_incremental": bool(prof.get("changed_col")),
            "facet_col": prof.get("facet_col") or "",
            "facet_label": prof.get("facet_label") or "",
            "notes": prof.get("notes") or "",
            "stats": stats,
            "das_api": {
                "api_id": das["api_id"],
                "api_name": das["api_name"],
                "api_version": das["api_version"],
                "catalogue_name": das["catalogue_name"],
                "system_code": das["system_code"],
                "param_count": len(das["params"]),
                "required_params": [p["name"] for p in das["params"] if p.get("required")],
            } if das else None,
        })

    pending_out: list[dict[str, Any]] = []
    for p in svc.get("pending_entities") or []:
        ods_t = p["ods_table"].lower()
        stg_t = p["stg_table"].lower()
        item = dict(p)
        item["in_ods_now"] = ods_t in live_ods_tables
        item["in_stg_now"] = stg_t in live_stg_tables
        if item["in_ods_now"]:
            item["status"] = "recovered"
        pending_out.append(item)

    result = {
        "live": live_ok,
        "live_error": live_err,
        "synced_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "scan_ms": int((time.time() - t0) * 1000),
        "schedule_job": svc.get("schedule_job", ""),
        "schedule_cron": svc.get("schedule_cron", ""),
        "das_portal": svc.get("das_portal", ""),
        "das_catalogue": svc.get("das_catalogue", {}),
        "summary": {
            "ready_entities": sum(x["status"]=="ready" for x in entities_out),
            "pending_entities": sum(1 for x in pending_out if x["status"] != "recovered"),
            "total_entities": len(entities_out) + len(pending_out),
            "total_rows": total_latest_rows,
            "das_api_count": sum(bool(x["das_api"]) for x in entities_out),
            "latest_etl_date": latest_etl_global,
            "domain_count": len(domain_counts),
            "domains": [{"name": k, "count": v} for k, v in domain_counts.items()],
        },
        "entities": entities_out,
        "pending_entities": pending_out,
    }

    with _lock:
        _overview_cache = (time.time(), result)
    return result


def _get_entity_or_raise(entity_code: str) -> dict[str, Any]:
    ec = (entity_code or "").strip().upper()
    ent = _entity_map().get(ec)
    if not ent:
        raise ValueError(f"未知主数据实体编码: {entity_code}")
    return ent


def _build_curl_sample(das: dict[str, Any], etl_date: str = "") -> str:
    sample_params: dict[str, str] = {}
    for p in das.get("params") or []:
        val = etl_date if (p["name"] == "etl_date" and etl_date) else (p.get("sample") or "")
        if val:
            sample_params[p["name"]] = val
    req = {
        "HnaTransRequest": {
            "apiId": das["api_id"],
            "apiVersion": das["api_version"],
            "systemCode": das["system_code"],
            "token": das["token"],
            "requestSerialNumber": "6666662026121111200000000001",
            "body": {
                "page_no": "1",
                "page_size": "100",
                "params": sample_params,
            },
        }
    }
    body_str = json.dumps(req, ensure_ascii=False, indent=2)
    ep = das.get("endpoint_standby") or das.get("endpoint")
    return (
        f'curl -X POST "{ep}" \\\n'
        f'  -H "Content-Type: application/json" \\\n'
        f"  -d '{body_str}'"
    )


def _get_facets(ent: dict[str, Any], etl_date: str) -> list[dict[str, Any]]:
    prof = ent["profile"]
    facet_col = prof.get("facet_col") or ""
    if not facet_col:
        return []
    ec = ent["entity_code"].upper()
    cache_key = (ec, etl_date or "*")
    now = time.time()
    with _lock:
        hit = _facet_cache.get(cache_key)
        if hit and (now - hit[0]) < _FACET_TTL:
            return hit[1]

    tbl_sql = f"ods.{_q_ident(ent['table_short'])}"
    col_sql = _q_ident(facet_col)
    where = "WHERE etl_date = ?" if etl_date else ""
    params = (etl_date,) if etl_date else ()
    out: list[dict[str, Any]] = []
    try:
        rows = db.fetch_all(
            f"SELECT COALESCE({col_sql}, ''), COUNT(*) cnt FROM {tbl_sql} {where} "
            f"GROUP BY COALESCE({col_sql}, '') ORDER BY cnt DESC LIMIT 60",
            params,
        )
        lookups = _get_lookups()
        fk_rule = _FK_ENRICH_RULES.get((ec, facet_col))
        val_map = _STATUS_VALUE_LABELS.get(facet_col, {})
        for v, c in rows:
            vs = str(db.norm_cell(v) or "").strip()
            if not vs:
                label = "(空)"
            elif fk_rule:
                label = lookups.get(fk_rule[0], {}).get(vs, vs)
            elif vs in val_map:
                label = f"{vs} · {val_map[vs]}"
            else:
                label = vs
            out.append({"value": vs, "label": label, "count": int(c or 0)})
    except Exception as e:  # noqa: BLE001
        logger.debug("MDM facet %s.%s skipped: %s", ec, facet_col, e)

    with _lock:
        _facet_cache[cache_key] = (time.time(), out)
    return out


def get_entity_meta(entity_code: str) -> dict[str, Any]:
    """返回单个主数据实体的字段元数据、批次列表、切片枚举及 DAS 转发接口详情。"""
    ent = _get_entity_or_raise(entity_code)
    prof = ent["profile"]
    das = ent.get("das_api") or {}

    stats = {
        "live": False,
        "total_rows": 0,
        "latest_rows": 0,
        "active_rows": 0,
        "inactive_rows": 0,
        "latest_etl_date": "",
        "etl_dates": [],
        "last_changed_max": "",
    }
    try:
        stats = _probe_live_entity(ent)
    except Exception as e:  # noqa: BLE001
        logger.debug("get_entity_meta live probe skipped for %s: %s", entity_code, e)

    latest_etl = stats.get("latest_etl_date") or ""
    facets = _get_facets(ent, latest_etl) if stats.get("live") else []

    _, das_token_configured = _resolve_das_token(ent)
    das_out = {
        **das,
        "token": "<调用方授权 Token>",
        "token_configured": das_token_configured,
    }
    if das:
        das_out["curl_example"] = _build_curl_sample(das_out, latest_etl)

    return {
        "entity_code": ent["entity_code"],
        "entity_cn": ent["entity_cn"],
        "domain": ent["domain"],
        "table": ent["table"],
        "table_short": ent["table_short"],
        "stg_table": ent["stg_table"],
        "has_tree": bool(prof.get("has_tree")),
        "has_pii": bool(prof.get("pii_cols")),
        "pii_cols": list(prof.get("pii_cols") or []),
        "default_cols": list(prof.get("default_cols") or []),
        "search_cols": list(prof.get("search_cols") or []),
        "facet_col": prof.get("facet_col") or "",
        "facet_label": prof.get("facet_label") or "",
        "facets": facets,
        "notes": prof.get("notes") or "",
        "stats": stats,
        "columns": ent["columns"],
        "das_api": das_out if das else None,
    }


def build_mdm_query_sql(
    ent: dict[str, Any],
    *,
    q: str = "",
    etl_date: str = "",
    status_mode: str = "all",
    facet_col: str = "",
    facet_val: str = "",
    sort_col: str = "",
    sort_dir: str = "ASC",
    page: int = 1,
    page_size: int = DEFAULT_PAGE_SIZE,
) -> tuple[str, str, list[Any], list[str]]:
    """纯函数构造主数据分页与计数 SQL（全白名单校验 + `?` 参数化）。"""
    valid_cols = [c["name"] for c in ent["columns"]]
    valid_set = set(valid_cols)
    prof = ent["profile"]
    tbl_sql = f"ods.{_q_ident(ent['table_short'])}"

    where_parts: list[str] = ["1=1"]
    params: list[Any] = []

    if etl_date:
        where_parts.append("etl_date = ?")
        params.append(etl_date.strip())

    sm = (status_mode or "all").strip().lower()
    if sm == "active":
        where_parts.append(f"({prof.get('active_sql') or '1=1'})")
    elif sm == "inactive":
        where_parts.append(f"({prof.get('inactive_sql') or '1=0'})")
    elif sm != "all":
        raise ValueError(f"非法状态过滤模式: {status_mode}")

    if facet_col:
        if facet_col not in valid_set:
            raise ValueError(f"非法筛选字段: {facet_col}")
        if facet_val == "__EMPTY__":
            where_parts.append(f"COALESCE({_q_ident(facet_col)}, '') = ''")
        elif facet_val:
            where_parts.append(f"{_q_ident(facet_col)} = ?")
            params.append(facet_val)

    kw = (q or "").strip()
    if kw:
        scols = [c for c in (prof.get("search_cols") or []) if c in valid_set]
        if not scols:
            scols = [c for c in valid_cols if c != "etl_date"][:4]
        pat = f"%{_escape_like(kw)}%"
        or_clauses = [f"{_q_ident(c)} LIKE ?" for c in scols]
        where_parts.append("(" + " OR ".join(or_clauses) + ")")
        params.extend([pat] * len(scols))

    where_sql = " AND ".join(where_parts)

    order_col = sort_col.strip() if sort_col else ""
    if order_col:
        if order_col not in valid_set:
            raise ValueError(f"非法排序字段: {order_col}")
    else:
        order_col = prof.get("code_col") or prof.get("id_col") or valid_cols[0]
        if order_col not in valid_set:
            order_col = valid_cols[0]

    odir = "DESC" if (sort_dir or "").strip().upper() == "DESC" else "ASC"
    p_no = max(1, int(page))
    p_sz = max(1, min(MAX_PAGE_SIZE, int(page_size)))
    offset = (p_no - 1) * p_sz

    select_cols = ", ".join(_q_ident(c) for c in valid_cols)
    count_sql = f"SELECT COUNT(*) FROM {tbl_sql} WHERE {where_sql}"
    data_sql = (
        f"SELECT {select_cols} FROM {tbl_sql} "
        f"WHERE {where_sql} ORDER BY {_q_ident(order_col)} {odir} LIMIT {p_sz} OFFSET {offset}"
    )
    return count_sql, data_sql, params, valid_cols


def query_entity_rows(
    entity_code: str,
    *,
    q: str = "",
    etl_date: str = "",
    status_mode: str = "all",
    facet_col: str = "",
    facet_val: str = "",
    sort_col: str = "",
    sort_dir: str = "ASC",
    page: int = 1,
    page_size: int = DEFAULT_PAGE_SIZE,
) -> dict[str, Any]:
    """实时分页检索单张主数据表，自动执行 PII 脱敏与小维表外键译码。"""
    t0 = time.time()
    ent = _get_entity_or_raise(entity_code)
    prof = ent["profile"]
    pii_set = set(prof.get("pii_cols") or [])

    eff_etl = (etl_date or "").strip()
    if not eff_etl:
        r = _fetch_one(f"SELECT MAX(etl_date) FROM ods.{_q_ident(ent['table_short'])}")
        eff_etl = str(db.norm_cell(r[0]) or "") if r else ""

    count_sql, data_sql, params, valid_cols = build_mdm_query_sql(
        ent,
        q=q,
        etl_date=eff_etl,
        status_mode=status_mode,
        facet_col=facet_col,
        facet_val=facet_val,
        sort_col=sort_col,
        sort_dir=sort_dir,
        page=page,
        page_size=page_size,
    )

    cnt_row = _fetch_one(count_sql, tuple(params))
    total = int((cnt_row[0] if cnt_row else 0) or 0)
    raw_rows = db.fetch_all(data_sql, tuple(params))
    lookups = _get_lookups()

    rows_out: list[dict[str, Any]] = []
    for raw in raw_rows:
        rec = {valid_cols[i]: db.norm_cell(raw[i]) for i in range(len(valid_cols))}
        rec = _mask_row(rec, pii_set)
        rec = _enrich_row(ent["entity_code"], rec, lookups)
        rows_out.append(rec)

    p_no = max(1, int(page))
    p_sz = max(1, min(MAX_PAGE_SIZE, int(page_size)))
    return {
        "entity_code": ent["entity_code"],
        "entity_cn": ent["entity_cn"],
        "table": ent["table"],
        "etl_date": eff_etl,
        "page": p_no,
        "page_size": p_sz,
        "total": total,
        "total_pages": max(1, (total + p_sz - 1) // p_sz),
        "default_cols": list(prof.get("default_cols") or []),
        "columns": ent["columns"],
        "masked_fields": sorted(pii_set),
        "rows": rows_out,
        "sql_preview": data_sql,
        "elapsed_ms": int((time.time() - t0) * 1000),
    }


def export_entity_rows(
    entity_code: str,
    *,
    q: str = "",
    etl_date: str = "",
    status_mode: str = "all",
    facet_col: str = "",
    facet_val: str = "",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
    """为 CSV 导出提取脱敏后的记录（上限 MAX_EXPORT_ROWS）。"""
    ent = _get_entity_or_raise(entity_code)
    prof = ent["profile"]
    pii_set = set(prof.get("pii_cols") or [])
    eff_etl = (etl_date or "").strip()
    if not eff_etl:
        r = _fetch_one(f"SELECT MAX(etl_date) FROM ods.{_q_ident(ent['table_short'])}")
        eff_etl = str(db.norm_cell(r[0]) or "") if r else ""

    _, data_sql, params, valid_cols = build_mdm_query_sql(
        ent,
        q=q,
        etl_date=eff_etl,
        status_mode=status_mode,
        facet_col=facet_col,
        facet_val=facet_val,
        page=1,
        page_size=MAX_PAGE_SIZE,
    )
    # 替换为安全导出上限
    export_sql = data_sql.rsplit(" LIMIT ", 1)[0] + f" LIMIT {MAX_EXPORT_ROWS + 1}"
    raw_rows = db.fetch_all(export_sql, tuple(params))
    truncated = len(raw_rows) > MAX_EXPORT_ROWS
    if truncated:
        raw_rows = raw_rows[:MAX_EXPORT_ROWS]
    rows_out = [
        _mask_row({valid_cols[i]: db.norm_cell(r[i]) for i in range(len(valid_cols))}, pii_set)
        for r in raw_rows
    ]
    return ent["columns"], rows_out, truncated


def build_hierarchy_tree(
    rows: list[dict[str, Any]],
    *,
    id_col: str,
    parent_col: str,
    code_col: str,
    name_col: str,
    status_col: str = "",
    extra_cols: tuple[str, ...] = (),
) -> list[dict[str, Any]]:
    """纯函数构建无环层级树，自动将孤儿父节点提升为根并计算后代总数。"""
    nodes: dict[str, dict[str, Any]] = {}
    order_ids: list[str] = []

    for r in rows:
        nid = str(r.get(id_col) or "").strip()
        if not nid:
            continue
        code = str(r.get(code_col) or "").strip()
        name = str(r.get(name_col) or "").strip() or code or nid
        pid = str(r.get(parent_col) or "").strip()
        extra = {c: r.get(c) for c in extra_cols if r.get(c) not in (None, "")}
        nodes[nid] = {
            "id": nid,
            "parent_id": pid,
            "code": code,
            "name": name,
            "status": str(r.get(status_col) or "").strip() if status_col else "",
            "extra": extra,
            "children": [],
            "descendant_count": 0,
        }
        order_ids.append(nid)

    # 兼容部分表中 parent_id 引用的是 code 而非 id（如 ods_mdm_htaccount 部分记录）
    by_code = {n["code"]: nid for nid, n in nodes.items() if n["code"]}
    roots: list[dict[str, Any]] = []

    def _creates_cycle(child_id: str, cand_parent_id: str) -> bool:
        cur = cand_parent_id
        seen = {child_id}
        while cur:
            if cur in seen:
                return True
            seen.add(cur)
            p_node = nodes.get(cur)
            if not p_node:
                break
            nxt = p_node["parent_id"]
            if nxt not in nodes:
                nxt = by_code.get(nxt, "")
            cur = nxt
        return False

    for nid in order_ids:
        node = nodes[nid]
        pid = node["parent_id"]
        target_pid = pid if pid in nodes else by_code.get(pid, "")
        if target_pid and target_pid != nid and not _creates_cycle(nid, target_pid):
            nodes[target_pid]["children"].append(node)
        else:
            roots.append(node)

    def _finalize(n: dict[str, Any]) -> int:
        n["children"].sort(key=lambda x: (x["code"], x["name"]))
        total = 0
        for ch in n["children"]:
            total += 1 + _finalize(ch)
        n["child_count"] = len(n["children"])
        n["descendant_count"] = total
        return total

    roots.sort(key=lambda x: (x["code"], x["name"]))
    for rt in roots:
        _finalize(rt)
    return roots


def get_entity_tree(
    entity_code: str,
    *,
    etl_date: str = "",
    status_mode: str = "all",
    system_id: str = "",
    codeset: str = "",
) -> dict[str, Any]:
    """为支持树形结构的主数据实体构建交互层级树。"""
    ent = _get_entity_or_raise(entity_code)
    ec = ent["entity_code"].upper()
    prof = ent["profile"]
    if not prof.get("has_tree"):
        raise ValueError(f"{ent['entity_cn']}({ec}) 不是层级树形主数据")

    eff_etl = (etl_date or "").strip()
    if not eff_etl:
        r = _fetch_one(f"SELECT MAX(etl_date) FROM ods.{_q_ident(ent['table_short'])}")
        eff_etl = str(db.norm_cell(r[0]) or "") if r else ""

    tbl_sql = f"ods.{_q_ident(ent['table_short'])}"
    where_parts = ["1=1"]
    params: list[Any] = []
    if eff_etl:
        where_parts.append("etl_date = ?")
        params.append(eff_etl)

    sm = (status_mode or "all").strip().lower()
    if sm == "active":
        where_parts.append(f"({prof.get('active_sql') or '1=1'})")
    elif sm == "inactive":
        where_parts.append(f"({prof.get('inactive_sql') or '1=0'})")

    scope_options: list[dict[str, Any]] = []
    selected_scope = ""

    if ec == "HTACCTITLE":
        lookups = _get_lookups()
        sys_rows = db.fetch_all(
            f"SELECT htacctitle_systemid, COUNT(*) cnt FROM {tbl_sql} "
            f"WHERE {' AND '.join(where_parts)} GROUP BY htacctitle_systemid ORDER BY cnt DESC",
            tuple(params),
        )
        for sid, cnt in sys_rows:
            s = str(db.norm_cell(sid) or "").strip()
            if s:
                scope_options.append({
                    "value": s,
                    "label": lookups.get("system", {}).get(s, s),
                    "count": int(cnt or 0),
                })
        # 默认优先展示财务公司科目体系
        pref = "71b2d031-9408-4c91-941d-67d444737b8f"
        selected_scope = system_id.strip() or (
            pref if any(x["value"] == pref for x in scope_options)
            else (scope_options[0]["value"] if scope_options else "")
        )
        if selected_scope:
            where_parts.append("htacctitle_systemid = ?")
            params.append(selected_scope)
    elif ec == "HTCODEITEMS":
        cs_rows = db.fetch_all(
            f"SELECT htcodeitems_codesetscode, COUNT(*) cnt FROM {tbl_sql} "
            f"WHERE {' AND '.join(where_parts)} GROUP BY htcodeitems_codesetscode ORDER BY cnt DESC",
            tuple(params),
        )
        for cs, cnt in cs_rows:
            s = str(db.norm_cell(cs) or "").strip()
            if s:
                scope_options.append({"value": s, "label": s, "count": int(cnt or 0)})
        selected_scope = codeset.strip()
        if selected_scope:
            where_parts.append("htcodeitems_codesetscode = ?")
            params.append(selected_scope)

    valid_cols = [c["name"] for c in ent["columns"]]
    select_cols = ", ".join(_q_ident(c) for c in valid_cols)
    raw_rows = db.fetch_all(
        f"SELECT {select_cols} FROM {tbl_sql} WHERE {' AND '.join(where_parts)} LIMIT {MAX_TREE_ROWS + 1}",
        tuple(params),
    )
    truncated = len(raw_rows) > MAX_TREE_ROWS
    if truncated:
        raw_rows = raw_rows[:MAX_TREE_ROWS]
    dict_rows = [{valid_cols[i]: db.norm_cell(r[i]) for i in range(len(valid_cols))} for r in raw_rows]

    if ec == "HTCODEITEMS" and not selected_scope:
        # 按代码集分组形成顶层代码集节点 -> 代码项树
        by_cs: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in dict_rows:
            by_cs[str(r.get("htcodeitems_codesetscode") or "未分类")].append(r)
        roots = []
        for cs_code in sorted(by_cs.keys()):
            sub = build_hierarchy_tree(
                by_cs[cs_code],
                id_col="htcodeitems_id",
                parent_col="htcodeitems_parentid",
                code_col="htcodeitems_code",
                name_col="htcodeitems_name",
                status_col="htcodeitems_dr",
                extra_cols=("htcodeitems_list", "htcodeitems_isdetail", "htcodeitems_remark"),
            )
            roots.append({
                "id": f"CODESET::{cs_code}",
                "parent_id": "",
                "code": cs_code,
                "name": f"代码集 {cs_code}",
                "status": "",
                "extra": {"kind": "codeset"},
                "children": sub,
                "child_count": len(sub),
                "descendant_count": len(by_cs[cs_code]),
            })
    else:
        status_col_map = {
            "HTORGANIZATION": "htorganization_status",
            "HTACCOUNT": "htaccount_status",
            "HTACCTITLE": "htacctitle_dr",
            "HTCODEITEMS": "htcodeitems_dr",
        }
        extra_map = {
            "HTORGANIZATION": ("htorganization_type", "htorganization_uscc", "htorganization_legalperson", "htorganization_list"),
            "HTACCOUNT": ("isdelete", "ishistory", "timestamp_lastchangedon"),
            "HTACCTITLE": ("htacctitle_level", "htacctitle_year", "htacctitle_isdetail", "htacctitle_surplusid"),
            "HTCODEITEMS": ("htcodeitems_codesetscode", "htcodeitems_list", "htcodeitems_isdetail"),
        }
        roots = build_hierarchy_tree(
            dict_rows,
            id_col=prof["id_col"],
            parent_col=prof["parent_col"],
            code_col=prof["code_col"],
            name_col=prof["name_col"],
            status_col=status_col_map.get(ec, ""),
            extra_cols=extra_map.get(ec, ()),
        )

    return {
        "entity_code": ec,
        "entity_cn": ent["entity_cn"],
        "etl_date": eff_etl,
        "total_nodes": len(dict_rows),
        "root_count": len(roots),
        "truncated": truncated,
        "scope_label": "所属科目体系" if ec == "HTACCTITLE" else ("代码集" if ec == "HTCODEITEMS" else ""),
        "scope_options": scope_options,
        "selected_scope": selected_scope,
        "roots": roots,
    }


def _das_core_urls() -> tuple[str, ...]:
    raw = os.environ.get("DAS_CORE_URLS", "").strip()
    if raw:
        urls = tuple(u.strip() for u in raw.split(",") if u.strip().startswith(("http://", "https://")))
        if urls:
            return urls
    return _DEFAULT_DAS_URLS


def test_das_forwarding_api(
    entity_code: str,
    params: Optional[dict[str, Any]] = None,
    page_size: int = 5,
) -> dict[str, Any]:
    """服务端只读代理调测对应的源启 DAS V4.2 转发接口（严格白名单防 SSRF，人员敏感字段自动脱敏）。"""
    ent = _get_entity_or_raise(entity_code)
    das = ent.get("das_api") or {}
    if not das:
        raise ValueError("该实体尚未关联数据服务")
    pii_set = set(ent["profile"].get("pii_cols") or [])
    allowed_param_names = {p["name"] for p in das.get("params") or []}

    req_params: dict[str, str] = {}
    if isinstance(params, dict):
        for k, v in params.items():
            if k in allowed_param_names and v not in (None, ""):
                req_params[k] = str(v).strip()

    # 若未传参且 etl_date 为必填，自动填充最新样本日期
    for p in das.get("params") or []:
        if p.get("required") and p["name"] not in req_params:
            req_params[p["name"]] = p.get("sample") or "20261211"

    p_sz = max(1, min(20, int(page_size)))
    payload = {
        "HnaTransRequest": {
            "apiId": das["api_id"],
            "apiVersion": das["api_version"],
            "systemCode": das["system_code"],
            "body": {
                "page_no": "1",
                "page_size": str(p_sz),
                "params": req_params,
                "test": "test",
            },
        }
    }

    errors: list[str] = []
    for url in _das_core_urls():
        t0 = time.time()
        try:
            req = urllib.request.Request(
                url,
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=8) as resp:
                raw = resp.read().decode("utf-8")
            ms = int((time.time() - t0) * 1000)
            obj = json.loads(raw)
            r = obj.get("HnaTransResponse", obj)
            res = (r.get("head") or {}).get("result") or {}
            body = r.get("body") or {}
            rows = body.get("rows") or body.get("data") or body.get("list") or []
            if not rows and isinstance(body, dict):
                for v in body.values():
                    if isinstance(v, list):
                        rows = v
                        break
            if pii_set and isinstance(rows, list):
                rows = [_mask_row(x, pii_set) if isinstance(x, dict) else x for x in rows]
            return {
                "ok": str(res.get("retCode", "")) == "000200",
                "endpoint": url,
                "api_id": das["api_id"],
                "api_name": das["api_name"],
                "request_params": req_params,
                "ret_code": str(res.get("retCode", "")),
                "ret_msg": str(res.get("retMsg", "")),
                "total": body.get("total"),
                "sample_count": len(rows) if isinstance(rows, list) else 0,
                "sample_rows": rows[:p_sz] if isinstance(rows, list) else [],
                "masked_fields": sorted(pii_set),
                "elapsed_ms": ms,
            }
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
            errors.append(f"{url}: {e}")

    raise RuntimeError("DAS 执行引擎暂不可达（" + "；".join(errors) + "）")
