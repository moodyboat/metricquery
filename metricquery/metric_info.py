# -*- coding: utf-8 -*-
"""指标基本信息在线查询、真实维度实库探测与本地治理联动引擎。

设计原则:
1. 生产只读权威源:
   - 在线直读 GBase 8a `dws.dws_metric_info`（全部注册指标，含现行有效与已整合下线）；
   - 实时关联双结果表 `dws.dws_metric_val` 与 `dws.dws_metric_val_st` 的行数、日期范围与存储位置；
   - 真实维度探测直接对指标所在结果表的实际 `dim` JSON 抽样并下推 SQL 枚举真实取值与码值释义，
     并与 `dws_metric_info.valid_dim` 声明维度做逐项差异比对。
2. 指标管理联动（绝不写生产库）:
   - 责任部门、责任人、治理状态、业务口径备注、标签与人工补充整合目标仅写入本地 `data/governance.db` (`metric_mgmt_ext`)；
   - 自动关联下游 BI 数据集引用台账 (`lineage_bi_metrics`)、血缘上下游节点与整合前后向映射；
   - 一键联动跳转指标自助查询（`index.html`）、全链路血缘（`lineage.html`）与质量预警（`alerts.html`）。
3. 优雅降级:
   - 若生产 GBase 8a 暂不可达，自动降级读取本地 `governance.db` `meta_metrics`，保证页面与管理功能可用。
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from collections import Counter
from datetime import date, datetime, timedelta
from typing import Any, Optional

from . import db, gov_store, query

logger = logging.getLogger(__name__)

_lock = threading.Lock()
_snapshot_cache: tuple[float, dict[str, Any]] | None = None
_SNAPSHOT_TTL = 300.0
_dim_inspect_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_DIM_INSPECT_TTL = 600.0

ALLOWED_GOV_STATUS = ("", "已核定", "待核实", "整改中", "待整合", "已整合下线")

# 常见中文维度名 -> 规范小写 JSON 维度键（用于 valid_dim 与实库 JSON 键智能对齐）
_CN_DIM_ALIASES: dict[str, str] = {
    "客户id": "cust_id",
    "客户号": "cust_id",
    "客户编码": "cust_id",
    "客户名称": "cust_name",
    "客户类型": "cust_kind",
    "机构id": "org_id",
    "机构编码": "org_id",
    "机构": "org_id",
    "二级单位": "unit_2nd",
    "二级单位名称": "unit_2nd",
    "币种": "curr_cd",
    "币种代码": "curr_cd",
    "存款类型": "dpst_type",
    "存款品种": "dpst_name",
    "存款细类": "dpst_sub_name",
    "存款协议号": "dpst_agmt_id",
    "存款协议id": "dpst_agmt_id",
    "会计科目": "subj_id",
    "科目编码": "subj_id",
    "科目id": "subj_id",
    "科目名称": "subj_name",
    "科目类型": "subj_type",
    "贷款业务大类": "loan_biz_class",
    "贷款业务分类": "loan_biz_class",
    "贷款业务子类": "loan_biz_sub_class",
    "贷款协议id": "loan_agmt_id",
    "协议id": "loan_agmt_id",
    "贷款合同号": "loan_agmt_id",
    "借据号": "prom_note_no",
    "票据号": "prom_note_no",
    "五级分类": "five_lvl",
    "担保方式": "guart_mode",
    "担保类型": "guat_type",
    "保函类型": "guart_type",
    "期限类型": "tlmt_type",
    "期限": "period",
    "期限档次": "tlmt",
    "贷款价格结构": "price_struct",
    "定价结构": "price_struct",
    "利率": "rate",
    "贷款利率": "loan_rate",
    "利率类型": "rate_type",
    "优惠贷款标志": "prfrnc_loan_flag",
    "优惠贷款产品类型": "prfrnc_loan_prod_type",
    "优惠贷款产品名称": "prfrnc_loan_prod_type_name",
    "优惠贷款所属年度": "prfrnc_loan_yr",
    "优惠贷款条线": "prfrnc_loan_line",
    "冲销标志": "ofst_wipe_flag",
    "表内表外": "ofst_wipe_flag",
    "授信种类": "crdt_grtn_vart",
    "授信结束日期": "due_dt",
    "到期日": "due_dt",
    "合同号": "cntr_no",
    "票据类型": "bill_type",
    "内部金融项目类型": "ib_fin_proj_type",
    "融资项目类型": "ib_fin_proj_type",
    "内部金融项目": "ib_fin_proj",
    "融资项目": "ib_fin_proj",
    "金融机构": "bank_head_office",
    "总行": "bank_head_office",
    "金融机构类型": "desp_fin_stkt",
    "内外标志": "intnl_flag",
    "询证函类型": "cert_type",
    "指数代码": "index_code",
    "指数名称": "index_name",
    "股票代码": "stock_code",
    "股票名称": "stock_name",
    "商品代码": "commodity_code",
    "商品名称": "commodity_name",
    "商品分类": "commodity_type",
    "基准币种": "base_currency",
    "报价币种": "quote_currency",
    "账户状态": "acct_sts",
    "账户类型": "acct_type",
    "交易状态": "trad_sts",
    "交易类型": "trad_type",
    "现金业务类型": "cash_biz_type",
    "银行机构类别": "bank_type",
    "风险域": "risk_domain",
    "监测规则": "risk_rule",
    "确认标志": "confirm_flag",
    "往来单位名称": "unit_name",
    "投资类型": "inv_type",
    "债券种类": "bond_type",
    "发行/交易机构": "inst_name",
    "业务板块": "biz_module",
    "汇总层级": "biz_type",
    "明细分类": "detail_cat",
    "期别": "period_flag",
    "买卖方向": "buy_sell_flag",
    "有效状态": "active_flag",
    "名录来源": "data_src",
    "名单类别": "list_type",
    "信用评级": "crdt_ratn",
    "险种名称": "sub_ins_type_name",
}

# 等价键同义组（例如 crncy_code 与 curr_cd、prfrnce_loan_flag 与 prfrnc_loan_flag）
_EQUIV_DIM_GROUPS: tuple[frozenset[str], ...] = (
    frozenset({"curr_cd", "crncy_code", "currency"}),
    frozenset({"prfrnc_loan_flag", "prfrnce_loan_flag"}),
    frozenset({"prfrnc_loan_prod_type", "prfrnce_loan_prod_type"}),
    frozenset({"guart_mode", "guat_type", "guart_type"}),
    frozenset({"tlmt_type", "tlmt", "period", "term_segment"}),
    frozenset({"rate", "loan_rate"}),
    frozenset({"bank_head_office", "fin_inst_name"}),
)
_EQUIV_MAP: dict[str, frozenset[str]] = {}
for _grp in _EQUIV_DIM_GROUPS:
    for _k in _grp:
        _EQUIV_MAP[_k] = _grp

_FULL_CODE_RE = re.compile(r"(?:FC|ST)-[A-Z]{2,5}-\d{2}-\d{4}-[A-Z0-9]+", re.I)
_SHORT_CODE_RE = re.compile(r"^(\d{4}-[A-Z0-9]+)$", re.I)
_CONSOL_BRACKET_RE = re.compile(r"\[(?:已整合至|整合至|替代指标|归口至)([^\]]+)\]")
_DIM_SPLIT_RE = re.compile(r"[,，、;；|/\n]+")


def clear_caches() -> None:
    global _snapshot_cache
    with _lock:
        _snapshot_cache = None
        _dim_inspect_cache.clear()


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def parse_consolidation_targets(metric_desc: str, replace_code: str = "") -> list[str]:
    """解析 metric_desc 中的 `[已整合至...]` 或人工补充的 replace_code，支持 `/0017-B` 同前缀缩写展开。"""
    sources: list[str] = []
    if replace_code and replace_code.strip():
        sources.append(replace_code.strip())
    if metric_desc:
        for m in _CONSOL_BRACKET_RE.finditer(metric_desc):
            sources.append(m.group(1).strip())
    if not sources:
        return []

    out: list[str] = []
    for chunk in sources:
        # 按 / 或 逗号 拆分，记忆最近一个完整前缀如 ST-ACS-01-
        last_prefix = ""
        for part in re.split(r"[/,，、\s]+", chunk):
            tok = part.strip().upper()
            if not tok:
                continue
            m_full = _FULL_CODE_RE.search(tok)
            if m_full:
                code = m_full.group(0).upper()
                segs = code.split("-")
                if len(segs) >= 3:
                    last_prefix = "-".join(segs[:3]) + "-"
                if code not in out:
                    out.append(code)
                continue
            m_short = _SHORT_CODE_RE.match(tok)
            if m_short and last_prefix:
                code = last_prefix + m_short.group(1).upper()
                if code not in out:
                    out.append(code)
    return out


def parse_declared_dims(valid_dim: str) -> list[dict[str, str]]:
    """解析 dws_metric_info.valid_dim，保留原始登记项并推断规范小写维度键。"""
    raw = (valid_dim or "").strip()
    if not raw or raw in ("-", "—", "无", "NULL", "null", "{}"):
        return []

    # 剥离括号内补充枚举说明，如 "期限类型(一年以内、一年到五年内、五年以上)" -> "期限类型"
    # 但保留形如 "客户(CUST_ID)" 括号里的英文键
    tokens = _DIM_SPLIT_RE.split(re.sub(r"[（(]([^（）()]*[、,，][^（）()]*)[）)]", "", raw))
    out: list[dict[str, str]] = []
    seen: set[str] = set()
    for t in tokens:
        tok = t.strip()
        if not tok:
            continue
        # 优先检查括号内是否显式给出英文键
        m_en = re.search(r"[（(]([A-Za-z_][A-Za-z0-9_]{1,40})[）)]", tok)
        key = ""
        if m_en and query.is_valid_dim_key(m_en.group(1)):
            key = m_en.group(1).lower()
        elif query.is_valid_dim_key(tok):
            key = tok.lower()
        else:
            norm_cn = re.sub(r"[（(][^）)]*[）)]", "", tok).strip().lower()
            key = _CN_DIM_ALIASES.get(norm_cn, "")
            if not key:
                # 反向查 query.DIM_LABELS
                for k, lbl in query.DIM_LABELS.items():
                    if lbl.lower() == norm_cn:
                        key = k
                        break
        dedup_k = key or tok.lower()
        if dedup_k in seen:
            continue
        seen.add(dedup_k)
        out.append({
            "raw": tok,
            "key": key,
            "label": query.dim_label(key) if key else tok,
        })
    return out


def _dim_keys_match(declared_key: str, real_key: str) -> bool:
    dk = (declared_key or "").lower()
    rk = (real_key or "").lower()
    if not dk or not rk:
        return False
    if dk == rk:
        return True
    grp = _EQUIV_MAP.get(dk)
    return bool(grp and rk in grp)


def _fetch_live_metric_info_rows() -> tuple[list[dict[str, Any]], bool]:
    """实时查询生产 GBase 8a dws.dws_metric_info；不可达时降级本地 governance.db meta_metrics。"""
    try:
        try:
            rows = db.fetch_all(
                "SELECT metric_code, metric_name, lvl1_type, lvl2_type, lvl3_type, "
                "metric_unit, metric_freq, metric_type, source_table, metric_desc, "
                "metric_exp, valid_dim, is_achieve, is_del, start_dt, end_dt, "
                "source_metric, schd_lvl "
                "FROM dws.dws_metric_info ORDER BY metric_code"
            )
        except Exception:
            rows = db.fetch_all(
                "SELECT metric_code, metric_name, lvl1_type, lvl2_type, lvl3_type, "
                "metric_unit, metric_freq, metric_type, source_table, metric_desc, "
                "metric_exp, valid_dim, is_achieve, is_del, start_dt, end_dt "
                "FROM dws.dws_metric_info ORDER BY metric_code"
            )
        items: list[dict[str, Any]] = []
        seen: set[str] = set()
        for r in rows:
            code = str(db.norm_cell(r[0]) or "").strip()
            if not code or code in seen:
                continue
            seen.add(code)
            src_metric = str(db.norm_cell(r[16]) or "").strip() if len(r) > 16 else ""
            schd_lvl = str(db.norm_cell(r[17]) or "").strip() if len(r) > 17 else ""
            items.append({
                "metric_code": code,
                "metric_name": str(db.norm_cell(r[1]) or "").strip(),
                "lvl1_type": str(db.norm_cell(r[2]) or "").strip(),
                "lvl2_type": str(db.norm_cell(r[3]) or "").strip(),
                "lvl3_type": str(db.norm_cell(r[4]) or "").strip(),
                "metric_unit": str(db.norm_cell(r[5]) or "").strip(),
                "metric_freq": str(db.norm_cell(r[6]) or "").strip(),
                "metric_type": str(db.norm_cell(r[7]) or "").strip(),
                "source_table": str(db.norm_cell(r[8]) or "").strip(),
                "source_metric": src_metric,
                "schd_lvl": schd_lvl,
                "metric_desc": str(db.norm_cell(r[9]) or "").strip(),
                "metric_exp": str(db.norm_cell(r[10]) or "").strip(),
                "valid_dim": str(db.norm_cell(r[11]) or "").strip(),
                "is_achieve": str(db.norm_cell(r[12]) or "").strip(),
                "is_del": str(db.norm_cell(r[13]) or "0").strip() or "0",
                "start_dt": str(db.norm_cell(r[14]) or "").strip(),
                "end_dt": str(db.norm_cell(r[15]) or "").strip(),
                "in_registry": True,
            })
        return items, True
    except Exception as exc:
        logger.warning("实时读取 dws.dws_metric_info 失败，降级本地治理库 meta_metrics: %s", exc)

    gov_store.ensure_initialized()
    local_rows = gov_store.query_all(
        "SELECT metric_code, metric_name, lvl1_type, lvl2_type, lvl3_type, "
        "metric_unit, metric_freq, metric_type, source_table, source_metric, schd_lvl, "
        "metric_desc, metric_exp, valid_dim, is_achieve, is_del, start_dt, end_dt "
        "FROM meta_metrics ORDER BY metric_code"
    )
    items = [
        {
            "metric_code": str(r["metric_code"]),
            "metric_name": str(r.get("metric_name") or ""),
            "lvl1_type": str(r.get("lvl1_type") or ""),
            "lvl2_type": str(r.get("lvl2_type") or ""),
            "lvl3_type": str(r.get("lvl3_type") or ""),
            "metric_unit": str(r.get("metric_unit") or ""),
            "metric_freq": str(r.get("metric_freq") or ""),
            "metric_type": str(r.get("metric_type") or ""),
            "source_table": str(r.get("source_table") or ""),
            "source_metric": str(r.get("source_metric") or ""),
            "schd_lvl": str(r.get("schd_lvl") or ""),
            "metric_desc": str(r.get("metric_desc") or ""),
            "metric_exp": str(r.get("metric_exp") or ""),
            "valid_dim": str(r.get("valid_dim") or ""),
            "is_achieve": str(r.get("is_achieve") or ""),
            "is_del": str(r.get("is_del") or "0") or "0",
            "start_dt": str(r.get("start_dt") or ""),
            "end_dt": str(r.get("end_dt") or ""),
            "in_registry": True,
        }
        for r in local_rows
    ]
    return items, False


def _fetch_live_val_stats() -> tuple[dict[str, dict[str, Any]], bool]:
    """扫描四张指标结果表（主表/司库表/风控专题表/保险汇总表）的行数与日期跨度。"""
    stats: dict[str, dict[str, Any]] = {}
    any_ok = False
    primary_tables = {query.VAL_TABLE_MAIN, query.VAL_TABLE_ST}
    for tbl in query.VAL_TABLES:
        try:
            rows = db.fetch_all(
                f"SELECT metric_code, MAX(metric_name), COUNT(*), MIN(data_dt), MAX(data_dt) "
                f"FROM {tbl} GROUP BY metric_code"
            )
            any_ok = True
        except Exception as exc:
            logger.debug("扫描 %s 统计跳过: %s", tbl, exc)
            continue
        for r in rows:
            code = str(db.norm_cell(r[0]) or "").strip()
            if not code:
                continue
            cnt = int(r[2] or 0)
            entry = {
                "val_table": tbl,
                "val_name": str(db.norm_cell(r[1]) or "").strip(),
                "row_cnt": cnt,
                "min_dt": str(db.norm_cell(r[3]) or "").strip(),
                "max_dt": str(db.norm_cell(r[4]) or "").strip(),
            }
            if code in stats:
                # 仅两张主结果表(dws_metric_val 与 dws_metric_val_st)同时落库才标为双表并存异常；
                # 专题/历史汇总表(_cx/_zpx)留存副本不覆盖权威主表，也不误报异常
                if stats[code]["val_table"] in primary_tables and tbl in primary_tables:
                    stats[code]["dual_table"] = True
                stats[code]["extra_table"] = tbl
                stats[code]["extra_rows"] = cnt
            else:
                entry["dual_table"] = False
                stats[code] = entry
    return stats, any_ok


def _load_local_enrichment() -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
    """读取本地治理库中的指标管理扩展属性与 BI 视图引用计数。"""
    gov_store.ensure_initialized()
    mgmt_map: dict[str, dict[str, Any]] = {}
    for r in gov_store.query_all("SELECT * FROM metric_mgmt_ext"):
        try:
            tags = json.loads(r.get("tags_json") or "[]")
            if not isinstance(tags, list):
                tags = []
        except Exception:
            tags = []
        mgmt_map[str(r["metric_code"]).upper()] = {
            "owner_dept": str(r.get("owner_dept") or ""),
            "owner_person": str(r.get("owner_person") or ""),
            "gov_status": str(r.get("gov_status") or ""),
            "biz_note": str(r.get("biz_note") or ""),
            "tags": [str(t) for t in tags if str(t).strip()],
            "replace_code": str(r.get("replace_code") or ""),
            "updated_at": str(r.get("updated_at") or ""),
        }

    bi_cnt: dict[str, int] = {}
    for r in gov_store.query_all(
        "SELECT UPPER(metric_code) AS mc, COUNT(DISTINCT bi_view_id) AS cnt "
        "FROM lineage_bi_metrics GROUP BY UPPER(metric_code)"
    ):
        bi_cnt[str(r["mc"])] = int(r["cnt"] or 0)

    script_map: dict[str, dict[str, Any]] = {}
    try:
        from . import metric_logic as _ml
        _ml.ensure_scripts_loaded()
        for r in gov_store.query_all(
            "SELECT proc_name, release_state, parsed_json FROM metric_logic_scripts "
            "ORDER BY release_state DESC, proc_name ASC"
        ):
            try:
                parsed = json.loads(r.get("parsed_json") or "{}")
            except Exception:
                continue
            written = [str(x).upper() for x in (parsed.get("written_metrics") or [])]
            mode = str(parsed.get("mode") or "")
            rel = int(r.get("release_state") or 0)
            pn = str(r.get("proc_name") or "")
            for mc in written:
                rank = (0 if rel == 1 else 100) + (1 if len(written) <= 1 else (2 if mode == "generic_engine" else 3))
                prev = script_map.get(mc)
                if prev is None or rank < prev["_rank"]:
                    script_map[mc] = {
                        "_rank": rank,
                        "proc_name": pn,
                        "mode": mode,
                        "batch_size": len(written),
                        "target_table": str(parsed.get("target_table") or ""),
                        "release_state": rel,
                    }
    except Exception as exc:
        logger.debug("加载指标脚本映射跳过: %s", exc)
    return mgmt_map, bi_cnt, script_map


def _get_snapshot(refresh: bool = False) -> dict[str, Any]:
    global _snapshot_cache
    now = time.time()
    if not refresh:
        with _lock:
            if _snapshot_cache and (now - _snapshot_cache[0]) < _SNAPSHOT_TTL:
                return _snapshot_cache[1]

    reg_items, live_info = _fetch_live_metric_info_rows()
    val_stats, live_val = _fetch_live_val_stats()
    mgmt_map, bi_cnt, script_map = _load_local_enrichment()

    by_code: dict[str, dict[str, Any]] = {}
    all_items: list[dict[str, Any]] = []

    for m in reg_items:
        code = m["metric_code"]
        cu = code.upper()
        vs = val_stats.get(code) or val_stats.get(cu) or {}
        mg = mgmt_map.get(cu) or {
            "owner_dept": "", "owner_person": "", "gov_status": "",
            "biz_note": "", "tags": [], "replace_code": "", "updated_at": "",
        }
        sc = script_map.get(cu) or {}
        row_cnt = int(vs.get("row_cnt") or 0)
        has_data = row_cnt > 0
        is_del = m["is_del"] == "1"
        is_achieve = m["is_achieve"] == "1"
        bi_n = bi_cnt.get(cu, 0)
        consol_to = parse_consolidation_targets(m["metric_desc"], mg.get("replace_code", ""))
        declared_dims = parse_declared_dims(m["valid_dim"])
        src_m_codes: list[str] = []
        for tok in _FULL_CODE_RE.findall(m.get("source_metric") or ""):
            tu = tok.upper()
            if tu != cu and tu not in src_m_codes:
                src_m_codes.append(tu)

        drift = ""
        if is_del and bi_n > 0:
            drift = "retired_has_bi_ref"
        elif not is_del and is_achieve and live_val and not has_data:
            drift = "achieved_no_data"
        elif not is_del and not is_achieve and has_data:
            drift = "unachieved_has_data"
        elif vs.get("dual_table"):
            drift = "dual_table"

        item = {
            **m,
            "source_metric": m.get("source_metric") or "",
            "source_metric_codes": src_m_codes,
            "schd_lvl": m.get("schd_lvl") or "",
            "script_proc_name": sc.get("proc_name") or "",
            "script_mode": sc.get("mode") or "",
            "script_batch_size": int(sc.get("batch_size") or 0),
            "has_script": bool(sc.get("proc_name")),
            "is_del_bool": is_del,
            "is_achieve_bool": is_achieve,
            "val_table": vs.get("val_table") or "",
            "row_cnt": row_cnt,
            "min_dt": vs.get("min_dt") or "",
            "max_dt": vs.get("max_dt") or "",
            "has_data": has_data,
            "dual_table": bool(vs.get("dual_table")),
            "bi_view_cnt": bi_n,
            "declared_dims": declared_dims,
            "declared_dim_cnt": len(declared_dims),
            "consolidated_to": consol_to,
            "consolidated_from": [],
            "drift": drift,
            "owner_dept": mg["owner_dept"],
            "owner_person": mg["owner_person"],
            "gov_status": mg["gov_status"] or ("已整合下线" if is_del else ""),
            "biz_note": mg["biz_note"],
            "tags": mg["tags"],
            "replace_code": mg["replace_code"],
            "mgmt_updated_at": mg["updated_at"],
        }
        by_code[cu] = item
        all_items.append(item)

    # 发现实库有数但未在 dws_metric_info 注册的指标（如部分 FC-AST-*）
    for code, vs in sorted(val_stats.items()):
        cu = code.upper()
        if cu in by_code:
            continue
        l1, l2 = query._fallback_category(code)
        mg = mgmt_map.get(cu) or {
            "owner_dept": "", "owner_person": "", "gov_status": "",
            "biz_note": "", "tags": [], "replace_code": "", "updated_at": "",
        }
        sc = script_map.get(cu) or {}
        item = {
            "metric_code": code,
            "metric_name": vs.get("val_name") or code,
            "lvl1_type": l1,
            "lvl2_type": l2,
            "lvl3_type": "",
            "metric_unit": "",
            "metric_freq": "",
            "metric_type": "",
            "source_table": "",
            "source_metric": "",
            "source_metric_codes": [],
            "schd_lvl": "",
            "script_proc_name": sc.get("proc_name") or "",
            "script_mode": sc.get("mode") or "",
            "script_batch_size": int(sc.get("batch_size") or 0),
            "has_script": bool(sc.get("proc_name")),
            "metric_desc": "实库有数但未在 dws_metric_info 注册",
            "metric_exp": "",
            "valid_dim": "",
            "is_achieve": "1",
            "is_del": "0",
            "start_dt": "",
            "end_dt": "",
            "in_registry": False,
            "is_del_bool": False,
            "is_achieve_bool": True,
            "val_table": vs["val_table"],
            "row_cnt": int(vs["row_cnt"]),
            "min_dt": vs["min_dt"],
            "max_dt": vs["max_dt"],
            "has_data": int(vs["row_cnt"]) > 0,
            "dual_table": bool(vs.get("dual_table")),
            "bi_view_cnt": bi_cnt.get(cu, 0),
            "declared_dims": [],
            "declared_dim_cnt": 0,
            "consolidated_to": parse_consolidation_targets("", mg.get("replace_code", "")),
            "consolidated_from": [],
            "drift": "unregistered_has_data",
            "owner_dept": mg["owner_dept"],
            "owner_person": mg["owner_person"],
            "gov_status": mg["gov_status"],
            "biz_note": mg["biz_note"],
            "tags": mg["tags"],
            "replace_code": mg["replace_code"],
            "mgmt_updated_at": mg["updated_at"],
        }
        by_code[cu] = item
        all_items.append(item)

    # 反向构建 consolidated_from（每个规范主指标吸纳了哪些已整合精简指标）
    for it in all_items:
        for tgt in it["consolidated_to"]:
            t_item = by_code.get(tgt.upper())
            if t_item and it["metric_code"] != t_item["metric_code"]:
                t_item["consolidated_from"].append({
                    "metric_code": it["metric_code"],
                    "metric_name": it["metric_name"],
                    "is_del": it["is_del_bool"],
                })

    # 统计汇总与级联筛选项
    reg_only = [x for x in all_items if x["in_registry"]]
    active_reg = [x for x in reg_only if not x["is_del_bool"]]
    retired_reg = [x for x in reg_only if x["is_del_bool"]]
    unreg_live = [x for x in all_items if not x["in_registry"]]
    active_has_data = [x for x in active_reg if x["has_data"]]
    drift_cnt = sum(1 for x in all_items if x["drift"] and x["drift"] != "unregistered_has_data")

    lvl1_set: set[str] = set()
    lvl2_by_1: dict[str, set[str]] = {}
    lvl3_by_2: dict[str, set[str]] = {}
    for x in all_items:
        l1 = x["lvl1_type"]
        l2 = x["lvl2_type"]
        l3 = x["lvl3_type"]
        if l1:
            lvl1_set.add(l1)
            if l2:
                lvl2_by_1.setdefault(l1, set()).add(l2)
        if l2 and l3:
            lvl3_by_2.setdefault(l2, set()).add(l3)

    snap = {
        "live_info": live_info,
        "live_val": live_val,
        "loaded_at": _now(),
        "items": all_items,
        "by_code": by_code,
        "summary": {
            "total_registered": len(reg_only),
            "active_count": len(active_reg),
            "retired_count": len(retired_reg),
            "active_achieved": sum(1 for x in active_reg if x["is_achieve_bool"]),
            "active_has_data": len(active_has_data),
            "val_main_count": sum(1 for x in all_items if x["val_table"] == query.VAL_TABLE_MAIN and not x["is_del_bool"]),
            "val_st_count": sum(1 for x in all_items if x["val_table"] == query.VAL_TABLE_ST and not x["is_del_bool"]),
            "val_cx_count": sum(1 for x in all_items if x["val_table"] == query.VAL_TABLE_CX and not x["is_del_bool"]),
            "val_zpx_count": sum(1 for x in all_items if x["val_table"] == query.VAL_TABLE_ZPX and not x["is_del_bool"]),
            "unregistered_live_count": len(unreg_live),
            "drift_count": drift_cnt,
            "with_bi_ref_count": sum(1 for x in active_reg if x["bi_view_cnt"] > 0),
            "with_script_count": sum(1 for x in active_reg if x["has_script"]),
            "batch_script_count": sum(1 for x in active_reg if x["script_mode"] in ("generic_engine", "multi_metric_batch")),
        },
        "facets": {
            "lvl1": sorted(lvl1_set),
            "lvl2_by_lvl1": {k: sorted(v) for k, v in sorted(lvl2_by_1.items())},
            "lvl3_by_lvl2": {k: sorted(v) for k, v in sorted(lvl3_by_2.items())},
        },
    }
    with _lock:
        _snapshot_cache = (now, snap)
    return snap


def search_metric_info(
    *,
    kw: str = "",
    lvl1: str = "all",
    lvl2: str = "all",
    lvl3: str = "all",
    status: str = "active",
    achieve: str = "all",
    data_state: str = "all",
    val_table: str = "all",
    gov_status: str = "all",
    script_mode: str = "all",
    page: int = 1,
    page_size: int = 40,
    refresh: bool = False,
) -> dict[str, Any]:
    """在线分页检索 dws_metric_info 指标基本信息（支持多维筛选、加工脚本形态筛选与分类级联）。"""
    snap = _get_snapshot(refresh=refresh)
    q = (kw or "").strip().lower()
    st = (status or "active").strip().lower()
    ach = (achieve or "all").strip().lower()
    ds = (data_state or "all").strip().lower()
    vt = (val_table or "all").strip().lower()
    gs = (gov_status or "all").strip()
    sm = (script_mode or "all").strip().lower()

    filtered: list[dict[str, Any]] = []
    for x in snap["items"]:
        if st == "active" and (not x["in_registry"] or x["is_del_bool"]):
            continue
        elif st == "retired" and (not x["in_registry"] or not x["is_del_bool"]):
            continue
        elif st == "unregistered" and x["in_registry"]:
            continue
        elif st == "registered" and not x["in_registry"]:
            continue

        if lvl1 and lvl1 != "all" and x["lvl1_type"] != lvl1:
            continue
        if lvl2 and lvl2 != "all" and x["lvl2_type"] != lvl2:
            continue
        if lvl3 and lvl3 != "all" and x["lvl3_type"] != lvl3:
            continue

        if ach == "1" and not x["is_achieve_bool"]:
            continue
        if ach == "0" and x["is_achieve_bool"]:
            continue

        if ds == "has_data" and not x["has_data"]:
            continue
        elif ds == "no_data" and x["has_data"]:
            continue
        elif ds == "drift" and not x["drift"]:
            continue
        elif ds == "has_bi" and x["bi_view_cnt"] <= 0:
            continue

        if vt == "main" and x["val_table"] != query.VAL_TABLE_MAIN:
            continue
        elif vt == "st" and x["val_table"] != query.VAL_TABLE_ST:
            continue
        elif vt == "cx" and x["val_table"] != query.VAL_TABLE_CX:
            continue
        elif vt == "zpx" and x["val_table"] != query.VAL_TABLE_ZPX:
            continue
        elif vt == "none" and x["val_table"]:
            continue

        if gs and gs != "all":
            if gs == "未标注" and x["gov_status"]:
                continue
            elif gs != "未标注" and x["gov_status"] != gs:
                continue

        if sm and sm != "all":
            xm = x.get("script_mode") or ""
            if sm == "batch" and xm not in ("generic_engine", "multi_metric_batch"):
                continue
            elif sm == "single" and xm not in ("direct_atomic", "direct_derived"):
                continue
            elif sm == "unmapped" and x.get("has_script"):
                continue
            elif sm in ("generic_engine", "multi_metric_batch", "direct_atomic", "direct_derived") and xm != sm:
                continue

        if q:
            hay = " ".join((
                x["metric_code"], x["metric_name"], x["lvl1_type"], x["lvl2_type"], x["lvl3_type"],
                x["source_table"], x.get("source_metric", ""), x.get("script_proc_name", ""),
                x["metric_desc"], x["metric_exp"], x["valid_dim"],
                x["owner_dept"], x["owner_person"], x["biz_note"], " ".join(x["tags"]),
                " ".join(x["consolidated_to"]),
            )).lower()
            if q not in hay:
                continue
        filtered.append(x)

    # 排序：先按是否有数降序、BI引用降序，再按分类与编码升序
    filtered.sort(key=lambda x: (
        1 if x["is_del_bool"] else 0,
        0 if x["has_data"] else 1,
        -int(x["bi_view_cnt"]),
        x["lvl1_type"] or "zzz",
        x["lvl2_type"] or "zzz",
        x["metric_code"],
    ))

    total = len(filtered)
    ps = max(1, min(int(page_size or 40), 5000))
    pg = max(1, int(page or 1))
    start = (pg - 1) * ps
    page_items = filtered[start:start + ps]

    return {
        "live_info": snap["live_info"],
        "live_val": snap["live_val"],
        "loaded_at": snap["loaded_at"],
        "summary": snap["summary"],
        "facets": snap["facets"],
        "total": total,
        "page": pg,
        "page_size": ps,
        "items": page_items,
    }


def inspect_real_dimensions(metric_code: str, refresh: bool = False) -> dict[str, Any]:
    """对指标所在结果表做实时抽样，提取真实 JSON 维度键、填充率、高频样本值并与 valid_dim 逐项比对。"""
    code = (metric_code or "").strip()
    if not code:
        raise ValueError("缺少 metric_code")
    cu = code.upper()
    now = time.time()
    if not refresh:
        with _lock:
            hit = _dim_inspect_cache.get(cu)
            if hit and (now - hit[0]) < _DIM_INSPECT_TTL:
                return hit[1]

    snap = _get_snapshot(refresh=False)
    item = snap["by_code"].get(cu)
    val_table = item.get("val_table") if item else ""
    max_dt = item.get("max_dt") if item else ""
    row_cnt = int(item.get("row_cnt") or 0) if item else 0
    declared_dims = item.get("declared_dims") if item else []

    # 若缓存中尚未定位到表，尝试双表快速探测
    if not val_table:
        for tbl in query.VAL_TABLES:
            try:
                rows = db.fetch_all(
                    f"SELECT COUNT(*), MIN(data_dt), MAX(data_dt) FROM {tbl} WHERE metric_code = ?",
                    (code,),
                )
            except Exception:
                continue
            if rows and int(rows[0][0] or 0) > 0:
                val_table = tbl
                row_cnt = int(rows[0][0] or 0)
                max_dt = str(db.norm_cell(rows[0][2]) or "")
                break

    sample_rows: list[tuple] = []
    sample_dt = max_dt
    live_probed = False
    if val_table and row_cnt > 0:
        try:
            if max_dt:
                sample_rows = db.fetch_all(
                    f"SELECT data_dt, dim, val FROM {val_table} WHERE metric_code = ? AND data_dt = ? LIMIT 3000",
                    (code, max_dt),
                )
            if not any(r[1] and str(r[1]).strip() not in ("", "{}") for r in sample_rows):
                fb = db.fetch_all(
                    f"SELECT data_dt, dim, val FROM {val_table} "
                    f"WHERE metric_code = ? AND dim IS NOT NULL AND dim != '' AND dim != '{{}}' LIMIT 500",
                    (code,),
                )
                if fb:
                    sample_rows = fb
                    sample_dt = str(db.norm_cell(fb[0][0]) or max_dt)
            live_probed = True
        except Exception as exc:
            logger.warning("实时抽样真实维度失败 %s (%s): %s", code, val_table, exc)

    key_counts: Counter[str] = Counter()
    raw_key_counts: Counter[str] = Counter()
    raw_key_case: dict[str, str] = {}
    val_counters: dict[str, Counter[str]] = {}
    empty_dim_rows = 0
    malformed_json_rows = 0
    sample_records: list[dict[str, Any]] = []

    for dt_v, dim_raw, val_v in sample_rows:
        s = "" if dim_raw is None else str(dim_raw).strip()
        if not s or s == "{}":
            empty_dim_rows += 1
            parsed: dict[str, Any] = {}
        else:
            if s.startswith("{"):
                try:
                    raw_obj = json.loads(s)
                    if isinstance(raw_obj, dict):
                        for rk in raw_obj:
                            kl = str(rk).strip().lower()
                            if kl and query.is_valid_dim_key(kl):
                                raw_key_counts[kl] += 1
                                if kl not in raw_key_case:
                                    raw_key_case[kl] = str(rk).strip()
                except Exception:
                    malformed_json_rows += 1
            parsed = query.parse_dim(s)

        if len(sample_records) < 6:
            sample_records.append({
                "data_dt": str(db.norm_cell(dt_v) or ""),
                "dim": parsed,
                "dim_raw": s[:240],
                "val": db.norm_cell(val_v),
            })

        for k, v in parsed.items():
            if not query.is_valid_dim_key(k):
                continue
            key_counts[k] += 1
            if k not in raw_key_counts:
                raw_key_counts[k] += 1
            vc = val_counters.setdefault(k, Counter())
            if len(vc) < 500 or str(v) in vc:
                vc[str(v)] += 1

    # 将声明维度映射到实库维度做逐项比对（包含 JSON 中存在但当期取空串 "" 的维度键）
    matched_declared_idx: set[int] = set()
    real_dims: list[dict[str, Any]] = []
    n_sample = len(sample_rows)
    all_seen_keys = set(key_counts.keys()) | set(raw_key_counts.keys())

    for k in sorted(all_seen_keys, key=lambda kk: query.dim_sort_key(kk, key_counts.get(kk, 0) or raw_key_counts.get(kk, 0))):
        cnt = int(key_counts.get(k, 0))
        raw_cnt = int(raw_key_counts.get(k, cnt))
        vc = val_counters.get(k, Counter())
        dict_labels = query._lookup_dict_labels(k)
        top_vals = [
            {"value": v, "label": dict_labels.get(v, ""), "count": c}
            for v, c in vc.most_common(8)
        ]
        # 检查是否命中声明维度
        matched = False
        matched_raw = ""
        for idx, dd in enumerate(declared_dims):
            if dd.get("key") and _dim_keys_match(dd["key"], k):
                matched = True
                matched_raw = dd["raw"]
                matched_declared_idx.add(idx)
                break
            if dd["raw"].strip().lower() in (k, query.dim_label(k).lower()):
                matched = True
                matched_raw = dd["raw"]
                matched_declared_idx.add(idx)
                break

        dlen = len(vc)
        real_dims.append({
            "key": k,
            "raw_key": raw_key_case.get(k, k.upper()),
            "label": query.dim_label(k),
            "sample_count": cnt,
            "present_count": raw_cnt,
            "empty_only": cnt == 0 and raw_cnt > 0,
            "fill_rate": round(cnt / n_sample * 100, 1) if n_sample else 0.0,
            "present_rate": round(raw_cnt / n_sample * 100, 1) if n_sample else 0.0,
            "sample_distinct": dlen,
            "mode": "like" if (query.is_like_col(k) or dlen > 150) else "eq",
            "match_status": "matched" if matched else ("undocumented" if declared_dims else "live_only"),
            "matched_declared": matched_raw,
            "sample_values": top_vals,
        })

    declared_missing = [
        dd for idx, dd in enumerate(declared_dims) if idx not in matched_declared_idx
    ]
    matched_cnt = sum(1 for d in real_dims if d["match_status"] == "matched")
    undoc_cnt = sum(1 for d in real_dims if d["match_status"] == "undocumented")

    res = {
        "metric_code": code,
        "val_table": val_table,
        "row_cnt": row_cnt,
        "sample_dt": sample_dt,
        "sample_rows": n_sample,
        "live_probed": live_probed,
        "empty_dim_rows": empty_dim_rows,
        "malformed_json_rows": malformed_json_rows,
        "declared_dims": declared_dims,
        "real_dims": real_dims,
        "declared_missing": declared_missing,
        "dim_diff": {
            "real_cnt": len(real_dims),
            "declared_cnt": len(declared_dims),
            "matched_cnt": matched_cnt,
            "undocumented_cnt": undoc_cnt,
            "declared_missing_cnt": len(declared_missing),
            "has_diff": bool(live_probed and (undoc_cnt > 0 or (len(declared_missing) > 0 and n_sample > 0))),
        },
        "sample_records": sample_records,
    }
    with _lock:
        _dim_inspect_cache[cu] = (now, res)
    return res


def get_real_dim_values(metric_code: str, dim_key: str, limit: int = 100) -> dict[str, Any]:
    """SQL 下推实时枚举某指标某个真实维度的去重取值、出现行数、累计值与标准码值释义。"""
    code = (metric_code or "").strip()
    cl = (dim_key or "").strip().lower()
    if not code:
        raise ValueError("缺少 metric_code")
    if not query.is_valid_dim_key(cl):
        raise ValueError(f"非法的维度键: {dim_key}")
    lim = max(1, min(int(limit or 100), 300))

    snap = _get_snapshot(refresh=False)
    item = snap["by_code"].get(code.upper())
    val_table = (item or {}).get("val_table") or query._table_for_code(code)
    row_cnt = int((item or {}).get("row_cnt") or 0)
    max_dt = str((item or {}).get("max_dt") or "")

    recent_dt: Optional[str] = None
    window_label = "全量历史"
    if row_cnt > 500_000 and max_dt:
        try:
            recent_dt = (date.fromisoformat(max_dt[:10]) - timedelta(days=90)).isoformat()
            window_label = f"近90天({recent_dt}起)"
        except ValueError:
            recent_dt = None

    expr = query.dim_sql_expr(cl)
    conds = ["metric_code = ?"]
    params: list[Any] = [code]
    if recent_dt:
        conds.append("data_dt >= ?")
        params.append(recent_dt)
    if cl != "raw_dim":
        conds.append(f"{query.json_dim_value(cl)} IS NOT NULL")
    where = " AND ".join(conds)

    sql = (
        f"SELECT {expr} AS v, COUNT(*) AS cnt, SUM(val) AS sum_val, MIN(data_dt) AS min_dt, MAX(data_dt) AS max_dt "
        f"FROM {val_table} WHERE {where} GROUP BY v ORDER BY cnt DESC LIMIT {lim}"
    )
    rows = db.fetch_all(sql, params)
    dict_labels = query._lookup_dict_labels(cl)

    values: list[dict[str, Any]] = []
    for r in rows:
        v_str = "" if r[0] is None else str(db.norm_cell(r[0]))
        values.append({
            "value": v_str if v_str != "" else "(空值)",
            "raw_value": v_str,
            "label": dict_labels.get(v_str, ""),
            "row_cnt": int(r[1] or 0),
            "sum_val": db.norm_cell(r[2]),
            "min_dt": str(db.norm_cell(r[3]) or ""),
            "max_dt": str(db.norm_cell(r[4]) or ""),
        })

    return {
        "metric_code": code,
        "val_table": val_table,
        "dim_key": cl,
        "dim_label": query.dim_label(cl),
        "window": window_label,
        "total_returned": len(values),
        "truncated": len(values) >= lim,
        "values": values,
    }


def get_metric_detail(metric_code: str, refresh_dims: bool = False) -> dict[str, Any]:
    """指标全量详情：dws_metric_info 基本信息 + 真实维度探测 + 上下游血缘/BI引用 + 整合去向/吸纳来源 + 本地管理台账。"""
    code = (metric_code or "").strip()
    if not code:
        raise KeyError("指标编码不能为空")
    cu = code.upper()
    snap = _get_snapshot(refresh=False)
    item = snap["by_code"].get(cu)
    if not item:
        raise KeyError(f"未找到指标: {metric_code}")

    # 1. 实时探测真实维度
    dims = inspect_real_dimensions(item["metric_code"], refresh=refresh_dims)

    # 2. 查本地治理库中的下游 BI 数据集引用
    gov_store.ensure_initialized()
    bi_refs = gov_store.query_all(
        "SELECT bi_view_id, bi_view_name, bi_category, bi_folder, via_table, usage_type, usage_alias, origin "
        "FROM lineage_bi_metrics WHERE UPPER(metric_code) = ? ORDER BY bi_category, bi_view_name",
        (cu,),
    )

    # 3. 解析来源物理表与派生上游指标（优先直读 dws_metric_info.source_metric）
    src_tables, src_metrics = gov_store.parse_metric_source_refs(item.get("source_table") or "")
    for smc in item.get("source_metric_codes") or []:
        if smc not in src_metrics and smc != cu:
            src_metrics.append(smc)
    source_metrics_detail = []
    for smc in src_metrics:
        si = snap["by_code"].get(smc.upper())
        source_metrics_detail.append({
            "metric_code": smc,
            "metric_name": si["metric_name"] if si else smc,
            "val_table": si["val_table"] if si else "",
            "has_data": si["has_data"] if si else False,
        })
    mnid = f"METRIC.{cu}"
    up_edges = gov_store.query_all(
        "SELECT e.src, COALESCE(n.cn, n.name, e.src) AS label, COALESCE(n.node_type, 'table') AS node_type, e.verify, e.origin "
        "FROM lineage_edges e LEFT JOIN lineage_nodes n ON n.id = e.src WHERE UPPER(e.tgt) = ?",
        (mnid,),
    )
    dn_edges = gov_store.query_all(
        "SELECT e.tgt, COALESCE(n.cn, n.name, e.tgt) AS label, COALESCE(n.node_type, 'table') AS node_type, e.verify, e.origin "
        "FROM lineage_edges e LEFT JOIN lineage_nodes n ON n.id = e.tgt WHERE UPPER(e.src) = ?",
        (mnid,),
    )

    # 4. 补全整合目标指标名称
    consol_to_rich = []
    for tc in item["consolidated_to"]:
        ti = snap["by_code"].get(tc.upper())
        consol_to_rich.append({
            "metric_code": tc,
            "metric_name": ti["metric_name"] if ti else tc,
            "has_data": ti["has_data"] if ti else False,
            "val_table": ti["val_table"] if ti else "",
        })

    return {
        "metric": item,
        "dimensions": dims,
        "bi_views": bi_refs,
        "source_tables": src_tables,
        "source_metrics": src_metrics,
        "source_metrics_detail": source_metrics_detail,
        "upstream_nodes": up_edges,
        "downstream_nodes": dn_edges,
        "consolidated_to_detail": consol_to_rich,
        "consolidated_from_detail": item["consolidated_from"],
    }


def update_metric_management(metric_code: str, payload: dict[str, Any]) -> dict[str, Any]:
    """在线维护指标治理扩展属性（仅写本地 SQLite data/governance.db，绝不写生产库）。"""
    code = (metric_code or "").strip().upper()
    if not code:
        raise ValueError("指标编码不能为空")
    if not isinstance(payload, dict):
        raise ValueError("请求体须为 JSON 对象")

    owner_dept = str(payload.get("owner_dept") or "").strip()[:80]
    owner_person = str(payload.get("owner_person") or "").strip()[:60]
    gov_status = str(payload.get("gov_status") or "").strip()
    if gov_status not in ALLOWED_GOV_STATUS:
        raise ValueError(f"不支持的治理状态: {gov_status}")
    biz_note = str(payload.get("biz_note") or "").strip()[:1000]
    replace_code = str(payload.get("replace_code") or "").strip().upper()[:120]

    raw_tags = payload.get("tags")
    if isinstance(raw_tags, str):
        tags = [t.strip() for t in re.split(r"[,，\s]+", raw_tags) if t.strip()][:12]
    elif isinstance(raw_tags, list):
        tags = [str(t).strip() for t in raw_tags if str(t).strip()][:12]
    else:
        tags = []

    now = _now()
    gov_store.execute_write(
        """
        INSERT INTO metric_mgmt_ext(metric_code, owner_dept, owner_person, gov_status, biz_note, tags_json, replace_code, updated_at)
        VALUES (?,?,?,?,?,?,?,?)
        ON CONFLICT(metric_code) DO UPDATE SET
            owner_dept=excluded.owner_dept,
            owner_person=excluded.owner_person,
            gov_status=excluded.gov_status,
            biz_note=excluded.biz_note,
            tags_json=excluded.tags_json,
            replace_code=excluded.replace_code,
            updated_at=excluded.updated_at
        """,
        (code, owner_dept, owner_person, gov_status, biz_note, json.dumps(tags, ensure_ascii=False), replace_code, now),
    )
    clear_caches()
    return {
        "metric_code": code,
        "owner_dept": owner_dept,
        "owner_person": owner_person,
        "gov_status": gov_status,
        "biz_note": biz_note,
        "tags": tags,
        "replace_code": replace_code,
        "updated_at": now,
    }


def refresh_all() -> dict[str, Any]:
    """强刷生产 dws.dws_metric_info + 双结果表统计缓存，并同步写入本地 meta_metrics 备份。"""
    clear_caches()
    query.clear_caches()
    snap = _get_snapshot(refresh=True)
    pruned_meta = 0
    if snap["live_info"]:
        now = _now()
        gov_store.ensure_initialized()
        conn = gov_store._connect()
        try:
            reg = [x for x in snap["items"] if x["in_registry"]]
            conn.executemany(
                """
                INSERT INTO meta_metrics(metric_code,metric_name,lvl1_type,lvl2_type,lvl3_type,
                    metric_unit,metric_freq,metric_type,source_table,source_metric,schd_lvl,
                    metric_desc,metric_exp,valid_dim,is_achieve,is_del,start_dt,end_dt,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(metric_code) DO UPDATE SET
                    metric_name=excluded.metric_name,
                    lvl1_type=excluded.lvl1_type,
                    lvl2_type=excluded.lvl2_type,
                    lvl3_type=excluded.lvl3_type,
                    metric_unit=excluded.metric_unit,
                    metric_freq=excluded.metric_freq,
                    metric_type=excluded.metric_type,
                    source_table=excluded.source_table,
                    source_metric=excluded.source_metric,
                    schd_lvl=excluded.schd_lvl,
                    metric_desc=excluded.metric_desc,
                    metric_exp=excluded.metric_exp,
                    valid_dim=excluded.valid_dim,
                    is_achieve=excluded.is_achieve,
                    is_del=excluded.is_del,
                    start_dt=excluded.start_dt,
                    end_dt=excluded.end_dt,
                    updated_at=excluded.updated_at
                """,
                [
                    (
                        x["metric_code"], x["metric_name"], x["lvl1_type"], x["lvl2_type"], x["lvl3_type"],
                        x["metric_unit"], x["metric_freq"], x["metric_type"], x["source_table"],
                        x.get("source_metric", ""), x.get("schd_lvl", ""),
                        x["metric_desc"], x["metric_exp"], x["valid_dim"], x["is_achieve"],
                        x["is_del"], x["start_dt"], x["end_dt"], now,
                    )
                    for x in reg
                ],
            )
            # 清理不再存在于生产 dws_metric_info 的陈旧/非指标残留行（防止部分空快照误删，要求 >=50）
            if len(reg) >= 50:
                live_codes = [x["metric_code"].upper() for x in reg]
                ph = ",".join("?" for _ in live_codes)
                cur = conn.execute(f"DELETE FROM meta_metrics WHERE UPPER(metric_code) NOT IN ({ph})", tuple(live_codes))
                pruned_meta = max(0, int(cur.rowcount or 0))
            conn.commit()
        finally:
            conn.close()
    return {
        "live_info": snap["live_info"],
        "live_val": snap["live_val"],
        "loaded_at": snap["loaded_at"],
        "pruned_meta_metrics": pruned_meta,
        "summary": snap["summary"],
    }
