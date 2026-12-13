# -*- coding: utf-8 -*-
"""查询构造与执行(以 dws.dws_metric_val 为主表,面向生产 GBase 8a 千万级数据优化)。

核心设计:
1. 主表驱动:目录、画像、维度值、聚合与明细全部以 dws.dws_metric_val 为唯一权威源,
   dws.dws_metric_info 与 dim.v_dw_code_dict(兼容 dim.dw_code_dict)仅作可选元信息补全。
2. 动态维度发现:不限于固定 19 维,支持 dws_metric_val.dim JSON 中出现的全部维度键(46+ 维),
   以及非 JSON 纯文本维度(自动归为 raw_dim);键名经正则严格白名单校验,值全部参数化。
3. SQL 下推聚合:在生产 GBase 8a 9.5 集群上(近 8000 万行),通过 SUBSTRING_INDEX 表达式
   直接将单维/双维(含 data_dt×维度)分组与维度筛选下推到数据库侧聚合,避免千万行流式回传。
4. 保留全部纯函数聚合/立方逻辑供单元测试与本地小库路径复用。

GBase 8a 方言红线:
  - SELECT 列表无标量子查询;
  - 常量查询显式 FROM DUAL;
  - SUBSTRING_INDEX 区分大小写,表达式同时兼容大写与小写键;
  - 占位符统一写 `?`。
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Iterable, Optional

from . import db

logger = logging.getLogger(__name__)

# 历史核心 19 维(保留常量以兼容旧调用与单测)
DIM_KEYS = (
    "cust_id", "org_id", "curr_cd", "dpst_type", "dpst_name", "subj_id",
    "loan_biz_class", "loan_biz_sub_class", "five_lvl", "tlmt_type",
    "guart_mode", "due_dt", "loan_agmt_id", "price_struct",
    "prfrnce_loan_flag", "prfrnce_loan_prod_type", "ofst_wipe_flag",
    "cntr_no", "crdt_grtn_vart",
)

# 覆盖生产 dws_metric_val 与 dws_metric_val_st 实测全部 70+ 维度的中文名称映射(未知新键回退键名本身)
DIM_LABELS: dict[str, str] = {
    "data_dt": "数据日期",
    "raw_dim": "维度值",
    "cust_id": "客户编码",
    "cust_name": "客户名称",
    "cust_kind": "客户类型",
    "org_id": "机构",
    "org_name": "机构名称",
    "unit_2nd": "二级单位",
    "curr_cd": "币种",
    "crncy_code": "币种代码",
    "currency": "币种",
    "base_currency": "基准币种",
    "quote_currency": "报价币种",
    "orig_curr": "原币种",
    "cvrt_curr": "折算币种",
    "dpst_type": "存款类型",
    "dpst_name": "存款品种",
    "dpst_sub_name": "存款细类",
    "dpst_agmt_id": "存款协议号",
    "subj_id": "会计科目",
    "subj_name": "科目名称",
    "subj_type": "科目类型",
    "acct_sts": "账户状态",
    "acct_type": "账户类型",
    "trad_sts": "交易状态",
    "trad_type": "交易类型",
    "loan_biz_class": "贷款业务分类",
    "loan_biz_sub_class": "贷款业务子类",
    "loan_agmt_id": "贷款合同号",
    "prom_note_no": "借据号",
    "loan_rate": "贷款利率",
    "rate": "利率",
    "rate_type": "利率类型",
    "five_lvl": "五级分类",
    "tlmt_type": "期限类型",
    "tlmt": "期限档次",
    "term_segment": "期限区间",
    "period": "期限",
    "tenor": "期限品种",
    "guart_mode": "担保方式",
    "guart_type": "保函/担保类型",
    "guat_type": "担保类型",
    "intnl_flag": "内外标志",
    "desp_fin_stkt": "金融机构类型",
    "bank_head_office": "总行/合作银行",
    "fin_inst_name": "金融机构",
    "cert_type": "询证函类型",
    "due_dt": "到期日",
    "price_struct": "定价结构",
    "prfrnc_loan_flag": "优惠贷款标志",
    "prfrnce_loan_flag": "优惠贷款标志",
    "prfrnc_loan_prod_type": "优惠产品类型",
    "prfrnce_loan_prod_type": "优惠产品类型",
    "prfrnc_loan_prod_type_name": "优惠产品名称",
    "prfrnc_loan_yr": "优惠年度",
    "prfrnc_loan_line": "优惠条线",
    "cap_src": "资金来源",
    "ofst_wipe_flag": "表内表外",
    "cntr_no": "合同号",
    "crdt_grtn_vart": "信用担保方式",
    "biz_id": "业务编号",
    "biz_no": "业务流水号",
    "bill_type": "票据类型",
    "ib_fin_proj_type": "融资项目类型",
    "ib_fin_proj": "融资项目",
    "pty_type": "交易方类型",
    "proj_class": "项目大类",
    "proj_sub": "项目子类",
    "type_seq": "类型序号",
    "index_code": "指数代码",
    "index_name": "指数名称",
    "stock_code": "股票代码",
    "stock_name": "股票名称",
    "commodity_code": "商品代码",
    "commodity_name": "商品名称",
    "commodity_type": "商品分类",
    "risk_rule": "风险规则",
    "risk_lvl": "风险等级",
    "peer_metric": "同业对标项",
    "ins_type_ca": "保险大类",
    "sub_ins_type": "子险种编码",
    "ins_comp": "保险公司",
    "dom_ovs_flag": "境内外标志",
    "finac_instn": "金融机构",
    "cen_cap_acct_flag": "集中资金账户标志",
    "direct_flag": "直联标志",
    "bnk_acct_flag": "银行账户标志",
    "openunitcode": "开户单位编码",
    "receivingunitname": "收款单位",
    "payunitname": "付款单位",
    "bearername": "收票人",
    "drawername": "出票人",
}

# 方式 A:业务语义优先序(主分类 > 二级业务属性 > 高基数标识符),避免满覆盖时退化为字母序
DIM_PRIORITY: tuple[str, ...] = (
    "loan_biz_class", "dpst_type", "dpst_name", "dpst_sub_name",
    "ins_type_ca", "sub_ins_type", "ins_comp",
    "dom_ovs_flag", "finac_instn", "cen_cap_acct_flag",
    "desp_fin_stkt", "intnl_flag", "guat_type", "tlmt", "cert_type",
    "rate_type", "index_name", "stock_name", "commodity_type", "commodity_name",
    "base_currency", "quote_currency", "subj_type", "subj_id", "subj_name",
    "bill_type", "guart_type", "ib_fin_proj_type", "trad_type", "acct_type",
    "proj_class", "curr_cd", "crncy_code", "unit_2nd", "bank_head_office", "org_id",
    "loan_biz_sub_class", "five_lvl", "guart_mode", "tlmt_type",
    "term_segment", "period", "tenor", "cap_src", "pty_type", "proj_sub",
    "price_struct", "prfrnc_loan_flag", "prfrnce_loan_flag",
    "prfrnc_loan_prod_type", "prfrnce_loan_prod_type",
    "prfrnc_loan_prod_type_name", "ofst_wipe_flag", "crdt_grtn_vart",
    "acct_sts", "trad_sts", "cust_kind", "ib_fin_proj",
    "loan_rate", "rate", "due_dt", "prfrnc_loan_yr", "prfrnc_loan_line",
    "index_code", "stock_code", "commodity_code", "type_seq",
    "cust_id", "cust_name", "loan_agmt_id", "dpst_agmt_id", "prom_note_no",
    "cntr_no", "biz_id", "biz_no", "raw_dim",
)
_DIM_RANK: dict[str, int] = {k: i for i, k in enumerate(DIM_PRIORITY)}


def dim_sort_key(key: str, count: int = 0) -> tuple[int, int, int, str]:
    """维度业务排序键:精确业务维度优先(按业务优先序),未知维度居中,高基数标识放后。"""
    kl = key.lower()
    is_id = 1 if is_like_col(kl) else 0
    rank = _DIM_RANK.get(kl, 500)
    return (is_id, rank, -int(count), kl)

_DIM_KEY_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")
_RESERVED_DIM_KEYS = frozenset({
    "data_dt", "metric_code", "metric_name", "val", "dim", "etl_date", "null",
})

MAX_GROUP_KEYS = 2                   # 支持单维或双维组合(含 data_dt × 维度)
GRAN_CHOICES = ("d", "m", "q", "y")  # data_dt 粒度:日/月/季/年
GRAN_LABELS = {"d": "日", "m": "月", "q": "季", "y": "年"}
AGG_FUNCS = ("SUM", "AVG", "MAX", "MIN", "COUNT")

# 高基数标识符列默认采用模糊匹配(其余维度默认精确下拉,亦支持值前缀 ~ 强制模糊)
LIKE_FILTER_COLS = frozenset({
    "cust_id", "cntr_no", "loan_agmt_id", "dpst_agmt_id",
    "prom_note_no", "biz_id", "biz_no", "raw_dim",
})
EQ_FILTER_COLS = frozenset({
    "curr_cd", "dpst_type", "dpst_name", "dpst_sub_name", "subj_id", "org_id",
    "loan_biz_class", "loan_biz_sub_class", "five_lvl", "guart_mode",
    "guart_type", "tlmt_type", "due_dt", "price_struct", "prfrnc_loan_flag",
    "prfrnce_loan_flag", "prfrnc_loan_prod_type", "prfrnce_loan_prod_type",
    "prfrnc_loan_prod_type_name", "prfrnc_loan_yr", "prfrnc_loan_line",
    "cap_src", "ofst_wipe_flag", "crdt_grtn_vart", "acct_sts", "trad_sts",
    "trad_type", "bill_type", "cust_kind", "ib_fin_proj_type", "ib_fin_proj",
    "term_segment", "period", "pty_type", "proj_class", "proj_sub",
    "type_seq", "loan_rate", "rate",
})

MAX_LIMIT = 50000
DEFAULT_LIMIT = 2000
MAX_METRICS = 8
GROUP_ROW_LIMIT = 50000
STREAM_CAP = 2_000_000
DICT_VALUE_CAP = 2000

DETAIL_COLS_EN = ["data_dt", "metric_name", "dim", "val"]
DETAIL_HEADS_CN = ["数据日期", "指标名称", "维度JSON", "指标值"]

# 编码前缀兜底分类(当 dws_metric_info 缺失或未填 lvl1/lvl2 时补齐)
_CODE_PREFIX_CAT: dict[str, tuple[str, str]] = {
    "FC-DEP": ("财司", "存款业务"),
    "FC-CRD": ("财司", "信用业务"),
    "FC-FXS": ("财司", "外汇业务"),
    "FC-RSK": ("财司", "风险监控"),
    "FC-OPR": ("财司", "运营与市场"),
    "FC-INV": ("财司", "同业与投资"),
    "FC-STL": ("财司", "结算业务"),
    "FC-FNS": ("财司", "财务总账"),
    "FC-AST": ("财司", "资产负债"),
    "ST-INS": ("司库", "保险业务"),
    "ST-DPT": ("司库", "负债与融资"),
    "ST-ACS": ("司库", "账户与资金"),
    "ST-CRD": ("司库", "授信与担保"),
    "ST-INV": ("司库", "投资业务"),
    "ST-MKT": ("司库", "金融市场"),
    "ST-RSK": ("司库", "风险监测"),
    "ST-PBK": ("司库", "同业对标"),
    "ST-BIL": ("司库", "票据业务"),
    "ST-FIN": ("司库", "融资业务"),
}

VAL_TABLE_MAIN = "dws.dws_metric_val"
VAL_TABLE_ST = "dws.dws_metric_val_st"
VAL_TABLE_CX = "dws.dws_metric_val_cx"
VAL_TABLE_ZPX = "dws.dws_metric_val_zpx"
VAL_TABLES = (VAL_TABLE_MAIN, VAL_TABLE_ST, VAL_TABLE_CX, VAL_TABLE_ZPX)


def is_valid_dim_key(key: Any) -> bool:
    """动态维度键白名单校验:仅允许安全标识符,防 SQL 注入。"""
    if not isinstance(key, str):
        return False
    k = key.strip().lower()
    return bool(k and k not in _RESERVED_DIM_KEYS and _DIM_KEY_RE.match(k))


def dim_label(key: str) -> str:
    return DIM_LABELS.get(key.lower(), key)


def is_like_col(col: str) -> bool:
    return col.lower() in LIKE_FILTER_COLS


def bucket_key(date_str: Any, gran: str) -> str:
    """ISO 日期 → 粒度桶键(月 '2026-07' / 季 '2026-Q3' / 年 '2026')。纯函数。"""
    s = str(date_str)
    if gran == "m":
        return s[:7]
    if gran == "q":
        m = int(s[5:7])
        return f"{s[:4]}-Q{(m - 1) // 3 + 1}"
    if gran == "y":
        return s[:4]
    return s


def group_label(keys: tuple[str, ...]) -> str:
    return " × ".join(dim_label(k) for k in keys) if keys else "明细"


def norm_group(raw: Any) -> tuple[str, ...]:
    """分组维度归一:逗号分隔 → 键元组(≤2 个;支持 data_dt 单独或与业务维度组合)。"""
    if not raw:
        return ()
    parts = [x.strip().lower() for x in str(raw).split(",") if x.strip()]
    out: list[str] = []
    for x in parts:
        if x == "data_dt" or is_valid_dim_key(x):
            if x not in out:
                out.append(x)
    return tuple(out[:MAX_GROUP_KEYS])


def norm_codes(raw: Any) -> tuple[str, ...]:
    """指标编码归一:接受 str(逗号分隔)/可迭代,去空、去重(保序)、截断上限。"""
    if raw is None:
        return ()
    if isinstance(raw, str):
        items = [s.strip() for s in raw.split(",")]
    else:
        items = [str(s).strip() for s in raw]
    out: list[str] = []
    for s in items:
        if s and s not in out:
            out.append(s)
    return tuple(out[:MAX_METRICS])


@dataclass(frozen=True)
class QueryParams:
    metric_codes: tuple[str, ...] | str
    start_dt: Optional[str] = None
    end_dt: Optional[str] = None
    group: str = "data_dt"
    agg: str = "SUM"
    limit: int = DEFAULT_LIMIT
    filters: dict[str, str] = field(default_factory=dict)
    gran: str = "d"

    def group_keys(self) -> tuple[str, ...]:
        return norm_group(self.group)

    def sanitized(self) -> "QueryParams":
        group = ",".join(norm_group(self.group))
        agg = self.agg.upper() if str(self.agg).upper() in AGG_FUNCS else "SUM"
        try:
            limit = min(max(int(self.limit), 1), MAX_LIMIT)
        except (TypeError, ValueError):
            limit = DEFAULT_LIMIT
        filters: dict[str, str] = {}
        for k, v in (self.filters or {}).items():
            kl = str(k).strip().lower()
            if v and is_valid_dim_key(kl):
                filters[kl] = str(v).strip()
        gran = self.gran if self.gran in GRAN_CHOICES else "d"
        codes = norm_codes(self.metric_codes)
        if not codes:
            raise ValueError("至少提供一个指标编码(metric_code)")
        return QueryParams(
            codes,
            self.start_dt or None,
            self.end_dt or None,
            group,
            agg,
            limit,
            filters,
            gran,
        )

    def codes(self) -> tuple[str, ...]:
        return norm_codes(self.metric_codes)


def escape_like(v: str) -> str:
    r"""LIKE 值转义:% _ \ 保留字面义。"""
    return v.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


# --------------------------------------------------------------- SQL 构造与下推
def _base_conds(p: QueryParams) -> tuple[list[str], list[Any]]:
    """SQL 基础过滤:指标 IN + 日期范围(命中 GLOBAL HASH 索引)。"""
    codes = p.codes()
    conds = ["metric_code IN (" + ", ".join("?" * len(codes)) + ")"]
    params: list[Any] = list(codes)
    if p.start_dt:
        conds.append("data_dt >= ?")
        params.append(p.start_dt)
    if p.end_dt:
        conds.append("data_dt <= ?")
        params.append(p.end_dt)
    return conds, params


def dim_sql_expr(col: str) -> str:
    """构造 GBase 8a 下推抽取表达式(同时兼容大写/小写键,空串转 NULL)。

    已通过生产 GBase 8a 9.5.3 实测验证:SUBSTRING_INDEX 区分大小写,
    以 `SUBSTRING_INDEX(dim, token, 1) != dim` 判定命中保证大小写分支精准。
    """
    cl = col.strip().lower()
    if cl == "data_dt":
        return "data_dt"
    if not is_valid_dim_key(cl):
        raise ValueError(f"非法的维度键: {col}")
    if cl == "raw_dim":
        return (
            "NULLIF(CASE WHEN dim IS NOT NULL AND dim != '' "
            "AND dim NOT LIKE '{%' THEN TRIM(dim) ELSE NULL END, '')"
        )
    u = cl.upper()
    if u == cl:
        return (
            f"NULLIF(CASE WHEN SUBSTRING_INDEX(dim, '\"{u}\":\"', 1) != dim "
            f"THEN SUBSTRING_INDEX(SUBSTRING_INDEX(dim, '\"{u}\":\"', -1), '\"', 1) "
            f"ELSE NULL END, '')"
        )
    return (
        f"NULLIF(CASE "
        f"WHEN SUBSTRING_INDEX(dim, '\"{u}\":\"', 1) != dim "
        f"THEN SUBSTRING_INDEX(SUBSTRING_INDEX(dim, '\"{u}\":\"', -1), '\"', 1) "
        f"WHEN SUBSTRING_INDEX(dim, '\"{cl}\":\"', 1) != dim "
        f"THEN SUBSTRING_INDEX(SUBSTRING_INDEX(dim, '\"{cl}\":\"', -1), '\"', 1) "
        f"ELSE NULL END, '')"
    )


def _filter_sql_conds(filters: dict[str, str]) -> tuple[list[str], list[Any]]:
    """将动态维度筛选下推至 SQL WHERE(精确/模糊自动识别,支持 `~` 前缀强制模糊)。"""
    conds: list[str] = []
    params: list[Any] = []
    for col in sorted(filters):
        raw_val = filters[col]
        if not raw_val or not is_valid_dim_key(col):
            continue
        force_like = raw_val.startswith("~")
        val = raw_val[1:] if force_like else raw_val
        if not val:
            continue
        use_like = force_like or is_like_col(col)
        expr = dim_sql_expr(col)
        if col == "raw_dim":
            if use_like:
                conds.append("dim LIKE ?")
                params.append(f"%{escape_like(val)}%")
            else:
                conds.append("TRIM(dim) = ?")
                params.append(val)
            continue
        u = col.upper()
        if use_like:
            if len(val) >= 2:
                conds.append("dim LIKE ?")
                params.append(f'%"{u}":"%{escape_like(val)}%')
            conds.append(f"({expr} LIKE ?)")
            params.append(f"%{escape_like(val)}%")
        else:
            # GBase 8a LIKE 不区分大小写,作粗过滤后由精确抽取表达式终判
            conds.append("dim LIKE ?")
            params.append(f'%"{u}":"{escape_like(val)}"%')
            conds.append(f"({expr} = ?)")
            params.append(val)
    return conds, params


def use_python_path(p: QueryParams) -> bool:
    """分组模式是否涉及维度计算(兼容旧单测约定)。"""
    return bool(p.group_keys() != ("data_dt",) or p.filters)


def _table_for_code(metric_code: str) -> str:
    """解析指标所在的物理结果表(dws.dws_metric_val 或 dws.dws_metric_val_st)。"""
    cm = _catalog_map().get(metric_code)
    if cm and cm.get("val_table") in VAL_TABLES:
        return cm["val_table"]
    with _cache_lock:
        hit = _code_table_cache.get(metric_code)
        if hit in VAL_TABLES:
            return hit
    return VAL_TABLE_MAIN


def _from_source_for_codes(codes: tuple[str, ...]) -> tuple[str, list[Any]]:
    """按所选指标分布返回 FROM 表名或跨表 UNION ALL 子查询(单表零子查询)。"""
    tables: dict[str, list[str]] = {}
    for c in codes:
        tables.setdefault(_table_for_code(c), []).append(c)
    if len(tables) <= 1:
        tbl = next(iter(tables), VAL_TABLE_MAIN)
        return tbl, []
    branches: list[str] = []
    params: list[Any] = []
    for tbl in VAL_TABLES:
        cs = tables.get(tbl)
        if not cs:
            continue
        ph = ", ".join("?" * len(cs))
        branches.append(
            f"SELECT data_dt, metric_code, metric_name, dim, val FROM {tbl} WHERE metric_code IN ({ph})"
        )
        params.extend(cs)
    return "(" + " UNION ALL ".join(branches) + ") _mv", params


def build_sql(p: QueryParams) -> tuple[str, list[Any]]:
    """基础快路径 SQL:data_dt 分组(无筛选)或无筛选明细(支持 dws_metric_val 与 dws_metric_val_st)。"""
    p = p.sanitized()
    from_sql, from_params = _from_source_for_codes(p.codes())
    conds, base_params = _base_conds(p)
    params = from_params + base_params
    where = " AND ".join(conds)
    if p.group:
        sql = (
            f"SELECT data_dt AS d, metric_code AS m, {p.agg}(val) AS v, "
            f"COUNT(*) AS c FROM {from_sql} WHERE {where} "
            f"GROUP BY data_dt, metric_code ORDER BY d LIMIT {GROUP_ROW_LIMIT}"
        )
    else:
        cols = ", ".join(f"`{c}`" for c in DETAIL_COLS_EN)
        sql = (
            f"SELECT {cols} FROM {from_sql} WHERE {where} "
            f"ORDER BY data_dt DESC, val DESC LIMIT {p.limit}"
        )
    return sql, params


def build_pushdown_sql(p: QueryParams) -> tuple[str, list[Any]]:
    """全场景 SQL 下推构造(单维/双维/data_dt×维度/任意动态筛选/明细,兼容主表与司库表)。"""
    p = p.sanitized()
    from_sql, from_params = _from_source_for_codes(p.codes())
    conds, base_params = _base_conds(p)
    f_conds, f_params = _filter_sql_conds(p.filters)
    conds.extend(f_conds)
    params = from_params + base_params + f_params
    where = " AND ".join(conds)
    gkeys = p.group_keys()

    if not gkeys:
        cols = ", ".join(f"`{c}`" for c in DETAIL_COLS_EN)
        sql = (
            f"SELECT {cols} FROM {from_sql} WHERE {where} "
            f"ORDER BY data_dt DESC, val DESC LIMIT {p.limit}"
        )
        return sql, params

    if len(gkeys) == 1:
        expr0 = dim_sql_expr(gkeys[0])
        sql = (
            f"SELECT {expr0} AS d0, metric_code AS m, {p.agg}(val) AS v, "
            f"COUNT(*) AS c FROM {from_sql} WHERE {where} "
            f"GROUP BY d0, metric_code ORDER BY d0 LIMIT {GROUP_ROW_LIMIT}"
        )
        return sql, params

    expr0 = dim_sql_expr(gkeys[0])
    expr1 = dim_sql_expr(gkeys[1])
    sql = (
        f"SELECT {expr0} AS d0, {expr1} AS d1, metric_code AS m, {p.agg}(val) AS v, "
        f"COUNT(*) AS c FROM {from_sql} WHERE {where} "
        f"GROUP BY d0, d1, metric_code ORDER BY d0, d1 LIMIT {GROUP_ROW_LIMIT}"
    )
    return sql, params


def stream_sql(
    p: QueryParams, cols: str = "metric_code, dim, val"
) -> tuple[str, list[Any]]:
    """流式读取 SQL(保留供单测与小表回退使用)。"""
    p = p.sanitized()
    conds, params = _base_conds(p)
    for col in sorted(p.filters):
        v = p.filters[col]
        if not v:
            continue
        if is_like_col(col):
            if len(v) >= 2:
                conds.append("dim LIKE ?")
                params.append(f'%"{col.upper()}":"%{v}%')
        else:
            conds.append("dim LIKE ?")
            params.append(f'%"{col.upper()}":"{v}"%')
    where = " AND ".join(conds)
    return f"SELECT {cols} FROM dws.dws_metric_val WHERE {where}", params


def display_sql(sql: str, params: list[Any]) -> str:
    """把参数回填成可读 SQL(仅展示用,值加引号转义)。"""
    out = sql
    for v in params:
        s = str(v).replace("'", "''")
        out = out.replace("?", f"'{s}'", 1)
    return out


# --------------------------------------------------------------- 应用层解析与纯函数聚合
_TRAILING_COMMA_RE = re.compile(r",\s*}")


def parse_dim(dim_raw: Any) -> dict[str, Any]:
    """dim JSON 容错解析:
    - 修复生产尾逗号如 `{"A":"1",}`
    - 非 JSON 纯文本(如裸客户号)归入 `{"raw_dim": ...}`
    - 键统一小写;丢弃 None、空串与非法键 `null`
    """
    if not dim_raw:
        return {}
    s = str(dim_raw).strip()
    if not s or s == "{}":
        return {}
    if not s.startswith(("{", "[", '"')):
        return {"raw_dim": s}
    try:
        d = json.loads(s)
    except (TypeError, ValueError):
        if s.startswith("{") and s.endswith("}"):
            try:
                d = json.loads(_TRAILING_COMMA_RE.sub("}", s))
            except (TypeError, ValueError):
                return {}
        else:
            return {}
    if not isinstance(d, dict):
        return {}
    out: dict[str, Any] = {}
    for k, v in d.items():
        kl = str(k).strip().lower()
        if not kl or kl == "null" or v is None or v == "":
            continue
        out[kl] = v
    return out


def like_match(value: Any, needle: str) -> bool:
    return needle in str(value if value is not None else "")


def _match_filters(d: dict[str, Any], filters: dict[str, str]) -> bool:
    for col in sorted(filters):
        v = filters[col]
        if not v:
            continue
        force_like = v.startswith("~")
        target = v[1:] if force_like else v
        if force_like or is_like_col(col):
            if not like_match(d.get(col), target):
                return False
        else:
            if d.get(col) != target:
                return False
    return True


def _new_acc() -> list:
    """[sum, rows, val_rows, min, max]"""
    return [Decimal(0), 0, 0, None, None]


def _acc_add(acc: list, val: Any) -> None:
    acc[1] += 1
    if val is None:
        return
    v = val if isinstance(val, Decimal) else Decimal(str(val))
    acc[2] += 1
    acc[0] += v
    if acc[3] is None or v < acc[3]:
        acc[3] = v
    if acc[4] is None or v > acc[4]:
        acc[4] = v


def _acc_value(acc: Optional[list], agg: str) -> Optional[Decimal]:
    if acc is None or agg == "COUNT":
        return Decimal(acc[1]) if acc is not None else None
    if agg == "SUM":
        return acc[0] if acc[2] else None
    if agg == "AVG":
        return acc[0] / acc[2] if acc[2] else None
    if agg == "MIN":
        return acc[3]
    if agg == "MAX":
        return acc[4]
    return None


def _accumulate(
    rows: Iterable[Iterable[Any]],
    codes: tuple[str, ...],
    group_keys: tuple[str, ...],
    filters: dict[str, str],
    cap: int,
) -> tuple[dict[tuple[Any, str], list], bool]:
    codeset = set(codes)
    acc: dict[tuple[Any, str], list] = {}
    acc_get = acc.get
    parse = parse_dim
    single = group_keys[0] if len(group_keys) == 1 else None
    n = 0
    truncated = False
    for code, dim_raw, val in rows:
        n += 1
        if n > cap:
            truncated = True
            break
        if code not in codeset:
            continue
        d = parse(dim_raw)
        if filters and not _match_filters(d, filters):
            continue
        k = d.get(single) if single else tuple(d.get(g) for g in group_keys)
        a = acc_get((k, code))
        if a is None:
            a = acc[(k, code)] = _new_acc()
        _acc_add(a, val)
    return acc, truncated


def _display_key(k: Any) -> Any:
    if isinstance(k, tuple):
        return "|".join("—" if part is None else str(part) for part in k)
    return k


def _finalize(
    acc: dict[tuple[Any, str], list], codes: tuple[str, ...], agg: str
) -> tuple[list, dict[str, list], dict[str, list]]:
    raw_keys = {k for (k, _) in acc}

    def _sortkey(k: Any):
        if isinstance(k, tuple):
            return (1, tuple("" if x is None else str(x) for x in k))
        return (0 if k is not None else -1, "" if k is None else str(k))

    ordered = sorted(raw_keys, key=_sortkey)
    keys = [_display_key(k) for k in ordered]
    series = {c: [_acc_value(acc.get((k, c)), agg) for k in ordered] for c in codes}
    counts = {
        c: [acc[(k, c)][1] if (k, c) in acc else None for k in ordered]
        for c in codes
    }
    return keys, series, counts


def aggregate_rows(
    rows: Iterable[Iterable[Any]],
    codes: tuple[str, ...],
    group_keys: tuple[str, ...],
    filters: dict[str, str],
    agg: str,
    cap: int = STREAM_CAP,
) -> tuple[list, dict[str, list], dict[str, list], bool]:
    acc, truncated = _accumulate(rows, codes, group_keys, filters, cap)
    keys, series, counts = _finalize(acc, codes, agg)
    return keys, series, counts, truncated


def pivot_grouped(
    rows: Iterable[Iterable[Any]], codes: tuple[str, ...]
) -> tuple[list[Any], dict[str, list], dict[str, list]]:
    """单分组键 (d, code, v, c) 行 → (keys, series, counts) 宽表透视(缺失补 None)。"""
    key_order: list[Any] = []
    seen: set[Any] = set()
    cells: dict[str, dict[Any, Any]] = {c: {} for c in codes}
    cnts: dict[str, dict[Any, int]] = {c: {} for c in codes}
    for row in rows:
        d, code, v, c = row
        dk = db.norm_cell(d)
        if dk not in seen:
            seen.add(dk)
            key_order.append(dk)
        if code in cells:
            cells[code][dk] = db.norm_cell(v)
            cnts[code][dk] = int(c or 0)
    series = {c: [cells[c].get(k) for k in key_order] for c in codes}
    counts = {c: [cnts[c].get(k) for k in key_order] for c in codes}
    return key_order, series, counts


def pivot_grouped_2d(
    rows: Iterable[Iterable[Any]], codes: tuple[str, ...]
) -> tuple[list[str], list[list[Any]], dict[str, list], dict[str, list]]:
    """双分组键 (d0, d1, code, v, c) 行 → (keys, key_parts, series, counts)。"""
    key_order: list[tuple[Any, Any]] = []
    seen: set[tuple[Any, Any]] = set()
    cells: dict[str, dict[tuple[Any, Any], Any]] = {c: {} for c in codes}
    cnts: dict[str, dict[tuple[Any, Any], int]] = {c: {} for c in codes}
    for row in rows:
        d0, d1, code, v, c = row
        k0, k1 = db.norm_cell(d0), db.norm_cell(d1)
        pair = (k0, k1)
        if pair not in seen:
            seen.add(pair)
            key_order.append(pair)
        if code in cells:
            cells[code][pair] = db.norm_cell(v)
            cnts[code][pair] = int(c or 0)
    keys = [
        f"{'—' if a is None else a}|{'—' if b is None else b}"
        for a, b in key_order
    ]
    key_parts = [[a, b] for a, b in key_order]
    series = {c: [cells[c].get(k) for k in key_order] for c in codes}
    counts = {c: [cnts[c].get(k) for k in key_order] for c in codes}
    return keys, key_parts, series, counts


def bucket_series(
    keys: list,
    series: dict[str, list],
    counts: dict[str, list],
    agg: str,
    gran: str,
) -> tuple[list, dict[str, list], dict[str, list]]:
    """data_dt 序列按粒度(月/季/年)归并。纯函数。"""
    if gran == "d" or not keys:
        return keys, series, counts
    per: dict[str, dict[str, list]] = {}
    for i, k in enumerate(keys):
        if k is None:
            continue
        bk = bucket_key(k, gran)
        for code, vs in series.items():
            v = vs[i]
            if v is None:
                continue
            vd = Decimal(str(v))
            rows_n = (counts.get(code) or [])[i]
            rows_n = rows_n if rows_n is not None else 1
            w = Decimal(rows_n) if agg == "AVG" else Decimal(1)
            a = per.setdefault(bk, {}).setdefault(
                code, [Decimal(0), Decimal(0), 0, None, None]
            )
            a[0] += vd * w
            a[1] += w
            a[2] += int(rows_n)
            a[3] = vd if a[3] is None else min(a[3], vd)
            a[4] = vd if a[4] is None else max(a[4], vd)
    bkeys = sorted(per)
    out_s: dict[str, list] = {}
    out_c: dict[str, list] = {}
    for code in series:
        s_list: list = []
        c_list: list = []
        for bk in bkeys:
            a = per.get(bk, {}).get(code)
            if a is None:
                s_list.append(None)
                c_list.append(None)
                continue
            c_list.append(a[2])
            if agg == "AVG":
                s_list.append(a[0] / a[1])
            elif agg == "MIN":
                s_list.append(a[3])
            elif agg == "MAX":
                s_list.append(a[4])
            else:
                s_list.append(a[0])
        out_s[code] = s_list
        out_c[code] = c_list
    return bkeys, out_s, out_c


def bucket_series_2d(
    key_parts: list[list[Any]],
    series: dict[str, list],
    counts: dict[str, list],
    agg: str,
    gran: str,
    dt_pos: int = 0,
) -> tuple[list[str], list[list[Any]], dict[str, list], dict[str, list]]:
    """二维分组中含 data_dt 时按粒度归并(如 月 × 贷款业务分类)。"""
    if gran == "d" or not key_parts:
        keys = [
            f"{'—' if a is None else a}|{'—' if b is None else b}"
            for a, b in key_parts
        ]
        return keys, key_parts, series, counts
    per: dict[tuple[Any, Any], dict[str, list]] = {}
    for i, parts in enumerate(key_parts):
        dt_val = parts[dt_pos]
        if dt_val is None:
            continue
        bk = bucket_key(dt_val, gran)
        new_pair = (bk, parts[1]) if dt_pos == 0 else (parts[0], bk)
        for code, vs in series.items():
            v = vs[i]
            if v is None:
                continue
            vd = Decimal(str(v))
            rows_n = (counts.get(code) or [])[i]
            rows_n = rows_n if rows_n is not None else 1
            w = Decimal(rows_n) if agg == "AVG" else Decimal(1)
            a = per.setdefault(new_pair, {}).setdefault(
                code, [Decimal(0), Decimal(0), 0, None, None]
            )
            a[0] += vd * w
            a[1] += w
            a[2] += int(rows_n)
            a[3] = vd if a[3] is None else min(a[3], vd)
            a[4] = vd if a[4] is None else max(a[4], vd)
    ordered = sorted(
        per.keys(),
        key=lambda p: ("" if p[0] is None else str(p[0]), "" if p[1] is None else str(p[1])),
    )
    keys = [
        f"{'—' if a is None else a}|{'—' if b is None else b}"
        for a, b in ordered
    ]
    out_parts = [[a, b] for a, b in ordered]
    out_s: dict[str, list] = {}
    out_c: dict[str, list] = {}
    for code in series:
        s_list: list = []
        c_list: list = []
        for pair in ordered:
            a = per.get(pair, {}).get(code)
            if a is None:
                s_list.append(None)
                c_list.append(None)
                continue
            c_list.append(a[2])
            if agg == "AVG":
                s_list.append(a[0] / a[1])
            elif agg == "MIN":
                s_list.append(a[3])
            elif agg == "MAX":
                s_list.append(a[4])
            else:
                s_list.append(a[0])
        out_s[code] = s_list
        out_c[code] = c_list
    return keys, out_parts, out_s, out_c


# --------------------------------------------------------------- 缓存与目录/画像/码值
_cache_lock = threading.Lock()
_result_cache: dict[tuple, dict[str, Any]] = {}
_result_order: list[tuple] = []
_RESULT_CACHE_MAX = 200

_catalog_cache: tuple[float, list[dict[str, Any]]] | None = None
_CATALOG_TTL = 300.0

_profile_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_PROFILE_TTL = 600.0

_dict_label_cache: dict[str, dict[str, str]] = {}
_code_dict_table: Optional[str] = None  # None=未探测, ""=不存在, 表名=可用
_code_table_cache: dict[str, str] = {}

# 保留 _metric_cache 结构兼容测试与 health 统计
_metric_cache: dict[str, dict[str, Any]] = {}
CUBE_VALUE_CAP = 5000
PAIR_COMBO_CAP = 50000


def clear_caches() -> None:
    """切换数据源或手动刷新时清空所有缓存。"""
    global _catalog_cache, _code_dict_table
    with _cache_lock:
        _result_cache.clear()
        _result_order.clear()
        _catalog_cache = None
        _profile_cache.clear()
        _dict_label_cache.clear()
        _metric_cache.clear()
        _code_table_cache.clear()
        _code_dict_table = None


def _fallback_category(metric_code: str) -> tuple[str, str]:
    prefix = "-".join(str(metric_code).upper().split("-")[:2])
    return _CODE_PREFIX_CAT.get(prefix, ("其他指标", "通用"))


# 主表 dws.dws_metric_val 驱动,可选 LEFT JOIN 去重后的 dws_metric_info
CATALOG_VAL_INFO_SQL = """
SELECT v.metric_code,
       COALESCE(NULLIF(i.metric_name, ''), NULLIF(v.metric_name, ''), v.metric_code) AS metric_name,
       COALESCE(i.lvl1_type, '') AS lvl1_type,
       COALESCE(i.lvl2_type, '') AS lvl2_type,
       COALESCE(i.lvl3_type, '') AS lvl3_type,
       COALESCE(i.metric_unit, '') AS metric_unit,
       COALESCE(i.metric_freq, '') AS metric_freq,
       COALESCE(i.metric_type, '') AS metric_type,
       COALESCE(i.metric_desc, '') AS metric_desc,
       COALESCE(i.metric_exp, '') AS metric_exp,
       COALESCE(i.source_table, '') AS source_table,
       COALESCE(i.valid_dim, '') AS valid_dim,
       v.cnt, v.min_dt, v.max_dt
FROM (
    SELECT metric_code, MAX(metric_name) AS metric_name,
           COUNT(*) AS cnt, MIN(data_dt) AS min_dt, MAX(data_dt) AS max_dt
    FROM dws.dws_metric_val
    GROUP BY metric_code
) v
LEFT JOIN (
    SELECT metric_code,
           MAX(metric_name) AS metric_name,
           MAX(lvl1_type) AS lvl1_type,
           MAX(lvl2_type) AS lvl2_type,
           MAX(lvl3_type) AS lvl3_type,
           MAX(metric_unit) AS metric_unit,
           MAX(metric_freq) AS metric_freq,
           MAX(metric_type) AS metric_type,
           MAX(metric_desc) AS metric_desc,
           MAX(metric_exp) AS metric_exp,
           MAX(source_table) AS source_table,
           MAX(valid_dim) AS valid_dim
    FROM dws.dws_metric_info
    WHERE COALESCE(is_del, '') != '1'
    GROUP BY metric_code
) i ON v.metric_code = i.metric_code
ORDER BY lvl1_type, lvl2_type, v.metric_code
"""

CATALOG_VAL_ONLY_SQL = """
SELECT metric_code,
       COALESCE(NULLIF(MAX(metric_name), ''), metric_code) AS metric_name,
       '' AS lvl1_type, '' AS lvl2_type, '' AS lvl3_type,
       '' AS metric_unit, '' AS metric_freq, '' AS metric_type,
       '' AS metric_desc, '' AS metric_exp, '' AS source_table, '' AS valid_dim,
       COUNT(*) AS cnt, MIN(data_dt) AS min_dt, MAX(data_dt) AS max_dt
FROM dws.dws_metric_val
GROUP BY metric_code
ORDER BY metric_code
"""

CATALOG_COLS = [
    "metric_code", "metric_name", "lvl1_type", "lvl2_type", "lvl3_type",
    "metric_unit", "metric_freq", "metric_type", "metric_desc",
    "metric_exp", "source_table", "valid_dim",
    "cnt", "min_dt", "max_dt",
]


def _normalize_catalog_rows(rows: list[tuple]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in rows:
        item = dict(zip(CATALOG_COLS, [db.norm_cell(v) for v in r]))
        item["cnt"] = int(item.get("cnt") or 0)
        if not item.get("lvl1_type"):
            l1, l2 = _fallback_category(item["metric_code"])
            item["lvl1_type"] = l1
            if not item.get("lvl2_type"):
                item["lvl2_type"] = l2
        out.append(item)
    out.sort(key=lambda x: (x["lvl1_type"] or "", x["lvl2_type"] or "", x["metric_code"]))
    return out


def _catalog_sql_for_table(table_name: str, with_info: bool = True) -> str:
    if with_info:
        return CATALOG_VAL_INFO_SQL.replace("FROM dws.dws_metric_val\n", f"FROM {table_name}\n")
    return CATALOG_VAL_ONLY_SQL.replace("FROM dws.dws_metric_val\n", f"FROM {table_name}\n")


def _fetch_retired_codes() -> set[str]:
    try:
        rows = db.fetch_all("SELECT metric_code FROM dws.dws_metric_info WHERE COALESCE(is_del, '') = '1'")
        return {str(r[0]).strip() for r in rows if r and r[0]}
    except Exception:
        return set()


def catalog(refresh: bool = False) -> list[dict[str, Any]]:
    """以 dws.dws_metric_val + dws.dws_metric_val_st 双结果表拉取现行有效指标目录(带 5 分钟缓存)。"""
    global _catalog_cache
    now = time.time()
    if not refresh:
        with _cache_lock:
            if _catalog_cache and (now - _catalog_cache[0]) < _CATALOG_TTL:
                return _catalog_cache[1]

    merged: dict[str, dict[str, Any]] = {}
    for tbl in VAL_TABLES:
        rows: list[tuple] = []
        try:
            rows = db.fetch_all(_catalog_sql_for_table(tbl, with_info=True))
        except Exception as exc:
            try:
                rows = db.fetch_all(_catalog_sql_for_table(tbl, with_info=False))
            except Exception as exc2:
                if tbl == VAL_TABLE_MAIN:
                    raise exc2 from exc
                logger.debug("%s 目录扫描跳过: %s", tbl, exc2)
                continue
        for item in _normalize_catalog_rows(rows):
            item["val_table"] = tbl
            code = item["metric_code"]
            if code not in merged:
                merged[code] = item

    retired = _fetch_retired_codes()
    items = [it for code, it in merged.items() if code not in retired]
    items.sort(key=lambda x: (x["lvl1_type"] or "", x["lvl2_type"] or "", x["metric_code"]))
    with _cache_lock:
        _catalog_cache = (now, items)
        for it in items:
            _code_table_cache[it["metric_code"]] = it.get("val_table") or VAL_TABLE_MAIN
    return items


def _catalog_map() -> dict[str, dict[str, Any]]:
    with _cache_lock:
        items = _catalog_cache[1] if _catalog_cache else None
    if items is None:
        return {}
    return {it["metric_code"]: it for it in items}


def metric_info(codes: tuple[str, ...]) -> list[dict[str, Any]]:
    """选中指标的名称/单位(优先命中目录缓存,缺失再回查主表与司库表)。"""
    cmap = _catalog_map()
    missing = [c for c in codes if c not in cmap]
    fetched: dict[str, tuple[str, str]] = {}
    if missing:
        rem = list(missing)
        for tbl in VAL_TABLES:
            if not rem:
                break
            ph = ", ".join("?" * len(rem))
            try:
                rows = db.fetch_all(
                    f"SELECT v.metric_code, COALESCE(NULLIF(MAX(i.metric_name),''), MAX(v.metric_name)) AS nm, "
                    f"COALESCE(MAX(i.metric_unit), '') AS u "
                    f"FROM {tbl} v "
                    f"LEFT JOIN dws.dws_metric_info i ON v.metric_code = i.metric_code "
                    f"WHERE v.metric_code IN ({ph}) GROUP BY v.metric_code",
                    rem,
                )
            except Exception:
                try:
                    rows = db.fetch_all(
                        f"SELECT metric_code, MAX(metric_name), '' FROM {tbl} "
                        f"WHERE metric_code IN ({ph}) GROUP BY metric_code",
                        rem,
                    )
                except Exception:
                    continue
            for r in rows:
                code = str(r[0])
                fetched[code] = (str(r[1] or ""), str(r[2] or ""))
                with _cache_lock:
                    _code_table_cache[code] = tbl
            rem = [c for c in rem if c not in fetched]
    out = []
    for c in codes:
        if c in cmap:
            it = cmap[c]
            out.append({"code": c, "name": it.get("metric_name") or c, "unit": it.get("metric_unit") or ""})
        else:
            nm, u = fetched.get(c, (c, ""))
            out.append({"code": c, "name": nm or c, "unit": u or ""})
    return out


def profile(metric_code: str) -> dict[str, Any]:
    """轻量指标画像:采样最新日期(≤3000 行)快速发现全部真实 dim 维度键与基数(兼容主表与司库表)。"""
    now = time.time()
    with _cache_lock:
        cached = _profile_cache.get(metric_code)
        if cached and (now - cached[0]) < _PROFILE_TTL:
            return cached[1]

    cm = _catalog_map().get(metric_code)
    val_table = cm.get("val_table") if (cm and cm.get("val_table") in VAL_TABLES) else None
    if cm:
        cnt = int(cm["cnt"])
        min_dt = cm["min_dt"]
        max_dt = cm["max_dt"]
        val_table = val_table or VAL_TABLE_MAIN
    else:
        cnt, min_dt, max_dt, val_table = 0, None, None, VAL_TABLE_MAIN
        for tbl in VAL_TABLES:
            try:
                rows = db.fetch_all(
                    f"SELECT COUNT(*) cnt, MIN(data_dt) min_dt, MAX(data_dt) max_dt "
                    f"FROM {tbl} WHERE metric_code = ?",
                    (metric_code,),
                )
            except Exception:
                continue
            r = rows[0] if rows else (0, None, None)
            c_n = int(r[0] or 0)
            if c_n > 0:
                cnt = c_n
                min_dt = db.norm_cell(r[1])
                max_dt = db.norm_cell(r[2])
                val_table = tbl
                with _cache_lock:
                    _code_table_cache[metric_code] = tbl
                break

    dim_rows: list[tuple] = []
    if cnt > 0 and max_dt:
        dim_rows = db.fetch_all(
            f"SELECT dim FROM {val_table} "
            f"WHERE metric_code = ? AND data_dt = ? LIMIT 3000",
            (metric_code, max_dt),
        )
    # 若最新日全为空维度,补充抽样非空 dim 行
    if cnt > 0 and not any(r[0] and str(r[0]).strip() not in ("", "{}") for r in dim_rows):
        dim_rows = db.fetch_all(
            f"SELECT dim FROM {val_table} "
            f"WHERE metric_code = ? AND dim IS NOT NULL AND dim != '' AND dim != '{{}}' LIMIT 500",
            (metric_code,),
        )

    counts: dict[str, int] = {}
    distinct_vals: dict[str, set[str]] = {}
    for (raw,) in dim_rows:
        d = parse_dim(raw)
        for k, v in d.items():
            if not is_valid_dim_key(k):
                continue
            counts[k] = counts.get(k, 0) + 1
            sv = distinct_vals.setdefault(k, set())
            if len(sv) <= 200:
                sv.add(str(v))

    dim_meta: dict[str, dict[str, Any]] = {}
    for k, c in sorted(counts.items(), key=lambda kv: dim_sort_key(kv[0], kv[1])):
        dset = distinct_vals.get(k, set())
        dlen = len(dset)
        mode = "like" if (is_like_col(k) or dlen > 150) else "eq"
        dim_meta[k] = {
            "key": k,
            "label": dim_label(k),
            "count": c,
            "distinct": dlen,
            "mode": mode,
        }

    result = {
        "metric_code": metric_code,
        "val_table": val_table,
        "cnt": cnt,
        "min_dt": min_dt,
        "max_dt": max_dt,
        "sample_rows": len(dim_rows),
        "dims": counts,
        "dim_meta": dim_meta,
    }
    with _cache_lock:
        _profile_cache[metric_code] = (now, result)
    return result


def _detect_code_dict_table() -> str:
    """探测生产/本地码值字典表:优先 dim.v_dw_code_dict,回退 dim.dw_code_dict。"""
    global _code_dict_table
    with _cache_lock:
        if _code_dict_table is not None:
            return _code_dict_table
    for tbl in ("dim.v_dw_code_dict", "dim.dw_code_dict"):
        try:
            db.fetch_all(f"SELECT dw_code FROM {tbl} LIMIT 1")
            with _cache_lock:
                _code_dict_table = tbl
            return tbl
        except Exception:
            continue
    with _cache_lock:
        _code_dict_table = ""
    return ""


def _lookup_dict_labels(col: str) -> dict[str, str]:
    cu = col.upper()
    with _cache_lock:
        if cu in _dict_label_cache:
            return _dict_label_cache[cu]
    tbl = _detect_code_dict_table()
    if not tbl:
        return {}
    try:
        rows = db.fetch_all(
            f"SELECT dw_code, dw_comment FROM {tbl} WHERE UPPER(dw_column) = ? ORDER BY dw_code",
            (cu,),
        )
        names = {str(db.norm_cell(a)): str(db.norm_cell(b)) for a, b in rows if a is not None and b}
    except Exception as exc:
        logger.debug("码值字典查询跳过(%s): %s", cu, exc)
        names = {}
    with _cache_lock:
        _dict_label_cache[cu] = names
    return names


def dimdict(col: str, metric_codes: Any = ()) -> list[dict[str, Any]]:
    """维度取值下拉:通过 SQL 下推从指标实际结果表(主表/司库表)提取实际值并配码值释义。"""
    cl = col.strip().lower()
    if not is_valid_dim_key(cl):
        raise ValueError(f"不支持的维度列: {col}")
    codes = norm_codes(metric_codes)
    if not codes:
        return []

    # 针对千万行大指标,只扫最近 90 天快照以保证毫秒~秒级响应
    cmap = _catalog_map()
    total_rows = sum(int((cmap.get(c) or {}).get("cnt") or 0) for c in codes)
    max_dts = [str((cmap.get(c) or {}).get("max_dt") or "") for c in codes if (cmap.get(c) or {}).get("max_dt")]
    recent_dt: Optional[str] = None
    if total_rows > 500_000 and max_dts:
        hi = max(max_dts)
        try:
            recent_dt = (date.fromisoformat(hi[:10]) - timedelta(days=90)).isoformat()
        except ValueError:
            recent_dt = None

    expr = dim_sql_expr(cl)
    from_sql, from_params = _from_source_for_codes(codes)
    ph = ", ".join("?" * len(codes))
    conds = [f"metric_code IN ({ph})"]
    params: list[Any] = from_params + list(codes)
    if recent_dt:
        conds.append("data_dt >= ?")
        params.append(recent_dt)
    if cl != "raw_dim":
        conds.append("dim LIKE ?")
        params.append(f'%"{cl.upper()}":"%')
    where = " AND ".join(conds)
    sql = (
        f"SELECT DISTINCT {expr} AS v FROM {from_sql} "
        f"WHERE {where} LIMIT 250"
    )
    rows = db.fetch_all(sql, params)
    vals = sorted({str(db.norm_cell(r[0])) for r in rows if r and r[0] not in (None, "")})
    names = _lookup_dict_labels(cl)
    return [{"code": v, "name": names.get(v)} for v in vals[:200]]


# --------------------------------------------------------------- 主查询执行
def _cache_key(p: QueryParams) -> tuple:
    return (
        p.codes(),
        p.start_dt,
        p.end_dt,
        p.group,
        p.agg,
        p.limit,
        p.gran,
        tuple(sorted(p.filters.items())),
    )


def run_query(p: QueryParams) -> dict[str, Any]:
    p = p.sanitized()
    key = _cache_key(p)
    with _cache_lock:
        hit = _result_cache.get(key)
    if hit is not None:
        return hit
    out = _run_query_uncached(p)
    with _cache_lock:
        if key not in _result_cache:
            _result_cache[key] = out
            _result_order.append(key)
            while len(_result_order) > _RESULT_CACHE_MAX:
                _result_cache.pop(_result_order.pop(0), None)
    return out


def _run_query_uncached(p: QueryParams) -> dict[str, Any]:
    codes = p.codes()
    metrics = metric_info(codes)
    t0 = time.time()
    gkeys = p.group_keys()

    # 1. 明细模式(无分组,直接下推筛选与 LIMIT)
    if not gkeys:
        sql, params = build_pushdown_sql(p)
        raw = db.fetch_all(sql, params)
        rows = [[db.norm_cell(v) for v in r] for r in raw]
        return {
            "mode": "detail",
            "metrics": metrics,
            "columns": list(DETAIL_COLS_EN),
            "rows": rows,
            "sql": display_sql(sql, params),
            "elapsed_ms": int((time.time() - t0) * 1000),
            "truncated": len(rows) >= p.limit,
        }

    # 2. 分组聚合模式(全路径 SQL 下推至 GBase 8a)
    sql, params = build_pushdown_sql(p)
    raw = db.fetch_all(sql, params)
    truncated = len(raw) >= GROUP_ROW_LIMIT
    glabel = group_label(gkeys)

    if len(gkeys) == 1:
        keys, series, counts = pivot_grouped(raw, codes)
        if gkeys == ("data_dt",) and p.gran != "d":
            keys, series, counts = bucket_series(keys, series, counts, p.agg, p.gran)
        return {
            "mode": "group",
            "group": gkeys[0],
            "group_keys": list(gkeys),
            "group_label": glabel,
            "agg": p.agg,
            "gran": p.gran,
            "metrics": metrics,
            "keys": [db.norm_cell(k) for k in keys],
            "series": {c: [db.norm_cell(v) for v in vs] for c, vs in series.items()},
            "counts": counts,
            "sql": display_sql(sql, params),
            "elapsed_ms": int((time.time() - t0) * 1000),
            "truncated": truncated,
        }

    # 双维组合(支持 维度A×维度B 与 data_dt×维度)
    keys, key_parts, series, counts = pivot_grouped_2d(raw, codes)
    if "data_dt" in gkeys and p.gran != "d":
        dt_pos = gkeys.index("data_dt")
        keys, key_parts, series, counts = bucket_series_2d(
            key_parts, series, counts, p.agg, p.gran, dt_pos=dt_pos
        )
    return {
        "mode": "group",
        "group": ",".join(gkeys),
        "group_keys": list(gkeys),
        "group_label": glabel,
        "agg": p.agg,
        "gran": p.gran,
        "metrics": metrics,
        "keys": [db.norm_cell(k) for k in keys],
        "key_parts": [[db.norm_cell(x) for x in pair] for pair in key_parts],
        "series": {c: [db.norm_cell(v) for v in vs] for c, vs in series.items()},
        "counts": counts,
        "sql": display_sql(sql, params),
        "elapsed_ms": int((time.time() - t0) * 1000),
        "truncated": truncated,
    }


# --------------------------------------------------------------- 保留纯函数立方(供单测兼容)
def _merge_acc(a: Optional[list], b: list) -> list:
    if a is None:
        return list(b)
    return [
        a[0] + b[0],
        a[1] + b[1],
        a[2] + b[2],
        b[3] if a[3] is None else (a[3] if b[3] is None else min(a[3], b[3])),
        b[4] if a[4] is None else (a[4] if b[4] is None else max(a[4], b[4])),
    ]


def _prune_empty_keys(
    keys: list, series: dict[str, list], counts: dict[str, list]
) -> tuple[list, dict[str, list], dict[str, list]]:
    keep = [i for i in range(len(keys)) if any(vs[i] is not None for vs in series.values())]
    if len(keep) == len(keys):
        return keys, series, counts
    return (
        [keys[i] for i in keep],
        {c: [vs[i] for i in keep] for c, vs in series.items()},
        {c: [vs[i] for i in keep] for c, vs in counts.items()},
    )


def cube_group(
    caches: list[Optional[dict]],
    codes: tuple[str, ...],
    dim_key: str,
    start_dt: Optional[str],
    end_dt: Optional[str],
    agg: str,
) -> Optional[tuple[list, dict[str, list], dict[str, list]]]:
    key_sets: list = []
    per_code_cube: list[dict] = []
    for c in caches:
        if c is None:
            return None
        if dim_key not in (c.get("counts") or {}):
            key_sets.append(set())
            per_code_cube.append({})
            continue
        if dim_key not in c.get("cube", {}):
            return None
        key_sets.append(c["cube"][dim_key].keys())
        per_code_cube.append(c["cube"][dim_key])
    keys = sorted(set().union(*key_sets)) if key_sets else []
    series: dict[str, list] = {}
    counts: dict[str, list] = {}
    for i, code in enumerate(codes):
        vc = per_code_cube[i]
        s_list: list = []
        c_list: list = []
        for k in keys:
            acc = None
            for d, a in vc.get(k, {}).items():
                if start_dt and d < start_dt:
                    continue
                if end_dt and d > end_dt:
                    continue
                acc = _merge_acc(acc, a)
            s_list.append(_acc_value(acc, agg))
            c_list.append(acc[1] if acc is not None else None)
        series[code] = s_list
        counts[code] = c_list
    return _prune_empty_keys(keys, series, counts)


def cube2_group(
    caches: list[Optional[dict]],
    codes: tuple[str, ...],
    filter_key: str,
    filter_val: str,
    group_key: str,
    start_dt: Optional[str],
    end_dt: Optional[str],
    agg: str,
) -> Optional[tuple[list, dict[str, list], dict[str, list]]]:
    per_code: list[dict[str, dict[str, list]]] = []
    key_sets: list = []
    for c in caches:
        if c is None:
            return None
        counts = c.get("counts") or {}
        if filter_key not in counts or group_key not in counts:
            per_code.append({})
            key_sets.append(set())
            continue
        if filter_key == group_key:
            sub = (c.get("cube", {}).get(group_key) or {}).get(filter_val, {})
            per_code.append({filter_val: sub} if sub else {})
            key_sets.append({filter_val} if sub else set())
            continue
        pair = tuple(sorted((filter_key, group_key)))
        pmap = (c.get("cube2") or {}).get(pair)
        if pmap is None:
            return None
        fpos = 0 if pair[0] == filter_key else 1
        view: dict[str, dict[str, list]] = {}
        for combo, dates in pmap.items():
            if combo[fpos] != filter_val:
                continue
            gval = combo[1 - fpos]
            gacc = view.setdefault(gval, {})
            for d, a in dates.items():
                if start_dt and d < start_dt:
                    continue
                if end_dt and d > end_dt:
                    continue
                gacc[d] = _merge_acc(gacc.get(d), a)
        per_code.append(view)
        key_sets.append(set(view.keys()))
    keys = sorted(set().union(*key_sets)) if key_sets else []
    series: dict[str, list] = {}
    counts: dict[str, list] = {}
    for i, code in enumerate(codes):
        view = per_code[i]
        s_list: list = []
        c_list: list = []
        for k in keys:
            total: Optional[list] = None
            for a in view.get(k, {}).values():
                total = _merge_acc(total, a)
            s_list.append(_acc_value(total, agg))
            c_list.append(total[1] if total is not None else None)
        series[code] = s_list
        counts[code] = c_list
    return _prune_empty_keys(keys, series, counts)


def cube_joint(
    caches: list[Optional[dict]],
    codes: tuple[str, ...],
    gkeys: tuple[str, str],
    start_dt: Optional[str],
    end_dt: Optional[str],
    agg: str,
) -> Optional[tuple[list, dict[str, list], dict[str, list]]]:
    per_code: list[dict[str, dict[str, list]]] = []
    key_sets: list = []
    for c in caches:
        if c is None:
            return None
        counts = c.get("counts") or {}
        if any(k not in counts for k in gkeys):
            per_code.append({})
            key_sets.append(set())
            continue
        pair_sorted = tuple(sorted(gkeys))
        pmap = (c.get("cube2") or {}).get(pair_sorted)
        if pmap is None:
            return None
        fpos = 0 if pair_sorted[0] == gkeys[0] else 1
        view: dict[str, dict[str, list]] = {}
        for combo, dates in pmap.items():
            disp = f"{combo[fpos]}|{combo[1 - fpos]}"
            gacc = view.setdefault(disp, {})
            for d, a in dates.items():
                if start_dt and d < start_dt:
                    continue
                if end_dt and d > end_dt:
                    continue
                gacc[d] = _merge_acc(gacc.get(d), a)
        per_code.append(view)
        key_sets.append(set(view.keys()))
    keys = sorted(set().union(*key_sets)) if key_sets else []
    series: dict[str, list] = {}
    counts_out: dict[str, list] = {}
    for i, code in enumerate(codes):
        view = per_code[i]
        s_list: list = []
        c_list: list = []
        for k in keys:
            total: Optional[list] = None
            for a in view.get(k, {}).values():
                total = _merge_acc(total, a)
            s_list.append(_acc_value(total, agg))
            c_list.append(total[1] if total is not None else None)
        series[code] = s_list
        counts_out[code] = c_list
    return _prune_empty_keys(keys, series, counts_out)


def cube_dt_filter(
    caches: list[Optional[dict]],
    codes: tuple[str, ...],
    eqf: dict[str, str],
    start_dt: Optional[str],
    end_dt: Optional[str],
    agg: str,
) -> Optional[tuple[list, dict[str, list], dict[str, list]]]:
    fks = sorted(eqf)
    per_code: list[dict[str, list]] = []
    for c in caches:
        if c is None:
            return None
        counts = c.get("counts") or {}
        sub: dict[str, list] = {}
        if len(fks) == 1:
            fk = fks[0]
            if fk in counts:
                if fk not in c.get("cube", {}):
                    return None
                sub = (c["cube"].get(fk) or {}).get(eqf[fk]) or {}
        else:
            fk1, fk2 = fks
            if fk1 in counts and fk2 in counts:
                pmap = (c.get("cube2") or {}).get((fk1, fk2))
                if pmap is None:
                    return None
                sub = pmap.get((eqf[fk1], eqf[fk2])) or {}
        per_code.append(sub)
    date_sets = [set(sub) for sub in per_code]
    all_dates = sorted(
        d
        for d in set().union(*date_sets)
        if (not start_dt or d >= start_dt) and (not end_dt or d <= end_dt)
    )
    series: dict[str, list] = {}
    counts_out: dict[str, list] = {}
    for i, code in enumerate(codes):
        sub = per_code[i]
        s_list = [_acc_value(sub.get(d), agg) for d in all_dates]
        c_list = [sub[d][1] if d in sub else None for d in all_dates]
        series[code] = s_list
        counts_out[code] = c_list
    return _prune_empty_keys(all_dates, series, counts_out)
