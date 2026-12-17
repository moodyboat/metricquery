# -*- coding: utf-8 -*-
"""数据治理动态配置库与自动采集重算引擎 (SQLite + 生产 GBase 8a 只读采集)。

设计形态:
1. 本地治理库 `data/governance.db` (SQLite WAL 模式, 升级保留不覆盖):
   - 存放可在线维护的治理配置(表业务标注、数据元标准、值域/码值、落标映射、口径规则、本体、人工/SQL血缘)
   - 存放每次从数据库实时重跑的元数据采集快照、元数据变更审计日志与同步任务流水
2. 首次启动自动导入 `metricquery/data/*.json` 作为初始化种子(仅在空库时执行一次);
   此后全部统计数字、注释率、落标率、血缘度数均由实时 SQL 动态计算,零硬编码。
3. 支持一键或定时重跑:
   - `sync_metadata()`: 实时扫描 GBase 8a `information_schema.tables/columns`, 记录表/列增删改变更日志
   - `sync_standards()`: 实时同步 GBase `dim.dim_dw_standard_code / dim_code_ods2dw / dim_dwd_standard_map`,
     并基于当前物理字段自动重算每张表落标数与覆盖率
   - `sync_lineage()`: 实时从 `dws.dws_metric_info`、`dim.dim_code_ods2dw` 与 BI 视图 SQL 自动重算血缘
     (同时完整保留用户手工登记的 `manual` 血缘与已有开发血缘)
4. 严守只读红线: 绝不写生产 GBase 库; 所有配置维护仅写入本地 `data/governance.db`。
"""
from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from . import app_config, db

logger = logging.getLogger(__name__)

DATA_DIR = Path(__file__).resolve().parent / "data"
ALLOWED_LIVE_SCHEMAS = (
    "stg", "ods", "dwd", "dws", "dim", "ads", "rs_dwd", "rs_app", "rec", "mig",
)
CORE_COL_SCHEMAS = ("dwd", "dws", "dim", "ads", "rs_dwd", "rs_app", "rec")

_init_lock = threading.RLock()
_sync_lock = threading.Lock()
_initialized_path: Optional[str] = None

_SQL_TBL_RE = re.compile(
    r"\b(?:from|join)\s+(?:[`\"]?vc(?:name)?[0-9]+[`\"]?\.)?[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?\.[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?",
    re.I,
)
_SQL_TGT_RE = re.compile(
    r"\b(?:insert\s+(?:overwrite\s+)?(?:into\s+)?(?:table\s+)?|create\s+(?:or\s+replace\s+)?(?:table|view)\s+(?:if\s+not\s+exists\s+)?|merge\s+into\s+)"
    r"[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?\.[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?",
    re.I,
)
_SQL_ANY_REF_RE = re.compile(
    r"\b(stg|ods|dwd|dim|dws|ads|rec|rs_dwd|rs_app|mig|gbase_ai|gbase_report)\.[`\"]?([a-zA-Z_][a-zA-Z0-9_]*)[`\"]?\b",
    re.I,
)
_KNOWN_SCHEMAS = frozenset(ALLOWED_LIVE_SCHEMAS) | frozenset({"jg_dm"})
_ALIAS_SCHEMAS = frozenset({"gbase_ai", "gbase_report"})
_PREFIX_TO_SCHEMA = (
    ("rs_dwd_", "rs_dwd"),
    ("rs_app_", "rs_app"),
    ("stg_", "stg"),
    ("ods_", "ods"),
    ("dwd_", "dwd"),
    ("dim_", "dim"),
    ("dws_", "dws"),
    ("ads_", "ads"),
    ("rec_", "rec"),
    ("mig_", "mig"),
)
METRIC_CODE_RE = re.compile(r"\b((?:FC|ST)[-_][A-Z]{2,5}[-_]\d{2}[-_]\d{4}[-_][A-Z0-9]+)\b", re.I)
_JQR_CODE_RE = re.compile(r"\bmetric_code\s*(?:=\s*'(\d{8,12})'|in\s*\(([^)]{1,400})\))", re.I)
_METRIC_NAME_EQ_RE = re.compile(r"\bmetric_name\s*=\s*'([^']{2,60})'", re.I)
_METRIC_NAME_IN_RE = re.compile(r"\bmetric_name\s+in\s*\(([^)]{1,600})\)", re.I)
_METRIC_HUB_PATTERNS = ("dws_metric_val", "dws_zwfxjc_metric_val", "ods_jqr_metric_val")
_METRIC_DOMAIN_BY_SEG = {
    "CRD": "信贷业务",
    "DEP": "存款与账户",
    "AST": "资金与投资",
    "RSK": "风险合规",
    "OPR": "经营管理",
    "OPM": "运营监测",
    "FXS": "外汇与跨境",
    "FNS": "财务总账",
    "ACS": "司库账户结算",
    "DPT": "司库债务融资",
    "BIL": "司库票据",
    "MKT": "金融市场",
    "PBK": "同业对标",
    "INS": "司库保险",
    "FIN": "融资业务",
    "JQR": "久其财报指标",
}

LAYER_DEFS = [
    {"id": "stg", "name": "贴源暂存层 (STG)", "short": "STG", "rank": 0, "desc": "源系统原始文件与抽取落地缓冲层"},
    {"id": "ods", "name": "贴源明细层 (ODS)", "short": "ODS", "rank": 1, "desc": "按源系统贴源存储的原始明细数据"},
    {"id": "dim", "name": "公共维度层 (DIM)", "short": "DIM", "rank": 2, "desc": "标准码表、机构层级树、客户树与映射维表"},
    {"id": "rec", "name": "补录台账层 (REC)", "short": "REC", "rank": 2, "desc": "手工补录、高风险名单、启信宝名单与业务台账"},
    {"id": "dwd", "name": "明细事实层 (DWD)", "short": "DWD", "rank": 2, "desc": "清洗标准化后的主题级明细事实与协议状态层"},
    {"id": "rs_dwd", "name": "监管明细层 (RS_DWD)", "short": "RS_DWD", "rank": 3, "desc": "面向风险与监管报送专题加工的明细宽表"},
    {"id": "dws", "name": "轻汇指标层 (DWS)", "short": "DWS", "rank": 3, "desc": "统一轻汇指标库与财务汇总层"},
    {"id": "ads", "name": "应用集市层 (ADS)", "short": "ADS", "rank": 4, "desc": "面向业务部门台账、预算执行、风险预警的集市表"},
    {"id": "rs_app", "name": "风险监管应用层 (RS_APP)", "short": "RS_APP", "rank": 4, "desc": "1104/风险穿透/对手方授信/资产减值等应用表"},
    {"id": "mig", "name": "司库迁移层 (MIG)", "short": "MIG", "rank": 4, "desc": "司库风控与财务分析模型迁移层"},
    {"id": "jg_dm", "name": "监管报送集市 (DM_)", "short": "监管DM", "rank": 5, "desc": "监管集市报送目标层与历史分年表"},
]
LAYER_RANK_MAP = {x["id"]: x["rank"] for x in LAYER_DEFS}
LAYER_SHORT_MAP = {x["id"]: x["short"] for x in LAYER_DEFS}

# v4.0 血缘全链路分层排序（7 大核心层：ODS -> REC -> DIM -> DWD -> DWS[汇总/指标/指标表] -> ADS -> BI数据集）
CORE_LINEAGE_TABLE_LAYERS = ("ods", "rec", "dim", "dwd", "dws", "ads", "bi")
CORE_LINEAGE_ALL_LAYERS = ("ods", "rec", "dim", "dwd", "dws", "metric", "ads", "bi")
DWS_METRIC_HUB_TABLES = frozenset({"dws.dws_metric_val", "dws.dws_metric_val_st"})
DWS_SUMMARY_TABLES = frozenset({"dws.dws_bal_fetch", "dws.dws_pl_fetch"})
DROPPED_LINEAGE_TABLES = frozenset({
    "dws.dws_metric_val_cx",
    "dws.dws_metric_val_zpx",
    "dws.dws_zwfxjc_metric_val_st",
    "dws.dws_metric_val_20260929",
})
LINEAGE_LAYER_RANK_MAP = {
    "gbase_report": 0,
    "stg": 0,
    "bl": 0,
    "ods": 1,
    "rec": 2,
    "dim": 3,
    "dwd": 4,
    "rs_dwd": 4,
    "dws_summary": 5,
    "metric": 6,
    "dws": 7,
    "ads": 8,
    "rs_app": 8,
    "mig": 8,
    "recon": 8,
    "jg_dm": 8,
    "bi": 9,
}
LINEAGE_LAYER_LABEL_MAP = {
    "gbase_report": "补录源",
    "stg": "STG",
    "bl": "补录源",
    "ods": "ODS",
    "rec": "REC",
    "dim": "DIM",
    "dwd": "DWD",
    "rs_dwd": "RS_DWD",
    "dws": "DWS",
    "metric": "DWS指标",
    "ads": "ADS",
    "rs_app": "RS_APP",
    "mig": "MIG",
    "recon": "RECON",
    "jg_dm": "监管DM",
    "bi": "BI数据集",
}

ODS_SYS_LABELS = {
    "ftms": ("核心业务系统", "FTMS"),
    "tms": ("司库管理系统", "TMS"),
    "ykbl": ("票据管理系统", "YKBL"),
    "itr": ("外部工商司法风控", "ITR"),
    "jds": ("同业与投资交易系统", "JDS"),
    "qxb": ("启信宝企业征信", "QXB"),
    "gls7": ("核心总账系统", "GLS7"),
    "mkt": ("外部金融行情", "MKT"),
    "jqr": ("久其报表指标", "JQR"),
    "mdm": ("集团主数据管理系统", "MDM"),
}


def db_path() -> Path:
    custom = os.environ.get("MQ_GOV_DB", "").strip()
    if custom:
        return Path(custom)
    return app_config.ROOT_DIR / "data" / "governance.db"


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _connect() -> sqlite3.Connection:
    p = db_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(p), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS kv_meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_type TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    summary_json TEXT NOT NULL DEFAULT '{}',
    message TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS meta_tables (
    id TEXT PRIMARY KEY,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    table_type TEXT NOT NULL DEFAULT 'TABLE',
    layer TEXT NOT NULL,
    db_comment TEXT NOT NULL DEFAULT '',
    custom_cn TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL DEFAULT '',
    source_sys TEXT NOT NULL DEFAULT '',
    pk_cols TEXT NOT NULL DEFAULT '',
    load_strategy TEXT NOT NULL DEFAULT '',
    owner_dept TEXT NOT NULL DEFAULT '',
    biz_desc TEXT NOT NULL DEFAULT '',
    col_count INTEGER NOT NULL DEFAULT 0,
    cn_col_count INTEGER NOT NULL DEFAULT 0,
    std_col_count INTEGER NOT NULL DEFAULT 0,
    row_count_ref INTEGER NOT NULL DEFAULT 0,
    verify_status TEXT NOT NULL DEFAULT '',
    is_temp INTEGER NOT NULL DEFAULT 0,
    in_live INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_mt_layer ON meta_tables(layer);
CREATE INDEX IF NOT EXISTS idx_mt_domain ON meta_tables(domain);

CREATE TABLE IF NOT EXISTS meta_columns (
    table_id TEXT NOT NULL,
    ordinal_pos INTEGER NOT NULL DEFAULT 0,
    column_name TEXT NOT NULL,
    data_type TEXT NOT NULL DEFAULT '',
    is_nullable TEXT NOT NULL DEFAULT '',
    db_comment TEXT NOT NULL DEFAULT '',
    custom_cn TEXT NOT NULL DEFAULT '',
    is_pk INTEGER NOT NULL DEFAULT 0,
    de_code TEXT NOT NULL DEFAULT '',
    code_set TEXT NOT NULL DEFAULT '',
    code_set_name TEXT NOT NULL DEFAULT '',
    issue_note TEXT NOT NULL DEFAULT '',
    col_desc TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (table_id, column_name)
);
CREATE INDEX IF NOT EXISTS idx_mc_tbl ON meta_columns(table_id);
CREATE INDEX IF NOT EXISTS idx_mc_cs ON meta_columns(code_set);

CREATE TABLE IF NOT EXISTS meta_change_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL DEFAULT 0,
    detected_at TEXT NOT NULL,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL DEFAULT '',
    change_type TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_mcl_dt ON meta_change_log(detected_at DESC);

CREATE TABLE IF NOT EXISTS std_elements (
    code TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    domain TEXT NOT NULL DEFAULT '',
    obj TEXT NOT NULL DEFAULT '',
    definition TEXT NOT NULL DEFAULT '',
    logic_type TEXT NOT NULL DEFAULT '',
    tech_spec TEXT NOT NULL DEFAULT '',
    fmt TEXT NOT NULL DEFAULT '',
    unit TEXT NOT NULL DEFAULT '',
    code_set TEXT NOT NULL DEFAULT '',
    scope TEXT NOT NULL DEFAULT '仅中台',
    dw_cnt INTEGER NOT NULL DEFAULT 0,
    jg_cnt INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT '已编制',
    basis TEXT NOT NULL DEFAULT '',
    rule_ids TEXT NOT NULL DEFAULT '',
    pref_col TEXT NOT NULL DEFAULT '',
    dw_rep TEXT NOT NULL DEFAULT '',
    jg_rep TEXT NOT NULL DEFAULT '',
    issue TEXT NOT NULL DEFAULT '',
    jg_req TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_se_dom ON std_elements(domain);

CREATE TABLE IF NOT EXISTS std_codesets (
    no TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT '已收录',
    dw_ref_cnt INTEGER NOT NULL DEFAULT 0,
    jg_ref_cnt INTEGER NOT NULL DEFAULT 0,
    unique_cnt INTEGER NOT NULL DEFAULT 0,
    multi_cnt INTEGER NOT NULL DEFAULT 0,
    multi_codes TEXT NOT NULL DEFAULT '',
    sample TEXT NOT NULL DEFAULT '',
    dw_ref_sample TEXT NOT NULL DEFAULT '',
    jg_ref_sample TEXT NOT NULL DEFAULT '',
    busi_def TEXT NOT NULL DEFAULT '',
    basis TEXT NOT NULL DEFAULT '',
    classify TEXT NOT NULL DEFAULT '',
    prod_registered INTEGER NOT NULL DEFAULT 0,
    live_std_cnt INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS std_code_values (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    code_set TEXT NOT NULL,
    code TEXT NOT NULL,
    label TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT '中台',
    prod_status TEXT NOT NULL DEFAULT '',
    prod_hits INTEGER NOT NULL DEFAULT 0,
    origin TEXT NOT NULL DEFAULT 'seed',
    UNIQUE(code_set, code, source)
);
CREATE INDEX IF NOT EXISTS idx_scv_cs ON std_code_values(code_set);

CREATE TABLE IF NOT EXISTS std_field_mappings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    de_code TEXT NOT NULL DEFAULT '',
    de_name TEXT NOT NULL DEFAULT '',
    side TEXT NOT NULL DEFAULT '中台',
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL,
    col_cn TEXT NOT NULL DEFAULT '',
    col_type TEXT NOT NULL DEFAULT '',
    is_pk INTEGER NOT NULL DEFAULT 0,
    code_set TEXT NOT NULL DEFAULT '',
    code_set_name TEXT NOT NULL DEFAULT '',
    table_cn TEXT NOT NULL DEFAULT '',
    issue TEXT NOT NULL DEFAULT '',
    origin TEXT NOT NULL DEFAULT 'seed',
    UNIQUE(schema_name, table_name, column_name, de_code)
);
CREATE INDEX IF NOT EXISTS idx_sfm_de ON std_field_mappings(de_code);
CREATE INDEX IF NOT EXISTS idx_sfm_tbl ON std_field_mappings(schema_name, table_name);
CREATE INDEX IF NOT EXISTS idx_sfm_cs ON std_field_mappings(code_set);

CREATE TABLE IF NOT EXISTS std_ods2dw_summary (
    standard_no TEXT NOT NULL,
    standard_name TEXT NOT NULL DEFAULT '',
    ods_sys TEXT NOT NULL DEFAULT '',
    ods_table TEXT NOT NULL,
    ods_col TEXT NOT NULL,
    code_cnt INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (standard_no, ods_table, ods_col)
);

CREATE TABLE IF NOT EXISTS std_cross_maps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dw_set TEXT NOT NULL DEFAULT '',
    dw_set_name TEXT NOT NULL DEFAULT '',
    dw_code TEXT NOT NULL DEFAULT '',
    dw_label TEXT NOT NULL DEFAULT '',
    jg_set TEXT NOT NULL DEFAULT '',
    jg_set_name TEXT NOT NULL DEFAULT '',
    jg_code TEXT NOT NULL DEFAULT '',
    jg_label TEXT NOT NULL DEFAULT '',
    result TEXT NOT NULL DEFAULT '',
    condition_txt TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS std_verified_rules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    jg_field TEXT NOT NULL,
    domain TEXT NOT NULL DEFAULT '',
    jg_vals TEXT NOT NULL DEFAULT '',
    dw_col TEXT NOT NULL DEFAULT '',
    rule_txt TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS std_caliber (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    domain TEXT NOT NULL,
    topic TEXT NOT NULL,
    evidence TEXT NOT NULL DEFAULT '',
    handling TEXT NOT NULL DEFAULT '',
    std_codes TEXT NOT NULL DEFAULT '',
    dw_fields TEXT NOT NULL DEFAULT '',
    jg_fields TEXT NOT NULL DEFAULT '',
    code_sets TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS std_quality_rules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    basis TEXT NOT NULL DEFAULT '',
    condition_txt TEXT NOT NULL DEFAULT '',
    method TEXT NOT NULL DEFAULT '',
    handling TEXT NOT NULL DEFAULT '',
    bound_count INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS ont_systems (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    layer TEXT NOT NULL,
    entity TEXT NOT NULL,
    members TEXT NOT NULL DEFAULT '',
    desc_txt TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS ont_identifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    sample TEXT NOT NULL DEFAULT '',
    location TEXT NOT NULL DEFAULT '',
    system_name TEXT NOT NULL DEFAULT '',
    semantic TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS ont_relations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_ent TEXT NOT NULL,
    relation TEXT NOT NULL,
    target_ent TEXT NOT NULL,
    evidence TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS ont_field_summary (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    grp_name TEXT NOT NULL,
    file_name TEXT NOT NULL DEFAULT '',
    total INTEGER NOT NULL DEFAULT 0,
    verified INTEGER NOT NULL DEFAULT 0,
    partial INTEGER NOT NULL DEFAULT 0,
    todo INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS ont_bl_tables (
    table_name TEXT PRIMARY KEY,
    col_cnt INTEGER NOT NULL DEFAULT 0,
    note TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS ont_dimensions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    business_name TEXT NOT NULL DEFAULT '',
    dim_type TEXT NOT NULL DEFAULT 'ENTITY',
    source_schema TEXT NOT NULL DEFAULT 'dwd',
    source_table TEXT NOT NULL DEFAULT '',
    source_column TEXT NOT NULL DEFAULT '',
    description TEXT NOT NULL DEFAULT '',
    sort_order INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS ont_glossary (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    term TEXT NOT NULL UNIQUE,
    category TEXT NOT NULL DEFAULT '术语',
    mapped_table TEXT NOT NULL DEFAULT '',
    definition TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT '已验证',
    sort_order INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS ont_topo_relations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    src_domain TEXT NOT NULL DEFAULT 'DWD',
    src_table TEXT NOT NULL,
    src_col TEXT NOT NULL DEFAULT '',
    tgt_domain TEXT NOT NULL DEFAULT 'DM',
    tgt_table TEXT NOT NULL,
    tgt_col TEXT NOT NULL DEFAULT '',
    rel_label TEXT NOT NULL DEFAULT '',
    rel_kind TEXT NOT NULL DEFAULT 'IDENTITY_JOIN',
    status TEXT NOT NULL DEFAULT 'VERIFIED',
    evidence TEXT NOT NULL DEFAULT '',
    origin TEXT NOT NULL DEFAULT 'seed',
    UNIQUE(src_domain, src_table, tgt_domain, tgt_table, rel_label)
);
CREATE INDEX IF NOT EXISTS idx_otr_src ON ont_topo_relations(src_table);
CREATE INDEX IF NOT EXISTS idx_otr_tgt ON ont_topo_relations(tgt_table);

CREATE TABLE IF NOT EXISTS ont_field_enum_stats (
    table_id TEXT NOT NULL,
    column_name TEXT NOT NULL,
    col_cn TEXT NOT NULL DEFAULT '',
    direct_std TEXT NOT NULL DEFAULT '',
    prev_std TEXT NOT NULL DEFAULT '',
    reg_basis TEXT NOT NULL DEFAULT '',
    bi_view_cnt INTEGER NOT NULL DEFAULT 0,
    bi_views TEXT NOT NULL DEFAULT '',
    script_ver TEXT NOT NULL DEFAULT '',
    total_rows INTEGER NOT NULL DEFAULT 0,
    non_null_rows INTEGER NOT NULL DEFAULT 0,
    distinct_cnt INTEGER NOT NULL DEFAULT 0,
    verified_cnt INTEGER NOT NULL DEFAULT 0,
    conflict_cnt INTEGER NOT NULL DEFAULT 0,
    missing_cnt INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (table_id, column_name)
);
CREATE INDEX IF NOT EXISTS idx_ofes_tbl ON ont_field_enum_stats(table_id);
CREATE INDEX IF NOT EXISTS idx_ofes_std ON ont_field_enum_stats(direct_std);

CREATE TABLE IF NOT EXISTS ont_field_enum_values (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_id TEXT NOT NULL,
    column_name TEXT NOT NULL,
    val_kind TEXT NOT NULL DEFAULT 'VALUE',
    raw_code TEXT NOT NULL DEFAULT '',
    cn_label TEXT NOT NULL DEFAULT '',
    row_cnt INTEGER NOT NULL DEFAULT 0,
    pct REAL NOT NULL DEFAULT 0.0,
    verify_status TEXT NOT NULL DEFAULT '',
    direct_std TEXT NOT NULL DEFAULT '',
    transcode_ref TEXT NOT NULL DEFAULT '',
    evidence TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_ofev_tf ON ont_field_enum_values(table_id, column_name);
CREATE INDEX IF NOT EXISTS idx_ofev_code ON ont_field_enum_values(raw_code);

CREATE TABLE IF NOT EXISTS bi_views (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    category TEXT NOT NULL DEFAULT '综合分析',
    folder_path TEXT NOT NULL DEFAULT '',
    source_tables_json TEXT NOT NULL DEFAULT '[]',
    source_metrics_json TEXT NOT NULL DEFAULT '[]',
    dashboards_json TEXT NOT NULL DEFAULT '[]',
    metric_mode TEXT NOT NULL DEFAULT 'table_only',
    sql_preview TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS meta_metrics (
    metric_code TEXT PRIMARY KEY,
    metric_name TEXT NOT NULL DEFAULT '',
    lvl1_type TEXT NOT NULL DEFAULT '',
    lvl2_type TEXT NOT NULL DEFAULT '',
    lvl3_type TEXT NOT NULL DEFAULT '',
    metric_unit TEXT NOT NULL DEFAULT '',
    metric_freq TEXT NOT NULL DEFAULT '',
    metric_type TEXT NOT NULL DEFAULT '',
    source_table TEXT NOT NULL DEFAULT '',
    source_metric TEXT NOT NULL DEFAULT '',
    schd_lvl TEXT NOT NULL DEFAULT '',
    metric_desc TEXT NOT NULL DEFAULT '',
    metric_exp TEXT NOT NULL DEFAULT '',
    valid_dim TEXT NOT NULL DEFAULT '',
    is_achieve TEXT NOT NULL DEFAULT '',
    is_del TEXT NOT NULL DEFAULT '0',
    start_dt TEXT NOT NULL DEFAULT '',
    end_dt TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_mm_name ON meta_metrics(metric_name);

CREATE TABLE IF NOT EXISTS metric_mgmt_ext (
    metric_code TEXT PRIMARY KEY,
    owner_dept TEXT NOT NULL DEFAULT '',
    owner_person TEXT NOT NULL DEFAULT '',
    gov_status TEXT NOT NULL DEFAULT '',
    biz_note TEXT NOT NULL DEFAULT '',
    tags_json TEXT NOT NULL DEFAULT '[]',
    replace_code TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS reg_mappings (
    jg_table TEXT PRIMARY KEY,
    cn TEXT NOT NULL DEFAULT '',
    existing_dw TEXT NOT NULL DEFAULT '',
    need_new_dw TEXT NOT NULL DEFAULT '',
    desc_txt TEXT NOT NULL DEFAULT '',
    other_dw TEXT NOT NULL DEFAULT '',
    final_mapping TEXT NOT NULL DEFAULT '',
    grade TEXT NOT NULL DEFAULT '',
    row_count INTEGER NOT NULL DEFAULT 0,
    source_sys TEXT NOT NULL DEFAULT '',
    load_strategy TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS lineage_nodes (
    id TEXT PRIMARY KEY,
    schema_name TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL,
    cn TEXT NOT NULL DEFAULT '',
    layer_rank INTEGER NOT NULL DEFAULT 2,
    layer_label TEXT NOT NULL DEFAULT '',
    node_type TEXT NOT NULL DEFAULT 'table',
    meta_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS lineage_edges (
    src TEXT NOT NULL,
    tgt TEXT NOT NULL,
    origin TEXT NOT NULL DEFAULT 'seed',
    job TEXT NOT NULL DEFAULT '',
    col_count INTEGER NOT NULL DEFAULT 0,
    verify TEXT NOT NULL DEFAULT '',
    edge_level TEXT NOT NULL DEFAULT 'table',
    detail_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (src, tgt)
);
CREATE INDEX IF NOT EXISTS idx_le_src ON lineage_edges(src);
CREATE INDEX IF NOT EXISTS idx_le_tgt ON lineage_edges(tgt);

CREATE TABLE IF NOT EXISTS lineage_col_edges (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    src_table TEXT NOT NULL,
    src_col TEXT NOT NULL DEFAULT '',
    tgt_table TEXT NOT NULL,
    tgt_col TEXT NOT NULL,
    expr TEXT NOT NULL DEFAULT '',
    origin TEXT NOT NULL DEFAULT 'seed',
    UNIQUE(src_table, src_col, tgt_table, tgt_col)
);
CREATE INDEX IF NOT EXISTS idx_lce_src ON lineage_col_edges(src_table);
CREATE INDEX IF NOT EXISTS idx_lce_tgt ON lineage_col_edges(tgt_table);
CREATE INDEX IF NOT EXISTS idx_lce_src_col ON lineage_col_edges(src_table, src_col);
CREATE INDEX IF NOT EXISTS idx_lce_tgt_col ON lineage_col_edges(tgt_table, tgt_col);

CREATE TABLE IF NOT EXISTS lineage_bi_metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    bi_view_id TEXT NOT NULL,
    bi_view_name TEXT NOT NULL,
    bi_category TEXT NOT NULL DEFAULT '',
    bi_folder TEXT NOT NULL DEFAULT '',
    metric_code TEXT NOT NULL,
    metric_name TEXT NOT NULL DEFAULT '',
    metric_domain TEXT NOT NULL DEFAULT '',
    via_table TEXT NOT NULL DEFAULT '',
    usage_type TEXT NOT NULL DEFAULT 'sql_ref',
    usage_alias TEXT NOT NULL DEFAULT '',
    origin TEXT NOT NULL DEFAULT 'gienbi_metric',
    updated_at TEXT NOT NULL DEFAULT '',
    UNIQUE(bi_view_id, metric_code)
);
CREATE INDEX IF NOT EXISTS idx_lbm_view ON lineage_bi_metrics(bi_view_id);
CREATE INDEX IF NOT EXISTS idx_lbm_code ON lineage_bi_metrics(metric_code);
CREATE INDEX IF NOT EXISTS idx_lbm_cat ON lineage_bi_metrics(bi_category);

CREATE TABLE IF NOT EXISTS recon_rules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    domain TEXT NOT NULL DEFAULT '存款业务',
    priority INTEGER NOT NULL DEFAULT 50,
    enabled INTEGER NOT NULL DEFAULT 1,
    metric_code TEXT NOT NULL,
    metric_name TEXT NOT NULL DEFAULT '',
    metric_mode TEXT NOT NULL DEFAULT 'daily',
    metric_dim_filters_json TEXT NOT NULL DEFAULT '[]',
    metric_divisor REAL NOT NULL DEFAULT 1.0,
    fin_field TEXT NOT NULL DEFAULT 'BAL_END',
    fin_subj_patterns_json TEXT NOT NULL DEFAULT '[]',
    fin_denom_patterns_json TEXT NOT NULL DEFAULT '[]',
    unit TEXT NOT NULL DEFAULT '元',
    abs_tol REAL NOT NULL DEFAULT 1.0,
    p1_pct REAL NOT NULL DEFAULT 0.0001,
    p0_pct REAL NOT NULL DEFAULT 0.005,
    p0_abs REAL NOT NULL DEFAULT 1000000.0,
    caliber_note TEXT NOT NULL DEFAULT '',
    origin TEXT NOT NULL DEFAULT 'seed',
    updated_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_rr_dom ON recon_rules(domain);
CREATE INDEX IF NOT EXISTS idx_rr_code ON recon_rules(metric_code);

CREATE TABLE IF NOT EXISTS recon_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ref_date TEXT NOT NULL,
    window_days INTEGER NOT NULL DEFAULT 60,
    trigger_type TEXT NOT NULL DEFAULT 'auto',
    executed_at TEXT NOT NULL,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    total_rules INTEGER NOT NULL DEFAULT 0,
    matched_cnt INTEGER NOT NULL DEFAULT 0,
    p0_cnt INTEGER NOT NULL DEFAULT 0,
    p1_cnt INTEGER NOT NULL DEFAULT 0,
    missing_cnt INTEGER NOT NULL DEFAULT 0,
    shift_alert_cnt INTEGER NOT NULL DEFAULT 0,
    summary_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_rrun_dt ON recon_runs(executed_at DESC);

CREATE TABLE IF NOT EXISTS dim_registry (
    dim_key TEXT PRIMARY KEY,
    dim_name TEXT NOT NULL,
    domain TEXT NOT NULL DEFAULT '业务与产品分类',
    data_type TEXT NOT NULL DEFAULT 'VARCHAR',
    standard_no TEXT NOT NULL DEFAULT '',
    allowed_values TEXT NOT NULL DEFAULT '',
    aliases_json TEXT NOT NULL DEFAULT '[]',
    source_hint TEXT NOT NULL DEFAULT '',
    is_core INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
    replace_key TEXT NOT NULL DEFAULT '',
    description TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_dr_dom ON dim_registry(domain);
CREATE INDEX IF NOT EXISTS idx_dr_st ON dim_registry(status);

CREATE TABLE IF NOT EXISTS metric_logic_scripts (
    proc_name TEXT PRIMARY KEY,
    proc_code TEXT NOT NULL DEFAULT '',
    task_code TEXT NOT NULL DEFAULT '',
    project_code TEXT NOT NULL DEFAULT '',
    release_state INTEGER NOT NULL DEFAULT 1,
    worker_group TEXT NOT NULL DEFAULT '',
    worker_group_id INTEGER NOT NULL DEFAULT 0,
    task_group_id INTEGER,
    schedules_json TEXT NOT NULL DEFAULT '[]',
    last_run_json TEXT NOT NULL DEFAULT '{}',
    sql_text TEXT NOT NULL DEFAULT '',
    parsed_json TEXT NOT NULL DEFAULT '{}',
    lint_json TEXT NOT NULL DEFAULT '[]',
    lint_score INTEGER NOT NULL DEFAULT 100,
    sync_source TEXT NOT NULL DEFAULT 'snapshot',
    updated_at TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS metric_sync_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    metric_code TEXT NOT NULL,
    direction TEXT NOT NULL,
    target_system TEXT NOT NULL,
    operator TEXT NOT NULL DEFAULT 'platform',
    parity_passed INTEGER NOT NULL DEFAULT 0,
    before_json TEXT NOT NULL DEFAULT '{}',
    after_json TEXT NOT NULL DEFAULT '{}',
    diff_summary TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'success'
);
CREATE INDEX IF NOT EXISTS idx_msa_code ON metric_sync_audit(metric_code, created_at DESC);

CREATE TABLE IF NOT EXISTS enum_audit_fields (
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    table_cn TEXT NOT NULL DEFAULT '',
    source_sys TEXT NOT NULL DEFAULT '',
    column_name TEXT NOT NULL,
    column_cn TEXT NOT NULL DEFAULT '',
    enum_source TEXT NOT NULL DEFAULT '',
    direct_std TEXT NOT NULL DEFAULT '',
    total_rows INTEGER NOT NULL DEFAULT 0,
    non_empty_cnt INTEGER NOT NULL DEFAULT 0,
    labeled_cnt INTEGER NOT NULL DEFAULT 0,
    missing_cnt INTEGER NOT NULL DEFAULT 0,
    scanned_at TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (schema_name, table_name, column_name)
);
CREATE INDEX IF NOT EXISTS idx_eaf_missing ON enum_audit_fields(schema_name, missing_cnt DESC);
CREATE INDEX IF NOT EXISTS idx_eaf_tbl ON enum_audit_fields(schema_name, table_name);

CREATE TABLE IF NOT EXISTS enum_audit_missing (
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    table_cn TEXT NOT NULL DEFAULT '',
    source_sys TEXT NOT NULL DEFAULT '',
    column_name TEXT NOT NULL,
    column_cn TEXT NOT NULL DEFAULT '',
    raw_code TEXT NOT NULL,
    row_cnt INTEGER NOT NULL DEFAULT 0,
    total_rows INTEGER NOT NULL DEFAULT 0,
    pct REAL NOT NULL DEFAULT 0.0,
    scanned_at TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (schema_name, table_name, column_name, raw_code)
);
CREATE INDEX IF NOT EXISTS idx_eam_schema ON enum_audit_missing(schema_name, row_cnt DESC);
CREATE INDEX IF NOT EXISTS idx_eam_tbl ON enum_audit_missing(schema_name, table_name, column_name);
"""


def _read_seed(name: str) -> Any:
    p = DATA_DIR / f"{name}.json"
    if not p.is_file():
        return {}
    return json.loads(p.read_text(encoding="utf-8"))


_TEMP_TOKEN_RE = re.compile(
    r"(?:^|_)(?:bak\d*|bk\d*|tmp\d*|temp\d*|backup\d*|prev\d+[a-z]?)(?:_|$)",
    re.I,
)


def _is_temp_name(name: str) -> int:
    """精准识别临时/备份表名（按分段边界匹配，避免误伤 ods_tms_tmpayment* 等正常业务表）。"""
    tl = (name or "").strip().lower()
    if not tl:
        return 0
    if "__csv_" in tl:
        return 1
    if _TEMP_TOKEN_RE.search(tl):
        return 1
    return 1 if re.search(r"_20\d{6}(?:bk|bak|_|$)", tl) else 0


def _ensure_schema_columns(conn: sqlite3.Connection) -> None:
    """兼容旧版 governance.db: 增量补齐新列，绝不破坏已有用户数据。"""
    bv_cols = {r["name"] for r in conn.execute("PRAGMA table_info(bi_views)").fetchall()}
    if "folder_path" not in bv_cols:
        conn.execute("ALTER TABLE bi_views ADD COLUMN folder_path TEXT NOT NULL DEFAULT ''")
    if "source_metrics_json" not in bv_cols:
        conn.execute("ALTER TABLE bi_views ADD COLUMN source_metrics_json TEXT NOT NULL DEFAULT '[]'")
    if "dashboards_json" not in bv_cols:
        conn.execute("ALTER TABLE bi_views ADD COLUMN dashboards_json TEXT NOT NULL DEFAULT '[]'")
    if "metric_mode" not in bv_cols:
        conn.execute("ALTER TABLE bi_views ADD COLUMN metric_mode TEXT NOT NULL DEFAULT 'table_only'")

    ln_cols = {r["name"] for r in conn.execute("PRAGMA table_info(lineage_nodes)").fetchall()}
    if "meta_json" not in ln_cols:
        conn.execute("ALTER TABLE lineage_nodes ADD COLUMN meta_json TEXT NOT NULL DEFAULT '{}'")

    le_cols = {r["name"] for r in conn.execute("PRAGMA table_info(lineage_edges)").fetchall()}
    if "edge_level" not in le_cols:
        conn.execute("ALTER TABLE lineage_edges ADD COLUMN edge_level TEXT NOT NULL DEFAULT 'table'")
    if "detail_json" not in le_cols:
        conn.execute("ALTER TABLE lineage_edges ADD COLUMN detail_json TEXT NOT NULL DEFAULT '{}'")
    conn.execute("UPDATE lineage_edges SET edge_level='metric' WHERE src LIKE 'metric.%' AND tgt LIKE 'bi.%' AND edge_level != 'metric'")

    mm_cols = {r["name"] for r in conn.execute("PRAGMA table_info(meta_metrics)").fetchall()}
    for col_name, col_def in (
        ("source_metric", "TEXT NOT NULL DEFAULT ''"),
        ("schd_lvl", "TEXT NOT NULL DEFAULT ''"),
        ("metric_exp", "TEXT NOT NULL DEFAULT ''"),
        ("valid_dim", "TEXT NOT NULL DEFAULT ''"),
        ("is_del", "TEXT NOT NULL DEFAULT '0'"),
        ("start_dt", "TEXT NOT NULL DEFAULT ''"),
        ("end_dt", "TEXT NOT NULL DEFAULT ''"),
    ):
        if col_name not in mm_cols:
            conn.execute(f"ALTER TABLE meta_metrics ADD COLUMN {col_name} {col_def}")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_mm_del ON meta_metrics(is_del)")


def _migrate_bi_metrics_from_seeds(conn: sqlite3.Connection) -> None:
    """将已有 v2.1 治理库无损升级至 BI 指标级血缘(保留用户手工视图与手工血缘边)。"""
    now = _now()
    cat = _read_seed("catalog")
    lin = _read_seed("lineage")

    # 1. 导入指标目录元数据
    metrics_cat = lin.get("metrics_catalog") or []
    if metrics_cat:
        conn.executemany(
            """
            INSERT INTO meta_metrics(metric_code,metric_name,lvl1_type,lvl2_type,lvl3_type,
                metric_unit,metric_freq,metric_type,source_table,metric_desc,
                metric_exp,valid_dim,is_achieve,is_del,start_dt,end_dt,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(metric_code) DO UPDATE SET
                metric_name=CASE WHEN excluded.metric_name!='' THEN excluded.metric_name ELSE meta_metrics.metric_name END,
                lvl1_type=CASE WHEN excluded.lvl1_type!='' THEN excluded.lvl1_type ELSE meta_metrics.lvl1_type END,
                lvl2_type=CASE WHEN excluded.lvl2_type!='' THEN excluded.lvl2_type ELSE meta_metrics.lvl2_type END,
                lvl3_type=CASE WHEN excluded.lvl3_type!='' THEN excluded.lvl3_type ELSE meta_metrics.lvl3_type END,
                metric_unit=CASE WHEN excluded.metric_unit!='' THEN excluded.metric_unit ELSE meta_metrics.metric_unit END,
                metric_freq=CASE WHEN excluded.metric_freq!='' THEN excluded.metric_freq ELSE meta_metrics.metric_freq END,
                metric_type=CASE WHEN excluded.metric_type!='' THEN excluded.metric_type ELSE meta_metrics.metric_type END,
                source_table=CASE WHEN excluded.source_table!='' THEN excluded.source_table ELSE meta_metrics.source_table END,
                metric_desc=CASE WHEN excluded.metric_desc!='' THEN excluded.metric_desc ELSE meta_metrics.metric_desc END,
                metric_exp=CASE WHEN excluded.metric_exp!='' THEN excluded.metric_exp ELSE meta_metrics.metric_exp END,
                valid_dim=CASE WHEN excluded.valid_dim!='' THEN excluded.valid_dim ELSE meta_metrics.valid_dim END,
                is_achieve=CASE WHEN excluded.is_achieve!='' THEN excluded.is_achieve ELSE meta_metrics.is_achieve END,
                is_del=excluded.is_del,
                start_dt=CASE WHEN excluded.start_dt!='' THEN excluded.start_dt ELSE meta_metrics.start_dt END,
                end_dt=CASE WHEN excluded.end_dt!='' THEN excluded.end_dt ELSE meta_metrics.end_dt END,
                updated_at=excluded.updated_at
            """,
            [
                (
                    m["metric_code"], m.get("metric_name", ""), m.get("lvl1_type", ""),
                    m.get("lvl2_type", ""), m.get("lvl3_type", ""), m.get("metric_unit", ""),
                    m.get("metric_freq", ""), m.get("metric_type", ""), m.get("source_table", ""),
                    m.get("metric_desc", ""), m.get("metric_exp", ""), m.get("valid_dim", ""),
                    m.get("is_achieve", ""), m.get("is_del", "0") or "0",
                    m.get("start_dt", ""), m.get("end_dt", ""), now,
                )
                for m in metrics_cat
                if m.get("metric_code")
            ],
        )

    # 2. 刷新内置 BI 数据集完整 SQL / 目录 / 依赖表 / 指标清单(仅更新内置项或补新项，保留 custom_*)
    seed_bi_ids: set[str] = set()
    for v in cat.get("bi_views") or []:
        vid = v["id"]
        seed_bi_ids.add(vid)
        conn.execute(
            """
            INSERT INTO bi_views(id,name,category,folder_path,source_tables_json,source_metrics_json,metric_mode,sql_preview,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET
                name=excluded.name,
                category=excluded.category,
                folder_path=excluded.folder_path,
                source_tables_json=excluded.source_tables_json,
                source_metrics_json=excluded.source_metrics_json,
                metric_mode=excluded.metric_mode,
                sql_preview=CASE WHEN LENGTH(excluded.sql_preview) >= LENGTH(bi_views.sql_preview) THEN excluded.sql_preview ELSE bi_views.sql_preview END,
                updated_at=excluded.updated_at
            """,
            (
                vid, v["name"], v.get("category", "综合分析"), v.get("folder_path", ""),
                json.dumps(v.get("source_tables") or [], ensure_ascii=False),
                json.dumps(v.get("source_metrics") or [], ensure_ascii=False),
                v.get("metric_mode", "table_only"),
                v.get("sql_preview", ""), now,
            ),
        )

    # 3. 补齐与补全血缘节点(特别是指标中文名和完整 BI 数据集节点)
    for n in lin.get("nodes") or []:
        conn.execute(
            """
            INSERT INTO lineage_nodes(id,schema_name,name,cn,layer_rank,layer_label,node_type)
            VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET
                cn=CASE
                    WHEN excluded.cn != '' AND (lineage_nodes.cn = '' OR lineage_nodes.cn = lineage_nodes.name) THEN excluded.cn
                    ELSE lineage_nodes.cn
                END,
                layer_label=CASE WHEN excluded.node_type='bi_view' THEN excluded.layer_label ELSE lineage_nodes.layer_label END
            """,
            (
                n["id"], n.get("schema", ""), n["name"], n.get("cn", ""),
                int(n["layer_rank"]) if n.get("layer_rank") is not None else 2,
                n.get("layer_label", ""), n.get("node_type", "table"),
            ),
        )
    conn.execute("UPDATE lineage_nodes SET layer_label='BI数据集' WHERE node_type='bi_view' AND layer_label='BI应用视图'")

    # 4. 补入种子表级/指标级血缘边(不覆盖已有 manual 边)
    for e in lin.get("edges") or []:
        lvl = e.get("edge_level") or ("metric" if str(e["src"]).startswith("metric.") and str(e["tgt"]).startswith("bi.") else "table")
        conn.execute(
            "INSERT OR IGNORE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,?,?,?,?,?)",
            (e["src"], e["tgt"], e.get("origin", "seed"), e.get("job", ""), int(e.get("col_count") or 0), e.get("verify", ""), lvl),
        )

    # 5. 导入 BI 指标级血缘台账
    bm_rows = lin.get("bi_metric_lineage") or []
    if bm_rows:
        conn.executemany(
            """
            INSERT OR REPLACE INTO lineage_bi_metrics(
                bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
                metric_domain,via_table,usage_type,usage_alias,origin,updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            [
                (
                    r["bi_view_id"], r["bi_view_name"], r.get("bi_category", ""), r.get("bi_folder", ""),
                    r["metric_code"], r.get("metric_name", ""), r.get("metric_domain", ""),
                    r.get("via_table", ""), r.get("usage_type", "sql_ref"), r.get("usage_alias", ""),
                    r.get("origin", "gienbi_metric"), now,
                )
                for r in bm_rows
            ],
        )

    # 清理旧版自动编号重复项(形如 Name#123 且不在新种子中的冗余 BI 视图，保留用户 custom_* 与自定义 ID)
    for row in conn.execute("SELECT id FROM bi_views").fetchall():
        oid = row["id"]
        if oid not in seed_bi_ids and re.search(r"#\d+$", oid):
            conn.execute("DELETE FROM bi_views WHERE id=?", (oid,))
            conn.execute("DELETE FROM lineage_bi_metrics WHERE bi_view_id=?", (oid,))
            conn.execute("DELETE FROM lineage_edges WHERE tgt=? OR src=?", (f"bi.{oid}", f"bi.{oid}"))
            conn.execute("DELETE FROM lineage_nodes WHERE id=?", (f"bi.{oid}",))

    # 6. 为用户自定义新增的 BI 视图同步解析指标血缘
    for bv in conn.execute("SELECT id, name, category, folder_path, sql_preview FROM bi_views").fetchall():
        if bv["id"] not in seed_bi_ids:
            info = sync_single_bi_view_lineage(conn, bv["id"], bv["name"], bv["category"], bv["sql_preview"], bv["folder_path"])
            conn.execute(
                "UPDATE bi_views SET source_tables_json=?, source_metrics_json=?, metric_mode=? WHERE id=?",
                (
                    json.dumps(info["source_tables"], ensure_ascii=False),
                    json.dumps(info["source_metrics"], ensure_ascii=False),
                    info["metric_mode"],
                    bv["id"],
                ),
            )
    logger.info("治理库无损迁移完成: 已加载 %d 条指标目录、%d 条 BI 指标级血缘", len(metrics_cat), len(bm_rows))


def _seed_ontology_extras(conn: sqlite3.Connection, ont: dict[str, Any]) -> None:
    """幂等导入本体维度、术语公理、物理表级拓扑关系与验证标注(不覆盖已有用户修改)。"""
    conn.executemany(
        """
        INSERT OR IGNORE INTO ont_dimensions(
            name,business_name,dim_type,source_schema,source_table,source_column,description,sort_order
        ) VALUES (?,?,?,?,?,?,?,?)
        """,
        [
            (
                d["name"], d.get("business_name", ""), d.get("dim_type", "ENTITY"),
                d.get("source_schema", "dwd"), d.get("source_table", ""),
                d.get("source_column", ""), d.get("description", ""), int(d.get("sort_order") or 0),
            )
            for d in ont.get("dimensions") or []
            if d.get("name")
        ],
    )
    conn.executemany(
        """
        INSERT OR IGNORE INTO ont_glossary(
            term,category,mapped_table,definition,status,sort_order
        ) VALUES (?,?,?,?,?,?)
        """,
        [
            (
                g["term"], g.get("category", "术语"), g.get("mapped_table", ""),
                g.get("definition", ""), g.get("status", "已验证"), int(g.get("sort_order") or 0),
            )
            for g in ont.get("glossary") or []
            if g.get("term")
        ],
    )
    conn.executemany(
        """
        INSERT OR IGNORE INTO ont_topo_relations(
            src_domain,src_table,src_col,tgt_domain,tgt_table,tgt_col,
            rel_label,rel_kind,status,evidence,origin
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
        """,
        [
            (
                r.get("src_domain", "DWD"), r["src_table"], r.get("src_col", ""),
                r.get("tgt_domain", "DM"), r["tgt_table"], r.get("tgt_col", ""),
                r.get("rel_label", ""), r.get("rel_kind", "IDENTITY_JOIN"),
                r.get("status", "VERIFIED"), r.get("evidence", ""), "seed",
            )
            for r in ont.get("topo_relations") or []
            if r.get("src_table") and r.get("tgt_table")
        ],
    )
    topo_notes = ont.get("topo_notes") or {}
    if topo_notes:
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('ont_topo_notes', ?)",
            (json.dumps(topo_notes, ensure_ascii=False),),
        )


def _migrate_ontology_v1(conn: sqlite3.Connection) -> None:
    """将已有治理库无损升级至完整本体图谱(维度/术语公理/物理表级拓扑关系)，保留既有手工维护条目。"""
    cat = _read_seed("catalog")
    ont = cat.get("ontology") or {}
    # 若旧库空缺基础本体表则补齐，否则保留现状绝不重复写入
    if conn.execute("SELECT COUNT(*) FROM ont_systems").fetchone()[0] == 0:
        conn.executemany(
            "INSERT INTO ont_systems(layer,entity,members,desc_txt,status) VALUES (?,?,?,?,?)",
            [(x["layer"], x["entity"], x.get("members", ""), x.get("desc", ""), x.get("status", "")) for x in ont.get("systems") or []],
        )
    if conn.execute("SELECT COUNT(*) FROM ont_identifications").fetchone()[0] == 0:
        conn.executemany(
            "INSERT INTO ont_identifications(name,sample,location,system_name,semantic,status) VALUES (?,?,?,?,?,?)",
            [(x["name"], x.get("sample", ""), x.get("location", ""), x.get("system", ""), x.get("semantic", ""), x.get("status", "")) for x in ont.get("identifications") or []],
        )
    if conn.execute("SELECT COUNT(*) FROM ont_relations").fetchone()[0] == 0:
        conn.executemany(
            "INSERT INTO ont_relations(source_ent,relation,target_ent,evidence,status) VALUES (?,?,?,?,?)",
            [(x["source"], x["relation"], x["target"], x.get("evidence", ""), x.get("status", "")) for x in ont.get("relations") or []],
        )
    if conn.execute("SELECT COUNT(*) FROM ont_field_summary").fetchone()[0] == 0:
        conn.executemany(
            "INSERT INTO ont_field_summary(grp_name,file_name,total,verified,partial,todo) VALUES (?,?,?,?,?,?)",
            [(x["group"], x.get("file", ""), int(x.get("total") or 0), int(x.get("verified") or 0), int(x.get("partial") or 0), int(x.get("todo") or 0)) for x in ont.get("field_summary") or []],
        )
    if conn.execute("SELECT COUNT(*) FROM ont_bl_tables").fetchone()[0] == 0:
        conn.executemany(
            "INSERT OR IGNORE INTO ont_bl_tables(table_name,col_cnt,note) VALUES (?,?,?)",
            [(x["table"], int(x.get("cols") or 0), x.get("note", "")) for x in ont.get("bl_tables") or []],
        )
    _seed_ontology_extras(conn, ont)
    logger.info(
        "本体图谱无损迁移完成: %d 权威维度, %d 术语公理, %d 物理表级关系",
        len(ont.get("dimensions") or []),
        len(ont.get("glossary") or []),
        len(ont.get("topo_relations") or []),
    )


def _migrate_consolidation_v24(conn: sqlite3.Connection) -> None:
    """v2.4 无损升级:同步指标精简整合元数据(含 valid_dim/metric_exp/is_del/start_dt/end_dt)与已切换 BI 视图血缘。"""
    now = _now()
    cat = _read_seed("catalog")
    lin = _read_seed("lineage")

    metrics_cat = lin.get("metrics_catalog") or []
    if metrics_cat:
        conn.executemany(
            """
            INSERT INTO meta_metrics(metric_code,metric_name,lvl1_type,lvl2_type,lvl3_type,
                metric_unit,metric_freq,metric_type,source_table,metric_desc,
                metric_exp,valid_dim,is_achieve,is_del,start_dt,end_dt,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(metric_code) DO UPDATE SET
                metric_name=CASE WHEN excluded.metric_name!='' THEN excluded.metric_name ELSE meta_metrics.metric_name END,
                lvl1_type=CASE WHEN excluded.lvl1_type!='' THEN excluded.lvl1_type ELSE meta_metrics.lvl1_type END,
                lvl2_type=CASE WHEN excluded.lvl2_type!='' THEN excluded.lvl2_type ELSE meta_metrics.lvl2_type END,
                lvl3_type=CASE WHEN excluded.lvl3_type!='' THEN excluded.lvl3_type ELSE meta_metrics.lvl3_type END,
                metric_unit=CASE WHEN excluded.metric_unit!='' THEN excluded.metric_unit ELSE meta_metrics.metric_unit END,
                metric_freq=CASE WHEN excluded.metric_freq!='' THEN excluded.metric_freq ELSE meta_metrics.metric_freq END,
                metric_type=CASE WHEN excluded.metric_type!='' THEN excluded.metric_type ELSE meta_metrics.metric_type END,
                source_table=CASE WHEN excluded.source_table!='' THEN excluded.source_table ELSE meta_metrics.source_table END,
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
                    m["metric_code"], m.get("metric_name", ""), m.get("lvl1_type", ""),
                    m.get("lvl2_type", ""), m.get("lvl3_type", ""), m.get("metric_unit", ""),
                    m.get("metric_freq", ""), m.get("metric_type", ""), m.get("source_table", ""),
                    m.get("metric_desc", ""), m.get("metric_exp", ""), m.get("valid_dim", ""),
                    m.get("is_achieve", ""), m.get("is_del", "0") or "0",
                    m.get("start_dt", ""), m.get("end_dt", ""), now,
                )
                for m in metrics_cat
                if m.get("metric_code")
            ],
        )

    # 刷新内置 BI 数据集的最新 SQL 与指标引用，并同步重算其自动解析血缘(完整保留手工血缘)
    for v in cat.get("bi_views") or []:
        vid = v["id"]
        conn.execute(
            """
            INSERT INTO bi_views(id,name,category,folder_path,source_tables_json,source_metrics_json,metric_mode,sql_preview,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET
                name=excluded.name,
                category=excluded.category,
                folder_path=excluded.folder_path,
                source_tables_json=excluded.source_tables_json,
                source_metrics_json=excluded.source_metrics_json,
                metric_mode=excluded.metric_mode,
                sql_preview=excluded.sql_preview,
                updated_at=excluded.updated_at
            """,
            (
                vid, v["name"], v.get("category", "综合分析"), v.get("folder_path", ""),
                json.dumps(v.get("source_tables") or [], ensure_ascii=False),
                json.dumps(v.get("source_metrics") or [], ensure_ascii=False),
                v.get("metric_mode", "table_only"),
                v.get("sql_preview", ""), now,
            ),
        )

    # 替换非人工 BI 指标级血缘边与台账为最新种子状态(保留 origin='manual')
    conn.execute("DELETE FROM lineage_bi_metrics WHERE origin != 'manual'")
    conn.execute("DELETE FROM lineage_edges WHERE edge_level = 'metric' AND tgt LIKE 'bi.%' AND origin != 'manual'")
    for n in lin.get("nodes") or []:
        conn.execute(
            """
            INSERT INTO lineage_nodes(id,schema_name,name,cn,layer_rank,layer_label,node_type)
            VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET
                cn=CASE WHEN excluded.cn != '' THEN excluded.cn ELSE lineage_nodes.cn END
            """,
            (
                n["id"], n.get("schema", ""), n["name"], n.get("cn", ""),
                int(n["layer_rank"]) if n.get("layer_rank") is not None else 2,
                n.get("layer_label", ""), n.get("node_type", "table"),
            ),
        )
    for e in lin.get("edges") or []:
        lvl = e.get("edge_level") or ("metric" if str(e["src"]).startswith("metric.") and str(e["tgt"]).startswith("bi.") else "table")
        conn.execute(
            "INSERT OR IGNORE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,?,?,?,?,?)",
            (e["src"], e["tgt"], e.get("origin", "seed"), e.get("job", ""), int(e.get("col_count") or 0), e.get("verify", ""), lvl),
        )
    bm_rows = lin.get("bi_metric_lineage") or []
    if bm_rows:
        conn.executemany(
            """
            INSERT OR IGNORE INTO lineage_bi_metrics(
                bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
                metric_domain,via_table,usage_type,usage_alias,origin,updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            [
                (
                    r["bi_view_id"], r["bi_view_name"], r.get("bi_category", ""), r.get("bi_folder", ""),
                    r["metric_code"], r.get("metric_name", ""), r.get("metric_domain", ""),
                    r.get("via_table", ""), r.get("usage_type", "sql_ref"), r.get("usage_alias", ""),
                    r.get("origin", "gienbi_metric"), now,
                )
                for r in bm_rows
            ],
        )
    logger.info("治理库 v2.4 指标整合无损迁移完成: %d 条指标元信息、%d 条 BI 指标血缘", len(metrics_cat), len(bm_rows))


def _refresh_regulatory_review(conn: sqlite3.Connection, ont: dict[str, Any]) -> None:
    """刷新审查派生列，保留原始业务说明和其他目录属性。兼容没有审查数据的旧包。"""
    status = ont.get("regulatory_status")
    if not status:
        return
    groups = ont.get("field_summary") or []
    if not groups or len({x["group"] for x in groups}) != len(groups):
        raise ValueError("监管字段审查缺失或表名重复")
    rows = []
    for x in groups:
        counts = tuple(int(x[k]) for k in ("total", "verified", "partial", "todo"))
        if x["group"] not in status or min(counts) < 0 or counts[0] != sum(counts[1:]):
            raise ValueError("监管审查表名、字段数或分项不一致")
        rows.append((x["group"], x.get("file", ""), *counts))
    updates = [(v["final_mapping"], v["grade"], table) for table, v in status.items()]
    conn.execute("DELETE FROM ont_field_summary")
    conn.executemany(
        "INSERT INTO ont_field_summary(grp_name,file_name,total,verified,partial,todo) VALUES (?,?,?,?,?,?)",
        rows,
    )
    conn.executemany("UPDATE reg_mappings SET final_mapping=?,grade=? WHERE jg_table=?", updates)


def _migrate_ontology_v30(conn: sqlite3.Connection) -> None:
    """v3.0 无损融合迁移: 同步监管集市 v1.1 实证实体与新表、全量指标定义及资产目录 DWD 码值分析。"""
    p = DATA_DIR / "ontology_enriched.json"
    if not p.is_file():
        return
    data = json.loads(p.read_text(encoding="utf-8"))
    now = _now()
    ont = data.get("ontology") or {}

    _refresh_regulatory_review(conn, ont)

    # 1. 刷新基础本体实证表（监管集市 v1.1: 16 系统 / 50 编号 / 75 关系 / 52 术语 / 44 物理拓扑）
    if ont.get("systems"):
        conn.execute("DELETE FROM ont_systems")
        conn.executemany(
            "INSERT INTO ont_systems(layer,entity,members,desc_txt,status) VALUES (?,?,?,?,?)",
            [(x["layer"], x["entity"], x.get("members", ""), x.get("desc", ""), x.get("status", "")) for x in ont["systems"]],
        )
    if ont.get("identifications"):
        conn.execute("DELETE FROM ont_identifications")
        conn.executemany(
            "INSERT INTO ont_identifications(name,sample,location,system_name,semantic,status) VALUES (?,?,?,?,?,?)",
            [(x["name"], x.get("sample", ""), x.get("location", ""), x.get("system", ""), x.get("semantic", ""), x.get("status", "")) for x in ont["identifications"]],
        )
    if ont.get("relations"):
        conn.execute("DELETE FROM ont_relations")
        conn.executemany(
            "INSERT INTO ont_relations(source_ent,relation,target_ent,evidence,status) VALUES (?,?,?,?,?)",
            [(x["source"], x["relation"], x["target"], x.get("evidence", ""), x.get("status", "")) for x in ont["relations"]],
        )
    if ont.get("glossary"):
        conn.executemany(
            """
            INSERT INTO ont_glossary(term,category,mapped_table,definition,status,sort_order)
            VALUES (?,?,?,?,?,?)
            ON CONFLICT(term) DO UPDATE SET
                category=excluded.category,
                mapped_table=CASE WHEN excluded.mapped_table!='' THEN excluded.mapped_table ELSE ont_glossary.mapped_table END,
                definition=excluded.definition,
                status=excluded.status,
                sort_order=excluded.sort_order
            """,
            [
                (g["term"], g.get("category", "术语"), g.get("mapped_table", ""), g.get("definition", ""), g.get("status", "已验证"), int(g.get("sort_order") or 0))
                for g in ont["glossary"]
                if g.get("term")
            ],
        )
    if ont.get("topo_relations"):
        conn.execute("DELETE FROM ont_topo_relations WHERE origin != 'manual'")
        conn.executemany(
            """
            INSERT OR IGNORE INTO ont_topo_relations(
                src_domain,src_table,src_col,tgt_domain,tgt_table,tgt_col,
                rel_label,rel_kind,status,evidence,origin
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
            """,
            [
                (
                    r.get("src_domain", "DWD"), r["src_table"], r.get("src_col", ""),
                    r.get("tgt_domain", "ADS"), r["tgt_table"], r.get("tgt_col", ""),
                    r.get("rel_label", ""), r.get("rel_kind", "IDENTITY_JOIN"),
                    r.get("status", "VERIFIED"), r.get("evidence", ""), "seed",
                )
                for r in ont["topo_relations"]
                if r.get("src_table") and r.get("tgt_table")
            ],
        )
    if ont.get("topo_notes"):
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('ont_topo_notes', ?)",
            (json.dumps(ont["topo_notes"], ensure_ascii=False),),
        )

    # 2. 补齐监管集市新建 DWD / 36 ADS_JDS_DM / 13 集团主数据 ODS / 司库新增列（仅增补不覆写线上实测值）
    valid_layers = {d["id"] for d in LAYER_DEFS} - {"stg"}
    conn.execute("DELETE FROM meta_columns WHERE table_id LIKE 'tmp.%'")
    conn.execute("DELETE FROM meta_tables WHERE schema_name='tmp' OR layer='tmp'")
    discovered = data.get("discovered_tables") or {}
    for tid, tinfo in discovered.items():
        sch = tinfo.get("schema", "dwd").lower()
        tnm = tinfo.get("name", "").lower()
        if not tnm or sch not in valid_layers:
            continue
        cols = tinfo.get("columns") or []
        cn = tinfo.get("cn") or ""
        domain = "金融市场" if "_mkt_" in tnm else ("监管报送" if tnm.startswith("ads_jds_dm_") else ("主数据" if tnm.startswith("ods_mdm_") else ""))
        src_sys = "MDM" if tnm.startswith("ods_mdm_") else ("JDS" if tnm.startswith("ads_jds_") else "")
        conn.execute(
            """
            INSERT INTO meta_tables(
                id,schema_name,table_name,table_type,layer,db_comment,custom_cn,domain,source_sys,
                col_count,cn_col_count,std_col_count,in_live,is_temp,updated_at
            ) VALUES (?,?,?,'TABLE',?,?,?,?,?,?,?,?,1,0,?)
            ON CONFLICT(id) DO UPDATE SET
                db_comment=CASE WHEN meta_tables.db_comment='' AND excluded.db_comment!='' THEN excluded.db_comment ELSE meta_tables.db_comment END,
                domain=CASE WHEN meta_tables.domain='' AND excluded.domain!='' THEN excluded.domain ELSE meta_tables.domain END,
                updated_at=excluded.updated_at
            """,
            (tid, sch, tnm, sch, cn, cn, domain, src_sys, len(cols), sum(1 for c in cols if c.get("cn")), 0, now),
        )
        for c in cols:
            cname = str(c.get("name") or "").strip().upper()
            if not cname:
                continue
            ccn = str(c.get("cn") or "").strip()
            ctype = str(c.get("type") or "varchar(100)").strip()
            conn.execute(
                """
                INSERT INTO meta_columns(
                    table_id,ordinal_pos,column_name,data_type,is_nullable,db_comment,custom_cn,is_pk,de_code,code_set,code_set_name,issue_note,col_desc
                ) VALUES (?,?,?,?,'YES',?,?,0,'','','','','')
                ON CONFLICT(table_id, column_name) DO UPDATE SET
                    db_comment=CASE WHEN meta_columns.db_comment='' AND excluded.db_comment!='' THEN excluded.db_comment ELSE meta_columns.db_comment END,
                    custom_cn=CASE WHEN meta_columns.custom_cn='' AND excluded.custom_cn!='' THEN excluded.custom_cn ELSE meta_columns.custom_cn END
                """,
                (tid, int(c.get("pos") or 0), cname, ctype, ccn, ccn),
            )
        if cols:
            cnt_row = conn.execute(
                "SELECT COUNT(*) AS tc, SUM(CASE WHEN TRIM(COALESCE(custom_cn,''))!='' OR TRIM(COALESCE(db_comment,''))!='' THEN 1 ELSE 0 END) AS cc "
                "FROM meta_columns WHERE table_id=?",
                (tid,),
            ).fetchone()
            if cnt_row:
                conn.execute(
                    "UPDATE meta_tables SET col_count=?, cn_col_count=? WHERE id=?",
                    (int(cnt_row["tc"] or 0), int(cnt_row["cc"] or 0), tid),
                )

    # 3. 补齐监管集市独有解析的指标定义与 DWD->指标/ADS 血缘边（若已升级至 v4.0 生产高精度血缘则不再覆盖血缘表）
    has_v40_lin = bool(conn.execute("SELECT 1 FROM kv_meta WHERE k='migrated_lineage_v40'").fetchone())
    m_items = (data.get("metrics") or {}).get("items") or []
    for m in m_items:
        mc = str(m.get("metric_code") or "").strip().upper()
        if not mc:
            continue
        conn.execute(
            """
            INSERT OR IGNORE INTO meta_metrics(
                metric_code,metric_name,lvl1_type,lvl2_type,lvl3_type,metric_unit,metric_freq,metric_type,
                source_table,metric_desc,metric_exp,valid_dim,is_achieve,is_del,start_dt,end_dt,updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'',?,?,?,?)
            """,
            (
                mc, m.get("metric_name", ""), m.get("lvl1_type", ""), m.get("lvl2_type", ""), m.get("lvl3_type", ""),
                m.get("metric_unit", ""), m.get("metric_freq", ""), m.get("metric_type", ""),
                m.get("source_table", ""), m.get("metric_desc", ""), m.get("metric_exp", ""),
                m.get("valid_dim", ""), m.get("is_del", "0") or "0", m.get("start_dt", ""), m.get("end_dt", ""), now,
            ),
        )
        if has_v40_lin:
            continue
        # 补 DWD->metric 血缘边（若 dwd_sources 或 source_table 有明确 dwd 表）
        src_raw = f"{m.get('source_table', '')} {m.get('dwd_sources', '')}"
        for tbl_m in re.findall(r"\b((?:dwd|dim|ods|rec)_[a-z0-9_]+)\b", src_raw, re.I):
            tl = tbl_m.lower()
            sch = tl.split("_", 1)[0]
            if sch in ("dwd", "dim", "ods", "rec"):
                src_node = f"{sch}.{tl}"
                tgt_node = f"metric.{mc}"
                conn.execute(
                    "INSERT OR IGNORE INTO lineage_nodes(id,schema_name,name,cn,layer_rank,layer_label,node_type) VALUES (?,?,?,?,?,?,?)",
                    (tgt_node, "metric", mc, m.get("metric_name", mc), 6, "DWS指标", "metric"),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,?,?,?,?,?)",
                    (src_node, tgt_node, "ontology_v3", m.get("script", ""), 0, "实测", "table"),
                )
    if not has_v40_lin:
        conn.execute(
            "UPDATE lineage_edges SET edge_level='table' WHERE origin='ontology_v3' AND src NOT LIKE 'metric.%' AND edge_level='metric'"
        )

    # 4. 导入资产目录 DWD 码值分析（754 字段统计 + 4,597 生产枚举分布 + 冲突汇总）
    ea = data.get("enum_analysis") or {}
    efields = ea.get("fields") or []
    evalues = ea.get("values") or []
    if efields:
        conn.execute("DELETE FROM ont_field_enum_stats")
        conn.executemany(
            """
            INSERT OR REPLACE INTO ont_field_enum_stats(
                table_id,column_name,col_cn,direct_std,prev_std,reg_basis,bi_view_cnt,bi_views,
                script_ver,total_rows,non_null_rows,distinct_cnt,verified_cnt,conflict_cnt,missing_cnt,updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            [
                (
                    f["table_id"].lower(), f["column"].upper(), f.get("col_cn", ""), f.get("direct_std", ""),
                    f.get("prev_std", ""), f.get("reg_basis", ""), int(f.get("bi_view_cnt") or 0),
                    f.get("bi_views", ""), f.get("script_ver", ""), int(f.get("total_rows") or 0),
                    int(f.get("non_null_rows") or 0), int(f.get("distinct_cnt") or 0),
                    int(f.get("verified_cnt") or 0), int(f.get("conflict_cnt") or 0),
                    int(f.get("missing_cnt") or 0), now,
                )
                for f in efields
            ],
        )
        # 同步用实测绑定标准补齐 meta_columns 中缺失的 code_set（仅补空，不覆盖已有）
        for f in efields:
            std = str(f.get("direct_std") or "").strip()
            if std and std not in ("待引用", "未绑定", "无", "-", "—"):
                conn.execute(
                    "UPDATE meta_columns SET code_set=? WHERE table_id=? AND UPPER(column_name)=? AND TRIM(COALESCE(code_set,''))=''",
                    (std, f["table_id"].lower(), f["column"].upper()),
                )
    if evalues:
        conn.execute("DELETE FROM ont_field_enum_values")
        conn.executemany(
            """
            INSERT INTO ont_field_enum_values(
                table_id,column_name,val_kind,raw_code,cn_label,row_cnt,pct,
                verify_status,direct_std,transcode_ref,evidence
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
            """,
            [
                (
                    v["table_id"].lower(), v["column"].upper(), v.get("val_kind", "VALUE"),
                    str(v.get("raw_code", "")), v.get("cn_label", ""), int(v.get("row_cnt") or 0),
                    float(v.get("pct") or 0.0), v.get("verify_status", ""), v.get("direct_std", ""),
                    v.get("transcode_ref", ""), v.get("evidence", ""),
                )
                for v in evalues
            ],
        )
    if ea.get("summary"):
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('ont_enum_summary', ?)",
            (json.dumps(ea["summary"], ensure_ascii=False),),
        )
    if ea.get("multi_meaning_conflicts") is not None:
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('ont_multi_conflicts', ?)",
            (json.dumps(ea["multi_meaning_conflicts"], ensure_ascii=False),),
        )

    logger.info(
        "本体 v3.0 三向融合迁移完成: %d 系统 / %d 编号 / %d 关系 / %d 补齐表 / %d 码值字段 / %d 分布行",
        len(ont.get("systems") or []),
        len(ont.get("identifications") or []),
        len(ont.get("relations") or []),
        len(discovered),
        len(efields),
        len(evalues),
    )


def _migrate_align_bi_view_ids(conn: sqlite3.Connection) -> None:
    """无损对齐 lineage_bi_metrics.bi_view_id 到 bi_views.id（修复 32 位 GienBI UUID 失配）。"""
    hex_re = re.compile(r"^[0-9a-f]{32}$", re.I)
    bv_rows = conn.execute("SELECT id, name, source_metrics_json FROM bi_views").fetchall()
    bv_ids = {r["id"] for r in bv_rows}
    bv_by_name: dict[str, list[dict[str, Any]]] = {}
    for r in bv_rows:
        try:
            sm = set(json.loads(r["source_metrics_json"] or "[]"))
        except Exception:
            sm = set()
        bv_by_name.setdefault(r["name"], []).append({"id": r["id"], "metrics": sm})

    bm_rows = conn.execute(
        "SELECT id, bi_view_id, bi_view_name, metric_code FROM lineage_bi_metrics"
    ).fetchall()
    by_vid: dict[str, list[sqlite3.Row]] = {}
    for r in bm_rows:
        by_vid.setdefault(r["bi_view_id"], []).append(r)

    updated = 0
    for vid, rows in by_vid.items():
        if vid in bv_ids or not hex_re.match(vid or ""):
            continue
        vname = rows[0]["bi_view_name"] or vid
        cands = bv_by_name.get(vname) or []
        if len(cands) == 1:
            target_id = cands[0]["id"]
        elif len(cands) > 1:
            mcodes = {r["metric_code"] for r in rows}
            target_id = max(cands, key=lambda c: len(mcodes & c["metrics"]))["id"]
        else:
            target_id = vname
        if target_id == vid:
            continue
        for r in rows:
            exists = conn.execute(
                "SELECT 1 FROM lineage_bi_metrics WHERE bi_view_id=? AND metric_code=?",
                (target_id, r["metric_code"]),
            ).fetchone()
            if exists:
                conn.execute("DELETE FROM lineage_bi_metrics WHERE id=?", (r["id"],))
            else:
                conn.execute(
                    "UPDATE lineage_bi_metrics SET bi_view_id=? WHERE id=?",
                    (target_id, r["id"]),
                )
            updated += 1
    if updated:
        logger.info("BI 指标血缘 bi_view_id 无损对齐完成: 修正 %d 条记录", updated)
    conn.execute(
        "UPDATE lineage_edges SET edge_level='table' WHERE origin='ontology_v3' AND src NOT LIKE 'metric.%' AND edge_level='metric'"
    )


def _migrate_lineage_v40(conn: sqlite3.Connection) -> None:
    """v4.0 高精度生产血缘无损升级: 刷新 ODS/REC/DIM/DWD/DWS/ADS/BI 全链路表级 + DWS 指标级血缘。

    完整保留用户手工登记边 (origin IN ('manual','manual_sql'))、手工指标映射与 custom_* BI 视图。
    """
    lin = _read_seed("lineage")
    meta = lin.get("meta") or {}
    if not str(meta.get("version") or "").startswith("4."):
        return
    cat = _read_seed("catalog")
    now = _now()

    # 1. 快照保留全部用户手工数据
    manual_edges = [
        dict(r)
        for r in conn.execute(
            "SELECT src, tgt, origin, job, col_count, verify, edge_level, detail_json "
            "FROM lineage_edges WHERE origin IN ('manual', 'manual_sql')"
        ).fetchall()
    ]
    manual_nids: set[str] = set()
    for me in manual_edges:
        manual_nids.add(me["src"])
        manual_nids.add(me["tgt"])
    manual_nodes: list[dict[str, Any]] = []
    if manual_nids:
        ph = ", ".join("?" * len(manual_nids))
        manual_nodes = [
            dict(r)
            for r in conn.execute(
                f"SELECT id, schema_name, name, cn, layer_rank, layer_label, node_type, meta_json "
                f"FROM lineage_nodes WHERE id IN ({ph})",
                list(manual_nids),
            ).fetchall()
        ]
    manual_bm = [
        dict(r)
        for r in conn.execute(
            "SELECT bi_view_id, bi_view_name, bi_category, bi_folder, metric_code, metric_name, "
            "metric_domain, via_table, usage_type, usage_alias, origin, updated_at "
            "FROM lineage_bi_metrics WHERE origin IN ('manual', 'manual_sql')"
        ).fetchall()
    ]
    custom_views = [
        dict(r)
        for r in conn.execute(
            "SELECT id, name, category, folder_path, sql_preview FROM bi_views WHERE id LIKE 'custom_%'"
        ).fetchall()
    ]

    # 2. 刷新指标目录元数据 (含 live hub/is_del/metric_exp/valid_dim)
    metrics_cat = lin.get("metrics_catalog") or []
    if metrics_cat:
        conn.executemany(
            """
            INSERT INTO meta_metrics(metric_code,metric_name,lvl1_type,lvl2_type,lvl3_type,
                metric_unit,metric_freq,metric_type,source_table,metric_desc,
                metric_exp,valid_dim,is_achieve,is_del,start_dt,end_dt,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(metric_code) DO UPDATE SET
                metric_name=CASE WHEN excluded.metric_name!='' THEN excluded.metric_name ELSE meta_metrics.metric_name END,
                lvl1_type=CASE WHEN excluded.lvl1_type!='' THEN excluded.lvl1_type ELSE meta_metrics.lvl1_type END,
                lvl2_type=CASE WHEN excluded.lvl2_type!='' THEN excluded.lvl2_type ELSE meta_metrics.lvl2_type END,
                lvl3_type=CASE WHEN excluded.lvl3_type!='' THEN excluded.lvl3_type ELSE meta_metrics.lvl3_type END,
                metric_unit=CASE WHEN excluded.metric_unit!='' THEN excluded.metric_unit ELSE meta_metrics.metric_unit END,
                metric_freq=CASE WHEN excluded.metric_freq!='' THEN excluded.metric_freq ELSE meta_metrics.metric_freq END,
                metric_type=CASE WHEN excluded.metric_type!='' THEN excluded.metric_type ELSE meta_metrics.metric_type END,
                source_table=CASE WHEN excluded.source_table!='' THEN excluded.source_table ELSE meta_metrics.source_table END,
                metric_desc=CASE WHEN excluded.metric_desc!='' THEN excluded.metric_desc ELSE meta_metrics.metric_desc END,
                metric_exp=CASE WHEN excluded.metric_exp!='' THEN excluded.metric_exp ELSE meta_metrics.metric_exp END,
                valid_dim=CASE WHEN excluded.valid_dim!='' THEN excluded.valid_dim ELSE meta_metrics.valid_dim END,
                is_achieve=excluded.is_achieve,
                is_del=excluded.is_del,
                start_dt=excluded.start_dt,
                end_dt=excluded.end_dt,
                updated_at=excluded.updated_at
            """,
            [
                (
                    m["metric_code"], m.get("metric_name", ""), m.get("lvl1_type", ""),
                    m.get("lvl2_type", ""), m.get("lvl3_type", ""), m.get("metric_unit", ""),
                    m.get("metric_freq", ""), m.get("metric_type", ""), m.get("source_table", ""),
                    m.get("metric_desc", ""), m.get("metric_exp", ""), m.get("valid_dim", ""),
                    m.get("is_achieve", ""), m.get("is_del", "0") or "0",
                    m.get("start_dt", ""), m.get("end_dt", ""), now,
                )
                for m in metrics_cat
                if m.get("metric_code")
            ],
        )

    # 3. 刷新非自定义 BI 数据集（全量对齐线上 GienBI 364 个有效数据集，含 dashboards_json）
    bi_seed = cat.get("bi_views") or []
    if bi_seed:
        conn.execute("DELETE FROM bi_views WHERE id NOT LIKE 'custom_%'")
        conn.executemany(
            """
            INSERT OR REPLACE INTO bi_views(
                id,name,category,folder_path,source_tables_json,source_metrics_json,
                dashboards_json,metric_mode,sql_preview,updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?)
            """,
            [
                (
                    v["id"], v["name"], v.get("category", "综合分析"), v.get("folder_path", ""),
                    json.dumps(v.get("source_tables") or [], ensure_ascii=False),
                    json.dumps(v.get("source_metrics") or [], ensure_ascii=False),
                    json.dumps(v.get("dashboards") or [], ensure_ascii=False),
                    v.get("metric_mode", "table_only"),
                    v.get("sql_preview", ""), now,
                )
                for v in bi_seed
            ],
        )

    # 4. 清理已 DROP 的冗余 DWS 拆分表并增补新发现的生产在库核心表
    for dt in DROPPED_LINEAGE_TABLES:
        conn.execute("DELETE FROM meta_tables WHERE id=?", (dt,))
    for t in cat.get("tables") or []:
        tid = str(t.get("id") or "").lower()
        if not tid or tid in DROPPED_LINEAGE_TABLES:
            continue
        conn.execute(
            """
            INSERT INTO meta_tables(
                id,schema_name,table_name,table_type,layer,db_comment,custom_cn,domain,source_sys,
                pk_cols,load_strategy,owner_dept,biz_desc,col_count,cn_col_count,std_col_count,
                row_count_ref,verify_status,is_temp,in_live,updated_at
            ) VALUES (?,?,?,?,?,?,'',?,?,?,?,'','',?,?,?,?,?,?,1,?)
            ON CONFLICT(id) DO UPDATE SET
                db_comment=CASE WHEN meta_tables.db_comment='' AND excluded.db_comment!='' THEN excluded.db_comment ELSE meta_tables.db_comment END,
                table_type=excluded.table_type
            """,
            (
                tid, t["schema"].lower(), t["table"], t.get("type", "TABLE"),
                t.get("layer", t["schema"]).lower(), t.get("cn", ""),
                t.get("domain", ""), t.get("source_sys", ""), t.get("pk", ""),
                t.get("load_strategy", ""),
                int(t.get("col_count") or 0), int(t.get("cn_col_count") or 0),
                int(t.get("std_col_count") or 0), int(t.get("row_count_ref") or 0),
                t.get("verify_status", ""), 1 if t.get("is_temp") else 0, now,
            ),
        )

    # 5. 全量重建高精度 v4.0 血缘节点、边、字段血缘与 BI 指标血缘
    conn.execute("DELETE FROM lineage_nodes")
    conn.execute("DELETE FROM lineage_edges")
    conn.execute("DELETE FROM lineage_bi_metrics")
    conn.execute("DELETE FROM lineage_col_edges")

    conn.executemany(
        """
        INSERT OR IGNORE INTO lineage_nodes(
            id,schema_name,name,cn,layer_rank,layer_label,node_type,meta_json
        ) VALUES (?,?,?,?,?,?,?,?)
        """,
        [
            (
                n["id"], n.get("schema", ""), n["name"], n.get("cn", ""),
                int(n["layer_rank"]) if n.get("layer_rank") is not None else 4,
                n.get("layer_label", ""), n.get("node_type", "table"),
                json.dumps(n.get("meta") or {}, ensure_ascii=False),
            )
            for n in lin.get("nodes") or []
        ],
    )
    conn.executemany(
        """
        INSERT OR IGNORE INTO lineage_edges(
            src,tgt,origin,job,col_count,verify,edge_level,detail_json
        ) VALUES (?,?,?,?,?,?,?,?)
        """,
        [
            (
                e["src"], e["tgt"], e.get("origin", "dsmp_online"), e.get("job", ""),
                int(e.get("col_count") or 0), e.get("verify", ""),
                e.get("edge_level") or ("metric" if str(e["src"]).startswith("metric.") and str(e["tgt"]).startswith("bi.") else "table"),
                json.dumps(e.get("detail") or {}, ensure_ascii=False),
            )
            for e in lin.get("edges") or []
        ],
    )
    conn.executemany(
        """
        INSERT OR IGNORE INTO lineage_col_edges(
            src_table,src_col,tgt_table,tgt_col,expr,origin
        ) VALUES (?,?,?,?,?,?)
        """,
        [
            (
                c["src_table"], c.get("src_col", ""), c["tgt_table"], c["tgt_col"],
                c.get("expr", ""), c.get("origin", "生产DDP血缘"),
            )
            for c in lin.get("column_lineage") or []
        ],
    )
    conn.executemany(
        """
        INSERT OR IGNORE INTO lineage_bi_metrics(
            bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
            metric_domain,via_table,usage_type,usage_alias,origin,updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        [
            (
                r["bi_view_id"], r["bi_view_name"], r.get("bi_category", ""), r.get("bi_folder", ""),
                r["metric_code"], r.get("metric_name", ""), r.get("metric_domain", ""),
                r.get("via_table", ""), r.get("usage_type", "sql_ref"), r.get("usage_alias", ""),
                r.get("origin", "gienbi_metric"), now,
            )
            for r in lin.get("bi_metric_lineage") or []
        ],
    )

    # 6. 恢复用户自定义 BI 视图与手工登记的血缘节点/边/BI指标映射
    for cv in custom_views:
        sync_single_bi_view_lineage(
            conn, cv["id"], cv["name"], cv["category"], cv["sql_preview"], folder_path=cv.get("folder_path", "")
        )
    for mn in manual_nodes:
        conn.execute(
            "INSERT OR IGNORE INTO lineage_nodes(id,schema_name,name,cn,layer_rank,layer_label,node_type,meta_json) VALUES (?,?,?,?,?,?,?,?)",
            (
                mn["id"], mn["schema_name"], mn["name"], mn["cn"],
                int(mn["layer_rank"]), mn["layer_label"], mn["node_type"], mn.get("meta_json") or "{}",
            ),
        )
    for me in manual_edges:
        conn.execute(
            "INSERT OR REPLACE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level,detail_json) VALUES (?,?,?,?,?,?,?,?)",
            (
                me["src"], me["tgt"], me["origin"], me["job"],
                int(me.get("col_count") or 0), me["verify"], me["edge_level"], me.get("detail_json") or "{}",
            ),
        )
    for mb in manual_bm:
        conn.execute(
            """
            INSERT OR REPLACE INTO lineage_bi_metrics(
                bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
                metric_domain,via_table,usage_type,usage_alias,origin,updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                mb["bi_view_id"], mb["bi_view_name"], mb["bi_category"], mb["bi_folder"],
                mb["metric_code"], mb["metric_name"], mb["metric_domain"], mb["via_table"],
                mb["usage_type"], mb["usage_alias"], mb["origin"], mb["updated_at"],
            ),
        )

    # 7. 持久化 v4.0 血缘元数据摘要（含采集时间、分层矩阵与统计）
    conn.execute(
        "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('lineage_v40_meta', ?)",
        (json.dumps(meta, ensure_ascii=False),),
    )
    flow_sum = meta.get("dm_flow_summary") or []
    if flow_sum:
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('flow_summary', ?)",
            (json.dumps(flow_sum, ensure_ascii=False),),
        )
    logger.info(
        "高精度血缘 v4.0 无损迁移完成: %d 节点 / %d 边 / %d 字段血缘 / %d BI指标链 (保留 %d 人工边, %d 自定义BI视图)",
        len(lin.get("nodes") or []),
        len(lin.get("edges") or []),
        len(lin.get("column_lineage") or []),
        len(lin.get("bi_metric_lineage") or []),
        len(manual_edges),
        len(custom_views),
    )


def _migrate_field_row_lineage_v41(conn: sqlite3.Connection) -> None:
    """无损升级至 v4.1 全链路字段级 + DWS 指标行级血缘（保留人工字段边）。"""
    lin = _read_seed("lineage")
    col_edges = lin.get("column_lineage") or []
    if not col_edges:
        return
    # 确保新增的 metric.* / bi.* 节点入库（不覆盖已有节点）
    conn.executemany(
        """
        INSERT OR IGNORE INTO lineage_nodes(
            id,schema_name,name,cn,layer_rank,layer_label,node_type,meta_json
        ) VALUES (?,?,?,?,?,?,?,?)
        """,
        [
            (
                n["id"], n.get("schema", ""), n["name"], n.get("cn", ""),
                int(n["layer_rank"]) if n.get("layer_rank") is not None else 4,
                n.get("layer_label", ""), n.get("node_type", "table"),
                json.dumps(n.get("meta") or {}, ensure_ascii=False),
            )
            for n in lin.get("nodes") or []
        ],
    )
    # 无损替换非人工字段/行级血缘边
    conn.execute("DELETE FROM lineage_col_edges WHERE origin NOT IN ('manual', '手工登记')")
    conn.executemany(
        """
        INSERT OR IGNORE INTO lineage_col_edges(
            src_table,src_col,tgt_table,tgt_col,expr,origin
        ) VALUES (?,?,?,?,?,?)
        """,
        [
            (
                c["src_table"], c.get("src_col", ""), c["tgt_table"], c["tgt_col"],
                c.get("expr", ""), c.get("origin", "ADMS开发血缘"),
            )
            for c in col_edges
        ],
    )
    meta = dict(lin.get("meta") or {})
    row = conn.execute("SELECT v FROM kv_meta WHERE k='lineage_v40_meta'").fetchone()
    if row:
        try:
            old_meta = json.loads(row[0])
            old_meta.update({
                "version": meta.get("version") or "4.1.0",
                "col_lineage_count": conn.execute("SELECT COUNT(*) FROM lineage_col_edges").fetchone()[0],
                "col_lineage_summary": meta.get("col_lineage_summary") or {},
                "updated_at": meta.get("updated_at") or _now(),
            })
            conn.execute("UPDATE kv_meta SET v=? WHERE k='lineage_v40_meta'", (json.dumps(old_meta, ensure_ascii=False),))
        except Exception:
            pass
    logger.info("全链路字段+指标行级血缘 v4.1 无损升级完成: %d 条字段/行级血缘边", len(col_edges))


def verified_generated_fields(table: str) -> dict[str, str]:
    """返回无物理源字段的已核验生成规则，保留脚本版本。"""
    record = _read_seed("verified_field_lineage")["tables"].get(table.strip().lower())
    if not record:
        return {}
    return {name: f"{rule} 依据：{record['evidence']}。" for name, rule in record["generated"].items()}


def _sync_verified_fields(conn: sqlite3.Connection, *, rebuilt: bool = False) -> None:
    package = _read_seed("verified_field_lineage")
    revision = package["revision"]
    previous = conn.execute("SELECT v FROM kv_meta WHERE k='verified_field_lineage'").fetchone()
    if not rebuilt and previous and previous[0] == revision:
        return
    origin = "生产调度脚本核验"
    conn.execute("DELETE FROM lineage_col_edges WHERE origin=?", (origin,))
    for table, record in package["tables"].items():
        conn.executemany(
            "INSERT OR IGNORE INTO lineage_col_edges(src_table,src_col,tgt_table,tgt_col,expr,origin) VALUES(?,?,?,?,?,?)",
            [(record["source"], src, table, dest, f"{rule} · {record['evidence']}", origin)
             for src, dest, rule in record["mappings"]],
        )
    row = conn.execute("SELECT v FROM kv_meta WHERE k='lineage_v40_meta'").fetchone()
    if row:
        meta = json.loads(row[0])
        meta["col_lineage_count"] = conn.execute("SELECT COUNT(*) FROM lineage_col_edges").fetchone()[0]
        conn.execute("UPDATE kv_meta SET v=? WHERE k='lineage_v40_meta'", (json.dumps(meta, ensure_ascii=False),))
    conn.execute("INSERT OR REPLACE INTO kv_meta(k,v) VALUES('verified_field_lineage',?)", (revision,))


def force_refresh_lineage_v40() -> None:
    """显式重刷本地治理库的 v4.0 生产高精度血缘数据（供 build_prod_lineage.py 调用）。"""
    conn = _connect()
    try:
        conn.executescript(SCHEMA_SQL)
        _ensure_schema_columns(conn)
        _migrate_lineage_v40(conn)
        _sync_verified_fields(conn, rebuilt=True)
        conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_lineage_v40', ?)", (_now(),))
        conn.commit()
    finally:
        conn.close()


def force_refresh_ontology_v30() -> None:
    """显式重刷本地治理库的 v3.0 本体融合数据（供 sync_enterprise_ontology.py 调用）。"""
    conn = _connect()
    try:
        conn.executescript(SCHEMA_SQL)
        _ensure_schema_columns(conn)
        _migrate_ontology_v30(conn)
        conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_ontology_v30', ?)", (_now(),))
        conn.commit()
    finally:
        conn.close()


def ensure_initialized() -> None:
    """确保 SQLite 表结构已创建; 若为空库则从随包内置种子初始化一次, 旧库自动无损迁移。"""
    global _initialized_path
    cur_path = str(db_path())
    if _initialized_path == cur_path and Path(cur_path).is_file():
        return
    with _init_lock:
        if _initialized_path == cur_path and Path(cur_path).is_file():
            return
        conn = _connect()
        try:
            conn.executescript(SCHEMA_SQL)
            _ensure_schema_columns(conn)
            row = conn.execute("SELECT v FROM kv_meta WHERE k = 'seeded_v2'").fetchone()
            if not row:
                _bootstrap_from_seeds(conn)
                _migrate_ontology_v30(conn)
                _migrate_align_bi_view_ids(conn)
                _migrate_lineage_v40(conn)
                now = _now()
                conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('seeded_v2', ?)", (now,))
                conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_bi_metrics_v1', ?)", (now,))
                conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_ontology_v1', ?)", (now,))
                conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_consolidation_v24', ?)", (now,))
                conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_consolidation_v241', ?)", (now,))
                conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_ontology_v30', ?)", (now,))
                conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_bi_view_id_align_v1', ?)", (now,))
                conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_lineage_v40', ?)", (now,))
                conn.commit()
            else:
                mig = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_bi_metrics_v1'").fetchone()
                if not mig:
                    _migrate_bi_metrics_from_seeds(conn)
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_bi_metrics_v1', ?)", (_now(),))
                    conn.commit()
                mig_ont = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_ontology_v1'").fetchone()
                if not mig_ont:
                    _migrate_ontology_v1(conn)
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_ontology_v1', ?)", (_now(),))
                    conn.commit()
                mig_v24 = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_consolidation_v24'").fetchone()
                mig_v241 = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_consolidation_v241'").fetchone()
                if not mig_v24 or not mig_v241:
                    _migrate_consolidation_v24(conn)
                    now_mig = _now()
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_consolidation_v24', ?)", (now_mig,))
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_consolidation_v241', ?)", (now_mig,))
                    conn.commit()
                mig_v30 = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_ontology_v30'").fetchone()
                if not mig_v30:
                    _migrate_ontology_v30(conn)
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_ontology_v30', ?)", (_now(),))
                    conn.commit()
                mig_bi_align = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_bi_view_id_align_v1'").fetchone()
                if not mig_bi_align:
                    _migrate_align_bi_view_ids(conn)
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_bi_view_id_align_v1', ?)", (_now(),))
                    conn.commit()
                mig_v3_edge = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_ontology_v3_edge_level_v1'").fetchone()
                if not mig_v3_edge:
                    conn.execute(
                        "UPDATE lineage_edges SET edge_level='table' WHERE origin='ontology_v3' AND src NOT LIKE 'metric.%' AND edge_level='metric'"
                    )
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_ontology_v3_edge_level_v1', ?)", (_now(),))
                    conn.commit()
                mig_v40 = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_lineage_v40'").fetchone()
                if not mig_v40:
                    _migrate_lineage_v40(conn)
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_lineage_v40', ?)", (_now(),))
                    conn.commit()
                mig_v41 = conn.execute("SELECT v FROM kv_meta WHERE k = 'migrated_field_row_lineage_v41'").fetchone()
                if not mig_v41:
                    _migrate_field_row_lineage_v41(conn)
                    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('migrated_field_row_lineage_v41', ?)", (_now(),))
                    conn.commit()
            if not conn.execute("SELECT 1 FROM kv_meta WHERE k='demo_field_sources_v1'").fetchone():
                seed = _read_seed("lineage")
                fields = [r for r in seed["column_lineage"] if r["origin"] == "demo"]
                if not fields:
                    raise ValueError("缺少合成演示字段映射")
                with conn:
                    conn.execute("DELETE FROM lineage_col_edges WHERE origin='demo'")
                    conn.executemany(
                        "INSERT OR IGNORE INTO lineage_col_edges(src_table,src_col,tgt_table,tgt_col,expr,origin) "
                        "VALUES(:src_table,:src_col,:tgt_table,:tgt_col,:expr,:origin)", fields)
                    row = conn.execute("SELECT v FROM kv_meta WHERE k='lineage_v40_meta'").fetchone()
                    if row:
                        meta = json.loads(row[0])
                        meta["col_lineage_count"] = conn.execute("SELECT COUNT(*) FROM lineage_col_edges").fetchone()[0]
                        conn.execute("UPDATE kv_meta SET v=? WHERE k='lineage_v40_meta'", (json.dumps(meta, ensure_ascii=False),))
                    conn.execute("INSERT INTO kv_meta(k,v) VALUES('demo_field_sources_v1',?)", (_now(),))
            with conn:
                _sync_verified_fields(conn)
        finally:
            conn.close()
        _initialized_path = cur_path


def reset_init_flag() -> None:
    global _initialized_path
    with _init_lock:
        _initialized_path = None


def _bootstrap_from_seeds(conn: sqlite3.Connection) -> None:
    """首次初始化:将内置治理种子导入 SQLite 可维护配置库。"""
    t0 = time.time()
    now = _now()
    cat = _read_seed("catalog")
    std = _read_seed("standards")
    lin = _read_seed("lineage")
    ods_cols = _read_seed("ods_columns")

    # 1. meta_tables
    t_rows = []
    for t in cat.get("tables") or []:
        t_rows.append((
            t["id"].lower(), t["schema"].lower(), t["table"], t.get("type", "TABLE"),
            t.get("layer", t["schema"]).lower(), t.get("cn", ""), "",
            t.get("domain", ""), t.get("source_sys", ""), t.get("pk", ""),
            t.get("load_strategy", ""), "", "",
            int(t.get("col_count") or 0), int(t.get("cn_col_count") or 0),
            int(t.get("std_col_count") or 0), int(t.get("row_count_ref") or 0),
            t.get("verify_status", ""), 1 if t.get("is_temp") else 0, 0, now,
        ))
    conn.executemany(
        "INSERT OR IGNORE INTO meta_tables VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        t_rows,
    )

    # 2. meta_columns (核心层 + ODS 34,439 列)
    c_rows = []
    for tid, cols in (cat.get("table_columns") or {}).items():
        tid_l = tid.lower()
        for i, c in enumerate(cols):
            c_rows.append((
                tid_l, int(c.get("pos") or (i + 1)), c["name"], c.get("type", ""),
                c.get("nullable", ""), c.get("cn", ""), "", 1 if c.get("pk") else 0,
                c.get("de_code", ""), c.get("code_set", ""), c.get("code_set_name", ""),
                c.get("issue", ""), c.get("desc", ""),
            ))
    for tbl_l, cols in (ods_cols or {}).items():
        tid_l = f"ods.{tbl_l.lower()}"
        for i, c in enumerate(cols):
            c_rows.append((
                tid_l, i + 1, c[0], c[2] if len(c) > 2 else "", "YES",
                c[1] if len(c) > 1 else "", "", 0, "", "", "", "", "",
            ))
    conn.executemany(
        "INSERT OR IGNORE INTO meta_columns VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        c_rows,
    )

    # 3. standards
    conn.executemany(
        "INSERT OR IGNORE INTO std_elements VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [
            (
                e["code"], e["name"], e.get("domain", ""), e.get("obj", ""), e.get("definition", ""),
                e.get("logic_type", ""), e.get("tech_spec", ""), e.get("format", ""), e.get("unit", ""),
                e.get("code_set", ""), e.get("scope", ""), int(e.get("dw_cnt") or 0), int(e.get("jg_cnt") or 0),
                e.get("status", ""), e.get("basis", ""), e.get("rule_ids", ""), e.get("pref_col", ""),
                e.get("dw_rep", ""), e.get("jg_rep", ""), e.get("issue", ""), e.get("jg_req", ""), now,
            )
            for e in std.get("elements") or []
        ],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO std_codesets VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [
            (
                c["no"], c["name"], c.get("status", ""), int(c.get("dw_ref_cnt") or 0),
                int(c.get("jg_ref_cnt") or 0), int(c.get("unique_cnt") or 0), int(c.get("multi_cnt") or 0),
                c.get("multi_codes", ""), c.get("sample", ""), c.get("dw_ref_sample", ""),
                c.get("jg_ref_sample", ""), c.get("busi_def", ""), c.get("basis", ""),
                c.get("classify", ""), 1 if c.get("prod_registered") else 0, 0, now,
            )
            for c in std.get("code_sets") or []
        ],
    )
    cv_rows = []
    for no, vals in (std.get("code_values") or {}).items():
        for v in vals:
            cv_rows.append((no, str(v[0]), str(v[1]), str(v[2]), str(v[3]), int(v[4] or 0), "seed"))
    conn.executemany(
        "INSERT OR IGNORE INTO std_code_values(code_set,code,label,source,prod_status,prod_hits,origin) VALUES (?,?,?,?,?,?,?)",
        cv_rows,
    )
    conn.executemany(
        "INSERT OR IGNORE INTO std_field_mappings(de_code,de_name,side,schema_name,table_name,column_name,col_cn,col_type,is_pk,code_set,code_set_name,table_cn,issue,origin) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [
            (
                f.get("de_code", ""), f.get("de_name", ""), f.get("side", "中台"),
                f.get("schema", "dwd").lower(), f.get("table", ""), f.get("column", ""),
                f.get("col_cn", ""), f.get("col_type", ""), 1 if f.get("pk") else 0,
                f.get("code_set", ""), f.get("code_set_name", ""), f.get("table_cn", ""),
                f.get("issue", ""), "seed",
            )
            for f in std.get("field_mappings") or []
        ],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO std_ods2dw_summary VALUES (?,?,?,?,?,?)",
        [
            (x["standard_no"], x.get("standard_name", ""), x.get("ods_sys", ""), x["ods_table"], x["ods_col"], int(x.get("code_cnt") or 0))
            for x in std.get("prod_ods2dw_summary") or []
        ],
    )
    conn.executemany(
        "INSERT INTO std_cross_maps(dw_set,dw_set_name,dw_code,dw_label,jg_set,jg_set_name,jg_code,jg_label,result,condition_txt) VALUES (?,?,?,?,?,?,?,?,?,?)",
        [
            (x.get("dw_set",""), x.get("dw_set_name",""), x.get("dw_code",""), x.get("dw_label",""),
             x.get("jg_set",""), x.get("jg_set_name",""), x.get("jg_code",""), x.get("jg_label",""),
             x.get("result",""), x.get("condition",""))
            for x in std.get("cross_code_maps") or []
        ],
    )
    conn.executemany(
        "INSERT INTO std_verified_rules(jg_field,domain,jg_vals,dw_col,rule_txt,status) VALUES (?,?,?,?,?,?)",
        [
            (x.get("jg_field",""), x.get("domain",""), x.get("jg_vals",""), x.get("dw_col",""), x.get("rule",""), x.get("status",""))
            for x in std.get("verified_code_rules") or []
        ],
    )
    conn.executemany(
        "INSERT INTO std_caliber(domain,topic,evidence,handling,std_codes,dw_fields,jg_fields,code_sets) VALUES (?,?,?,?,?,?,?,?)",
        [
            (x.get("domain",""), x.get("topic",""), x.get("evidence",""), x.get("handling",""),
             x.get("std_codes",""), x.get("dw_fields",""), x.get("jg_fields",""), x.get("code_sets",""))
            for x in std.get("caliber_notes") or []
        ],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO std_quality_rules VALUES (?,?,?,?,?,?,?)",
        [
            (q["id"], q["name"], q.get("basis",""), q.get("condition",""), q.get("method",""), q.get("handling",""), int(q.get("bound_count") or 0))
            for q in std.get("quality_rules") or []
        ],
    )

    # 4. ontology & BI views & regulatory
    ont = cat.get("ontology") or {}
    conn.executemany(
        "INSERT INTO ont_systems(layer,entity,members,desc_txt,status) VALUES (?,?,?,?,?)",
        [(x["layer"], x["entity"], x.get("members",""), x.get("desc",""), x.get("status","")) for x in ont.get("systems") or []],
    )
    conn.executemany(
        "INSERT INTO ont_identifications(name,sample,location,system_name,semantic,status) VALUES (?,?,?,?,?,?)",
        [(x["name"], x.get("sample",""), x.get("location",""), x.get("system",""), x.get("semantic",""), x.get("status","")) for x in ont.get("identifications") or []],
    )
    conn.executemany(
        "INSERT INTO ont_relations(source_ent,relation,target_ent,evidence,status) VALUES (?,?,?,?,?)",
        [(x["source"], x["relation"], x["target"], x.get("evidence",""), x.get("status","")) for x in ont.get("relations") or []],
    )
    conn.executemany(
        "INSERT INTO ont_field_summary(grp_name,file_name,total,verified,partial,todo) VALUES (?,?,?,?,?,?)",
        [(x["group"], x.get("file",""), int(x.get("total") or 0), int(x.get("verified") or 0), int(x.get("partial") or 0), int(x.get("todo") or 0)) for x in ont.get("field_summary") or []],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO ont_bl_tables(table_name,col_cnt,note) VALUES (?,?,?)",
        [(x["table"], int(x.get("cols") or 0), x.get("note", "")) for x in ont.get("bl_tables") or []],
    )
    _seed_ontology_extras(conn, ont)
    conn.executemany(
        "INSERT OR IGNORE INTO bi_views(id,name,category,folder_path,source_tables_json,source_metrics_json,dashboards_json,metric_mode,sql_preview,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
        [
            (
                v["id"], v["name"], v.get("category", "综合分析"), v.get("folder_path", ""),
                json.dumps(v.get("source_tables") or [], ensure_ascii=False),
                json.dumps(v.get("source_metrics") or [], ensure_ascii=False),
                json.dumps(v.get("dashboards") or [], ensure_ascii=False),
                v.get("metric_mode", "table_only"),
                v.get("sql_preview", ""), now,
            )
            for v in cat.get("bi_views") or []
        ],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO meta_metrics(metric_code,metric_name,lvl1_type,lvl2_type,lvl3_type,metric_unit,metric_freq,metric_type,source_table,metric_desc,metric_exp,valid_dim,is_achieve,is_del,start_dt,end_dt,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [
            (
                m["metric_code"], m.get("metric_name", ""), m.get("lvl1_type", ""),
                m.get("lvl2_type", ""), m.get("lvl3_type", ""), m.get("metric_unit", ""),
                m.get("metric_freq", ""), m.get("metric_type", ""), m.get("source_table", ""),
                m.get("metric_desc", ""), m.get("metric_exp", ""), m.get("valid_dim", ""),
                m.get("is_achieve", ""), m.get("is_del", "0") or "0",
                m.get("start_dt", ""), m.get("end_dt", ""), now,
            )
            for m in lin.get("metrics_catalog") or []
            if m.get("metric_code")
        ],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO reg_mappings VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        [
            (r["jg_table"], r.get("cn",""), r.get("existing_dw",""), r.get("need_new_dw",""), r.get("desc",""),
             r.get("other_dw",""), r.get("final_mapping",""), r.get("grade",""), int(r.get("row_count") or 0),
             r.get("source_sys",""), r.get("load_strategy",""))
            for r in cat.get("regulatory_mappings") or []
        ],
    )

    # 5. lineage
    conn.executemany(
        "INSERT OR IGNORE INTO lineage_nodes(id,schema_name,name,cn,layer_rank,layer_label,node_type,meta_json) VALUES (?,?,?,?,?,?,?,?)",
        [
            (n["id"], n.get("schema",""), n["name"], n.get("cn",""),
             int(n["layer_rank"]) if n.get("layer_rank") is not None else 4,
             n.get("layer_label",""), n.get("node_type","table"),
             json.dumps(n.get("meta") or {}, ensure_ascii=False))
            for n in lin.get("nodes") or []
        ],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level,detail_json) VALUES (?,?,?,?,?,?,?,?)",
        [
            (
                e["src"], e["tgt"], e.get("origin","seed"), e.get("job",""),
                int(e.get("col_count") or 0), e.get("verify",""),
                e.get("edge_level") or ("metric" if str(e["src"]).startswith("metric.") and str(e["tgt"]).startswith("bi.") else "table"),
                json.dumps(e.get("detail") or {}, ensure_ascii=False),
            )
            for e in lin.get("edges") or []
        ],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO lineage_col_edges(src_table,src_col,tgt_table,tgt_col,expr,origin) VALUES (?,?,?,?,?,?)",
        [
            (c["src_table"], c.get("src_col",""), c["tgt_table"], c["tgt_col"], c.get("expr",""), c.get("origin","seed"))
            for c in lin.get("column_lineage") or []
        ],
    )
    conn.executemany(
        """
        INSERT OR IGNORE INTO lineage_bi_metrics(
            bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
            metric_domain,via_table,usage_type,usage_alias,origin,updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        [
            (
                r["bi_view_id"], r["bi_view_name"], r.get("bi_category", ""), r.get("bi_folder", ""),
                r["metric_code"], r.get("metric_name", ""), r.get("metric_domain", ""),
                r.get("via_table", ""), r.get("usage_type", "sql_ref"), r.get("usage_alias", ""),
                r.get("origin", "gienbi_metric"), now,
            )
            for r in lin.get("bi_metric_lineage") or []
        ],
    )

    # 保存可选静态参考统计(如中台开发作业分组分布)
    flow_sum = (lin.get("meta") or {}).get("dm_flow_summary") or []
    conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('flow_summary', ?)", (json.dumps(flow_sum, ensure_ascii=False),))
    logger.info("治理配置库初始化完成(%.0fms): %d 表, %d 列", (time.time() - t0) * 1000, len(t_rows), len(c_rows))


def query_all(sql: str, params: tuple | list = ()) -> list[dict[str, Any]]:
    ensure_initialized()
    conn = _connect()
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def query_one(sql: str, params: tuple | list = ()) -> Optional[dict[str, Any]]:
    ensure_initialized()
    conn = _connect()
    try:
        r = conn.execute(sql, params).fetchone()
        return dict(r) if r else None
    finally:
        conn.close()


def execute_write(sql: str, params: tuple | list = ()) -> int:
    ensure_initialized()
    conn = _connect()
    try:
        cur = conn.execute(sql, params)
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


# --------------------------------------------------------------- SQL 血缘自动解析纯函数(表级 + 指标级)
def strip_sql_comments(sql_text: str) -> str:
    """去除 SQL 单行注释(-- ...)与块注释(/* ... */)，完整保留单/双引号字面量。"""
    s = sql_text or ""
    out: list[str] = []
    i, n = 0, len(s)
    while i < n:
        ch = s[i]
        if ch in ("'", '"'):
            q = ch
            j = i + 1
            while j < n:
                if s[j] == q:
                    if j + 1 < n and s[j + 1] == q:
                        j += 2
                        continue
                    j += 1
                    break
                j += 1
            out.append(s[i:j])
            i = j
        elif ch == "-" and i + 1 < n and s[i + 1] == "-":
            j = s.find("\n", i)
            out.append(" ")
            i = n if j == -1 else j
        elif ch == "/" and i + 1 < n and s[i + 1] == "*":
            j = s.find("*/", i + 2)
            out.append(" ")
            i = n if j == -1 else j + 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def normalize_table_ref(schema: str, table: str) -> Optional[str]:
    """将标准数仓表及 GienBI 别名库引用(gbase_ai/gbase_report)规范化为 schema.table。"""
    sl = (schema or "").strip().lower()
    tl = (table or "").strip().lower()
    if not sl or not tl:
        return None
    if sl in _KNOWN_SCHEMAS:
        return f"{sl}.{tl}"
    if sl in _ALIAS_SCHEMAS:
        # Preserve named views in their owner schema. Only physical copies map by prefix.
        if tl.startswith("v_"):
            return f"{sl}.{tl}"
        for pref, real_sch in _PREFIX_TO_SCHEMA:
            if tl.startswith(pref):
                return f"{real_sch}.{tl}"
        return None
    return f"{sl}.{tl}"


def infer_metric_val_table(metric_code: str) -> str:
    """按生产双结果表真实路由判定指标归属结果表（仅 ST-ACS / ST-BIL / ST-RSK / ST-DPT-01-0002-B 归 dws_metric_val_st）。"""
    cu = (metric_code or "").strip().upper()
    if cu.startswith(("ST-ACS-", "ST-BIL-", "ST-RSK-")) or cu == "ST-DPT-01-0002-B":
        return "dws.dws_metric_val_st"
    return "dws.dws_metric_val"


def parse_metric_source_refs(source_text: str) -> tuple[list[str], list[str]]:
    """解析 dws_metric_info.source_table 中的来源表与来源基础指标(如 '协议_信贷_授信协议(dwd_agr_crd_crdt_grtn)' 或 '本期(FC-CRD-01-0004-B)')。"""
    txt = str(source_text or "")
    if not txt.strip():
        return [], []
    tbls: list[str] = []
    # 匹配 schema.table 或 带层级前缀的表名(含括号内)
    for sch, tbl in re.findall(
        r"\b(?:(stg|ods|dwd|dim|dws|ads|rec|rs_dwd|rs_app|mig)\.)?((?:rs_dwd|rs_app|stg|ods|dwd|dim|dws|ads|rec|mig)_[a-z0-9_]+)\b",
        txt,
        re.I,
    ):
        tl = tbl.lower()
        sl = sch.lower() if sch else next((rs for pref, rs in _PREFIX_TO_SCHEMA if tl.startswith(pref)), "")
        if sl:
            tid = f"{sl}.{tl}"
            if tid not in tbls:
                tbls.append(tid)
    # 兜底支持显式 schema.non_prefixed_table
    for sch, tbl in re.findall(r"\b(stg|ods|dwd|dim|dws|ads|rec|rs_dwd|rs_app|mig)\.([a-zA-Z_][a-zA-Z0-9_]*)\b", txt, re.I):
        tid = f"{sch.lower()}.{tbl.lower()}"
        if tid not in tbls:
            tbls.append(tid)
    # 派生指标的来源基础指标编码
    src_metrics: list[str] = []
    for mc in METRIC_CODE_RE.findall(txt):
        u = mc.upper()
        if u not in src_metrics:
            src_metrics.append(u)
    return tbls, src_metrics


def infer_metric_domain(metric_code: str, lvl1_type: str = "", lvl2_type: str = "") -> str:
    """根据 dws_metric_info 分类或指标编码前缀推断指标业务归属域。"""
    if lvl1_type and lvl2_type and lvl2_type != lvl1_type:
        return f"{lvl1_type} / {lvl2_type}"
    if lvl1_type:
        return lvl1_type
    code = (metric_code or "").strip().upper()
    if code.isdigit() and len(code) >= 8:
        return "久其财报指标"
    parts = re.split(r"[-_]", code)
    if len(parts) >= 2 and parts[1] in _METRIC_DOMAIN_BY_SEG:
        return _METRIC_DOMAIN_BY_SEG[parts[1]]
    return "轻汇指标"


def _extract_alias_after(sql_clean: str, pos: int) -> tuple[str, bool]:
    """尝试从 metric_code 出现位置向后提取 CASE ... END ... AS <alias> 列别名。
    返回 (alias, is_single_metric_case)。
    """
    # 向前找最近的 CASE (限制 260 字符内，且中间未跨过上一个 END)
    lookback = sql_clean[max(0, pos - 260):pos]
    m_case = list(re.finditer(r"\bcase\b", lookback, re.I))
    if not m_case:
        return "", False
    case_rel = m_case[-1].start()
    between_case = lookback[case_rel:]
    if re.search(r"\bend\b", between_case, re.I):
        return "", False

    # 向后找对应的 END 与别名
    lookahead = sql_clean[pos:min(len(sql_clean), pos + 360)]
    m_end = re.search(r"\bend\b", lookahead, re.I)
    if not m_end:
        return "", False
    case_body = between_case + lookahead[:m_end.end()]
    codes_in_case = {c.upper() for c in METRIC_CODE_RE.findall(case_body)}
    # 也统计 JQR 数字编码
    if not codes_in_case:
        codes_in_case = set(re.findall(r"metric_code\s*=\s*'(\d{8,12})'", case_body, re.I))
    is_single = len(codes_in_case) <= 1

    after_end = lookahead[m_end.end():]
    # 跳过外层聚合/四则运算如 ), 0) / $单位转换$ 等，优先匹配显式 AS <alias>，再兜底隐式别名
    m_as = re.match(
        r"""[\s\)\d\+\-\*/\.,$a-zA-Z0-9_\u4e00-\u9fff]{0,48}?\bas\s+["'`]?([a-zA-Z\u4e00-\u9fff][a-zA-Z0-9_\u4e00-\u9fff（）()/\-·]{0,40})["'`]?""",
        after_end,
        re.I,
    )
    if not m_as:
        m_as = re.match(
            r"""[\s\)\d\+\-\*/\.,$]{0,36}?\)\s+(?!as\b)["'`]?([a-zA-Z\u4e00-\u9fff][a-zA-Z0-9_\u4e00-\u9fff（）()/\-·]{0,40})["'`]?""",
            after_end,
            re.I,
        )
    if not m_as:
        return "", is_single
    alias = (m_as.group(1) or "").strip()
    if alias.upper() in ("FROM", "WHERE", "WHEN", "THEN", "ELSE", "END", "AND", "OR", "CASE", "SELECT", "GROUP", "ORDER", "UNION", "AS", "ON", "JOIN", "NULL"):
        return "", is_single
    return alias, is_single


def _classify_metric_usage(sql_clean: str, pos: int) -> str:
    ctx_before = sql_clean[max(0, pos - 160):pos]
    ctx_lower = ctx_before.lower()
    if re.search(r"\bcase\b(?:(?!\bend\b).)*$", ctx_lower, re.S):
        return "case_expr"
    if re.search(r"metric_code\s+in\s*\([^)]*$", ctx_lower, re.S):
        return "in_filter"
    if re.search(r"metric_code\s*=\s*['\"]?$", ctx_lower):
        return "eq_filter"
    return "sql_ref"


def _is_metric_hub_table(tid: str) -> bool:
    tl = (tid or "").lower()
    return any(tok in tl for tok in _METRIC_HUB_PATTERNS)


def parse_sql_metrics(
    sql_text: str,
    sources: Optional[list[str]] = None,
    metric_name_to_code: Optional[dict[str, str]] = None,
) -> dict[str, Any]:
    """从 SQL 中提取指标级依赖(自动剥离注释, 支持 FC/ST 编码、久其指标及 metric_name 反查)。"""
    cleaned = strip_sql_comments(sql_text)
    if sources is None:
        sources = _extract_sql_sources(cleaned, targets=set())
    via_tables = [s for s in sources if _is_metric_hub_table(s)]
    via_str = ",".join(via_tables)

    found: dict[str, dict[str, Any]] = {}

    def _record(code: str, pos: int, usage_override: str = "") -> None:
        c = code.strip().upper()
        if not c:
            return
        usage = usage_override or _classify_metric_usage(cleaned, pos)
        alias, is_single = _extract_alias_after(cleaned, pos)
        ex = found.get(c)
        if ex is None:
            found[c] = {
                "metric_code": c,
                "usage_type": usage,
                "usage_alias": alias,
                "inferred_name": alias if is_single else "",
                "via_table": via_str,
            }
        else:
            if not ex["usage_alias"] and alias:
                ex["usage_alias"] = alias
            if not ex["inferred_name"] and alias and is_single:
                ex["inferred_name"] = alias
            if ex["usage_type"] == "sql_ref" and usage != "sql_ref":
                ex["usage_type"] = usage

    # 1. 标准 FC-*/ST-*/ST_* 指标编码
    for m in METRIC_CODE_RE.finditer(cleaned):
        _record(m.group(1), m.start())

    # 2. 久其财报指标 (当 SQL 访问 ods_jqr_metric_val 时识别 8~12 位数字 metric_code)
    if "ods_jqr_metric_val" in cleaned.lower():
        for m in _JQR_CODE_RE.finditer(cleaned):
            if m.group(1):
                _record(m.group(1), m.start())
            elif m.group(2):
                for sub in re.finditer(r"'(\d{8,12})'", m.group(2)):
                    _record(sub.group(1), m.start() + sub.start())

    # 3. 通过 metric_name = '...' / IN (...) 反查已知指标编码
    if metric_name_to_code:
        for m in _METRIC_NAME_EQ_RE.finditer(cleaned):
            nm = m.group(1).strip()
            if "%" not in nm and nm in metric_name_to_code:
                _record(metric_name_to_code[nm], m.start(), "name_filter")
        for m in _METRIC_NAME_IN_RE.finditer(cleaned):
            for nm in re.findall(r"'([^']{2,60})'", m.group(1)):
                nm = nm.strip()
                if "%" not in nm and nm in metric_name_to_code:
                    _record(metric_name_to_code[nm], m.start(), "name_filter")

    items = sorted(found.values(), key=lambda x: x["metric_code"])
    codes = [x["metric_code"] for x in items]
    has_metric_tbl = bool(via_tables) or any(tok in cleaned.lower() for tok in _METRIC_HUB_PATTERNS)
    if codes:
        mode = "explicit"
    elif has_metric_tbl:
        mode = "wildcard"
    else:
        mode = "table_only"

    return {
        "metrics": items,
        "metric_codes": codes,
        "via_tables": via_tables,
        "metric_mode": mode,
    }


def _extract_sql_sources(cleaned: str, targets: set[str]) -> list[str]:
    sources: list[str] = []
    for sch, tbl in _SQL_TBL_RE.findall(cleaned):
        sid = normalize_table_ref(sch, tbl)
        if sid and sid not in targets and sid not in sources:
            sources.append(sid)
    # 兜底: 仅当未通过 FROM/JOIN 解析出源表时(例如逗号连接或纯片段)才扫描库.表引用
    if not sources:
        for sch, tbl in _SQL_ANY_REF_RE.findall(cleaned):
            sid = normalize_table_ref(sch, tbl)
            if sid and sid not in targets and sid not in sources:
                sources.append(sid)
    return sources


def parse_sql_lineage(
    sql_text: str,
    default_target: str = "",
    metric_name_to_code: Optional[dict[str, str]] = None,
) -> dict[str, Any]:
    """纯函数解析 SQL 脚本中的上游源表、目标表与引用指标(自动剥离注释并规范化别名库)。"""
    cleaned = strip_sql_comments(sql_text)

    targets: list[str] = []
    for sch, tbl in _SQL_TGT_RE.findall(cleaned):
        tid = normalize_table_ref(sch, tbl) or f"{sch.lower()}.{tbl.lower()}"
        if tid not in targets:
            targets.append(tid)
    if default_target and default_target.strip():
        dt_raw = default_target.strip()
        if dt_raw.lower().startswith("bi."):
            dt = "bi." + dt_raw.split(".", 1)[1]
        elif dt_raw.lower().startswith("metric."):
            dt = "metric." + dt_raw.split(".", 1)[1].upper()
        else:
            dt = dt_raw.lower()
        if dt not in targets:
            targets.insert(0, dt)

    sources = _extract_sql_sources(cleaned, targets={t.lower() for t in targets})
    edges = [{"src": s, "tgt": t, "edge_level": "table"} for t in targets for s in sources if s != t]

    mp = parse_sql_metrics(sql_text, sources=sources, metric_name_to_code=metric_name_to_code)
    metric_edges = [
        {"src": f"metric.{m['metric_code']}", "tgt": t, "edge_level": "metric"}
        for t in targets
        for m in mp["metrics"]
        if f"metric.{m['metric_code']}" != t
    ]
    return {
        "targets": targets,
        "sources": sources,
        "edges": edges,
        "metrics": mp["metrics"],
        "metric_codes": mp["metric_codes"],
        "metric_mode": mp["metric_mode"],
        "metric_edges": metric_edges,
    }


# --------------------------------------------------------------- 实时数据库自动采集与重算引擎
def _infer_ods_source_sys(table_name: str) -> str:
    tl = table_name.lower()
    if tl.startswith("ods_"):
        parts = tl.split("_")
        if len(parts) >= 3 and parts[1] in ODS_SYS_LABELS:
            nm, cd = ODS_SYS_LABELS[parts[1]]
            return f"{nm} ({cd})"
    return ""


def recompute_table_stats(conn: sqlite3.Connection, table_id: Optional[str] = None) -> None:
    """根据 meta_columns 实时重算表的列数、中文列数与落标列数。"""
    where_clause = "WHERE id = ?" if table_id else "WHERE EXISTS (SELECT 1 FROM meta_columns c WHERE c.table_id = meta_tables.id)"
    params = (table_id.lower(),) if table_id else ()
    conn.execute(
        f"""
        UPDATE meta_tables SET
          col_count = (SELECT COUNT(*) FROM meta_columns c WHERE c.table_id = meta_tables.id),
          cn_col_count = (SELECT COALESCE(SUM(CASE WHEN COALESCE(NULLIF(c.custom_cn,''), NULLIF(c.db_comment,'')) IS NOT NULL THEN 1 ELSE 0 END), 0)
                          FROM meta_columns c WHERE c.table_id = meta_tables.id),
          std_col_count = (SELECT COALESCE(SUM(CASE WHEN c.de_code != '' OR c.code_set != '' THEN 1 ELSE 0 END), 0)
                           FROM meta_columns c WHERE c.table_id = meta_tables.id)
        {where_clause}
        """,
        params,
    )


def recompute_codeset_stats(conn: sqlite3.Connection, code_set_no: Optional[str] = None) -> None:
    """根据 std_code_values / meta_columns / std_field_mappings 实时重算值域码数与引用数。"""
    if code_set_no:
        no = code_set_no.strip().upper()
        conn.execute(
            """
            UPDATE std_codesets SET
              unique_cnt = (SELECT COUNT(DISTINCT code) FROM std_code_values v WHERE v.code_set = std_codesets.no),
              dw_ref_cnt = (
                SELECT COUNT(*) FROM (
                  SELECT table_id AS t, UPPER(column_name) AS c FROM meta_columns WHERE code_set = std_codesets.no AND table_id NOT LIKE 'jg_dm.%'
                  UNION
                  SELECT LOWER(schema_name) || '.' || LOWER(table_name) AS t, UPPER(column_name) AS c FROM std_field_mappings WHERE code_set = std_codesets.no AND side = '中台'
                )
              ),
              jg_ref_cnt = (SELECT COUNT(*) FROM std_field_mappings WHERE code_set = std_codesets.no AND side = '监管')
            WHERE no = ?
            """,
            (no,),
        )
    else:
        conn.execute(
            """
            UPDATE std_codesets SET
              unique_cnt = (SELECT COUNT(DISTINCT code) FROM std_code_values v WHERE v.code_set = std_codesets.no)
            WHERE EXISTS (SELECT 1 FROM std_code_values v WHERE v.code_set = std_codesets.no)
            """
        )
        conn.execute(
            """
            UPDATE std_codesets SET
              dw_ref_cnt = (
                SELECT COUNT(*) FROM (
                  SELECT table_id AS t, UPPER(column_name) AS c FROM meta_columns WHERE code_set = std_codesets.no AND table_id NOT LIKE 'jg_dm.%'
                  UNION
                  SELECT LOWER(schema_name) || '.' || LOWER(table_name) AS t, UPPER(column_name) AS c FROM std_field_mappings WHERE code_set = std_codesets.no AND side = '中台'
                )
              ),
              jg_ref_cnt = (SELECT COUNT(*) FROM std_field_mappings WHERE code_set = std_codesets.no AND side = '监管')
            """
        )


def recompute_element_stats(conn: sqlite3.Connection, de_code: Optional[str] = None) -> None:
    """根据 std_field_mappings 实时重算数据元在中台与监管的落标字段数。"""
    if de_code:
        conn.execute(
            """
            UPDATE std_elements SET
              dw_cnt = (SELECT COUNT(*) FROM std_field_mappings m WHERE m.de_code = std_elements.code AND m.side = '中台'),
              jg_cnt = (SELECT COUNT(*) FROM std_field_mappings m WHERE m.de_code = std_elements.code AND m.side = '监管')
            WHERE code = ?
            """,
            (de_code.strip(),),
        )
    else:
        conn.execute(
            """
            UPDATE std_elements SET
              dw_cnt = (SELECT COUNT(*) FROM std_field_mappings m WHERE m.de_code = std_elements.code AND m.side = '中台'),
              jg_cnt = (SELECT COUNT(*) FROM std_field_mappings m WHERE m.de_code = std_elements.code AND m.side = '监管')
            WHERE EXISTS (SELECT 1 FROM std_field_mappings m WHERE m.de_code = std_elements.code)
            """
        )


def _record_failed_run(task_type: str, started: str, t0: float, err: Exception) -> None:
    try:
        conn = _connect()
        try:
            conn.execute(
                "INSERT INTO sync_runs(task_type,started_at,finished_at,duration_ms,status,summary_json,message) VALUES (?,?,?,?,?,?,?)",
                (task_type, started, _now(), int((time.time() - t0) * 1000), "failed", "{}", str(err)[:300]),
            )
            conn.commit()
        finally:
            conn.close()
    except Exception:
        pass


def sync_metadata_from_db(include_ods_cols: bool = False) -> dict[str, Any]:
    """一键从当前连接 GBase 8a 重跑全库元数据采集,并自动产出变更审计日志。"""
    ensure_initialized()
    started = _now()
    t0 = time.time()
    schemas = list(ALLOWED_LIVE_SCHEMAS)
    ph = ", ".join("?" * len(schemas))

    try:
        live_tbls = db.fetch_all(
            f"SELECT table_schema, table_name, table_type, table_comment "
            f"FROM information_schema.tables WHERE table_schema IN ({ph}) ORDER BY table_schema, table_name",
            schemas,
        )
        col_schemas = list(CORE_COL_SCHEMAS) + (["ods"] if include_ods_cols else [])
        ph_c = ", ".join("?" * len(col_schemas))
        live_cols = db.fetch_all(
            f"SELECT table_schema, table_name, ordinal_position, column_name, column_type, is_nullable, column_comment "
            f"FROM information_schema.columns WHERE table_schema IN ({ph_c}) "
            f"ORDER BY table_schema, table_name, ordinal_position",
            col_schemas,
        )
    except Exception as exc:
        _record_failed_run("metadata", started, t0, exc)
        raise

    now = _now()
    conn = _connect()
    try:
        cur = conn.execute(
            "INSERT INTO sync_runs(task_type,started_at,finished_at,duration_ms,status,summary_json,message) VALUES('metadata',?,?,0,'running','{}','')",
            (started, started),
        )
        run_id = cur.lastrowid or 0

        prev_live = {
            r["id"]: dict(r)
            for r in conn.execute("SELECT id, schema_name, table_name, in_live, db_comment FROM meta_tables").fetchall()
        }
        seen_live: set[str] = set()
        added_tables = 0
        removed_tables = 0
        added_cols = 0
        changed_cols = 0

        for sch, tn, tt, cmt in live_tbls:
            sl = str(sch).lower()
            tstr = str(tn)
            tid = f"{sl}.{tstr.lower()}"
            seen_live.add(tid)
            t_type = "VIEW" if "VIEW" in str(tt or "").upper() else "TABLE"
            cmt_s = str(cmt or "")
            ex = prev_live.get(tid)
            if ex is None:
                added_tables += 1
                src_sys = _infer_ods_source_sys(tstr) if sl == "ods" else ""
                conn.execute(
                    "INSERT INTO meta_tables(id,schema_name,table_name,table_type,layer,db_comment,domain,source_sys,is_temp,in_live,verify_status,updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,1,'实时采集',?)",
                    (tid, sl, tstr, t_type, sl, cmt_s, "自动发现", src_sys, _is_temp_name(tstr), now),
                )
                conn.execute(
                    "INSERT INTO meta_change_log(run_id,detected_at,schema_name,table_name,column_name,change_type,detail) VALUES (?,?,?,?,?,'TABLE_ADDED',?)",
                    (run_id, now, sl, tstr, "", f"采集发现新表({t_type}) {cmt_s}".strip()),
                )
            else:
                conn.execute(
                    "UPDATE meta_tables SET table_type=?, db_comment=?, is_temp=?, in_live=1, updated_at=? WHERE id=?",
                    (t_type, cmt_s, _is_temp_name(tstr), now, tid),
                )

        # 清理此前存在但已在实库删除或迁入 BF 库的幽灵表（保留逻辑层 jg_dm，且要求本次实库采集非空以防异常误清）
        pruned_ghosts = 0
        if len(seen_live) >= 1:
            for tid, ex in prev_live.items():
                sc_low = str(ex["schema_name"] or "").lower()
                if sc_low in ("bf", "tmp"):
                    conn.execute("DELETE FROM meta_columns WHERE table_id=?", (tid,))
                    conn.execute("DELETE FROM meta_tables WHERE id=?", (tid,))
                    pruned_ghosts += 1
                    continue
                if sc_low in ALLOWED_LIVE_SCHEMAS and tid not in seen_live:
                    if ex["in_live"] == 1:
                        removed_tables += 1
                        conn.execute(
                            "INSERT INTO meta_change_log(run_id,detected_at,schema_name,table_name,column_name,change_type,detail) VALUES (?,?,?,?,?,'TABLE_REMOVED',?)",
                            (run_id, now, ex["schema_name"], ex["table_name"], "", "表已从实库下线或迁入BF库，已从资产目录移除"),
                        )
                    conn.execute("DELETE FROM meta_columns WHERE table_id=?", (tid,))
                    conn.execute("DELETE FROM meta_tables WHERE id=?", (tid,))
                    pruned_ghosts += 1

        # 同步所选分层全部字段并记录字段级变更
        ph_prev = ", ".join("?" * len(col_schemas))
        prev_cols = {
            (r["table_id"], r["column_name"].upper()): dict(r)
            for r in conn.execute(
                f"SELECT table_id, column_name, data_type FROM meta_columns "
                f"WHERE SUBSTR(table_id, 1, INSTR(table_id, '.') - 1) IN ({ph_prev})",
                col_schemas,
            ).fetchall()
        }
        for sch, tn, pos, col, ctype, nullable, ccmt in live_cols:
            sl = str(sch).lower()
            tid = f"{sl}.{str(tn).lower()}"
            cname = str(col)
            ct = str(ctype or "")
            nl = str(nullable or "")
            cm = str(ccmt or "")
            key = (tid, cname.upper())
            old = prev_cols.get(key)
            if old is None:
                added_cols += 1
                conn.execute(
                    "INSERT OR REPLACE INTO meta_columns(table_id,ordinal_pos,column_name,data_type,is_nullable,db_comment) VALUES (?,?,?,?,?,?)",
                    (tid, int(str(pos)) if pos is not None else 0, cname, ct, nl, cm),
                )
                if tid in prev_live and prev_live[tid]["in_live"] == 1:
                    conn.execute(
                        "INSERT INTO meta_change_log(run_id,detected_at,schema_name,table_name,column_name,change_type,detail) VALUES (?,?,?,?,?,'COL_ADDED',?)",
                        (run_id, now, sl, str(tn), cname, f"新增列 {ct} {cm}".strip()),
                    )
            else:
                if ct and old["data_type"] and ct.lower() != old["data_type"].lower():
                    changed_cols += 1
                    conn.execute(
                        "INSERT INTO meta_change_log(run_id,detected_at,schema_name,table_name,column_name,change_type,detail) VALUES (?,?,?,?,?,'TYPE_CHANGED',?)",
                        (run_id, now, sl, str(tn), cname, f"类型变更: {old['data_type']} → {ct}"),
                    )
                conn.execute(
                    "UPDATE meta_columns SET ordinal_pos=?, data_type=?, is_nullable=?, db_comment=? "
                    "WHERE table_id=? AND UPPER(column_name)=?",
                    (int(str(pos)) if pos is not None else 0, ct, nl, cm, tid, cname.upper()),
                )

        recompute_table_stats(conn)

        dur = int((time.time() - t0) * 1000)
        summary = {
            "live_tables": len(seen_live),
            "scanned_columns": len(live_cols),
            "added_tables": added_tables,
            "removed_tables": removed_tables,
            "added_cols": added_cols,
            "changed_cols": changed_cols,
        }
        conn.execute(
            "UPDATE sync_runs SET finished_at=?, duration_ms=?, status='ok', summary_json=?, message=? WHERE id=?",
            (_now(), dur, json.dumps(summary, ensure_ascii=False),
             f"采集 {len(seen_live)} 张在线表、{len(live_cols)} 列（新表 {added_tables} / 下线 {removed_tables} / 变更列 {changed_cols}）", run_id),
        )
        conn.commit()
        return {"run_id": run_id, "duration_ms": dur, **summary}
    except Exception as exc:
        conn.rollback()
        _record_failed_run("metadata", started, t0, exc)
        raise
    finally:
        conn.close()


def sync_standards_from_db() -> dict[str, Any]:
    """一键从当前 GBase dim.* 实时同步码表与落标映射,并动态重算全库落标率。"""
    ensure_initialized()
    started = _now()
    t0 = time.time()
    now = _now()

    live_codes: list[tuple] = []
    live_dwd_map: list[tuple] = []
    live_ods2dw: list[tuple] = []

    try:
        live_codes = db.fetch_all(
            "SELECT standard_no, standard_name, dw_code, dw_comment FROM dim.dim_dw_standard_code"
        )
    except Exception as e:
        logger.debug("dim_dw_standard_code 跳过: %s", e)
    try:
        live_dwd_map = db.fetch_all(
            "SELECT DWD_TABLE, DWD_TABLE_NAME, DWD_COLUMN, DWD_COLUMN_NAME, STANDARD_NO FROM dim.dim_dwd_standard_map"
        )
    except Exception as e:
        logger.debug("dim_dwd_standard_map 跳过: %s", e)
    try:
        live_ods2dw = db.fetch_all(
            "SELECT STANDARD_NO, MAX(STANDARD_NAME), ODS_SYS, ODS_TABLE, ODS_COLUMN, COUNT(*) "
            "FROM dim.dim_code_ods2dw GROUP BY STANDARD_NO, ODS_SYS, ODS_TABLE, ODS_COLUMN"
        )
    except Exception as e:
        logger.debug("dim_code_ods2dw 跳过: %s", e)

    conn = _connect()
    try:
        std_cnts: dict[str, int] = {}
        std_names: dict[str, str] = {}
        for sno, sname, code, cmt in live_codes:
            no = str(sno or "").strip().upper()
            if not no:
                continue
            std_cnts[no] = std_cnts.get(no, 0) + 1
            if sname and no not in std_names:
                std_names[no] = str(sname)
            conn.execute(
                "INSERT OR REPLACE INTO std_code_values(code_set,code,label,source,prod_status,prod_hits,origin) VALUES (?,?,?,'中台','生产实时',0,'live_db')",
                (no, str(code or ""), str(cmt or "")),
            )
        for no, cnt in std_cnts.items():
            ex = conn.execute("SELECT no FROM std_codesets WHERE no=?", (no,)).fetchone()
            if ex:
                conn.execute("UPDATE std_codesets SET live_std_cnt=?, updated_at=? WHERE no=?", (cnt, now, no))
            else:
                conn.execute(
                    "INSERT INTO std_codesets(no,name,status,unique_cnt,live_std_cnt,updated_at) VALUES (?,?,'生产发现',?,?,?)",
                    (no, std_names.get(no, no), cnt, cnt, now),
                )

        cs_name_map = {r["no"]: r["name"] for r in conn.execute("SELECT no, name FROM std_codesets").fetchall()}
        for dt, dtn, dc, dcn, sno in live_dwd_map:
            no = str(sno or "").strip().upper()
            tl = str(dt or "").strip().lower()
            cl = str(dc or "").strip()
            if not tl or not cl or not no:
                continue
            tid = f"dwd.{tl}"
            csname = cs_name_map.get(no, "")
            conn.execute(
                "UPDATE meta_columns SET code_set=?, code_set_name=CASE WHEN ?!='' THEN ? ELSE code_set_name END, "
                "custom_cn=CASE WHEN custom_cn='' AND db_comment='' THEN ? ELSE custom_cn END "
                "WHERE table_id=? AND UPPER(column_name)=?",
                (no, csname, csname, str(dcn or ""), tid, cl.upper()),
            )
            conn.execute(
                "INSERT OR IGNORE INTO std_field_mappings(de_code,de_name,side,schema_name,table_name,column_name,col_cn,code_set,code_set_name,table_cn,origin) "
                "VALUES ('',?,'中台','dwd',?,?,?,?,?,?,'live_db')",
                (str(dcn or ""), tl, cl, str(dcn or ""), no, csname, str(dtn or "")),
            )

        if live_ods2dw:
            conn.execute("DELETE FROM std_ods2dw_summary")
            conn.executemany(
                "INSERT OR REPLACE INTO std_ods2dw_summary VALUES (?,?,?,?,?,?)",
                [(str(r[0] or ""), str(r[1] or ""), str(r[2] or ""), str(r[3] or ""), str(r[4] or ""), int(str(r[5] or 0))) for r in live_ods2dw],
            )

        recompute_codeset_stats(conn)
        recompute_element_stats(conn)
        recompute_table_stats(conn)

        # 动态重算各质量规则绑定数据元数
        q_rows = conn.execute("SELECT id FROM std_quality_rules").fetchall()
        for qr in q_rows:
            qid = qr["id"]
            cnt = conn.execute(
                "SELECT COUNT(*) FROM std_elements WHERE rule_ids LIKE ?",
                (f"%{qid}%",),
            ).fetchone()[0]
            conn.execute("UPDATE std_quality_rules SET bound_count=? WHERE id=?", (cnt, qid))

        dur = int((time.time() - t0) * 1000)
        summary = {
            "live_std_codes": len(live_codes),
            "live_codesets": len(std_cnts),
            "live_dwd_mappings": len(live_dwd_map),
            "live_ods2dw_groups": len(live_ods2dw),
        }
        conn.execute(
            "INSERT INTO sync_runs(task_type,started_at,finished_at,duration_ms,status,summary_json,message) VALUES('standards',?,?,?,'ok',?,?)",
            (started, _now(), dur, json.dumps(summary, ensure_ascii=False),
             f"同步生产标准码值 {len(live_codes)} 条、DWD 落标 {len(live_dwd_map)} 条并重算全库落标率"),
        )
        conn.commit()
        return {"duration_ms": dur, **summary}
    except Exception as exc:
        conn.rollback()
        _record_failed_run("standards", started, t0, exc)
        raise
    finally:
        conn.close()


def upsert_lineage_node(
    conn: sqlite3.Connection,
    nid: str,
    sch: str,
    name: str,
    cn: str = "",
    ntype: str = "table",
    meta: Optional[dict[str, Any]] = None,
) -> None:
    sl = (sch or "").lower()
    if ntype == "metric":
        rank = LINEAGE_LAYER_RANK_MAP["metric"]
        lbl = "DWS指标"
    elif ntype == "bi_view":
        rank = LINEAGE_LAYER_RANK_MAP["bi"]
        lbl = "BI数据集"
    elif ntype == "regulatory":
        rank = LINEAGE_LAYER_RANK_MAP["jg_dm"]
        lbl = "监管报送"
    elif nid.lower() in DWS_SUMMARY_TABLES:
        rank = LINEAGE_LAYER_RANK_MAP["dws_summary"]
        lbl = "DWS"
    else:
        rank = LINEAGE_LAYER_RANK_MAP.get(sl, 4)
        lbl = LINEAGE_LAYER_LABEL_MAP.get(sl, LAYER_SHORT_MAP.get(sl, sl.upper()))
    meta_s = json.dumps(meta, ensure_ascii=False) if meta is not None else "{}"
    conn.execute(
        "INSERT INTO lineage_nodes(id,schema_name,name,cn,layer_rank,layer_label,node_type,meta_json) VALUES (?,?,?,?,?,?,?,?) "
        "ON CONFLICT(id) DO UPDATE SET "
        "cn=CASE WHEN excluded.cn!='' AND (lineage_nodes.cn='' OR lineage_nodes.cn=lineage_nodes.name) THEN excluded.cn ELSE lineage_nodes.cn END, "
        "meta_json=CASE WHEN excluded.meta_json!='{}' THEN excluded.meta_json ELSE lineage_nodes.meta_json END",
        (nid, sch, name, cn, rank, lbl, ntype, meta_s),
    )


def _load_metric_lookup(conn: sqlite3.Connection) -> tuple[dict[str, dict[str, str]], dict[str, str]]:
    """返回 (code -> {name, domain}, exact_name -> code) 用于 SQL 指标反查与中文名补齐。"""
    by_code: dict[str, dict[str, str]] = {}
    name_to_code: dict[str, str] = {}
    for r in conn.execute("SELECT metric_code, metric_name, lvl1_type, lvl2_type FROM meta_metrics").fetchall():
        c = str(r["metric_code"] or "").strip().upper()
        if not c:
            continue
        nm = str(r["metric_name"] or "").strip()
        dom = infer_metric_domain(c, str(r["lvl1_type"] or ""), str(r["lvl2_type"] or ""))
        by_code[c] = {"name": nm, "domain": dom}
        if nm and nm not in name_to_code:
            name_to_code[nm] = c
    for r in conn.execute("SELECT name, cn FROM lineage_nodes WHERE node_type='metric'").fetchall():
        c = str(r["name"] or "").strip().upper()
        nm = str(r["cn"] or "").strip()
        if c and c not in by_code:
            by_code[c] = {"name": nm if nm != c else "", "domain": infer_metric_domain(c)}
        elif c and not by_code[c]["name"] and nm and nm != c:
            by_code[c]["name"] = nm
    return by_code, name_to_code


def sync_single_bi_view_lineage(
    conn: sqlite3.Connection,
    vid: str,
    name: str,
    category: str,
    sql_preview: str,
    folder_path: str = "",
) -> dict[str, Any]:
    """解析单个 BI 数据集 SQL 并刷新其表级(auto_sql)与指标级(auto_sql_metric)血缘边及台账。"""
    bnid = f"bi.{vid}"
    now = _now()
    by_code, name_to_code = _load_metric_lookup(conn)
    parsed = parse_sql_lineage(sql_preview, metric_name_to_code=name_to_code)
    srcs = parsed["sources"]
    metrics = parsed["metrics"]
    metric_mode = parsed["metric_mode"]

    conn.execute(
        "DELETE FROM lineage_edges WHERE tgt=? AND origin IN ('auto_sql', 'gienbi', 'auto_sql_metric', 'gienbi_metric')",
        (bnid,),
    )
    conn.execute("DELETE FROM lineage_bi_metrics WHERE bi_view_id=? AND origin != 'manual'", (vid,))

    # 保留该视图上已手工登记的指标边
    manual_codes = [
        r["metric_code"]
        for r in conn.execute("SELECT metric_code FROM lineage_bi_metrics WHERE bi_view_id=? AND origin='manual'", (vid,)).fetchall()
    ]

    if srcs or metrics or manual_codes:
        upsert_lineage_node(conn, bnid, "bi", name, f"[{category}] {name}", "bi_view")
        for snid in srcs:
            if "." not in snid:
                continue
            s, t = snid.split(".", 1)
            upsert_lineage_node(conn, snid, s, t)
            conn.execute(
                "INSERT OR IGNORE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,?,?,0,?,'table')",
                (snid, bnid, "auto_sql", category, "数据集SQL表级解析"),
            )
        for m in metrics:
            code = m["metric_code"]
            meta = by_code.get(code) or {}
            mname = meta.get("name") or m.get("inferred_name") or code
            mdom = meta.get("domain") or infer_metric_domain(code)
            mnid = f"metric.{code}"
            upsert_lineage_node(conn, mnid, "metric", code, mname, "metric")
            conn.execute(
                "INSERT OR IGNORE INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,?,?,0,?,'metric')",
                (mnid, bnid, "auto_sql_metric", category, "数据集SQL指标解析"),
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO lineage_bi_metrics(
                    bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
                    metric_domain,via_table,usage_type,usage_alias,origin,updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    vid, name, category, folder_path, code, mname, mdom,
                    m.get("via_table", ""), m.get("usage_type", "sql_ref"),
                    m.get("usage_alias", ""), "auto_sql_metric", now,
                ),
            )

    all_metric_codes = sorted({m["metric_code"] for m in metrics} | set(manual_codes))
    if all_metric_codes:
        metric_mode = "explicit"
    return {
        "source_tables": srcs,
        "source_metrics": all_metric_codes,
        "metric_mode": metric_mode,
    }


def sync_lineage_from_db() -> dict[str, Any]:
    """实时从 GBase dws_metric_info / information_schema.views 与本地 BI 数据集 SQL 自动重算表级+指标级血缘(保留人工边)。"""
    ensure_initialized()
    started = _now()
    t0 = time.time()

    metric_rows: list[tuple] = []
    try:
        metric_rows = db.fetch_all(
            "SELECT metric_code, MAX(metric_name), MAX(source_table), MAX(lvl1_type), MAX(lvl2_type), "
            "MAX(lvl3_type), MAX(metric_unit), MAX(metric_freq), MAX(metric_type), MAX(metric_desc), "
            "MAX(is_achieve), MAX(metric_exp), MAX(valid_dim), MAX(COALESCE(is_del,'0')), MAX(start_dt), MAX(end_dt), "
            "MAX(source_metric), MAX(schd_lvl) "
            "FROM dws.dws_metric_info GROUP BY metric_code"
        )
    except Exception:
        try:
            metric_rows = db.fetch_all(
                "SELECT metric_code, MAX(metric_name), MAX(source_table), MAX(lvl1_type), MAX(lvl2_type), "
                "MAX(lvl3_type), MAX(metric_unit), MAX(metric_freq), MAX(metric_type), MAX(metric_desc), "
                "MAX(is_achieve), MAX(metric_exp), MAX(valid_dim), MAX(COALESCE(is_del,'0')), MAX(start_dt), MAX(end_dt) "
                "FROM dws.dws_metric_info GROUP BY metric_code"
            )
        except Exception:
            try:
                metric_rows = db.fetch_all(
                    "SELECT metric_code, MAX(metric_name), MAX(source_table) FROM dws.dws_metric_info "
                    "WHERE COALESCE(is_del,'') != '1' GROUP BY metric_code"
                )
            except Exception as e:
                logger.debug("dws_metric_info 血缘重算跳过: %s", e)

    db_views: list[tuple] = []
    try:
        schemas = list(ALLOWED_LIVE_SCHEMAS)
        ph = ", ".join("?" * len(schemas))
        db_views = db.fetch_all(
            f"SELECT table_schema, table_name, view_definition FROM information_schema.views "
            f"WHERE table_schema IN ({ph})",
            schemas,
        )
    except Exception as e:
        logger.debug("information_schema.views 血缘扫描跳过: %s", e)

    # 实时双结果表按指标统计：用于准确标记 DWS 指标节点 is_live / row_cnt / max_dt，避免沿用旧快照。
    live_val_stats: dict[str, dict[str, Any]] = {}
    for _val_tbl in ("dws.dws_metric_val", "dws.dws_metric_val_st"):
        try:
            for _mc, _cnt, _mdt in db.fetch_all(
                f"SELECT UPPER(METRIC_CODE), COUNT(*), MAX(DATA_DT) FROM {_val_tbl} GROUP BY UPPER(METRIC_CODE)"
            ):
                _code = str(_mc or "").strip().upper()
                if not _code:
                    continue
                ent = live_val_stats.setdefault(_code, {"row_cnt": 0, "max_dt": ""})
                ent["row_cnt"] += int(_cnt or 0)
                _mdt_s = str(db.norm_cell(_mdt) or "") if _mdt is not None else ""
                if _mdt_s > ent["max_dt"]:
                    ent["max_dt"] = _mdt_s
        except Exception as exc:
            logger.debug("指标结果表统计跳过 %s: %s", _val_tbl, exc)

    now = _now()
    conn = _connect()
    try:
        # 当前在线指标脚本（按 written_metrics 归属），用于刷新指标节点 meta.tasks
        script_tasks: dict[str, list[str]] = {}
        try:
            for _sr in conn.execute("SELECT proc_name, parsed_json FROM metric_logic_scripts ORDER BY proc_name"):
                try:
                    _pj = json.loads(_sr["parsed_json"] or "{}")
                except Exception:
                    continue
                _pn = str(_sr["proc_name"] or "").strip()
                if not _pn:
                    continue
                for _mc in (_pj.get("written_metrics") or []):
                    _mcu = str(_mc or "").strip().upper()
                    if _mcu:
                        script_tasks.setdefault(_mcu, [])
                        if _pn not in script_tasks[_mcu]:
                            script_tasks[_mcu].append(_pn)
        except Exception as exc:
            logger.debug("读取指标脚本任务归属跳过: %s", exc)

        added_edges = 0

        def _upsert_edge(src: str, tgt: str, origin: str, job: str, verify: str, edge_level: str = "table") -> None:
            nonlocal added_edges
            ex = conn.execute("SELECT origin FROM lineage_edges WHERE src=? AND tgt=?", (src, tgt)).fetchone()
            if ex is None:
                conn.execute(
                    "INSERT INTO lineage_edges(src,tgt,origin,job,col_count,verify,edge_level) VALUES (?,?,?,?,0,?,?)",
                    (src, tgt, origin, job, verify, edge_level),
                )
                added_edges += 1

        # 1. 从实时 dws_metric_info.source_table/source_metric 推导指标血缘并刷新 meta_metrics
        upsert_lineage_node(conn, "dws.dws_metric_val", "dws", "dws_metric_val", "轻汇指标结果主表 (财司/综合)")
        live_metric_codes: list[str] = []
        for row in metric_rows:
            if not row or len(row) < 3:
                continue
            code = str(row[0] or "").strip().upper()
            if not code:
                continue
            live_metric_codes.append(code)
            mname = str(row[1] or "").strip() or code
            src_tbls = str(row[2] or "").strip()
            l1 = str(row[3] or "").strip() if len(row) > 3 else ""
            l2 = str(row[4] or "").strip() if len(row) > 4 else ""
            l3 = str(row[5] or "").strip() if len(row) > 5 else ""
            munit = str(row[6] or "").strip() if len(row) > 6 else ""
            mfreq = str(row[7] or "").strip() if len(row) > 7 else ""
            mtype = str(row[8] or "").strip() if len(row) > 8 else ""
            mdesc = str(row[9] or "").strip() if len(row) > 9 else ""
            mach = str(row[10] or "").strip() if len(row) > 10 else ""
            mexp = str(row[11] or "").strip() if len(row) > 11 else ""
            vdim = str(row[12] or "").strip() if len(row) > 12 else ""
            mdel = str(row[13] or "0").strip() if len(row) > 13 else "0"
            msdt = str(row[14] or "").strip() if len(row) > 14 else ""
            medt = str(row[15] or "").strip() if len(row) > 15 else ""
            src_metric = str(row[16] or "").strip() if len(row) > 16 else ""
            schd_lvl = str(row[17] or "").strip() if len(row) > 17 else ""
            conn.execute(
                """
                INSERT INTO meta_metrics(metric_code,metric_name,lvl1_type,lvl2_type,lvl3_type,
                    metric_unit,metric_freq,metric_type,source_table,source_metric,schd_lvl,
                    metric_desc,metric_exp,valid_dim,is_achieve,is_del,start_dt,end_dt,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(metric_code) DO UPDATE SET
                    metric_name=CASE WHEN excluded.metric_name!='' THEN excluded.metric_name ELSE meta_metrics.metric_name END,
                    lvl1_type=CASE WHEN excluded.lvl1_type!='' THEN excluded.lvl1_type ELSE meta_metrics.lvl1_type END,
                    lvl2_type=CASE WHEN excluded.lvl2_type!='' THEN excluded.lvl2_type ELSE meta_metrics.lvl2_type END,
                    lvl3_type=CASE WHEN excluded.lvl3_type!='' THEN excluded.lvl3_type ELSE meta_metrics.lvl3_type END,
                    metric_unit=CASE WHEN excluded.metric_unit!='' THEN excluded.metric_unit ELSE meta_metrics.metric_unit END,
                    metric_freq=CASE WHEN excluded.metric_freq!='' THEN excluded.metric_freq ELSE meta_metrics.metric_freq END,
                    metric_type=CASE WHEN excluded.metric_type!='' THEN excluded.metric_type ELSE meta_metrics.metric_type END,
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
                (code, mname, l1, l2, l3, munit, mfreq, mtype, src_tbls, src_metric, schd_lvl, mdesc, mexp, vdim, mach, mdel, msdt, medt, now),
            )
            mnid = f"metric.{code}"
            hub_tbl = infer_metric_val_table(code)
            src_t_list, src_m_list = parse_metric_source_refs(src_tbls)
            if src_metric:
                _, sm_from_col = parse_metric_source_refs(src_metric)
                for smc in sm_from_col:
                    if smc not in src_m_list:
                        src_m_list.append(smc)
            lv = live_val_stats.get(code) or {}
            old_row = conn.execute("SELECT meta_json, cn FROM lineage_nodes WHERE id=?", (mnid,)).fetchone()
            old_meta: dict[str, Any] = {}
            if old_row is not None:
                try:
                    old_meta = json.loads(old_row["meta_json"] or "{}")
                except Exception:
                    old_meta = {}
            node_meta = {
                "is_core": True,
                "is_del": mdel,
                "is_live": code in live_val_stats,
                "hub_table": hub_tbl,
                "metric_kind": "派生指标" if src_m_list else ("原子指标" if src_t_list else (mtype or "指标")),
                "domain": infer_metric_domain(code, l1, l2),
                "freq": mfreq,
                "unit": munit,
                "row_cnt": int(lv.get("row_cnt") or 0),
                "max_dt": str(lv.get("max_dt") or ""),
                "tasks": sorted(script_tasks.get(code) or []) or (old_meta.get("tasks") or []),
            }
            if mdel == "1":
                # 已下线指标若图谱中已存在节点则同步其元数据（is_del=1 等），不新增全量历史下线节点
                if old_row is not None:
                    conn.execute(
                        "UPDATE lineage_nodes SET cn=?, meta_json=? WHERE id=?",
                        (mname or (old_row["cn"] or code), json.dumps(node_meta, ensure_ascii=False), mnid),
                    )
                continue
            upsert_lineage_node(conn, mnid, "metric", code, mname, "metric", meta=node_meta)
            if hub_tbl == "dws.dws_metric_val_st":
                upsert_lineage_node(conn, "dws.dws_metric_val_st", "dws", "dws_metric_val_st", "轻汇层_司库指标结果表")
            _upsert_edge(mnid, hub_tbl, "auto_db", "dws_metric_info", "实时指标注册表", "table")
            for snid in src_t_list:
                s, t = snid.split(".", 1)
                upsert_lineage_node(conn, snid, s, t)
                _upsert_edge(snid, mnid, "auto_db", "dws_metric_info", "实时指标注册表", "table")
            for smc in src_m_list:
                if smc == code:
                    continue
                smnid = f"metric.{smc}"
                upsert_lineage_node(conn, smnid, "metric", smc, smc, "metric")
                _upsert_edge(smnid, mnid, "auto_db", "dws_metric_info", "派生指标依赖", "metric")

        # 清理不再存在于实库 dws_metric_info 中的陈旧/非指标残留行（如历史脚本名 AVG_DAY / ST_ST-*）
        if len(live_metric_codes) >= 50:
            ph = ",".join("?" for _ in live_metric_codes)
            conn.execute(f"DELETE FROM meta_metrics WHERE UPPER(metric_code) NOT IN ({ph})", tuple(live_metric_codes))
            conn.execute(
                f"DELETE FROM lineage_nodes WHERE node_type='metric' AND UPPER(name) NOT IN ({ph})",
                tuple(live_metric_codes),
            )
            conn.execute(
                "DELETE FROM lineage_edges WHERE "
                "(src LIKE 'metric.%' AND src NOT IN (SELECT id FROM lineage_nodes)) OR "
                "(tgt LIKE 'metric.%' AND tgt NOT IN (SELECT id FROM lineage_nodes))"
            )

        # 2. 从实时物理视图 SQL (information_schema.views) 自动解析血缘
        for vsch, vname, vdef in db_views:
            if not vdef:
                continue
            sl = str(vsch).lower()
            vl = str(vname).lower()
            vid = f"{sl}.{vl}"
            parsed = parse_sql_lineage(str(vdef), default_target=vid)
            for e in parsed["edges"]:
                if "." not in e["src"]:
                    continue
                s, t = e["src"].split(".", 1)
                upsert_lineage_node(conn, e["src"], s, t)
                upsert_lineage_node(conn, vid, sl, str(vname))
                _upsert_edge(e["src"], vid, "auto_view", "DB视图定义", "数据库视图自动解析", "table")

        # 3. 重新解析所有 bi_views 的 SQL 刷新表级 + 指标级血缘
        by_code, name_to_code = _load_metric_lookup(conn)
        for bv in conn.execute("SELECT id, name, category, folder_path, sql_preview FROM bi_views").fetchall():
            parsed = parse_sql_lineage(bv["sql_preview"], metric_name_to_code=name_to_code)
            srcs = parsed["sources"]
            metrics = parsed["metrics"]
            mcodes = [m["metric_code"] for m in metrics]
            mode = parsed["metric_mode"]
            bnid = f"bi.{bv['id']}"
            if srcs or metrics:
                upsert_lineage_node(conn, bnid, "bi", bv["name"], f"[{bv['category']}] {bv['name']}", "bi_view")
                for snid in srcs:
                    if "." not in snid:
                        continue
                    s, t = snid.split(".", 1)
                    upsert_lineage_node(conn, snid, s, t)
                    _upsert_edge(snid, bnid, "auto_sql", bv["category"], "数据集SQL表级解析", "table")
                for m in metrics:
                    code = m["metric_code"]
                    meta = by_code.get(code) or {}
                    mname = meta.get("name") or m.get("inferred_name") or code
                    mdom = meta.get("domain") or infer_metric_domain(code)
                    mnid = f"metric.{code}"
                    upsert_lineage_node(conn, mnid, "metric", code, mname, "metric")
                    _upsert_edge(mnid, bnid, "auto_sql_metric", bv["category"], "数据集SQL指标解析", "metric")
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO lineage_bi_metrics(
                            bi_view_id,bi_view_name,bi_category,bi_folder,metric_code,metric_name,
                            metric_domain,via_table,usage_type,usage_alias,origin,updated_at
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                        """,
                        (
                            bv["id"], bv["name"], bv["category"], bv["folder_path"], code, mname, mdom,
                            m.get("via_table", ""), m.get("usage_type", "sql_ref"),
                            m.get("usage_alias", ""), "auto_sql_metric", now,
                        ),
                    )
            manual_codes = [
                r["metric_code"]
                for r in conn.execute("SELECT metric_code FROM lineage_bi_metrics WHERE bi_view_id=? AND origin='manual'", (bv["id"],)).fetchall()
            ]
            all_mcodes = sorted(set(mcodes) | set(manual_codes))
            if all_mcodes:
                mode = "explicit"
            conn.execute(
                "UPDATE bi_views SET source_tables_json=?, source_metrics_json=?, metric_mode=? WHERE id=?",
                (json.dumps(srcs, ensure_ascii=False), json.dumps(all_mcodes, ensure_ascii=False), mode, bv["id"]),
            )

        # 4. 修正已知分层排序并同步所有 meta_tables / meta_metrics 的中文名到 lineage_nodes 与 lineage_bi_metrics
        conn.execute("UPDATE lineage_nodes SET layer_rank = 0 WHERE schema_name IN ('stg', 'bl', 'gbase_report') AND layer_rank != 0")
        conn.execute("""
            UPDATE lineage_nodes SET cn = (
                SELECT COALESCE(NULLIF(t.custom_cn,''), NULLIF(t.db_comment,''))
                FROM meta_tables t WHERE t.id = lineage_nodes.id
            )
            WHERE EXISTS (
                SELECT 1 FROM meta_tables t
                WHERE t.id = lineage_nodes.id
                  AND COALESCE(NULLIF(t.custom_cn,''), NULLIF(t.db_comment,'')) IS NOT NULL
            )
        """)
        conn.execute("""
            UPDATE lineage_nodes SET cn = (
                SELECT m.metric_name FROM meta_metrics m WHERE 'metric.' || m.metric_code = lineage_nodes.id
            )
            WHERE node_type = 'metric' AND EXISTS (
                SELECT 1 FROM meta_metrics m
                WHERE 'metric.' || m.metric_code = lineage_nodes.id AND m.metric_name != ''
            )
        """)
        conn.execute("""
            UPDATE lineage_bi_metrics SET metric_name = (
                SELECT m.metric_name FROM meta_metrics m WHERE m.metric_code = lineage_bi_metrics.metric_code
            )
            WHERE EXISTS (
                SELECT 1 FROM meta_metrics m
                WHERE m.metric_code = lineage_bi_metrics.metric_code AND m.metric_name != ''
            )
        """)

        # 清理指向已不存在节点的悬空边（例如下线指标节点被删除后）
        conn.execute(
            "DELETE FROM lineage_edges WHERE src NOT IN (SELECT id FROM lineage_nodes) "
            "OR tgt NOT IN (SELECT id FROM lineage_nodes)"
        )
        tot_nodes = conn.execute("SELECT COUNT(*) FROM lineage_nodes").fetchone()[0]
        tot_edges = conn.execute("SELECT COUNT(*) FROM lineage_edges").fetchone()[0]
        tot_bi_metrics = conn.execute("SELECT COUNT(*) FROM lineage_bi_metrics").fetchone()[0]
        col_cnt = conn.execute("SELECT COUNT(*) FROM lineage_col_edges").fetchone()[0]
        metric_node_cnt = conn.execute("SELECT COUNT(*) FROM lineage_nodes WHERE node_type='metric'").fetchone()[0]
        active_metric_cnt = sum(1 for r in metric_rows if len(r) > 13 and str(r[13] or "0").strip() != "1")
        live_metric_cnt = sum(
            1 for r in metric_rows
            if len(r) > 13 and str(r[13] or "0").strip() != "1"
            and str((r[0] if r else "") or "").strip().upper() in live_val_stats
        )
        try:
            _meta_row = conn.execute("SELECT v FROM kv_meta WHERE k='lineage_v40_meta'").fetchone()
            lin_meta = json.loads(_meta_row["v"]) if _meta_row else {}
        except Exception:
            lin_meta = {}
        lin_meta.update({
            "version": lin_meta.get("version") or "4.1.0",
            "collected_at": now,
            "generated_at": now,
            "updated_at": now,
            "node_count": tot_nodes,
            "edge_count": tot_edges,
            "col_lineage_count": int(col_cnt or 0),
            "bi_metric_count": tot_bi_metrics,
            "metric_node_count": int(metric_node_cnt or 0),
            "active_metrics_total": active_metric_cnt,
            "live_metrics_total": live_metric_cnt,
        })
        conn.execute(
            "INSERT OR REPLACE INTO kv_meta(k, v) VALUES('lineage_v40_meta', ?)",
            (json.dumps(lin_meta, ensure_ascii=False),),
        )
        dur = int((time.time() - t0) * 1000)
        summary = {
            "added_edges": added_edges,
            "total_nodes": tot_nodes,
            "total_edges": tot_edges,
            "bi_metric_links": tot_bi_metrics,
            "metrics_checked": len(metric_rows),
            "active_metrics": active_metric_cnt,
            "live_metrics": live_metric_cnt,
            "metric_nodes": int(metric_node_cnt or 0),
            "db_views_checked": len(db_views),
        }
        conn.execute(
            "INSERT INTO sync_runs(task_type,started_at,finished_at,duration_ms,status,summary_json,message) VALUES('lineage',?,?,?,'ok',?,?)",
            (started, _now(), dur, json.dumps(summary, ensure_ascii=False),
             f"重算血缘完成：共 {tot_nodes} 节点 / {tot_edges} 条血缘边 / {tot_bi_metrics} 条BI指标级血缘（本次新增 {added_edges} 条，扫描 {len(metric_rows)} 指标与 {len(db_views)} 物理视图）"),
        )
        conn.commit()
        return {"duration_ms": dur, **summary}
    except Exception as exc:
        conn.rollback()
        _record_failed_run("lineage", started, t0, exc)
        raise
    finally:
        conn.close()


def run_sync(scope: str = "all", include_ods_cols: bool = False) -> dict[str, Any]:
    """统一同步重算入口(单飞锁保护,避免并发重复扫库)。"""
    if not _sync_lock.acquire(blocking=False):
        raise RuntimeError("当前已有采集/重算任务正在执行中，请稍候片刻")
    try:
        sc = (scope or "all").strip().lower()
        out: dict[str, Any] = {"scope": sc, "results": {}}
        if sc in ("all", "metadata"):
            out["results"]["metadata"] = sync_metadata_from_db(include_ods_cols=include_ods_cols)
        if sc in ("all", "standards"):
            out["results"]["standards"] = sync_standards_from_db()
        if sc in ("all", "lineage"):
            out["results"]["lineage"] = sync_lineage_from_db()
        return out
    finally:
        _sync_lock.release()


def get_sync_history(limit: int = 20) -> dict[str, Any]:
    runs = query_all("SELECT * FROM sync_runs ORDER BY id DESC LIMIT ?", (max(1, min(limit, 50)),))
    for r in runs:
        try:
            r["summary"] = json.loads(r.get("summary_json") or "{}")
        except Exception:
            r["summary"] = {}
    changes = query_all("SELECT * FROM meta_change_log ORDER BY id DESC LIMIT 100")
    last_by_type: dict[str, str] = {}
    for t in ("metadata", "standards", "lineage"):
        row = query_one("SELECT finished_at FROM sync_runs WHERE task_type=? AND status='ok' ORDER BY id DESC LIMIT 1", (t,))
        if row:
            last_by_type[t] = row["finished_at"]
    return {"runs": runs, "changes": changes, "last_sync": last_by_type}
