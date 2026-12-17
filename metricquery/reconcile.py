# -*- coding: utf-8 -*-
"""业财对账自动核验与预警引擎。

核心职责:
1. 数据来源严格只读:
   - 指标侧: `dws.dws_metric_val` + `dws.dws_metric_info`
   - 财务侧: `dwd.dwd_fin_subj_bal`(总账科目余额与年日均) + `dwd.dwd_fin_genr_ldgr_acont_asb`(核心分户账表外余额、日/年发生额与日均) + `dwd.dwd_fin_subj_info`(科目树)
2. 规则配置与每日对账执行台账仅写入本地 `data/governance.db` (SQLite), 绝不写生产库。
3. 内置 78 条经生产数据逐项核验的核心常用对标规则(覆盖存款、贷款、表外业务、贴现、中间业务收入、风控合规、同业投资 7 大业务域),
   支持在线增删改、启停、调阈值、价税分离系数(如 6% 增值税 ÷ 1.06) / 万元折元(÷ 0.0001)、月末快照对标、维度拆解过滤与比率公式。
4. 每日分别计算指标口径值与财务科目值, 按日生成差额、差异率、预警级别(OK/P1/P0)及智能归因
   (自动识别「疑似总账错期(+1天)」「疑似指标滞后」「指标断更缺失」「长期固定尾差」「外币未折算」等根因)。
5. 进程内缓存 + 单飞锁 + 每日定时自动对账(复用 `monitor.start_scheduler`) + 历史执行台账留痕。
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from functools import lru_cache
from typing import Any, Optional

from . import app_config, db, gov_store, monitor, query

logger = logging.getLogger(__name__)

_DIM_KEY_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")
_SUBJ_PAT_RE = re.compile(r"^[0-9A-Za-z_%]{2,32}$")
_RULE_ID_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{1,63}$")
_METRIC_CODE_RE = re.compile(r"^[A-Za-z0-9_-]{3,40}$")

ALLOWED_DOMAINS = ("存款业务", "贷款业务", "表外业务", "贴现业务", "中间业务", "风控合规", "同业投资")
ALLOWED_METRIC_MODES = ("daily", "ytd", "month_end")
ASB_FIN_FIELDS: frozenset[str] = frozenset({
    "ASB_END_BAL",
    "ASB_DEBIT",
    "ASB_CRDT",
    "ASB_YTD_DEBIT",
    "ASB_YTD_CRDT",
    "ASB_YTD_AVG_BAL",
    "ASB_YTD_AVG_DEBIT",
    "ASB_YTD_AVG_CRDT",
})
ASB_YTD_FIELDS: frozenset[str] = frozenset({
    "ASB_YTD_DEBIT",
    "ASB_YTD_CRDT",
    "ASB_YTD_AVG_BAL",
    "ASB_YTD_AVG_DEBIT",
    "ASB_YTD_AVG_CRDT",
})
ASB_FLOW_FIELDS: frozenset[str] = frozenset({
    "ASB_DEBIT",
    "ASB_CRDT",
    "ASB_YTD_DEBIT",
    "ASB_YTD_CRDT",
    "ASB_YTD_AVG_DEBIT",
    "ASB_YTD_AVG_CRDT",
})
ALLOWED_FIN_FIELDS = (
    "BAL_END",
    "DAILY_AVG",
    "RATIO_BAL_END",
    "ASB_END_BAL",
    "ASB_DEBIT",
    "ASB_CRDT",
    "ASB_YTD_DEBIT",
    "ASB_YTD_CRDT",
    "ASB_YTD_AVG_BAL",
    "ASB_YTD_AVG_DEBIT",
    "ASB_YTD_AVG_CRDT",
)
ALLOWED_FILTER_OPS = ("eq", "in", "prefix")
# 只核对人民币(CNY)口径过滤片段：保留无 CURR_CD 维度、空币种("")或 CNY/RMB/156，剔除 USD/EUR/HKD 等外币原币
RMB_METRIC_DIM_CLAUSE = f"(COALESCE({query.json_dim_value('CURR_CD')}, '') IN ('', 'CNY', 'RMB', '156'))"
RMB_ASB_CURR_CLAUSE = "(CURR_CD = 'CNY' OR CURR_CD IS NULL OR CURR_CD = '')"

SEVERITY_RANK = {"P0": 0, "P1": 1, "OK": 2}
STATUS_LABELS = {
    "matched": "一致",
    "mismatch": "存在差异",
    "missing_metric": "指标缺失",
    "missing_fin": "科目缺失",
    "no_data": "双边无数据",
}
FIN_FIELD_LABELS = {
    "BAL_END": "期末余额 (BAL_END)",
    "DAILY_AVG": "本年日均 (DAILY_AVG)",
    "RATIO_BAL_END": "科目比率 (BAL_END)",
    "ASB_END_BAL": "核心分户账期末余额 (ASB)",
    "ASB_DEBIT": "核心分户账当日借方发生额 (ASB)",
    "ASB_CRDT": "核心分户账当日贷方发生额 (ASB)",
    "ASB_YTD_DEBIT": "核心分户账本年累计借方 (ASB)",
    "ASB_YTD_CRDT": "核心分户账本年累计贷方 (ASB)",
    "ASB_YTD_AVG_BAL": "核心分户账余额年日均 (ASB)",
    "ASB_YTD_AVG_DEBIT": "核心分户账借方年日均 (ASB)",
    "ASB_YTD_AVG_CRDT": "核心分户账贷方年日均 (ASB)",
}
_ASB_FIELD_TO_KEY = {
    "ASB_END_BAL": "end_bal",
    "ASB_DEBIT": "debit",
    "ASB_CRDT": "crdt",
    "ASB_YTD_DEBIT": "ytd_debit",
    "ASB_YTD_CRDT": "ytd_crdt",
    "ASB_YTD_AVG_BAL": "ytd_avg_bal",
    "ASB_YTD_AVG_DEBIT": "ytd_avg_debit",
    "ASB_YTD_AVG_CRDT": "ytd_avg_crdt",
}
METRIC_MODE_LABELS = {
    "daily": "当日合计",
    "ytd": "本年累计",
    "month_end": "月末快照",
}

# --------------------------------------------------------------- 核心常用对标规则种子(经生产库实测逐条核验)
# v2 新增细化规则 ID（用于已有 v1 本地库的幂等增量补齐，不覆盖用户修改也不恢复用户已删旧规则）
SEED_V2_RULE_IDS: frozenset[str] = frozenset({
    "REC_DEP_AVG_DEMAND",
    "REC_DEP_AVG_TIME",
    "REC_DEP_AVG_NOTICE",
    "REC_DEP_AVG_MARGIN",
    "REC_DEP_INT_DEMAND",
    "REC_DEP_INT_TIME",
    "REC_DEP_INT_NOTICE",
    "REC_DEP_INT_AGREE",
    "REC_DEP_INT_MARGIN",
    "REC_LOAN_BAL_SELF_S",
    "REC_LOAN_BAL_SELF_ML",
    "REC_LOAN_AVG_SELF_S",
    "REC_LOAN_AVG_SELF_ML",
})

# v3 新增核心分户账(dwd_fin_genr_ldgr_acont_asb)对标规则 ID（表外承兑/保函 + 存贷发生额与收付息，20 条）
SEED_V3_RULE_IDS: frozenset[str] = frozenset({
    "REC_ASB_DEP_IN_DAY",
    "REC_ASB_DEP_OUT_DAY",
    "REC_ASB_DEP_PAY_INT_DAY",
    "REC_ASB_LOAN_DISB_DAY",
    "REC_ASB_LOAN_DISB_AVG",
    "REC_ASB_LOAN_REPAY_DAY",
    "REC_ASB_LOAN_REPAY_AVG",
    "REC_ASB_LOAN_INT_ACC_DAY",
    "REC_ASB_LOAN_INT_ACT_DAY",
    "REC_ASB_LOAN_ENTRUST_INT_YTD",
    "REC_ASB_ACPT_BAL",
    "REC_ASB_ACPT_AVG",
    "REC_ASB_ACPT_ISSUE_YTD",
    "REC_ASB_ACPT_MATURE_DAY",
    "REC_ASB_GUART_BAL",
    "REC_ASB_GUART_AVG",
    "REC_ASB_GUART_OPEN_YTD",
    "REC_ASB_GUART_CANCEL_YTD",
    "REC_ASB_GUART_OPEN_AVG",
    "REC_ASB_GUART_CANCEL_AVG",
})

# v4 指标体系专项治理(Batch 8~10)同步升级新增 24 条核心对标规则（同业投资 16 条 + 贴现 5 条 + 贷款短中长利息 2 条 + 存款年累计结息 1 条）
SEED_V4_RULE_IDS: frozenset[str] = frozenset({
    "REC_ASB_DEP_PAY_INT_YTD",
    "REC_LOAN_INT_INC_S",
    "REC_LOAN_INT_INC_ML",
    "REC_DISN_FACE_AVG",
    "REC_ASB_DISN_NEW_YTD",
    "REC_ASB_DISN_NEW_AVG",
    "REC_ASB_DISN_MATURE_YTD",
    "REC_ASB_DISN_INT_ADJ_YTD",
    "REC_INV_BOND_BAL",
    "REC_INV_FUND_BAL",
    "REC_INV_FUND_COST",
    "REC_INV_IBK_TIME_BIZ",
    "REC_INV_NCD_PAR_BIZ",
    "REC_INV_NCD_NET_BIZ",
    "REC_INV_IBK_TIME_BAL_D",
    "REC_INV_IBK_TIME_AVG_D",
    "REC_INV_IBK_TIME_INC_D",
    "REC_INV_IBK_DEM_BAL_D",
    "REC_INV_NCD_BAL_D",
    "REC_INV_NCD_AVG_D",
    "REC_INV_NCD_INC_D",
    "REC_INV_RESV_BAL_D",
    "REC_INV_BOND_BAL_D",
    "REC_INV_BOND_INC_D",
})

DEFAULT_RECON_RULES: list[dict[str, Any]] = [
    # ---- 存款业务 (19条: 5项余额 + 5项年日均 + 6项计提利息支出 + 3项核心分户账当日发生额/结息) ----
    {
        "id": "REC_DEP_BAL_ALL",
        "name": "存款总余额",
        "domain": "存款业务",
        "priority": 10,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0001-B",
        "metric_name": "存款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["2011%", "2002%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "业务指标含吸收存款(2011*)与存入保证金(2002*)；正常日人民币口径精确一致，约10~12万元微小尾差源于指标将少量USD/HKD原币直接累加未折算。",
    },
    {
        "id": "REC_DEP_BAL_DEMAND",
        "name": "活期存款余额",
        "domain": "存款业务",
        "priority": 12,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0001-B",
        "metric_name": "存款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "prefix", "vals": ["20110101"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["20110101%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "覆盖财务公司直接集中活期(2011010101)及8家合作银行间接集中活期(2011010102~10)；正常日人民币0差额，尾差为外币原币项。",
    },
    {
        "id": "REC_DEP_BAL_TIME",
        "name": "定期存款余额",
        "domain": "存款业务",
        "priority": 14,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0001-B",
        "metric_name": "存款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "eq", "vals": ["20110102"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["20110102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "直接集中定期存款，对标科目 20110102；正常跑批日精确到分 0.00 差额。",
    },
    {
        "id": "REC_DEP_BAL_NOTICE",
        "name": "通知存款余额",
        "domain": "存款业务",
        "priority": 16,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0001-B",
        "metric_name": "存款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "eq", "vals": ["20110103"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["20110103"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "直接集中通知存款，对标科目 20110103；正常跑批日精确到分 0.00 差额。",
    },
    {
        "id": "REC_DEP_BAL_MARGIN",
        "name": "保证金存款余额",
        "domain": "存款业务",
        "priority": 18,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0001-B",
        "metric_name": "存款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "prefix", "vals": ["2002"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["2002%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 100000.0,
        "caliber_note": "含汇票保证金(200201)、保函保证金(200202)、担保保证金(200203)；正常跑批日精确到分 0.00 差额。",
    },
    {
        "id": "REC_DEP_AVG_ALL",
        "name": "存款余额年日均",
        "domain": "存款业务",
        "priority": 20,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0010-C",
        "metric_name": "存款余额年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["2011%", "2002%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "对标吸收存款(2011*)与存入保证金(2002*)本年日均余额(DAILY_AVG)；正常日人民币口径精确一致，尾差为外币日均项。",
    },
    {
        "id": "REC_DEP_AVG_DEMAND",
        "name": "活期存款年日均",
        "domain": "存款业务",
        "priority": 21,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0010-C",
        "metric_name": "存款余额年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "prefix", "vals": ["20110101"]}],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["20110101%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "覆盖财务公司直接集中活期(含协定)及8家合作银行间接集中活期年日均，对标 20110101* DAILY_AVG；微小尾差为外币日均与归集户跨日微差。",
    },
    {
        "id": "REC_DEP_AVG_TIME",
        "name": "定期存款年日均",
        "domain": "存款业务",
        "priority": 22,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0010-C",
        "metric_name": "存款余额年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "eq", "vals": ["20110102"]}],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["20110102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "定期存款年日均对标 20110102 DAILY_AVG，与总账定期年日均高度吻合。",
    },
    {
        "id": "REC_DEP_AVG_NOTICE",
        "name": "通知存款年日均",
        "domain": "存款业务",
        "priority": 23,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0010-C",
        "metric_name": "存款余额年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "eq", "vals": ["20110103"]}],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["20110103"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "通知存款年日均对标 20110103 DAILY_AVG，与总账通知存款年日均高度吻合。",
    },
    {
        "id": "REC_DEP_AVG_MARGIN",
        "name": "保证金存款年日均",
        "domain": "存款业务",
        "priority": 24,
        "enabled": 1,
        "metric_code": "FC-DEP-02-0010-C",
        "metric_name": "存款余额年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "prefix", "vals": ["2002"]}],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["2002%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 100000.0,
        "caliber_note": "保证金存款年日均对标存入保证金(2002*) DAILY_AVG；正常跑批日精确到分 0.00 差额。",
    },
    {
        "id": "REC_DEP_INT_EXP",
        "name": "存款计提利息支出 (年累计)",
        "domain": "存款业务",
        "priority": 25,
        "enabled": 1,
        "metric_code": "FC-DEP-06-0009-B",
        "metric_name": "存款计提利息",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["641101%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 200.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "指标按本年1月1日至对账日累计汇总，对标损益科目存款利息支出(641101*)；9/10月末差额仅百元级(0.00001%)，可敏锐捕获月末计提错期与漏提。",
    },
    {
        "id": "REC_DEP_INT_DEMAND",
        "name": "活期存款计提利息支出 (年累计)",
        "domain": "存款业务",
        "priority": 26,
        "enabled": 1,
        "metric_code": "FC-DEP-06-0009-B",
        "metric_name": "存款计提利息",
        "metric_mode": "ytd",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "prefix", "vals": ["2231020101"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["64110102%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "按应付活期利息科目(2231020101*)切分财务公司及合作行活期计提利息年累计，对标活期存款利息支出(64110102*)。",
    },
    {
        "id": "REC_DEP_INT_TIME",
        "name": "定期存款计提利息支出 (年累计)",
        "domain": "存款业务",
        "priority": 27,
        "enabled": 1,
        "metric_code": "FC-DEP-06-0009-B",
        "metric_name": "存款计提利息",
        "metric_mode": "ytd",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "eq", "vals": ["2231020102"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["64110103"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 300000.0,
        "caliber_note": "按应付定期利息科目(2231020102)切分定期存款计提利息年累计，对标定期存款利息支出(64110103)。",
    },
    {
        "id": "REC_DEP_INT_NOTICE",
        "name": "通知存款计提利息支出 (年累计)",
        "domain": "存款业务",
        "priority": 28,
        "enabled": 1,
        "metric_code": "FC-DEP-06-0009-B",
        "metric_name": "存款计提利息",
        "metric_mode": "ytd",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "eq", "vals": ["2231020103"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["64110104"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "按应付通知存款利息科目(2231020103)切分通知存款计提利息年累计，对标通知存款利息支出(64110104)，可直接定位通知存款提前支取或计提冲回差额。",
    },
    {
        "id": "REC_DEP_INT_AGREE",
        "name": "协定存款计提利息支出 (年累计)",
        "domain": "存款业务",
        "priority": 29,
        "enabled": 1,
        "metric_code": "FC-DEP-06-0009-B",
        "metric_name": "存款计提利息",
        "metric_mode": "ytd",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "eq", "vals": ["2231020104"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["64110105"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 10.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "按应付协定利息科目(2231020104)切分协定存款计提利息年累计，对标协定存款利息支出(64110105)；正常日精确到分 0.00 差额。",
    },
    {
        "id": "REC_DEP_INT_MARGIN",
        "name": "保证金存款计提利息支出 (年累计)",
        "domain": "存款业务",
        "priority": 30,
        "enabled": 1,
        "metric_code": "FC-DEP-06-0009-B",
        "metric_name": "存款计提利息",
        "metric_mode": "ytd",
        "metric_dim_filters": [{"key": "SUBJ_ID", "op": "eq", "vals": ["223101"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["64110101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 10000.0,
        "caliber_note": "按应付保证金利息科目(223101)切分保证金计提利息年累计，对标保证金利息支出(64110101)；正常日精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_DEP_IN_DAY",
        "name": "存款存入发生额 (当日)",
        "domain": "存款业务",
        "priority": 31,
        "enabled": 1,
        "metric_code": "FC-DEP-01-0003-B",
        "metric_name": "存款存入发生额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_CRDT",
        "fin_subj_patterns": ["2011%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.005,
        "p0_abs": 1000000.0,
        "caliber_note": "对标核心分户账(dwd_fin_genr_ldgr_acont_asb, DATA_SRC=核心)吸收存款科目(2011*)当日贷方发生额(CUR_PRD_CRDT_AMT，含全币种原币)；近60日全程精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_DEP_OUT_DAY",
        "name": "存款支取发生额 (当日)",
        "domain": "存款业务",
        "priority": 32,
        "enabled": 1,
        "metric_code": "FC-DEP-01-0004-B",
        "metric_name": "存款支取发生额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_DEBIT",
        "fin_subj_patterns": ["2011%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.005,
        "p0_abs": 1000000.0,
        "caliber_note": "对标核心分户账吸收存款科目(2011*)当日借方发生额(CUR_PRD_DEBIT_AMT，含全币种原币)；近60日全程精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_DEP_PAY_INT_DAY",
        "name": "存款实际支付利息/结息 (当日)",
        "domain": "存款业务",
        "priority": 33,
        "enabled": 1,
        "metric_code": "FC-DEP-06-0007-B",
        "metric_name": "存款实际支付利息/存款结息金额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_DEBIT",
        "fin_subj_patterns": ["2231%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 100000.0,
        "caliber_note": "对标核心分户账应付存款利息科目(2231*)当日借方发生额(实际结息冲减应付利息)；正常日精确到分 0.00 差额，可精准捕获指标重复写入异常。",
    },
    {
        "id": "REC_ASB_DEP_PAY_INT_YTD",
        "name": "存款实际支付利息/结息 (年累计)",
        "domain": "存款业务",
        "priority": 34,
        "enabled": 1,
        "metric_code": "FC-DEP-06-0007-B",
        "metric_name": "存款实际支付利息",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_DEBIT",
        "fin_subj_patterns": ["2231%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 200.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "对标核心分户账应付存款利息科目(2231*)本年累计借方发生额(全年结息总支出)；10.58亿规模下年累计差额仅百元级(0.00001%)，可校验跨日结息累计完整性。",
    },
    # ---- 贷款业务 (19条: 5项余额 + 5项年日均 + 2项总账利息 + 7项核心分户账放款/结清/日均/收息) ----
    {
        "id": "REC_LOAN_BAL_ALL",
        "name": "贷款总余额 (自营+委托)",
        "domain": "贷款业务",
        "priority": 40,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0001-B",
        "metric_name": "贷款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["1303%", "13210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "业务指标全口径含自营贷款(含银团)与委托贷款，对标贷款本金(1303*) + 受托贷款本金(13210101)；正常日精确到分 0.00 差额。",
    },
    {
        "id": "REC_LOAN_BAL_SELF",
        "name": "自营贷款余额 (含银团)",
        "domain": "贷款业务",
        "priority": 41,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0001-B",
        "metric_name": "贷款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "LOAN_BIZ_CLASS", "op": "in", "vals": ["LN_ZY", "LN_SDL", "ICF_BLN"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["1303%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "按 LOAN_BIZ_CLASS IN (LN_ZY, LN_SDL, ICF_BLN) 切分自营+银团+历史并购/买方自营贷款，对标贷款科目(1303* 正常短期/中长期/逾期)；2025~2026 全期正常日 0.00 差额。",
    },
    {
        "id": "REC_LOAN_BAL_SELF_S",
        "name": "自营短期贷款余额",
        "domain": "贷款业务",
        "priority": 42,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0001-B",
        "metric_name": "贷款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "LOAN_BIZ_CLASS", "op": "in", "vals": ["LN_ZY", "LN_SDL"]},
            {"key": "TLMT_TYPE", "op": "eq", "vals": ["S"]},
        ],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["1303010101", "1303020101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "自营+银团短期贷款(TLMT_TYPE=S)对标正常短期贷款本金(1303010101) + 逾期短期贷款本金(1303020101)；正常日精确到分 0.00 差额。",
    },
    {
        "id": "REC_LOAN_BAL_SELF_ML",
        "name": "自营中长期贷款余额",
        "domain": "贷款业务",
        "priority": 43,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0001-B",
        "metric_name": "贷款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "LOAN_BIZ_CLASS", "op": "in", "vals": ["LN_ZY", "LN_SDL", "ICF_BLN"]},
            {"key": "TLMT_TYPE", "op": "in", "vals": ["M", "L"]},
        ],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["1303010201", "1303020201"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "自营+银团+历史ICF_BLN中长期贷款(TLMT_TYPE IN M/L)对标正常中长期贷款本金(1303010201) + 逾期中长期贷款本金(1303020201)；2025~2026 全期正常日精确到分 0.00 差额。",
    },
    {
        "id": "REC_LOAN_BAL_ENTRUST",
        "name": "委托贷款余额",
        "domain": "贷款业务",
        "priority": 44,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0001-B",
        "metric_name": "贷款余额",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "LOAN_BIZ_CLASS", "op": "eq", "vals": ["LN_WD"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["13210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "按 LOAN_BIZ_CLASS = LN_WD 切分委托贷款，对标受托贷款本金(13210101，且与负债端 23140101 镜像相等)；正常日 0.00 差额。",
    },
    {
        "id": "REC_LOAN_AVG_ALL",
        "name": "贷款年日均 (自营+委托)",
        "domain": "贷款业务",
        "priority": 45,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0097-C",
        "metric_name": "贷款年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["1303%", "13210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "对标贷款(1303*)与受托贷款(13210101)本年日均余额(DAILY_AVG)；正常日精确到分 0.00 差额，可及时捕获指标重复写入或分母异常。",
    },
    {
        "id": "REC_LOAN_AVG_SELF",
        "name": "自营贷款年日均 (含银团)",
        "domain": "贷款业务",
        "priority": 46,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0097-C",
        "metric_name": "贷款年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "LOAN_BIZ_CLASS", "op": "in", "vals": ["LN_ZY", "LN_SDL", "ICF_BLN"]}],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["1303%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "自营+银团+历史ICF_BLN贷款年日均对标 1303* DAILY_AVG；2025~2026 全期正常日 0.00 差额。",
    },
    {
        "id": "REC_LOAN_AVG_SELF_S",
        "name": "自营短期贷款年日均",
        "domain": "贷款业务",
        "priority": 47,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0097-C",
        "metric_name": "贷款年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "LOAN_BIZ_CLASS", "op": "in", "vals": ["LN_ZY", "LN_SDL"]},
            {"key": "TLMT_TYPE", "op": "eq", "vals": ["S"]},
        ],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["1303010101", "1303020101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "自营+银团短期贷款年日均对标短期贷款本金(1303010101 + 1303020101) DAILY_AVG。",
    },
    {
        "id": "REC_LOAN_AVG_SELF_ML",
        "name": "自营中长期贷款年日均",
        "domain": "贷款业务",
        "priority": 48,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0097-C",
        "metric_name": "贷款年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "LOAN_BIZ_CLASS", "op": "in", "vals": ["LN_ZY", "LN_SDL", "ICF_BLN"]},
            {"key": "TLMT_TYPE", "op": "in", "vals": ["M", "L"]},
        ],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["1303010201", "1303020201"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "自营+银团+历史ICF_BLN中长期贷款年日均对标中长期贷款本金(1303010201 + 1303020201) DAILY_AVG。",
    },
    {
        "id": "REC_LOAN_AVG_ENTRUST",
        "name": "委托贷款年日均",
        "domain": "贷款业务",
        "priority": 49,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0097-C",
        "metric_name": "贷款年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "LOAN_BIZ_CLASS", "op": "eq", "vals": ["LN_WD"]}],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["13210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "委托贷款年日均对标受托贷款本金(13210101) DAILY_AVG；正常日 0.00 差额。",
    },
    {
        "id": "REC_LOAN_INT_INC",
        "name": "贷款计提利息收入 (年累计·不含税)",
        "domain": "贷款业务",
        "priority": 50,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0035-B",
        "metric_name": "贷款计提利息收入",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.06,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["601104%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 10.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "业务指标含6%增值税，财务损益科目(601104* 贷款利息收入)按不含税入账；经 ÷1.06 价税分离后正常月末差额低于 1 元(0.0000001%)。",
    },
    {
        "id": "REC_LOAN_REC_INT",
        "name": "自营贷款应收利息余额",
        "domain": "贷款业务",
        "priority": 51,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0054-B",
        "metric_name": "贷款应收利息余额",
        "metric_mode": "daily",
        "metric_dim_filters": [{"key": "LOAN_BIZ_CLASS", "op": "in", "vals": ["LN_ZY", "LN_SDL"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["113203%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.005,
        "p0_pct": 0.02,
        "p0_abs": 500000.0,
        "caliber_note": "剔除委贷(LN_WD)负值记录后，取自营+银团贷款应收利息对标总账 113203*(贷款应收利息)；常态存在约14.8万口径差，用于监控月末计提偏离。",
    },
    {
        "id": "REC_ASB_LOAN_DISB_DAY",
        "name": "贷款放款金额 (当日)",
        "domain": "贷款业务",
        "priority": 52,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0003-B",
        "metric_name": "贷款放款金额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_DEBIT",
        "fin_subj_patterns": ["130301%", "13210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.005,
        "p0_abs": 1000000.0,
        "caliber_note": "对标核心分户账正常贷款本金(130301*) + 受托贷款本金(13210101)当日借方发生额(放款投放)；近60日全程 100% 精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_LOAN_DISB_AVG",
        "name": "贷款放款金额日均",
        "domain": "贷款业务",
        "priority": 53,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0022-C",
        "metric_name": "贷款放款金额日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_AVG_DEBIT",
        "fin_subj_patterns": ["130301%", "13210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "对标核心分户账正常贷款本金(130301*) + 受托贷款本金(13210101)本年日均借方发生额(本年累计借方÷当年已过自然天数)；2026年342/344天精确0.00差额，仅8/25(39.81万)与9/18(1.50万)逾期科目(1303020101)当日借贷抵销致年日均微差+1,200.95元(0.0009%)。",
    },
    {
        "id": "REC_ASB_LOAN_REPAY_DAY",
        "name": "贷款结清/还款金额 (当日)",
        "domain": "贷款业务",
        "priority": 54,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0056-B",
        "metric_name": "贷款结清金额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_CRDT",
        "fin_subj_patterns": ["1303%", "13210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.005,
        "p0_abs": 1000000.0,
        "caliber_note": "对标核心分户账贷款本金(1303*) + 受托贷款本金(13210101)当日贷方发生额(还本结清)；正常日精确到分 0.00 差额，可敏锐捕获跨日冲正差异。",
    },
    {
        "id": "REC_ASB_LOAN_REPAY_AVG",
        "name": "贷款还款金额日均",
        "domain": "贷款业务",
        "priority": 55,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0020-C",
        "metric_name": "贷款还款金额日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_AVG_CRDT",
        "fin_subj_patterns": ["130301%", "13210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "对标核心分户账正常贷款本金(130301*) + 受托贷款本金(13210101)本年日均贷方发生额(本年累计贷方÷当年已过自然天数)。注：FC-CRD-02-0020-C 源自 FC-CRD-02-0019-B(仅含正常还款 DGXD02，不含提前/到期结清 DGXD10/11)，故在发生大额结清日(如 6/22 4000万、11/25 500万)后呈现约 -12.9万元可解释口径差，而全量结清指标 FC-CRD-02-0056-B 与分户账精确一致。",
    },
    {
        "id": "REC_ASB_LOAN_INT_ACC_DAY",
        "name": "贷款计提利息收入 (当日)",
        "domain": "贷款业务",
        "priority": 56,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0035-B",
        "metric_name": "贷款计提利息收入",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_DEBIT",
        "fin_subj_patterns": ["11320301%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 100000.0,
        "caliber_note": "对标核心分户账正常贷款应收利息(11320301*)当日借方发生额(当日计提入账，含税口径)；近60日全程 100% 精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_LOAN_INT_ACT_DAY",
        "name": "贷款实际利息收入/结息 (当日)",
        "domain": "贷款业务",
        "priority": 57,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0055-B",
        "metric_name": "贷款实际利息收入/贷款结息金额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_CRDT",
        "fin_subj_patterns": ["11320301%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 100000.0,
        "caliber_note": "对标核心分户账正常贷款应收利息(11320301*)当日贷方发生额(实际收息冲销应收利息)；近60日全程 100% 精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_LOAN_ENTRUST_INT_YTD",
        "name": "委托贷款利息收入 (年累计)",
        "domain": "贷款业务",
        "priority": 58,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0063-B",
        "metric_name": "委托贷款利息收入",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_DEBIT",
        "fin_subj_patterns": ["13210102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "对标核心分户账受托贷款已实现未结算损益(13210102)本年累计借方发生额；近60日全程 100% 精确到分 0.00 差额。",
    },
    {
        "id": "REC_LOAN_INT_INC_S",
        "name": "短期贷款计提利息收入 (年累计·不含税)",
        "domain": "贷款业务",
        "priority": 59,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0035-B",
        "metric_name": "贷款计提利息收入",
        "metric_mode": "ytd",
        "metric_dim_filters": [{"key": "LOAN_BIZ_SUB_CLASS", "op": "eq", "vals": ["LN_ZY000117"]}],
        "metric_divisor": 1.06,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["6011040101", "6011040201"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 10.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "按 LOAN_BIZ_SUB_CLASS=LN_ZY000117 切分短期流动资金贷款计提利息收入，经 ÷1.06 价税分离后对标短期贷款利息收入(6011040101 + 6011040201)，4.52亿规模下差额低于 1 元。",
    },
    {
        "id": "REC_LOAN_INT_INC_ML",
        "name": "中长期贷款计提利息收入 (年累计·不含税)",
        "domain": "贷款业务",
        "priority": 60,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0035-B",
        "metric_name": "贷款计提利息收入",
        "metric_mode": "ytd",
        "metric_dim_filters": [{"key": "LOAN_BIZ_SUB_CLASS", "op": "in", "vals": ["LN_SDL000006", "LN_ZY000004", "LN_ZY000119", "LN_ZY000120", "ICF_BLN000226"]}],
        "metric_divisor": 1.06,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["6011040102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 10.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "按中长期/银团/固贷及2025年买方信贷(ICF_BLN000226)子类切分贷款计提利息收入，经 ÷1.06 价税分离后对标中长期贷款利息收入(6011040102)，全期差额低于 1 元。",
    },
    # ---- 表外业务 (10条: 票据承兑 4项 + 保函 6项，源 dwd_fin_genr_ldgr_acont_asb 核心表外 990102*) ----
    {
        "id": "REC_ASB_ACPT_BAL",
        "name": "票据承兑余额 (表外)",
        "domain": "表外业务",
        "priority": 62,
        "enabled": 1,
        "metric_code": "FC-CRD-03-0017-B",
        "metric_name": "票据承兑余额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_END_BAL",
        "fin_subj_patterns": ["99010201%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "对标核心分户账表外已承兑商业汇票(99010201*，含电票 9901020102)期末余额；正常跑批日精确到分 0.00 差额，指标断更立即触发 P0。",
    },
    {
        "id": "REC_ASB_ACPT_AVG",
        "name": "票据承兑余额年日均 (表外)",
        "domain": "表外业务",
        "priority": 63,
        "enabled": 1,
        "metric_code": "FC-CRD-03-0012-C",
        "metric_name": "票据承兑余额年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_AVG_BAL",
        "fin_subj_patterns": ["99010201%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.01,
        "p0_abs": 2000000.0,
        "caliber_note": "对标核心分户账表外已承兑商业汇票(99010201*)本年日均余额(年初至今每日余额累加÷当年已过自然天数)；2026年340/344天精确0.00差额，仅1/16~18(-1,810.34万/日)与11/26(+785.97万)因票据到期与核心分户账核销跨日时差致净差-4,645.04万(年日均-13.50万/-0.0607%)。",
    },
    {
        "id": "REC_ASB_ACPT_ISSUE_YTD",
        "name": "承兑出票金额 (年累计·表外)",
        "domain": "表外业务",
        "priority": 64,
        "enabled": 1,
        "metric_code": "FC-CRD-03-0002-B",
        "metric_name": "承兑出票金额",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_DEBIT",
        "fin_subj_patterns": ["99010201%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "对标核心分户账表外已承兑汇票(99010201*)本年累计借方发生额(承兑签发出票)；正常日精确到分 0.00 差额，可定位出票漏记。",
    },
    {
        "id": "REC_ASB_ACPT_MATURE_DAY",
        "name": "票据承兑兑付/到期金额 (当日·表外)",
        "domain": "表外业务",
        "priority": 65,
        "enabled": 1,
        "metric_code": "FC-CRD-03-0001-B",
        "metric_name": "票据承兑金额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_CRDT",
        "fin_subj_patterns": ["99010201%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 500000.0,
        "caliber_note": "对标核心分户账表外已承兑汇票(99010201*)当日贷方发生额(承兑到期解付)；近60日 59 天精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_GUART_BAL",
        "name": "保函余额 (表外)",
        "domain": "表外业务",
        "priority": 66,
        "enabled": 1,
        "metric_code": "FC-CRD-05-0050-B",
        "metric_name": "保函余额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_END_BAL",
        "fin_subj_patterns": ["99010202"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "对标核心分户账表外担保余额科目(99010202)期末余额；近60日全程 100% 精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_GUART_AVG",
        "name": "保函余额年日均 (表外)",
        "domain": "表外业务",
        "priority": 67,
        "enabled": 1,
        "metric_code": "FC-CRD-05-0040-C",
        "metric_name": "保函余额年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_AVG_BAL",
        "fin_subj_patterns": ["99010202"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "对标核心分户账表外担保余额(99010202)本年日均余额；正常日精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_GUART_OPEN_YTD",
        "name": "开立保函金额 (年累计·表外)",
        "domain": "表外业务",
        "priority": 68,
        "enabled": 1,
        "metric_code": "FC-CRD-05-0018-B",
        "metric_name": "开立保函金额",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_DEBIT",
        "fin_subj_patterns": ["99010202"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "对标核心分户账表外担保余额(99010202)本年累计借方发生额(开立保函)；近60日全程 100% 精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_GUART_CANCEL_YTD",
        "name": "注销保函金额 (年累计·表外)",
        "domain": "表外业务",
        "priority": 69,
        "enabled": 1,
        "metric_code": "FC-CRD-05-0019-B",
        "metric_name": "注销保函金额",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_CRDT",
        "fin_subj_patterns": ["99010202"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 200000.0,
        "caliber_note": "对标核心分户账表外担保余额(99010202)本年累计贷方发生额(保函到期注销)；近60日全程 100% 精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_GUART_OPEN_AVG",
        "name": "保函开立年日均 (表外)",
        "domain": "表外业务",
        "priority": 70,
        "enabled": 1,
        "metric_code": "FC-CRD-05-0043-C",
        "metric_name": "保函开立年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_AVG_DEBIT",
        "fin_subj_patterns": ["99010202"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 100000.0,
        "caliber_note": "对标核心分户账表外担保余额(99010202)本年日均借方发生额；正常日精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_GUART_CANCEL_AVG",
        "name": "注销保函年日均 (表外)",
        "domain": "表外业务",
        "priority": 71,
        "enabled": 1,
        "metric_code": "FC-CRD-05-0051-C",
        "metric_name": "注销保函年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_AVG_CRDT",
        "fin_subj_patterns": ["99010202"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 100000.0,
        "caliber_note": "对标核心分户账表外担保余额(99010202)本年日均贷方发生额；正常日精确到分 0.00 差额。",
    },
    # ---- 贴现业务 (6条: 余额 + 日均 + 新增年累计 + 新增年日均 + 解付年累计 + 贴现利息调整) ----
    {
        "id": "REC_DISN_FACE_BAL",
        "name": "票据贴现面值余额",
        "domain": "贴现业务",
        "priority": 75,
        "enabled": 1,
        "metric_code": "FC-CRD-04-0010-B",
        "metric_name": "票据贴现面值余额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["1301%01"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.005,
        "p0_abs": 100000.0,
        "caliber_note": "对标贴现资产面值科目(1301*01，不含利息调整项 1301*02)；正常日 0.00 差额。若指标断更而科目仍有余额将立即触发 P0 高危预警。",
    },
    {
        "id": "REC_DISN_FACE_AVG",
        "name": "票据贴现面值余额年日均",
        "domain": "贴现业务",
        "priority": 76,
        "enabled": 1,
        "metric_code": "FC-CRD-04-0029-C",
        "metric_name": "票据贴现面值余额日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["1301%01"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.005,
        "p0_pct": 0.05,
        "p0_abs": 100000.0,
        "caliber_note": "对标贴现资产面值科目(1301*01)本年日均余额(DAILY_AVG)；若放款业务日与总账入账日存在跨日时差(如 2026-11-10 当日放款次日入总账，相差 1/345≈1.80万元)，将在本规则精准留痕暴露。",
    },
    {
        "id": "REC_ASB_DISN_NEW_YTD",
        "name": "票据贴现新增金额 (年累计)",
        "domain": "贴现业务",
        "priority": 77,
        "enabled": 1,
        "metric_code": "FC-CRD-04-0002-B",
        "metric_name": "票据贴现新增金额",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_DEBIT",
        "fin_subj_patterns": ["1301%01"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 100000.0,
        "caliber_note": "对标核心分户账贴现资产面值(1301*01)本年累计借方发生额(新增贴现面值投放)；正常日精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_DISN_NEW_AVG",
        "name": "票据贴现新增金额年日均",
        "domain": "贴现业务",
        "priority": 78,
        "enabled": 1,
        "metric_code": "FC-CRD-04-0046-C",
        "metric_name": "票据贴现新增金额年日均",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_AVG_DEBIT",
        "fin_subj_patterns": ["1301%01"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 50000.0,
        "caliber_note": "对标核心分户账贴现资产面值(1301*01)本年日均借方发生额(本年累计新增贴现÷当年已过自然天数)；精确到分 0.00 差额。",
    },
    {
        "id": "REC_ASB_DISN_MATURE_YTD",
        "name": "票据贴现解付金额 (年累计)",
        "domain": "贴现业务",
        "priority": 79,
        "enabled": 1,
        "metric_code": "FC-CRD-04-0047-B",
        "metric_name": "票据贴现解付金额",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "ASB_YTD_CRDT",
        "fin_subj_patterns": ["1301%01"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 100000.0,
        "caliber_note": "对标核心分户账贴现资产面值(1301*01)本年累计贷方发生额(贴现到期解付回收)；2025/2026 年度均精确 0.00 差额。",
    },
    {
        "id": "REC_ASB_DISN_INT_ADJ_YTD",
        "name": "票据贴现利息收入/利息调整 (年累计·不含税)",
        "domain": "贴现业务",
        "priority": 80,
        "enabled": 1,
        "metric_code": "FC-CRD-04-0042-B",
        "metric_name": "票据贴现利息收入",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.06,
        "fin_field": "ASB_YTD_CRDT",
        "fin_subj_patterns": ["1301%02"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 50000.0,
        "caliber_note": "贴现发放当日扣收含税贴现息，财务扣除 6% 增值税后计入贴现资产-利息调整(1301*02)贷方并在存续期摊销；指标经 ÷1.06 价税分离后与 1301*02 年累计贷方精确 0.00 差额。",
    },
    # ---- 中间业务 (3条) ----
    {
        "id": "REC_FEE_ENTRUST",
        "name": "委托贷款手续费收入 (年累计·不含税)",
        "domain": "中间业务",
        "priority": 84,
        "enabled": 1,
        "metric_code": "FC-CRD-02-0053-B",
        "metric_name": "委托贷款手续费收入",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.06,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["60210101"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 10000.0,
        "caliber_note": "业务指标含6%增值税，财务科目 60210101(受托贷款手续费收入)不含税；经 ÷1.06 价税分离后持续精确到 0.01 元。",
    },
    {
        "id": "REC_FEE_ACPT",
        "name": "票据承兑手续费收入 (年累计)",
        "domain": "中间业务",
        "priority": 86,
        "enabled": 1,
        "metric_code": "FC-CRD-03-0019-B",
        "metric_name": "票据承兑手续费",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["60210104"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 10000.0,
        "caliber_note": "对标票据承兑手续费收入(60210104)，指标已按不含税口径入库，全程精确到分 0.00 差额。",
    },
    {
        "id": "REC_FEE_GUART",
        "name": "保函手续费收入 (年累计)",
        "domain": "中间业务",
        "priority": 88,
        "enabled": 1,
        "metric_code": "FC-CRD-05-0056-B",
        "metric_name": "保函手续费",
        "metric_mode": "ytd",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["60210106"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 10000.0,
        "caliber_note": "对标保函手续费收入(60210106)；正常日 0.00 差额，用于监控保函收费漏记或滞后。",
    },
    # ---- 风控合规 (2条) ----
    {
        "id": "REC_RSK_OVERDUE",
        "name": "贷款逾期本金余额",
        "domain": "风控合规",
        "priority": 92,
        "enabled": 1,
        "metric_code": "FC-RSK-01-0001-B",
        "metric_name": "贷款逾期金额",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["130302%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.001,
        "p0_pct": 0.01,
        "p0_abs": 100000.0,
        "caliber_note": "对标逾期贷款本金科目(130302*)；若指标未扣减部分归还本金而总账已冲减，将持续暴露固定尾差。",
    },
    {
        "id": "REC_RSK_LDR",
        "name": "存贷款比例 (%)",
        "domain": "风控合规",
        "priority": 94,
        "enabled": 1,
        "metric_code": "FC-RSK-06-0002-C",
        "metric_name": "存贷款比例",
        "metric_mode": "daily",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "RATIO_BAL_END",
        "fin_subj_patterns": ["1303%", "13210101"],
        "fin_denom_patterns": ["2011%", "2002%"],
        "unit": "%",
        "abs_tol": 0.01,
        "p1_pct": 0.002,
        "p0_pct": 0.02,
        "p0_abs": 0.5,
        "caliber_note": "综合监管风控复核：业务存贷款比例(%) vs 财务总账 (贷款1303*+受托贷款13210101) ÷ (吸收存款2011*+保证金2002*) × 100；正常日精确到 0.0001%。",
    },
    # ---- 同业投资 (16条: 6项独立业务台账月末快照真·业财对账 + 10项日频资金运作余额/日均/收益核对) ----
    {
        "id": "REC_INV_BOND_BAL",
        "name": "债券持仓账面余额 (月末·独立台账)",
        "domain": "同业投资",
        "priority": 100,
        "enabled": 1,
        "metric_code": "FC-INV-01-0001-B",
        "metric_name": "金融投资账面余额",
        "metric_mode": "month_end",
        "metric_dim_filters": [{"key": "INV_TYPE", "op": "eq", "vals": ["债券"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["15010101", "15010201"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "源自独立投资台账(ods_jds_bl_zqcyqk_sn)按 INV_TYPE=债券 切片，月末对标债权投资-债券成本(15010101) + 利息调整(15010201)；2025-01 至 2026-11 连续 23 个月末全程精确到分 0.00 差额。",
    },
    {
        "id": "REC_INV_FUND_BAL",
        "name": "公募基金账面余额 (月末·独立台账)",
        "domain": "同业投资",
        "priority": 101,
        "enabled": 1,
        "metric_code": "FC-INV-01-0001-B",
        "metric_name": "金融投资账面余额",
        "metric_mode": "month_end",
        "metric_dim_filters": [{"key": "INV_TYPE", "op": "eq", "vals": ["基金"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["11010103", "11010203"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 500000.0,
        "caliber_note": "源自独立基金持仓台账(ods_jds_bl_gmjj_sn)按 INV_TYPE=基金 切片，月末对标交易性金融资产-基金成本(11010103) + 公允价值变动(11010203)；连续 23 个月末精确 0.00 差额。",
    },
    {
        "id": "REC_INV_FUND_COST",
        "name": "公募基金历史成本 (月末·独立台账)",
        "domain": "同业投资",
        "priority": 102,
        "enabled": 1,
        "metric_code": "FC-INV-01-0002-B",
        "metric_name": "金融投资历史成本",
        "metric_mode": "month_end",
        "metric_dim_filters": [{"key": "INV_TYPE", "op": "eq", "vals": ["基金"]}],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["11010103"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 500000.0,
        "caliber_note": "源自独立基金持仓台账历史成本，月末对标交易性金融资产-基金成本(11010103)；连续 23 个月末精确 0.00 差额。",
    },
    {
        "id": "REC_INV_IBK_TIME_BIZ",
        "name": "存放同业定期业务余额 (月末·独立台账)",
        "domain": "同业投资",
        "priority": 103,
        "enabled": 1,
        "metric_code": "FC-INV-02-0001-B",
        "metric_name": "存放同业定期余额",
        "metric_mode": "month_end",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["10110102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "源自独立同业存款台账(ods_jds_bl_tycfye_sn，T-1到数)，月末对标存放同业款项-定期(10110102，500+亿元规模)；月末精确到分 0.00 差额。",
    },
    {
        "id": "REC_INV_NCD_PAR_BIZ",
        "name": "同业存单持仓面值 (月末·独立台账)",
        "domain": "同业投资",
        "priority": 104,
        "enabled": 1,
        "metric_code": "FC-INV-02-0002-B",
        "metric_name": "同业存单持仓面值",
        "metric_mode": "month_end",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["15030102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "源自独立同业存单台账(ods_jds_bl_tycdcyqk_sn)持仓面值，月末对标其他债权投资-同业存单成本/面值(15030102，336亿元规模)；月末精确到分 0.00 差额。",
    },
    {
        "id": "REC_INV_NCD_NET_BIZ",
        "name": "同业存单账面净值 (月末·独立台账)",
        "domain": "同业投资",
        "priority": 105,
        "enabled": 1,
        "metric_code": "FC-INV-02-0003-B",
        "metric_name": "同业存单账面净值",
        "metric_mode": "month_end",
        "metric_dim_filters": [],
        "metric_divisor": 1.0,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["15030102", "15030202", "15030302"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 1.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "源自独立同业存单台账摊余净值，月末对标其他债权投资-同业存单面值(15030102)+公允价值变动(15030202)+利息调整(15030302)；月末精确到分 0.00 差额。",
    },
    {
        "id": "REC_INV_IBK_TIME_BAL_D",
        "name": "存放同业定期余额 (日频)",
        "domain": "同业投资",
        "priority": 106,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0002-B",
        "metric_name": "经营预算期末规模",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["存放同业"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["存放同业款项——定期"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["10110102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "资金运作预算指标(万元口径，÷0.0001 折元，容差 100 元覆盖 0.01 万元舍入)日频对标存放同业定期(10110102)，用于捕获日间跑批错期与口径偏离。",
    },
    {
        "id": "REC_INV_IBK_TIME_AVG_D",
        "name": "存放同业定期年日均 (日频)",
        "domain": "同业投资",
        "priority": 107,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0001-B",
        "metric_name": "经营预算日均规模",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["存放同业"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["存放同业款项——定期"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["10110102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "存放同业定期年日均规模(万元折元)日频对标 10110102 DAILY_AVG，573亿规模下差额低于 50 元。",
    },
    {
        "id": "REC_INV_IBK_TIME_INC_D",
        "name": "存放同业定期利息收入 (日频)",
        "domain": "同业投资",
        "priority": 108,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0004-B",
        "metric_name": "经营预算损益金额",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["存放同业"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["存放同业款项——定期"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["6011020102"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "存放同业定期损益金额(万元折元)日频对标存放同业定期利息收入(6011020102)，8.80亿规模下差额低于 50 元。",
    },
    {
        "id": "REC_INV_IBK_DEM_BAL_D",
        "name": "存放同业活期余额 (日频)",
        "domain": "同业投资",
        "priority": 109,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0002-B",
        "metric_name": "经营预算期末规模",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["存放同业"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["存放同业款项——活期"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["10110101", "100201", "1012%"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "存放同业活期规模(万元折元)日频对标纯人民币存放同业活期(10110101) + 银行存款活期(100201) + 结算备付金/存出资金(1012*)；注意指标源 dws_bal_fetch 含月末「外币存放同业款项」手工调整，而 dwd_fin_subj_bal 仅含人民币，外币余额非零期间差额即对应外币折人民币金额。",
    },
    {
        "id": "REC_INV_NCD_BAL_D",
        "name": "同业存单账面余额 (日频)",
        "domain": "同业投资",
        "priority": 110,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0002-B",
        "metric_name": "经营预算期末规模",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["存放同业"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["同业存单"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["15030102", "15030302"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "同业存单期末规模(万元折元)日频对标其他债权投资-同业存单面值(15030102) + 利息调整(15030302)，363亿规模下差额低于 50 元。",
    },
    {
        "id": "REC_INV_NCD_AVG_D",
        "name": "同业存单年日均 (日频)",
        "domain": "同业投资",
        "priority": 111,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0001-B",
        "metric_name": "经营预算日均规模",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["存放同业"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["同业存单"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "DAILY_AVG",
        "fin_subj_patterns": ["15030102", "15030302"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "同业存单年日均规模(万元折元)日频对标 15030102 + 15030302 DAILY_AVG，288亿规模下差额低于 50 元。",
    },
    {
        "id": "REC_INV_NCD_INC_D",
        "name": "同业存单投资收益 (日频)",
        "domain": "同业投资",
        "priority": 112,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0004-B",
        "metric_name": "经营预算损益金额",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["存放同业"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["同业存单"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["60111302", "61110304"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "同业存单损益金额(万元折元)日频对标其他债权投资利息收入(60111302) + 同业存单差价收入(61110304)，4.26亿规模下差额低于 50 元。",
    },
    {
        "id": "REC_INV_RESV_BAL_D",
        "name": "存放央行准备金余额 (日频)",
        "domain": "同业投资",
        "priority": 113,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0002-B",
        "metric_name": "经营预算期末规模",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["存款准备金"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["存款准备金"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["100301"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "存款准备金期末规模(万元折元)日频对标纯人民币存放央行款项(100301 人行营业管理部)；注意指标源 dws_bal_fetch 含月末「外币存款准备金」手工调整，而 dwd_fin_subj_bal 仅含人民币，外币余额非零期间差额即对应美元/外币准备金折人民币金额。",
    },
    {
        "id": "REC_INV_BOND_BAL_D",
        "name": "债券投资账面余额 (日频)",
        "domain": "同业投资",
        "priority": 114,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0002-B",
        "metric_name": "经营预算期末规模",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["证券投资"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["债券"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["15010101", "15010201"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0001,
        "p0_pct": 0.001,
        "p0_abs": 1000000.0,
        "caliber_note": "债券投资日频余额(万元折元)对标债权投资-债券成本(15010101) + 利息调整(15010201)，与月末独立台账 REC_INV_BOND_BAL 形成日/月双轨校验。",
    },
    {
        "id": "REC_INV_BOND_INC_D",
        "name": "债券投资收益 (日频)",
        "domain": "同业投资",
        "priority": 115,
        "enabled": 1,
        "metric_code": "FC-OPR-04-0004-B",
        "metric_name": "经营预算损益金额",
        "metric_mode": "daily",
        "metric_dim_filters": [
            {"key": "BIZ_MODULE", "op": "eq", "vals": ["证券投资"]},
            {"key": "BIZ_TYPE", "op": "eq", "vals": ["明细"]},
            {"key": "DETAIL_CAT", "op": "eq", "vals": ["债券"]},
            {"key": "PERIOD_FLAG", "op": "eq", "vals": ["CY"]},
        ],
        "metric_divisor": 0.0001,
        "fin_field": "BAL_END",
        "fin_subj_patterns": ["60111201", "61110201"],
        "fin_denom_patterns": [],
        "unit": "元",
        "abs_tol": 100.0,
        "p1_pct": 0.0005,
        "p0_pct": 0.005,
        "p0_abs": 500000.0,
        "caliber_note": "债券投资损益金额(万元折元)日频对标债权投资利息收入(60111201) + 债券差价收入(61110201)，3.66亿规模下差额低于 50 元。",
    },
]

# 说明为何其余活跃指标未纳入总账对标(在前端「对标范围说明」弹窗中清晰展示)
EXCLUDED_SCOPE_NOTES: list[dict[str, Any]] = [
    {
        "category": "派生比率与同环比类",
        "count_est": "~75 项",
        "examples": "贷款余额同比/环比、存款余额同比/环比、月新增放款利率、综合成本率、贷款收益率",
        "reason": "属于二阶同比/环比增长率或加权价格指标，总账科目余额表仅记录余额与年日均，无直接对应科目（核心综合比率「存贷款比例」已单列公式对标）。",
    },
    {
        "category": "计数与客户户数类",
        "count_est": "~22 项",
        "examples": "贷款放款笔数、还款笔数、贷款客户数量、保函开立笔数、参保户数、车辆数",
        "reason": "非金额度量，无法与财务总账金额余额对标。",
    },
    {
        "category": "司库集团外部口径 (ST-*)",
        "count_est": "~45 项",
        "examples": "总保费、财险/车险/人身险保费、外部付款金额、集团带息负债余额",
        "reason": "反映集团成员单位外部银行与保险业务，不属于财务公司自身核心总账核算范围。",
    },
    {
        "category": "授信额度与证明类业务",
        "count_est": "~8 项",
        "examples": "集团授信总额、授信余额、用信峰值、集团授信峰值、证明类开出金额",
        "reason": "授信额度与资信证明属于内部额度管理与业务台账，不触发会计分录，无对应财务总账或表外核算科目（表外承兑汇票 99010201* 与保函 99010202 已通过 dwd_fin_genr_ldgr_acont_asb 全量纳入对账）。",
    },
    {
        "category": "外部市场行情与预测/结售汇类",
        "count_est": "~7 项",
        "examples": "结售汇情况总额、跨境收支情况、国债收益率、LPR、预计贷款日均、预计贷款利息",
        "reason": "外部市场价格、外汇结售汇统计或内部测算预测口径，在财务科目中无一对一核算科目（存贷当日发生额与收付息流水已通过 dwd_fin_genr_ldgr_acont_asb 纳入对账）。",
    },
]


# --------------------------------------------------------------- 纯函数: 规则校验与模式匹配
@lru_cache(maxsize=512)
def _compile_subj_regex(pattern: str) -> re.Pattern[str]:
    p = pattern.strip()
    if not _SUBJ_PAT_RE.match(p):
        raise ValueError(f"非法财务科目模式: {pattern!r}（仅允许字母/数字/%/_）")
    # Python 3.7+ 中 re.escape 不转义 % 与 _, 仅允许 [0-9A-Za-z_%] 后直接转换通配符
    rx = p.replace("%", ".*").replace("_", ".")
    return re.compile(f"^{rx}$", re.I)


def match_subj_patterns(subj_id: str, patterns: list[str]) -> bool:
    """判断科目编码是否命中任一配置模式(支持精确编码、前缀 1303% 或 1301%01 通配)。"""
    sid = str(subj_id or "").strip()
    if not sid or not patterns:
        return False
    for pat in patterns:
        if _compile_subj_regex(pat).match(sid):
            return True
    return False


def validate_dim_filters(filters: Any) -> list[dict[str, Any]]:
    """校验并归一化结构化维度过滤条件, 杜绝 SQL 注入。"""
    if not filters:
        return []
    if not isinstance(filters, list):
        raise ValueError("metric_dim_filters 必须为 JSON 数组")
    out: list[dict[str, Any]] = []
    for item in filters:
        if not isinstance(item, dict):
            raise ValueError("维度过滤项必须为对象")
        key = str(item.get("key") or "").strip().upper()
        op = str(item.get("op") or "eq").strip().lower()
        raw_vals = item.get("vals")
        if raw_vals is None and "val" in item:
            raw_vals = [item["val"]]
        if not _DIM_KEY_RE.match(key):
            raise ValueError(f"非法维度键名: {key!r}")
        if op not in ALLOWED_FILTER_OPS:
            raise ValueError(f"不支持的过滤操作符: {op!r}（支持 eq / in / prefix）")
        if not isinstance(raw_vals, list) or not raw_vals:
            raise ValueError(f"维度 {key} 缺少过滤取值")
        vals: list[str] = []
        for v in raw_vals:
            sv = str(v).strip()
            if not sv or len(sv) > 64 or any(c in sv for c in ('"', "'", "\\", ";", "\n", "\r")):
                raise ValueError(f"非法维度过滤值: {sv!r}")
            vals.append(sv)
        out.append({"key": key, "op": op, "vals": vals})
    return out


def build_dim_filter_sql(filters: list[dict[str, Any]]) -> tuple[str, list[str]]:
    """将结构化维度过滤列表编译为安全参数化 SQL 片段与参数列表(大小写键名双兼容)。"""
    norm = validate_dim_filters(filters)
    if not norm:
        return "", []
    clauses: list[str] = []
    params: list[str] = []
    for f in norm:
        expr = query.json_dim_value(f["key"])
        vals = f["vals"]
        if f["op"] == "prefix":
            clauses.append("(" + " OR ".join(f"{expr} LIKE ?" for _ in vals) + ")")
            params.extend(query.escape_like(v) + "%" for v in vals)
        else:
            clauses.append(f"{expr} IN ({', '.join('?' for _ in vals)})")
            params.extend(vals)
    return " AND ".join(clauses), params


def _rule_from_row(row: Any) -> dict[str, Any]:
    def _jload(raw: str) -> list[Any]:
        try:
            v = json.loads(raw or "[]")
            return v if isinstance(v, list) else []
        except ValueError:
            return []

    return {
        "id": str(row["id"]),
        "name": str(row["name"]),
        "domain": str(row["domain"] or "存款业务"),
        "priority": int(row["priority"] or 50),
        "enabled": bool(row["enabled"]),
        "metric_code": str(row["metric_code"]),
        "metric_name": str(row["metric_name"] or ""),
        "metric_mode": str(row["metric_mode"] or "daily"),
        "metric_dim_filters": _jload(row["metric_dim_filters_json"]),
        "metric_divisor": float(row["metric_divisor"] or 1.0),
        "fin_field": str(row["fin_field"] or "BAL_END"),
        "fin_subj_patterns": _jload(row["fin_subj_patterns_json"]),
        "fin_denom_patterns": _jload(row["fin_denom_patterns_json"]),
        "unit": str(row["unit"] or "元"),
        "abs_tol": float(row["abs_tol"] if row["abs_tol"] is not None else 1.0),
        "p1_pct": float(row["p1_pct"] if row["p1_pct"] is not None else 0.0001),
        "p0_pct": float(row["p0_pct"] if row["p0_pct"] is not None else 0.005),
        "p0_abs": float(row["p0_abs"] if row["p0_abs"] is not None else 1000000.0),
        "caliber_note": str(row["caliber_note"] or ""),
        "origin": str(row["origin"] or "seed"),
        "updated_at": str(row["updated_at"] or ""),
    }


def _now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def ensure_rules_seeded() -> None:
    """幂等写入内置核心对标规则(支持 v1 -> v2 -> v3 -> v4 增量补齐, 绝不覆盖用户修改或恢复用户已删规则)。"""
    gov_store.ensure_initialized()
    conn = gov_store._connect()
    try:
        hit_v1 = conn.execute("SELECT v FROM kv_meta WHERE k = 'seeded_recon_rules_v1'").fetchone()
        hit_v2 = conn.execute("SELECT v FROM kv_meta WHERE k = 'seeded_recon_rules_v2'").fetchone()
        hit_v3 = conn.execute("SELECT v FROM kv_meta WHERE k = 'seeded_recon_rules_v3'").fetchone()
        hit_v4 = conn.execute("SELECT v FROM kv_meta WHERE k = 'seeded_recon_rules_v4'").fetchone()
        hit_v5 = conn.execute("SELECT v FROM kv_meta WHERE k = 'seeded_recon_rules_v5'").fetchone()
        hit_v6 = conn.execute("SELECT v FROM kv_meta WHERE k = 'seeded_recon_rules_v6'").fetchone()
        if hit_v1 and hit_v2 and hit_v3 and hit_v4 and hit_v5 and hit_v6:
            return
        now = _now_str()
        insert_sql = """
            INSERT OR IGNORE INTO recon_rules(
                id, name, domain, priority, enabled,
                metric_code, metric_name, metric_mode, metric_dim_filters_json, metric_divisor,
                fin_field, fin_subj_patterns_json, fin_denom_patterns_json,
                unit, abs_tol, p1_pct, p0_pct, p0_abs, caliber_note, origin, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """
        if not hit_v1:
            to_insert = DEFAULT_RECON_RULES
        else:
            need_ids: set[str] = set()
            if not hit_v2:
                need_ids |= set(SEED_V2_RULE_IDS)
            if not hit_v3:
                need_ids |= set(SEED_V3_RULE_IDS)
            if not hit_v4:
                need_ids |= set(SEED_V4_RULE_IDS)
            to_insert = [r for r in DEFAULT_RECON_RULES if r["id"] in need_ids]
        conn.executemany(
            insert_sql,
            [
                (
                    r["id"], r["name"], r["domain"], int(r["priority"]), int(r["enabled"]),
                    r["metric_code"], r["metric_name"], r["metric_mode"],
                    json.dumps(r["metric_dim_filters"], ensure_ascii=False), float(r["metric_divisor"]),
                    r["fin_field"], json.dumps(r["fin_subj_patterns"], ensure_ascii=False),
                    json.dumps(r["fin_denom_patterns"], ensure_ascii=False),
                    r["unit"], float(r["abs_tol"]), float(r["p1_pct"]), float(r["p0_pct"]),
                    float(r["p0_abs"]), r["caliber_note"], "seed", now,
                )
                for r in to_insert
            ],
        )
        # 已有旧库升级时，仅微调内置种子规则排序位与口径备注，让各业务域母项与细项紧凑相邻
        if hit_v1 and (not hit_v2 or not hit_v3 or not hit_v4):
            conn.executemany(
                "UPDATE recon_rules SET priority = ? WHERE id = ? AND origin = 'seed'",
                [(int(r["priority"]), r["id"]) for r in DEFAULT_RECON_RULES],
            )
        # v5 升级：为自营贷款 4 条内置规则补齐历史 ICF_BLN 业务分类（2025-01~08 计入 1303 科目）
        if hit_v1 and not hit_v5:
            v5_ids = {"REC_LOAN_BAL_SELF", "REC_LOAN_BAL_SELF_ML", "REC_LOAN_AVG_SELF", "REC_LOAN_AVG_SELF_ML"}
            conn.executemany(
                "UPDATE recon_rules SET metric_dim_filters_json = ?, caliber_note = ?, updated_at = ? "
                "WHERE id = ? AND origin = 'seed'",
                [
                    (json.dumps(r["metric_dim_filters"], ensure_ascii=False), r["caliber_note"], now, r["id"])
                    for r in DEFAULT_RECON_RULES
                    if r["id"] in v5_ids
                ],
            )
        # v6 升级：为中长期贷款计提利息规则补齐 2025 买方信贷子类 ICF_BLN000226，并明晰外币手工调整对账口径说明
        if hit_v1 and not hit_v6:
            v6_ids = {"REC_LOAN_INT_INC_ML", "REC_INV_IBK_DEM_BAL_D", "REC_INV_RESV_BAL_D"}
            conn.executemany(
                "UPDATE recon_rules SET metric_dim_filters_json = ?, caliber_note = ?, updated_at = ? "
                "WHERE id = ? AND origin = 'seed'",
                [
                    (json.dumps(r["metric_dim_filters"], ensure_ascii=False), r["caliber_note"], now, r["id"])
                    for r in DEFAULT_RECON_RULES
                    if r["id"] in v6_ids
                ],
            )
        if not hit_v1:
            conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('seeded_recon_rules_v1', ?)", (now,))
        if not hit_v2:
            conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('seeded_recon_rules_v2', ?)", (now,))
        if not hit_v3:
            conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('seeded_recon_rules_v3', ?)", (now,))
        if not hit_v4:
            conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('seeded_recon_rules_v4', ?)", (now,))
        if not hit_v5:
            conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('seeded_recon_rules_v5', ?)", (now,))
        conn.execute("INSERT OR REPLACE INTO kv_meta(k, v) VALUES('seeded_recon_rules_v6', ?)", (now,))
        conn.commit()
    finally:
        conn.close()


def list_rules(include_disabled: bool = True) -> list[dict[str, Any]]:
    """读取本地治理库中的业财对账规则。"""
    ensure_rules_seeded()
    conn = gov_store._connect()
    try:
        sql = "SELECT * FROM recon_rules"
        if not include_disabled:
            sql += " WHERE enabled = 1"
        sql += " ORDER BY priority ASC, id ASC"
        return [_rule_from_row(r) for r in conn.execute(sql).fetchall()]
    finally:
        conn.close()


def validate_rule_payload(body: dict[str, Any]) -> dict[str, Any]:
    """校验前端提交的对账规则配置(新增/编辑共用)。"""
    if not isinstance(body, dict):
        raise ValueError("规则请求体须为 JSON 对象")
    rid = str(body.get("id") or "").strip().upper()
    if not rid:
        rid = "REC_CUSTOM_" + time.strftime("%Y%m%d%H%M%S")
    if not _RULE_ID_RE.match(rid):
        raise ValueError("规则 ID 仅支持字母开头、数字/下划线/短横线，长度 2~64")
    name = str(body.get("name") or "").strip()
    if not name:
        raise ValueError("请填写对账项名称")
    domain = str(body.get("domain") or "存款业务").strip()
    if domain not in ALLOWED_DOMAINS:
        raise ValueError(f"业务域需为 {', '.join(ALLOWED_DOMAINS)} 之一")
    metric_code = str(body.get("metric_code") or "").strip()
    if not _METRIC_CODE_RE.match(metric_code):
        raise ValueError("指标编码格式不合法")
    metric_mode = str(body.get("metric_mode") or "daily").strip().lower()
    if metric_mode not in ALLOWED_METRIC_MODES:
        raise ValueError("指标计算方式仅支持 daily(当日合计) / ytd(本年累计) / month_end(月末快照)")
    fin_field = str(body.get("fin_field") or "BAL_END").strip().upper()
    if fin_field not in ALLOWED_FIN_FIELDS:
        raise ValueError(f"财务科目字段仅支持 {' / '.join(ALLOWED_FIN_FIELDS)}")

    raw_pats = body.get("fin_subj_patterns")
    if isinstance(raw_pats, str):
        raw_pats = [x.strip() for x in re.split(r"[,，;\s]+", raw_pats) if x.strip()]
    if not isinstance(raw_pats, list) or not raw_pats:
        raise ValueError("请至少配置 1 个财务科目编码或前缀（如 2011% 或 13210101）")
    pats = [str(p).strip() for p in raw_pats if str(p).strip()]
    for p in pats:
        _compile_subj_regex(p)

    raw_denom = body.get("fin_denom_patterns") or []
    if isinstance(raw_denom, str):
        raw_denom = [x.strip() for x in re.split(r"[,，;\s]+", raw_denom) if x.strip()]
    denom_pats = [str(p).strip() for p in raw_denom if str(p).strip()]
    for p in denom_pats:
        _compile_subj_regex(p)
    if fin_field == "RATIO_BAL_END" and not denom_pats:
        raise ValueError("科目比率模式必须填写分母科目模式")

    dim_filters = validate_dim_filters(body.get("metric_dim_filters") or [])
    divisor = float(body.get("metric_divisor") or 1.0)
    if divisor <= 0 or divisor > 1e6:
        raise ValueError("指标折算除数须为正数")

    abs_tol = max(0.0, float(body.get("abs_tol") if body.get("abs_tol") is not None else 1.0))
    p1_pct = max(0.0, float(body.get("p1_pct") if body.get("p1_pct") is not None else 0.0001))
    p0_pct = max(p1_pct, float(body.get("p0_pct") if body.get("p0_pct") is not None else 0.005))
    p0_abs = max(abs_tol, float(body.get("p0_abs") if body.get("p0_abs") is not None else 1000000.0))

    return {
        "id": rid,
        "name": name,
        "domain": domain,
        "priority": int(body.get("priority") if body.get("priority") is not None else 50),
        "enabled": 1 if body.get("enabled", True) else 0,
        "metric_code": metric_code,
        "metric_name": str(body.get("metric_name") or "").strip(),
        "metric_mode": metric_mode,
        "metric_dim_filters": dim_filters,
        "metric_divisor": divisor,
        "fin_field": fin_field,
        "fin_subj_patterns": pats,
        "fin_denom_patterns": denom_pats,
        "unit": str(body.get("unit") or ("%" if fin_field == "RATIO_BAL_END" else "元")).strip(),
        "abs_tol": abs_tol,
        "p1_pct": p1_pct,
        "p0_pct": p0_pct,
        "p0_abs": p0_abs,
        "caliber_note": str(body.get("caliber_note") or "").strip(),
    }


def upsert_rule(body: dict[str, Any]) -> dict[str, Any]:
    """新增或更新本地业财对账规则并清理结果缓存。"""
    ensure_rules_seeded()
    clean = validate_rule_payload(body)
    now = _now_str()
    conn = gov_store._connect()
    try:
        exists = conn.execute("SELECT origin FROM recon_rules WHERE id = ?", (clean["id"],)).fetchone()
        origin = str(exists["origin"]) if exists else "custom"
        conn.execute(
            """
            INSERT INTO recon_rules(
                id, name, domain, priority, enabled,
                metric_code, metric_name, metric_mode, metric_dim_filters_json, metric_divisor,
                fin_field, fin_subj_patterns_json, fin_denom_patterns_json,
                unit, abs_tol, p1_pct, p0_pct, p0_abs, caliber_note, origin, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET
                name=excluded.name,
                domain=excluded.domain,
                priority=excluded.priority,
                enabled=excluded.enabled,
                metric_code=excluded.metric_code,
                metric_name=excluded.metric_name,
                metric_mode=excluded.metric_mode,
                metric_dim_filters_json=excluded.metric_dim_filters_json,
                metric_divisor=excluded.metric_divisor,
                fin_field=excluded.fin_field,
                fin_subj_patterns_json=excluded.fin_subj_patterns_json,
                fin_denom_patterns_json=excluded.fin_denom_patterns_json,
                unit=excluded.unit,
                abs_tol=excluded.abs_tol,
                p1_pct=excluded.p1_pct,
                p0_pct=excluded.p0_pct,
                p0_abs=excluded.p0_abs,
                caliber_note=excluded.caliber_note,
                updated_at=excluded.updated_at
            """,
            (
                clean["id"], clean["name"], clean["domain"], clean["priority"], clean["enabled"],
                clean["metric_code"], clean["metric_name"], clean["metric_mode"],
                json.dumps(clean["metric_dim_filters"], ensure_ascii=False), clean["metric_divisor"],
                clean["fin_field"], json.dumps(clean["fin_subj_patterns"], ensure_ascii=False),
                json.dumps(clean["fin_denom_patterns"], ensure_ascii=False),
                clean["unit"], clean["abs_tol"], clean["p1_pct"], clean["p0_pct"],
                clean["p0_abs"], clean["caliber_note"], origin, now,
            ),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM recon_rules WHERE id = ?", (clean["id"],)).fetchone()
        out = _rule_from_row(row)
    finally:
        conn.close()
    clear_cache()
    return out


def delete_rule(rule_id: str) -> dict[str, Any]:
    """删除业财对账规则并清理结果缓存。"""
    ensure_rules_seeded()
    rid = str(rule_id or "").strip()
    if not rid:
        raise ValueError("规则 ID 不能为空")
    conn = gov_store._connect()
    try:
        cur = conn.execute("DELETE FROM recon_rules WHERE id = ?", (rid,))
        conn.commit()
        deleted = cur.rowcount
    finally:
        conn.close()
    clear_cache()
    return {"id": rid, "deleted": deleted}


def _record_run(res: dict[str, Any], trigger_type: str) -> None:
    try:
        ensure_rules_seeded()
        s = res.get("summary") or {}
        conn = gov_store._connect()
        try:
            conn.execute(
                """
                INSERT INTO recon_runs(
                    ref_date, window_days, trigger_type, executed_at, duration_ms,
                    total_rules, matched_cnt, p0_cnt, p1_cnt, missing_cnt, shift_alert_cnt, summary_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    str(res.get("ref_date") or ""),
                    int(res.get("window_days") or 60),
                    trigger_type,
                    str(res.get("generated_at") or _now_str()),
                    int(res.get("scan_ms") or 0),
                    int(s.get("total_rules") or 0),
                    int(s.get("matched") or 0),
                    int(s.get("p0") or 0),
                    int(s.get("p1") or 0),
                    int(s.get("missing_cnt") or 0),
                    int(s.get("shift_suspected_cnt") or 0),
                    json.dumps(s, ensure_ascii=False),
                ),
            )
            # 保留最近 200 条执行记录
            conn.execute(
                "DELETE FROM recon_runs WHERE id NOT IN (SELECT id FROM recon_runs ORDER BY id DESC LIMIT 200)"
            )
            conn.commit()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        logger.warning("写入业财对账执行台账失败: %s", exc)


def list_runs(limit: int = 30) -> list[dict[str, Any]]:
    """查询本地业财对账执行历史。"""
    ensure_rules_seeded()
    lim = max(1, min(int(limit or 30), 200))
    conn = gov_store._connect()
    try:
        rows = conn.execute(
            "SELECT * FROM recon_runs ORDER BY id DESC LIMIT ?", (lim,)
        ).fetchall()
        return [
            {
                "id": int(r["id"]),
                "ref_date": str(r["ref_date"]),
                "window_days": int(r["window_days"]),
                "trigger_type": str(r["trigger_type"]),
                "executed_at": str(r["executed_at"]),
                "duration_ms": int(r["duration_ms"]),
                "total_rules": int(r["total_rules"]),
                "matched_cnt": int(r["matched_cnt"]),
                "p0_cnt": int(r["p0_cnt"]),
                "p1_cnt": int(r["p1_cnt"]),
                "missing_cnt": int(r["missing_cnt"]),
                "shift_alert_cnt": int(r["shift_alert_cnt"]),
            }
            for r in rows
        ]
    finally:
        conn.close()


# --------------------------------------------------------------- 纯函数: 逐日对标评估与智能归因
def _fmt_amt(v: Optional[float], unit: str = "元") -> str:
    if v is None:
        return "NULL"
    if unit == "%":
        return f"{v:.4f}%"
    a = abs(v)
    if a >= 1e8:
        return f"{v / 1e8:,.2f}亿"
    if a >= 1e4:
        return f"{v / 1e4:,.2f}万"
    return f"{v:,.2f}元"


def evaluate_day(
    metric_raw: Optional[float],
    fin_val: Optional[float],
    rule: dict[str, Any],
) -> dict[str, Any]:
    """对单日(指标原值, 财务科目值)执行纯函数对标判定。"""
    divisor = float(rule.get("metric_divisor") or 1.0)
    abs_tol = float(rule.get("abs_tol") if rule.get("abs_tol") is not None else 1.0)
    p1_pct = float(rule.get("p1_pct") if rule.get("p1_pct") is not None else 0.0001)
    p0_pct = float(rule.get("p0_pct") if rule.get("p0_pct") is not None else 0.005)
    p0_abs = float(rule.get("p0_abs") if rule.get("p0_abs") is not None else 1000000.0)

    metric_adj = (metric_raw / divisor) if metric_raw is not None else None

    if metric_adj is None and fin_val is None:
        return {
            "metric_raw": None, "metric_adj": None, "fin_val": None,
            "diff": None, "diff_pct": None, "status": "no_data", "severity": "OK",
        }

    if metric_adj is None and fin_val is not None:
        if abs(fin_val) <= abs_tol:
            return {
                "metric_raw": None, "metric_adj": 0.0, "fin_val": round(fin_val, 4),
                "diff": round(-fin_val, 4), "diff_pct": 0.0, "status": "matched", "severity": "OK",
            }
        return {
            "metric_raw": None, "metric_adj": None, "fin_val": round(fin_val, 4),
            "diff": round(-fin_val, 4), "diff_pct": -1.0, "status": "missing_metric", "severity": "P0",
        }

    if fin_val is None and metric_adj is not None:
        if abs(metric_adj) <= abs_tol:
            return {
                "metric_raw": round(metric_raw, 4) if metric_raw is not None else None,
                "metric_adj": round(metric_adj, 4), "fin_val": 0.0,
                "diff": round(metric_adj, 4), "diff_pct": 0.0, "status": "matched", "severity": "OK",
            }
        return {
            "metric_raw": round(metric_raw, 4) if metric_raw is not None else None,
            "metric_adj": round(metric_adj, 4), "fin_val": None,
            "diff": round(metric_adj, 4), "diff_pct": 1.0, "status": "missing_fin", "severity": "P0",
        }

    assert metric_adj is not None and fin_val is not None
    diff = metric_adj - fin_val
    abs_diff = abs(diff)
    if abs(fin_val) > 1e-9:
        diff_pct = diff / abs(fin_val)
    else:
        diff_pct = 0.0 if abs_diff <= abs_tol else (1.0 if diff > 0 else -1.0)

    if abs_diff <= abs_tol:
        status, sev = "matched", "OK"
    elif abs_diff >= p0_abs or abs(diff_pct) >= p0_pct:
        status, sev = "mismatch", "P0"
    elif abs(diff_pct) >= p1_pct or abs_diff > abs_tol:
        status, sev = "mismatch", "P1"
    else:
        status, sev = "matched", "OK"

    return {
        "metric_raw": round(metric_raw, 4) if metric_raw is not None else None,
        "metric_adj": round(metric_adj, 4),
        "fin_val": round(fin_val, 4),
        "diff": round(diff, 4),
        "diff_pct": round(diff_pct, 6),
        "status": status,
        "severity": sev,
    }


def _is_month_end_str(d_str: str) -> bool:
    try:
        dd = date.fromisoformat(d_str)
        return (dd + timedelta(days=1)).day == 1
    except ValueError:
        return False


def detect_rule_diagnostic(
    target_dt: str,
    dates: list[str],
    eval_by_dt: dict[str, dict[str, Any]],
    rule: dict[str, Any],
    rmb_only: bool = True,
    snap_date: Optional[str] = None,
) -> dict[str, Any]:
    """针对当前对账日与近窗口序列进行智能根因归因。"""
    cur = eval_by_dt.get(target_dt) or {}
    status = cur.get("status") or "no_data"
    sev = cur.get("severity") or "OK"
    unit = rule.get("unit") or "元"
    abs_tol = float(rule.get("abs_tol") or 1.0)
    divisor = float(rule.get("metric_divisor") or 1.0)
    is_me = rule.get("metric_mode") == "month_end"
    me_tag = f"（月末快照 {snap_date}）" if (is_me and snap_date) else ""

    if status == "no_data":
        return {"kind": "no_data", "label": "双边无数据", "detail": f"当日指标与财务科目均无记录{me_tag}"}

    if status == "missing_metric":
        last_m = next(
            (d for d in reversed(dates) if d <= target_dt and (eval_by_dt[d].get("metric_raw") is not None)),
            "",
        )
        tail = f"（指标最后有数日期 {last_m}）" if last_m else "（窗口内指标全空）"
        return {
            "kind": "missing_metric",
            "label": "指标断更/缺失",
            "detail": f"财务科目有余额 {_fmt_amt(cur.get('fin_val'), unit)}，但指标侧无记录{me_tag}{tail}",
        }

    if status == "missing_fin":
        return {
            "kind": "missing_fin",
            "label": "财务科目缺失",
            "detail": f"指标有值 {_fmt_amt(cur.get('metric_adj'), unit)}，但财务科目侧无记录{me_tag}",
        }

    if status == "matched":
        if is_me and snap_date:
            lbl = "月末快照一致" if snap_date == target_dt else f"上月末({snap_date})一致"
            return {
                "kind": "matched_month_end",
                "label": lbl,
                "detail": f"月末快照口径：截至最新已完成月末 {snap_date}，独立业务台账指标与财务总账科目完全一致",
            }
        if abs(divisor - 0.0001) < 1e-8:
            mraw = cur.get("metric_raw")
            mraw_txt = f"{mraw:,.2f}万元" if mraw is not None else "NULL"
            return {
                "kind": "matched_unit",
                "label": "万元折元一致",
                "detail": f"指标原值 {mraw_txt} 折算为 {_fmt_amt(cur.get('metric_adj'), unit)} 后与总账科目在容差({abs_tol:g}元)内一致",
            }
        if abs(divisor - 1.0) > 1e-6:
            tax_pct = (divisor - 1.0) * 100
            return {
                "kind": "matched_vat",
                "label": f"价税分离({tax_pct:.0f}%)一致",
                "detail": f"指标原值 {_fmt_amt(cur.get('metric_raw'), unit)} 经 ÷{divisor:g} 折算后与总账科目完全一致",
            }
        return {"kind": "matched", "label": "业财一致", "detail": "当日指标值与财务科目值在容差范围内完全一致"}

    # ---- 差异状态: 检查错期(+1天总账滞后 / 指标滞后)、固定尾差、外币微小尾差 ----
    diff = float(cur.get("diff") or 0.0)
    abs_diff = abs(diff)
    idx = dates.index(target_dt) if target_dt in dates else -1

    # 1. 检查 T-1 指标 vs T 财务科目 (总账/分户账跑批日期错位 +1 天)
    if idx > 0 and rule.get("fin_field") in ("BAL_END", "RATIO_BAL_END", "ASB_END_BAL"):
        prev_dt = dates[idx - 1]
        prev_m = (eval_by_dt.get(prev_dt) or {}).get("metric_adj")
        cur_f = cur.get("fin_val")
        fin_tbl = "dwd_fin_genr_ldgr_acont_asb" if str(rule.get("fin_field") or "").startswith("ASB_") else "dwd_fin_subj_bal"
        if prev_m is not None and cur_f is not None:
            shift_diff = abs(prev_m - cur_f)
            # 错期后差异显著收敛(小于原差异的 5% 且处于微小尾差内)
            tiny_cap = max(abs_tol * 5.0, 200000.0 if unit == "元" else 0.02)
            if abs_diff > max(abs_tol * 10.0, 1000.0 if unit == "元" else 0.02) and shift_diff <= min(abs_diff * 0.05, tiny_cap):
                # 顺带统计连续错期天数
                consec = 0
                for k in range(idx, 0, -1):
                    dk, dk_prev = dates[k], dates[k - 1]
                    ek = eval_by_dt.get(dk) or {}
                    ep = eval_by_dt.get(dk_prev) or {}
                    if ek.get("fin_val") is None or ep.get("metric_adj") is None or ek.get("metric_adj") is None:
                        break
                    sd = abs(ep["metric_adj"] - ek["fin_val"])
                    cd = abs(ek["metric_adj"] - ek["fin_val"])
                    if sd <= tiny_cap and (cd > tiny_cap or consec > 0):
                        consec += 1
                    else:
                        break
                span_txt = f"，窗口内近期已持续约 {consec} 天" if consec >= 2 else ""
                return {
                    "kind": "fin_lag_1d",
                    "label": "疑似总账错期(+1天)",
                    "detail": (
                        f"同日差额 {_fmt_amt(diff, unit)}；但指标({prev_dt}) 与 科目({target_dt}) "
                        f"差额仅 {_fmt_amt(prev_m - cur_f, unit)}{span_txt}，疑似 {fin_tbl} 数据日期滞后/错位 1 天"
                    ),
                }

        # 2. 检查 T 指标 vs T-1 财务科目 (指标滞后)
        prev_f = (eval_by_dt.get(prev_dt) or {}).get("fin_val")
        cur_m = cur.get("metric_adj")
        if cur_m is not None and prev_f is not None:
            shift_diff2 = abs(cur_m - prev_f)
            tiny_cap = max(abs_tol * 5.0, 200000.0 if unit == "元" else 0.02)
            if abs_diff > max(abs_tol * 10.0, 1000.0 if unit == "元" else 0.02) and shift_diff2 <= min(abs_diff * 0.05, tiny_cap):
                return {
                    "kind": "metric_lag_1d",
                    "label": "疑似指标滞后(1天)",
                    "detail": (
                        f"同日差额 {_fmt_amt(diff, unit)}；但指标({target_dt}) 与 科目({prev_dt}) "
                        f"差额仅 {_fmt_amt(cur_m - prev_f, unit)}，疑似指标未更新至当日"
                    ),
                }

    # 3. 检查是否长期稳定固定尾差(近 7 日以上差额几乎完全恒定)
    recent_diffs = [
        float(eval_by_dt[d]["diff"])
        for d in dates[max(0, idx - 9): idx + 1]
        if eval_by_dt.get(d, {}).get("diff") is not None and eval_by_dt.get(d, {}).get("status") == "mismatch"
    ]
    if len(recent_diffs) >= 7:
        span = max(recent_diffs) - min(recent_diffs)
        if span <= max(abs_tol, abs_diff * 0.002):
            return {
                "kind": "fixed_residual",
                "label": "长期固定尾差",
                "detail": f"近 {len(recent_diffs)} 天持续存在恒定差额 {_fmt_amt(diff, unit)}，建议核查单笔口径或历史冲减差异",
            }

    # 4. 存款微小尾差(占比极低 < 0.005%)
    dpct = abs(float(cur.get("diff_pct") or 0.0))
    if rule.get("domain") == "存款业务" and unit == "元" and dpct < 0.0001 and abs_diff < 1000000.0:
        if rmb_only:
            return {
                "kind": "fx_minor",
                "label": "微小尾差(年日均/归集)",
                "detail": f"人民币口径当日差额 {_fmt_amt(diff, unit)}（占比 {dpct * 100:.4f}%），多为年日均分母或归集户跨日微差所致",
            }
        return {
            "kind": "fx_minor",
            "label": "微小尾差/外币口径",
            "detail": f"当日差额 {_fmt_amt(diff, unit)}（占比 {dpct * 100:.4f}%），多为外币原币未折算或年日均微差所致",
        }

    # 5. 默认差异归因
    direction = "指标高于科目" if diff > 0 else "指标低于科目"
    return {
        "kind": "diff_p0" if sev == "P0" else "diff_p1",
        "label": "大幅偏离" if sev == "P0" else "轻度偏离",
        "detail": f"当日{direction} {_fmt_amt(abs_diff, unit)}（差异率 {float(cur.get('diff_pct') or 0.0) * 100:+.4f}%）",
    }


def build_subject_full_paths(subj_info_rows: list[tuple]) -> dict[str, dict[str, str]]:
    """根据 dwd_fin_subj_info 构造科目完整层级路径(如 贷款 / 正常贷款 / 短期贷款 / 本金)。"""
    raw: dict[str, dict[str, str]] = {}
    for sid, sname, slvl, stype, cd, spvs, off in subj_info_rows:
        s = str(sid or "").strip()
        if not s:
            continue
        raw[s] = {
            "subj_id": s,
            "name": str(sname or "").strip(),
            "lvl": str(slvl or "").strip(),
            "type_code": str(stype or "").strip(),
            "crdt_debit": str(cd or "").strip(),
            "parent": str(spvs or "").strip(),
            "off_bal": str(off or "").strip(),
        }

    memo: dict[str, str] = {}

    def _path(s: str, depth: int = 0) -> str:
        if s in memo:
            return memo[s]
        node = raw.get(s)
        if not node or not node["name"]:
            return ""
        p = node["parent"]
        if not p or p == "1" or p == s or depth >= 6 or p not in raw:
            memo[s] = node["name"]
            return node["name"]
        pp = _path(p, depth + 1)
        full = f"{pp} / {node['name']}" if pp else node["name"]
        memo[s] = full
        return full

    out: dict[str, dict[str, str]] = {}
    for s, node in raw.items():
        out[s] = dict(node, full_name=_path(s))
    return out


def build_asb_window_rows(
    raw_asb_rows: list[tuple[str, str, str, float, float, float]],
    ref_date: date,
    window_days: int = 60,
) -> dict[str, list[dict[str, Any]]]:
    """将核心分户账(dwd_fin_genr_ldgr_acont_asb)按日原始汇总行转为窗口内逐日+年累计+年日均结构。

    raw_asb_rows 元素格式: (dt_str, subj_id, subj_name, debit, crdt, end_bal)。
    仅在 raw_asb_rows 实际存在记录的日期产出当日行集合，避免掩盖分户账断更。
    """
    if not raw_asb_rows:
        return {}
    start_d = ref_date - timedelta(days=window_days - 1)
    win_dates = {(start_d + timedelta(days=k)).isoformat() for k in range(window_days)}
    years = sorted({(start_d + timedelta(days=k)).year for k in range(window_days)})

    daily_by_dt: dict[str, dict[str, tuple[float, float, float]]] = {}
    sname_map: dict[str, str] = {}
    for dt_s, sid, sname, dr, cr, bal in raw_asb_rows:
        d = str(dt_s).strip()
        s = str(sid).strip()
        if not d or not s:
            continue
        if sname and s not in sname_map:
            sname_map[s] = str(sname).strip()
        prev = daily_by_dt.setdefault(d, {}).get(s)
        if prev:
            daily_by_dt[d][s] = (prev[0] + float(dr or 0.0), prev[1] + float(cr or 0.0), prev[2] + float(bal or 0.0))
        else:
            daily_by_dt[d][s] = (float(dr or 0.0), float(cr or 0.0), float(bal or 0.0))

    out: dict[str, list[dict[str, Any]]] = {}
    for yr in years:
        yr_start = date(yr, 1, 1)
        yr_end = min(date(yr, 12, 31), ref_date)
        span = (yr_end - yr_start).days + 1
        cum_dr: dict[str, float] = {}
        cum_cr: dict[str, float] = {}
        cum_bal: dict[str, float] = {}
        seen_sids: set[str] = set()

        for k in range(span):
            cur_d = (yr_start + timedelta(days=k)).isoformat()
            day_idx = k + 1
            dmap = daily_by_dt.get(cur_d)
            if dmap:
                for s, (dr, cr, bal) in dmap.items():
                    seen_sids.add(s)
                    cum_dr[s] = cum_dr.get(s, 0.0) + dr
                    cum_cr[s] = cum_cr.get(s, 0.0) + cr
                    cum_bal[s] = cum_bal.get(s, 0.0) + bal
            if cur_d in win_dates and dmap is not None:
                rows_for_day: list[dict[str, Any]] = []
                for s in sorted(seen_sids):
                    dr_v, cr_v, bal_v = dmap.get(s, (0.0, 0.0, 0.0))
                    rows_for_day.append({
                        "subj_id": s,
                        "subj_name": sname_map.get(s, s),
                        "subj_type": "核心分户账",
                        "end_bal": bal_v,
                        "debit": dr_v,
                        "crdt": cr_v,
                        "ytd_debit": cum_dr.get(s, 0.0),
                        "ytd_crdt": cum_cr.get(s, 0.0),
                        "ytd_avg_bal": cum_bal.get(s, 0.0) / day_idx,
                        "ytd_avg_debit": cum_dr.get(s, 0.0) / day_idx,
                        "ytd_avg_crdt": cum_cr.get(s, 0.0) / day_idx,
                    })
                out[cur_d] = rows_for_day
    return out


def compute_reconciliation(
    rules: list[dict[str, Any]],
    metric_series: dict[str, dict[str, Optional[float]]],
    fin_rows_by_dt: dict[str, list[dict[str, Any]]],
    subj_meta: dict[str, dict[str, str]],
    ref_date: date,
    window_days: int = 60,
    target_date: Optional[str] = None,
    asb_rows_by_dt: Optional[dict[str, list[dict[str, Any]]]] = None,
    rmb_only: bool = True,
) -> dict[str, Any]:
    """纯函数核心对账计算: 生成全量规则结果、每日走势、科目拆解与系统性根因洞察。"""
    asb_map = asb_rows_by_dt or {}
    start_d = ref_date - timedelta(days=window_days - 1)
    dates = [(start_d + timedelta(days=k)).isoformat() for k in range(window_days)]
    # 仅保留指标或财务至少一方有数的有效日期集合作为可选对账日
    active_dates = [
        d for d in dates
        if d in fin_rows_by_dt or d in asb_map or any(d in metric_series.get(r["id"], {}) for r in rules)
    ]
    if not active_dates:
        active_dates = [ref_date.isoformat()]
    eff_target = target_date if (target_date and target_date in active_dates) else active_dates[-1]

    # 预索引全部出现过的科目号，避免在 54 规则 × 707 天 × 科目明细内循环重复做正则匹配
    all_fin_sids = {sr["subj_id"] for rows in fin_rows_by_dt.values() for sr in rows}
    all_asb_sids = {sr["subj_id"] for rows in asb_map.values() for sr in rows}

    enabled_rules = [r for r in rules if r.get("enabled", True)]
    items: list[dict[str, Any]] = []

    for rule in enabled_rules:
        rid = rule["id"]
        fin_field = rule.get("fin_field") or "BAL_END"
        is_asb = fin_field in ASB_FIN_FIELDS
        fin_source = "dwd_fin_genr_ldgr_acont_asb" if is_asb else "dwd_fin_subj_bal"
        num_pats = rule.get("fin_subj_patterns") or []
        den_pats = rule.get("fin_denom_patterns") or []
        m_map = metric_series.get(rid) or {}

        for p in num_pats:
            _compile_subj_regex(p)
        for p in den_pats:
            _compile_subj_regex(p)
        pool_sids = all_asb_sids if is_asb else all_fin_sids
        num_sids = frozenset(sid for sid in pool_sids if match_subj_patterns(sid, num_pats))
        den_sids = (
            frozenset(sid for sid in pool_sids if match_subj_patterns(sid, den_pats))
            if fin_field == "RATIO_BAL_END"
            else frozenset()
        )

        # 计算该规则在窗口内每一天的财务科目值
        is_month_end_mode = (rule.get("metric_mode") == "month_end")
        me_dates = [d for d in active_dates if _is_month_end_str(d)] if is_month_end_mode else []
        eff_me_for_target = (
            (eff_target if _is_month_end_str(eff_target) else max((md for md in me_dates if md <= eff_target), default=None))
            if is_month_end_mode
            else None
        )
        subj_collect_dt = eff_me_for_target if (is_month_end_mode and eff_me_for_target) else eff_target

        f_map: dict[str, Optional[float]] = {}
        target_subjects: list[dict[str, Any]] = []
        src_by_dt = asb_map if is_asb else fin_rows_by_dt
        val_key = _ASB_FIELD_TO_KEY[fin_field] if is_asb else ("daily_avg" if fin_field == "DAILY_AVG" else "bal_end")

        for d in active_dates:
            day_rows = src_by_dt.get(d)
            if day_rows is None:
                f_map[d] = None
                continue
            num_sum = 0.0
            num_hit = False
            den_sum = 0.0
            den_hit = False
            sub_list: list[dict[str, Any]] = []
            is_tgt = (d == subj_collect_dt)

            for sr in day_rows:
                sid = sr["subj_id"]
                in_num = sid in num_sids
                in_den = (sid in den_sids) if den_sids else False
                if not in_num and not in_den:
                    continue
                v = float(sr.get(val_key) or 0.0)
                if in_num:
                    num_sum += v
                    num_hit = True
                    if is_tgt:
                        sub_list.append({"row": sr, "val": v, "role": "numerator"})
                if in_den:
                    den_sum += v
                    den_hit = True
                    if is_tgt:
                        sub_list.append({"row": sr, "val": v, "role": "denominator"})

            if fin_field == "RATIO_BAL_END":
                if num_hit and den_hit and abs(den_sum) > 1e-9:
                    f_map[d] = (num_sum / den_sum) * 100.0
                else:
                    f_map[d] = None
            elif num_hit:
                f_map[d] = num_sum
            elif fin_field in ASB_FLOW_FIELDS:
                # 核心分户账当日正常落表但对应科目无发生额 -> 记 0.0（不误报科目缺失）
                f_map[d] = 0.0
            else:
                f_map[d] = None

            if d == subj_collect_dt:
                for entry in sub_list:
                    sr = entry["row"]
                    sid = sr["subj_id"]
                    meta = subj_meta.get(sid) or {}
                    base = num_sum if entry["role"] == "numerator" else den_sum
                    share = (entry["val"] / base * 100.0) if abs(base) > 1e-9 else 0.0
                    target_subjects.append({
                        "subj_id": sid,
                        "subj_name": meta.get("full_name") or meta.get("name") or sr.get("subj_name") or sid,
                        "bal_group": sr.get("subj_name") or "",
                        "subj_type": sr.get("subj_type") or "",
                        "crdt_debit": meta.get("crdt_debit") or "",
                        "val": round(entry["val"], 2),
                        "share_pct": round(share, 2),
                        "role": entry["role"],
                    })
                target_subjects.sort(key=lambda x: (0 if x["role"] == "numerator" else 1, -abs(x["val"]), x["subj_id"]))

        # 逐日评估（month_end 模式按最新已完成月末快照评估，杜绝月中误报指标断更）
        eval_by_dt: dict[str, dict[str, Any]] = {}
        series: list[list[Any]] = []
        p0_days = p1_days = matched_days = mismatch_days = 0
        latest_matched_dt = ""
        last_me_dt: Optional[str] = None

        for d in active_dates:
            if is_month_end_mode:
                if _is_month_end_str(d):
                    last_me_dt = d
                if last_me_dt is not None:
                    ev = evaluate_day(m_map.get(last_me_dt), f_map.get(last_me_dt), rule)
                else:
                    ev = evaluate_day(None, None, rule)
            else:
                ev = evaluate_day(m_map.get(d), f_map.get(d), rule)
            eval_by_dt[d] = ev
            if ev["status"] == "matched":
                matched_days += 1
                latest_matched_dt = last_me_dt if (is_month_end_mode and last_me_dt) else d
            elif ev["status"] != "no_data":
                mismatch_days += 1
                if ev["severity"] == "P0":
                    p0_days += 1
                elif ev["severity"] == "P1":
                    p1_days += 1
            series.append([d, ev["metric_adj"], ev["fin_val"], ev["diff"], ev["diff_pct"], ev["severity"]])

        cur = eval_by_dt.get(eff_target) or evaluate_day(None, None, rule)
        diag = detect_rule_diagnostic(eff_target, active_dates, eval_by_dt, rule, rmb_only=rmb_only, snap_date=eff_me_for_target)

        # 构造透明 SQL 口径摘要(仅展示用途)
        dim_desc = "、".join(
            f"{f['key']} {f['op']} ({','.join(f['vals'])})"
            for f in (rule.get("metric_dim_filters") or [])
        )
        subj_expr = " + ".join(num_pats)
        if fin_field == "RATIO_BAL_END":
            subj_expr = f"({subj_expr}) / ({' + '.join(den_pats)}) × 100"

        items.append({
            "id": rid,
            "name": rule["name"],
            "domain": rule["domain"],
            "priority": rule["priority"],
            "enabled": True,
            "origin": rule.get("origin", "seed"),
            "metric_code": rule["metric_code"],
            "metric_name": rule.get("metric_name") or rule["metric_code"],
            "metric_mode": rule["metric_mode"],
            "metric_mode_label": METRIC_MODE_LABELS.get(rule["metric_mode"], rule["metric_mode"]),
            "metric_dim_filters": rule.get("metric_dim_filters") or [],
            "metric_dim_desc": dim_desc,
            "metric_divisor": rule.get("metric_divisor", 1.0),
            "fin_field": fin_field,
            "fin_field_label": FIN_FIELD_LABELS.get(fin_field, fin_field),
            "fin_source": fin_source,
            "fin_subj_patterns": num_pats,
            "fin_denom_patterns": den_pats,
            "fin_expr_label": subj_expr,
            "unit": rule.get("unit") or "元",
            "abs_tol": rule.get("abs_tol", 1.0),
            "p1_pct": rule.get("p1_pct", 0.0001),
            "p0_pct": rule.get("p0_pct", 0.005),
            "p0_abs": rule.get("p0_abs", 1000000.0),
            "caliber_note": rule.get("caliber_note") or "",
            "target_date": eff_target,
            "finance_snapshot_date": eff_me_for_target if is_month_end_mode else eff_target,
            "metric_raw": cur["metric_raw"],
            "metric_adj": cur["metric_adj"],
            "fin_val": cur["fin_val"],
            "diff": cur["diff"],
            "diff_pct": cur["diff_pct"],
            "status": cur["status"],
            "status_label": STATUS_LABELS.get(cur["status"], cur["status"]),
            "severity": cur["severity"],
            "diagnostic": diag,
            "matched_days": matched_days,
            "mismatch_days": mismatch_days,
            "p0_days": p0_days,
            "p1_days": p1_days,
            "total_days": len(active_dates),
            "latest_matched_dt": latest_matched_dt,
            "subjects": target_subjects,
            "series": series,
        })

    # 默认按严重级别(P0 -> P1 -> OK)、业务域优先级排序
    items.sort(key=lambda x: (SEVERITY_RANK.get(x["severity"], 9), x["priority"], x["id"]))

    # 汇总统计
    total_rules = len(items)
    matched = sum(1 for x in items if x["status"] == "matched")
    p0 = sum(1 for x in items if x["severity"] == "P0")
    p1 = sum(1 for x in items if x["severity"] == "P1")
    missing_cnt = sum(1 for x in items if x["status"] in ("missing_metric", "missing_fin"))
    shift_cnt = sum(1 for x in items if x["diagnostic"]["kind"] in ("fin_lag_1d", "metric_lag_1d"))
    mismatch_total = p0 + p1
    comparable = matched + mismatch_total
    pass_rate = round(matched / total_rules * 100.0, 1) if total_rules else 0.0

    # 按业务域汇总
    domain_stats: list[dict[str, Any]] = []
    for dom in ALLOWED_DOMAINS:
        sub = [x for x in items if x["domain"] == dom]
        if not sub:
            continue
        domain_stats.append({
            "domain": dom,
            "total": len(sub),
            "matched": sum(1 for x in sub if x["status"] == "matched"),
            "p0": sum(1 for x in sub if x["severity"] == "P0"),
            "p1": sum(1 for x in sub if x["severity"] == "P1"),
        })

    # 系统级异常归因横幅(跨规则联动诊断)
    systemic_alerts: list[dict[str, Any]] = []
    fin_lag_items = [x for x in items if x["diagnostic"]["kind"] == "fin_lag_1d"]
    if len(fin_lag_items) >= 2:
        sample_names = "、".join(x["name"] for x in fin_lag_items[:4])
        systemic_alerts.append({
            "kind": "fin_lag_1d",
            "severity": "P0",
            "title": f"检测到 {len(fin_lag_items)} 项核心规则疑似存在总账数据错期 (+1 天)",
            "detail": (
                f"涉及 {sample_names}" + (" 等" if len(fin_lag_items) > 4 else "")
                + f"：在 {eff_target} 同日出现明显差额，但与前一日指标高度吻合，建议优先排查 dwd.dwd_fin_subj_bal 的跑批数据日期口径。"
            ),
            "count": len(fin_lag_items),
        })
    miss_items = [x for x in items if x["status"] in ("missing_metric", "missing_fin")]
    if miss_items:
        systemic_alerts.append({
            "kind": "missing",
            "severity": "P0",
            "title": f"检测到 {len(miss_items)} 项对标出现单边断更/缺失",
            "detail": "涉及 " + "、".join(f"{x['name']}({x['metric_code']})" for x in miss_items[:4]) + "，请核查指标加工任务或总账采集作业。",
            "count": len(miss_items),
        })

    return {
        "ref_date": ref_date.isoformat(),
        "target_date": eff_target,
        "window_days": window_days,
        "rmb_only": bool(rmb_only),
        "min_date": active_dates[0],
        "max_date": active_dates[-1],
        "history_start": HISTORY_START_DATE.isoformat(),
        "available_dates": list(reversed(active_dates)),
        "summary": {
            "total_rules": total_rules,
            "matched": matched,
            "p0": p0,
            "p1": p1,
            "mismatch_total": mismatch_total,
            "comparable": comparable,
            "agreement_rate": round(matched / comparable * 100, 1) if comparable else None,
            "missing_cnt": missing_cnt,
            "shift_suspected_cnt": shift_cnt,
            "pass_rate": pass_rate,
        },
        "domains": domain_stats,
        "systemic_alerts": systemic_alerts,
        "items": items,
        "scope_notes": EXCLUDED_SCOPE_NOTES,
    }


# --------------------------------------------------------------- GBase 8a 只读批量采集层
def _detect_recon_ref_date() -> date:
    """以指标表与总账科目余额表最新可用日期的较新者(忽略未来脏日期)为基准日。"""
    today = date.today().isoformat()
    cands: list[date] = []
    for sql in (
        "SELECT MAX(DATA_DT) FROM dwd.dwd_fin_subj_bal WHERE DATA_DT <= ?",
        "SELECT MAX(data_dt) FROM dws.dws_metric_val WHERE data_dt <= ?",
    ):
        try:
            rows = db.fetch_all(sql, (today,))
            if rows and rows[0][0]:
                d = monitor.parse_ymd(rows[0][0])
                if d:
                    cands.append(d)
        except Exception:
            pass
    if cands:
        return min(cands) if len(cands) == 2 and abs((cands[0] - cands[1]).days) <= 2 else max(cands)
    return date.today() - timedelta(days=1)


def _split_date_chunks(start_str: str, end_str: str, max_span: int = 185) -> list[tuple[str, str]]:
    """将长日期跨度拆分为不超过 max_span 天的连续片段,供 GBase 8a 并发分片聚合。"""
    s = date.fromisoformat(start_str)
    e = date.fromisoformat(end_str)
    if (e - s).days + 1 <= max_span:
        return [(start_str, end_str)]
    chunks: list[tuple[str, str]] = []
    cur = s
    while cur <= e:
        nxt = min(e, cur + timedelta(days=max_span - 1))
        chunks.append((cur.isoformat(), nxt.isoformat()))
        cur = nxt + timedelta(days=1)
    return chunks


def _collect_reconcile_inputs(
    rules: list[dict[str, Any]],
    ref_date: date,
    window_days: int,
    rmb_only: bool = True,
) -> tuple[
    dict[str, dict[str, Optional[float]]],
    dict[str, list[dict[str, Any]]],
    dict[str, list[dict[str, Any]]],
    dict[str, dict[str, str]],
    list[str],
]:
    """多通道并发只读采集指标序列、总账科目日余额、核心分户账发生额/表外余额与科目层级元信息。"""
    enabled = [r for r in rules if r.get("enabled", True)]
    start_d = ref_date - timedelta(days=window_days - 1)
    start_str = start_d.isoformat()
    end_str = ref_date.isoformat()
    # YTD 需从窗口最早日期所在年份的 1 月 1 日起累加
    ytd_start_str = f"{start_d.year}-01-01"
    rmb_metric_cond = f" AND {RMB_METRIC_DIM_CLAUSE}" if rmb_only else ""
    rmb_asb_cond = f" AND {RMB_ASB_CURR_CLAUSE}" if rmb_only else ""

    metric_series: dict[str, dict[str, Optional[float]]] = {r["id"]: {} for r in enabled}
    fin_by_dt: dict[str, list[dict[str, Any]]] = {}
    asb_by_dt: dict[str, list[dict[str, Any]]] = {}
    subj_meta: dict[str, dict[str, str]] = {}
    errors: list[str] = []
    err_lock = threading.Lock()

    asb_rules = [r for r in enabled if (r.get("fin_field") or "") in ASB_FIN_FIELDS]
    bal_rules = [r for r in enabled if (r.get("fin_field") or "BAL_END") not in ASB_FIN_FIELDS]

    unfiltered_daily = [r for r in enabled if not r.get("metric_dim_filters") and r["metric_mode"] in ("daily", "month_end")]
    unfiltered_ytd = [r for r in enabled if not r.get("metric_dim_filters") and r["metric_mode"] == "ytd"]
    filtered_rules = [r for r in enabled if r.get("metric_dim_filters")]

    # 按 (metric_code, metric_mode_group) 归并维度过滤规则，每个指标单遍扫描 SQL 一次完成全部切片
    filtered_groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for r in filtered_rules:
        mgrp = "ytd" if r["metric_mode"] == "ytd" else "daily"
        filtered_groups.setdefault((r["metric_code"], mgrp), []).append(r)

    def _add_err(msg: str) -> None:
        with err_lock:
            errors.append(msg)

    def _task_unfiltered_daily() -> None:
        if not unfiltered_daily:
            return
        try:
            codes = sorted({r["metric_code"] for r in unfiltered_daily})
            ph = ", ".join("?" * len(codes))
            rows = db.fetch_all(
                f"SELECT metric_code, data_dt, SUM(val), COUNT(*) "
                f"FROM dws.dws_metric_val "
                f"WHERE metric_code IN ({ph}) AND data_dt >= ? AND data_dt <= ?{rmb_metric_cond} "
                f"GROUP BY metric_code, data_dt",
                codes + [start_str, end_str],
            )
            by_code: dict[str, dict[str, Optional[float]]] = {}
            for mc, dt, sval, cnt in rows:
                if dt is None or int(cnt or 0) == 0:
                    continue
                d_s = str(db.norm_cell(dt))
                by_code.setdefault(str(mc), {})[d_s] = float(sval) if sval is not None else None
            for r in unfiltered_daily:
                metric_series[r["id"]] = dict(by_code.get(r["metric_code"]) or {})
        except Exception as exc:  # noqa: BLE001
            logger.exception("业财对账：无维度日频指标采集失败")
            _add_err(f"日频指标采集失败: {exc}")
        finally:
            db.close_thread_connection()

    def _task_unfiltered_ytd() -> None:
        if not unfiltered_ytd:
            return
        try:
            codes = sorted({r["metric_code"] for r in unfiltered_ytd})
            ph = ", ".join("?" * len(codes))
            rows = db.fetch_all(
                f"SELECT metric_code, data_dt, SUM(val), COUNT(*) "
                f"FROM dws.dws_metric_val "
                f"WHERE metric_code IN ({ph}) AND data_dt >= ? AND data_dt <= ?{rmb_metric_cond} "
                f"GROUP BY metric_code, data_dt ORDER BY metric_code, data_dt",
                codes + [ytd_start_str, end_str],
            )
            daily_by_code: dict[str, dict[str, float]] = {}
            for mc, dt, sval, cnt in rows:
                if dt is None or sval is None or int(cnt or 0) == 0:
                    continue
                daily_by_code.setdefault(str(mc), {})[str(db.norm_cell(dt))] = float(sval)

            # 为窗口内每个日历日计算当年 1月1日 ~ 当日 的累计值
            all_win_days = [(start_d + timedelta(days=k)).isoformat() for k in range(window_days)]
            for r in unfiltered_ytd:
                cmap = daily_by_code.get(r["metric_code"]) or {}
                if not cmap:
                    continue
                # 逐年累计(支持跨年窗口)
                years = sorted({d[:4] for d in all_win_days})
                ytd_map: dict[str, Optional[float]] = {}
                for yr in years:
                    yr_dates = sorted(k for k in cmap if k.startswith(yr + "-"))
                    if not yr_dates:
                        continue
                    running = 0.0
                    pos = 0
                    for d in all_win_days:
                        if not d.startswith(yr + "-"):
                            continue
                        while pos < len(yr_dates) and yr_dates[pos] <= d:
                            running += cmap[yr_dates[pos]]
                            pos += 1
                        if pos > 0:
                            ytd_map[d] = running
                metric_series[r["id"]] = ytd_map
        except Exception as exc:  # noqa: BLE001
            logger.exception("业财对账：年累计指标采集失败")
            _add_err(f"年累计指标采集失败: {exc}")
        finally:
            db.close_thread_connection()

    # 维度切片大表(如贷款余额 2 年约 900 万行)采用单次 CASE(ELSE NULL) + 半年并发分片，大幅降低长窗口耗时
    filtered_daily_buf: dict[tuple[str, str], list[dict[str, float]]] = {
        gk: [{} for _ in gr] for gk, gr in filtered_groups.items()
    }
    filtered_buf_lock = threading.Lock()

    def _task_filtered_chunk(
        key: tuple[str, str],
        group_rules: list[dict[str, Any]],
        c_start: str,
        c_end: str,
    ) -> None:
        mc, _mode = key
        try:
            select_parts: list[str] = ["data_dt"]
            params: list[Any] = []
            for idx, r in enumerate(group_rules):
                wsql, wparams = build_dim_filter_sql(r.get("metric_dim_filters") or [])
                select_parts.append(f"SUM(CASE WHEN {wsql} THEN val ELSE NULL END) AS s{idx}")
                params.extend(wparams)
            params.extend([mc, c_start, c_end])
            sql = (
                f"SELECT {', '.join(select_parts)} "
                f"FROM dws.dws_metric_val "
                f"WHERE metric_code = ? AND data_dt >= ? AND data_dt <= ?{rmb_metric_cond} "
                f"GROUP BY data_dt ORDER BY data_dt"
            )
            rows = db.fetch_all(sql, params)
            local_maps: list[dict[str, float]] = [{} for _ in group_rules]
            for row in rows:
                if row[0] is None:
                    continue
                d_s = str(db.norm_cell(row[0]))
                for idx in range(len(group_rules)):
                    sv = row[1 + idx]
                    if sv is not None:
                        local_maps[idx][d_s] = float(sv)
            with filtered_buf_lock:
                target_list = filtered_daily_buf[key]
                for idx, lm in enumerate(local_maps):
                    target_list[idx].update(lm)
        except Exception as exc:  # noqa: BLE001
            logger.exception("业财对账：维度切片指标采集失败 %s (%s~%s)", mc, c_start, c_end)
            _add_err(f"维度切片指标 {mc} 采集失败: {exc}")
        finally:
            db.close_thread_connection()

    def _task_fin_bal_and_info() -> None:
        try:
            bal_pats = sorted({
                str(p).strip()
                for r in bal_rules
                for p in list(r.get("fin_subj_patterns") or []) + list(r.get("fin_denom_patterns") or [])
                if str(p).strip()
            })
            if bal_pats:
                # 1. 先查窗口内总账落表日期全集(轻量 DISTINCT, ~0.1s), 确保任一日期不会因科目筛选被误判为整表缺失
                dt_rows = db.fetch_all(
                    "SELECT DISTINCT DATA_DT FROM dwd.dwd_fin_subj_bal WHERE DATA_DT >= ? AND DATA_DT <= ?",
                    (start_str, end_str),
                )
                for (dt_v,) in dt_rows:
                    if dt_v is not None:
                        fin_by_dt.setdefault(str(db.norm_cell(dt_v)), [])

                # 2. 按规则涉及的科目模式 SQL 下推筛选，2 年窗口传输行数减少 ~87%
                subject_sql, patterns = _subject_condition(bal_pats)
                pat_params = [start_str, end_str, *patterns]
                bal_rows = db.fetch_all(
                    "SELECT DATA_DT, SUBJ_ID, SUBJ_TYPE, SUBJ_NAME, BAL_END, DAILY_AVG "
                    "FROM dwd.dwd_fin_subj_bal "
                    f"WHERE DATA_DT >= ? AND DATA_DT <= ? AND {subject_sql} "
                    "ORDER BY DATA_DT, SUBJ_ID",
                    pat_params,
                )
            else:
                bal_rows = db.fetch_all(
                    "SELECT DATA_DT, SUBJ_ID, SUBJ_TYPE, SUBJ_NAME, BAL_END, DAILY_AVG "
                    "FROM dwd.dwd_fin_subj_bal "
                    "WHERE DATA_DT >= ? AND DATA_DT <= ? "
                    "ORDER BY DATA_DT, SUBJ_ID",
                    (start_str, end_str),
                )
            for dt, sid, stype, sname, bal, avg in bal_rows:
                if dt is None or not sid:
                    continue
                d_s = str(db.norm_cell(dt))
                fin_by_dt.setdefault(d_s, []).append({
                    "subj_id": str(sid).strip(),
                    "subj_type": str(stype or "").strip(),
                    "subj_name": str(sname or "").strip(),
                    "bal_end": float(bal or 0.0),
                    "daily_avg": float(avg or 0.0),
                })
        except Exception as exc:  # noqa: BLE001
            logger.exception("业财对账：总账科目余额采集失败")
            _add_err(f"财务科目余额表(dwd_fin_subj_bal)采集失败: {exc}")

        try:
            mx = db.fetch_all("SELECT MAX(ETL_DATE) FROM dwd.dwd_fin_subj_info")
            max_etl = mx[0][0] if mx and mx[0][0] else None
            if max_etl:
                info_rows = db.fetch_all(
                    "SELECT SUBJ_ID, MAX(SUBJ_NAME), MAX(SUBJ_LVL), MAX(SUBJ_TYPE), "
                    "MAX(CRDT_DEBIT_ID), MAX(SPVS_SUBJ_ID), MAX(OFF_BAL_SHT_FLAG) "
                    "FROM dwd.dwd_fin_subj_info WHERE ETL_DATE = ? GROUP BY SUBJ_ID",
                    (max_etl,),
                )
                subj_meta.update(build_subject_full_paths(info_rows))
        except Exception as exc:  # noqa: BLE001
            logger.warning("业财对账：科目元信息采集跳过: %s", exc)
        finally:
            db.close_thread_connection()

    def _task_asb_core() -> None:
        if not asb_rules:
            return
        try:
            pats = sorted({
                str(p).strip()
                for r in asb_rules
                for p in (r.get("fin_subj_patterns") or [])
                if str(p).strip()
            })
            if not pats:
                return
            need_ytd = any((r.get("fin_field") or "") in ASB_YTD_FIELDS for r in asb_rules)
            q_start = ytd_start_str if need_ytd else start_str
            subject_sql, patterns = _subject_condition(pats)
            pat_params = ["核心", q_start, end_str, *patterns]
            sql = (
                "SELECT ACONT_DT, SUBJ_ID, MAX(SUBJ_NAME), "
                "SUM(CUR_PRD_DEBIT_AMT), SUM(CUR_PRD_CRDT_AMT), SUM(END_BAL) "
                "FROM dwd.dwd_fin_genr_ldgr_acont_asb "
                f"WHERE DATA_SRC = ? AND ACONT_DT >= ? AND ACONT_DT <= ?{rmb_asb_cond} AND {subject_sql} "
                "GROUP BY ACONT_DT, SUBJ_ID ORDER BY ACONT_DT, SUBJ_ID"
            )
            raw_rows: list[tuple[str, str, str, float, float, float]] = []
            for dt_v, sid, sname, dr, cr, bal in db.fetch_all(sql, pat_params):
                if dt_v is None or not sid:
                    continue
                raw_rows.append((
                    str(db.norm_cell(dt_v)),
                    str(sid).strip(),
                    str(sname or "").strip(),
                    float(dr or 0.0),
                    float(cr or 0.0),
                    float(bal or 0.0),
                ))
            asb_by_dt.update(build_asb_window_rows(raw_rows, ref_date=ref_date, window_days=window_days))
        except Exception as exc:  # noqa: BLE001
            logger.exception("业财对账：核心分户账(dwd_fin_genr_ldgr_acont_asb)采集失败")
            _add_err(f"核心分户账(dwd_fin_genr_ldgr_acont_asb)采集失败: {exc}")
        finally:
            db.close_thread_connection()

    # 并发执行各通道(长窗口启用 8 线程分片加速，短窗口保持 5 线程平衡负载)
    tasks: list[Any] = [_task_unfiltered_daily, _task_unfiltered_ytd, _task_fin_bal_and_info]
    if asb_rules:
        tasks.append(_task_asb_core)
    for gkey, grules in filtered_groups.items():
        _mc, mode = gkey
        q_start = ytd_start_str if mode == "ytd" else start_str
        chunks = _split_date_chunks(q_start, end_str, max_span=185) if window_days > 180 else [(q_start, end_str)]
        for c_start, c_end in chunks:
            tasks.append(lambda gk=gkey, gr=grules, cs=c_start, ce=c_end: _task_filtered_chunk(gk, gr, cs, ce))

    max_workers = min(8 if window_days > 180 else 5, max(1, len(tasks)))
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = [pool.submit(fn) for fn in tasks]
        for f in futs:
            f.result()

    # 汇总维度切片分片结果(日频直出 / YTD 按自然年重置累加)
    all_win_days = [(start_d + timedelta(days=k)).isoformat() for k in range(window_days)]
    win_years = sorted({d[:4] for d in all_win_days})
    for gkey, grules in filtered_groups.items():
        _mc, mode = gkey
        daily_list = filtered_daily_buf[gkey]
        if mode == "daily":
            for idx, r in enumerate(grules):
                metric_series[r["id"]] = dict(daily_list[idx])
        else:
            for idx, r in enumerate(grules):
                cmap = daily_list[idx]
                if not cmap:
                    continue
                ytd_map: dict[str, Optional[float]] = {}
                for yr in win_years:
                    yr_dates = sorted(k for k in cmap if k.startswith(yr + "-"))
                    if not yr_dates:
                        continue
                    running = 0.0
                    pos = 0
                    for d in all_win_days:
                        if not d.startswith(yr + "-"):
                            continue
                        while pos < len(yr_dates) and yr_dates[pos] <= d:
                            running += cmap[yr_dates[pos]]
                            pos += 1
                        if pos > 0:
                            ytd_map[d] = running
                metric_series[r["id"]] = ytd_map

    return metric_series, fin_by_dt, asb_by_dt, subj_meta, errors


def search_fin_subjects(kw: str = "", limit: int = 80) -> list[dict[str, Any]]:
    """检索财务科目目录(融合 dwd_fin_subj_bal 最新日余额与 dwd_fin_subj_info 层级名称)。"""
    kw_l = (kw or "").strip().lower()
    lim = max(1, min(int(limit or 80), 300))
    mx_b = db.fetch_all("SELECT MAX(DATA_DT) FROM dwd.dwd_fin_subj_bal WHERE DATA_DT <= ?", (date.today().isoformat(),))
    bal_dt = str(db.norm_cell(mx_b[0][0])) if mx_b and mx_b[0][0] else ""
    mx_i = db.fetch_all("SELECT MAX(ETL_DATE) FROM dwd.dwd_fin_subj_info")
    info_dt = mx_i[0][0] if mx_i and mx_i[0][0] else None

    meta: dict[str, dict[str, str]] = {}
    if info_dt:
        info_rows = db.fetch_all(
            "SELECT SUBJ_ID, MAX(SUBJ_NAME), MAX(SUBJ_LVL), MAX(SUBJ_TYPE), "
            "MAX(CRDT_DEBIT_ID), MAX(SPVS_SUBJ_ID), MAX(OFF_BAL_SHT_FLAG) "
            "FROM dwd.dwd_fin_subj_info WHERE ETL_DATE = ? GROUP BY SUBJ_ID",
            (info_dt,),
        )
        meta = build_subject_full_paths(info_rows)

    bal_map: dict[str, dict[str, Any]] = {}
    if bal_dt:
        for sid, stype, sname, bal, avg in db.fetch_all(
            "SELECT SUBJ_ID, SUBJ_TYPE, SUBJ_NAME, BAL_END, DAILY_AVG "
            "FROM dwd.dwd_fin_subj_bal WHERE DATA_DT = ? ORDER BY SUBJ_ID",
            (bal_dt,),
        ):
            s = str(sid).strip()
            bal_map[s] = {
                "subj_type": str(stype or ""),
                "bal_group": str(sname or ""),
                "bal_end": float(bal or 0.0),
                "daily_avg": float(avg or 0.0),
            }

    all_ids = sorted(
        set(bal_map.keys()) | set(meta.keys()),
        key=lambda sid: (0 if sid in bal_map else 1, sid),
    )
    out: list[dict[str, Any]] = []
    for sid in all_ids:
        b = bal_map.get(sid)
        m = meta.get(sid) or {}
        full_name = m.get("full_name") or m.get("name") or (b["bal_group"] if b else "")
        stype = (b["subj_type"] if b else "") or m.get("type_code", "")
        if kw_l:
            hay = f"{sid} {full_name} {b['bal_group'] if b else ''} {stype}".lower()
            if kw_l not in hay:
                continue
        out.append({
            "subj_id": sid,
            "subj_name": full_name or sid,
            "bal_group": b["bal_group"] if b else "",
            "subj_type": stype,
            "crdt_debit": m.get("crdt_debit", ""),
            "off_bal": m.get("off_bal", "0"),
            "in_bal": b is not None,
            "bal_end": round(b["bal_end"], 2) if b else None,
            "daily_avg": round(b["daily_avg"], 2) if b else None,
            "data_dt": bal_dt,
        })
        if len(out) >= lim:
            break
    return out


# --------------------------------------------------------------- 缓存、单飞去重与对外入口
_lock = threading.Lock()
_cache: dict[tuple[int, bool], tuple[float, dict[str, Any]]] = {}
_inflight: dict[tuple[int, bool], threading.Event] = {}
_DEFAULT_WINDOW = 60
ALLOWED_WINDOWS: tuple[int, ...] = (30, 60, 90, 365, 730)
HISTORY_START_DATE = date(2025, 1, 1)
_SCHEDULED_TTL = 26 * 3600.0
_ADHOC_TTL = 6 * 3600.0
_FALLBACK_TTL = 1800.0


def normalize_window_days(days: int) -> int:
    return days if days in ALLOWED_WINDOWS else _DEFAULT_WINDOW


def resolve_effective_window_days(ref_date: date, window_days: int) -> int:
    """将窗口档位解析为实际采集天数: 近2年(730)档位从 2025-01-01 起算(滚动不超过 730 天)。"""
    norm = normalize_window_days(window_days)
    if norm == 730 and ref_date >= HISTORY_START_DATE:
        start_d = max(HISTORY_START_DATE, ref_date - timedelta(days=729))
        return (ref_date - start_d).days + 1
    return norm


def clear_cache() -> None:
    with _lock:
        _cache.clear()


def _ttl_for(window_days: int) -> float:
    has_sched = bool(monitor.parse_schedule(app_config.alert_schedule()))
    if not has_sched:
        return _FALLBACK_TTL
    return _SCHEDULED_TTL if window_days == _DEFAULT_WINDOW else _ADHOC_TTL


def _run_reconcile_raw(window_days: int, trigger_type: str = "auto", rmb_only: bool = True) -> dict[str, Any]:
    """执行一次全量采集(缓存原始面板以支持毫秒级切换历史对账日)。"""
    t0 = time.time()
    rules = list_rules(include_disabled=False)
    ref_date = _detect_recon_ref_date()
    eff_days = resolve_effective_window_days(ref_date, window_days)
    metric_series, fin_by_dt, asb_by_dt, subj_meta, errors = _collect_reconcile_inputs(
        rules, ref_date, eff_days, rmb_only=bool(rmb_only)
    )
    computed = compute_reconciliation(
        rules=rules,
        metric_series=metric_series,
        fin_rows_by_dt=fin_by_dt,
        subj_meta=subj_meta,
        ref_date=ref_date,
        window_days=eff_days,
        target_date=None,
        asb_rows_by_dt=asb_by_dt,
        rmb_only=bool(rmb_only),
    )
    elapsed_ms = int((time.time() - t0) * 1000)
    bundle = {
        "rules": rules,
        "metric_series": metric_series,
        "fin_rows_by_dt": fin_by_dt,
        "asb_rows_by_dt": asb_by_dt,
        "subj_meta": subj_meta,
        "ref_date": ref_date,
        "window_days": window_days,
        "effective_window_days": eff_days,
        "rmb_only": bool(rmb_only),
        "generated_at": _now_str(),
        "scan_ms": elapsed_ms,
        "errors": errors,
        "default_result": computed,
        "date_cache": {computed["target_date"]: computed},
        "date_cache_lock": threading.Lock(),
    }
    res_for_log = dict(computed, generated_at=bundle["generated_at"], scan_ms=elapsed_ms)
    _record_run(res_for_log, trigger_type=trigger_type)
    return bundle


def _render_bundle(
    bundle: dict[str, Any],
    target_date: Optional[str] = None,
    domain: str = "all",
    status: str = "all",
) -> dict[str, Any]:
    default_res = bundle["default_result"]
    eff_days = int(bundle.get("effective_window_days") or bundle["window_days"])
    if target_date and target_date != default_res["target_date"]:
        dc_lock = bundle.get("date_cache_lock")
        dc = bundle.get("date_cache")
        cached = None
        if dc is not None and dc_lock is not None:
            with dc_lock:
                cached = dc.get(target_date)
        if cached is not None:
            res = dict(cached)
        else:
            res = compute_reconciliation(
                rules=bundle["rules"],
                metric_series=bundle["metric_series"],
                fin_rows_by_dt=bundle["fin_rows_by_dt"],
                subj_meta=bundle["subj_meta"],
                ref_date=bundle["ref_date"],
                window_days=eff_days,
                target_date=target_date,
                asb_rows_by_dt=bundle.get("asb_rows_by_dt"),
                rmb_only=bool(bundle.get("rmb_only", True)),
            )
            if dc is not None and dc_lock is not None:
                with dc_lock:
                    if len(dc) >= 64:
                        dc.pop(next(iter(dc)))
                    dc[res["target_date"]] = res
    else:
        res = dict(default_res)

    items = list(res["items"])
    if domain and domain != "all":
        items = [x for x in items if x["domain"] == domain]
    st = (status or "all").lower()
    if st == "mismatch":
        items = [x for x in items if x["severity"] in ("P0", "P1")]
    elif st == "p0":
        items = [x for x in items if x["severity"] == "P0"]
    elif st == "p1":
        items = [x for x in items if x["severity"] == "P1"]
    elif st == "matched":
        items = [x for x in items if x["status"] == "matched"]
    elif st == "shift":
        items = [
            x for x in items
            if x["diagnostic"]["kind"] in ("fin_lag_1d", "metric_lag_1d", "missing_metric", "missing_fin")
        ]

    out = dict(res)
    out["window_preset"] = bundle["window_days"]
    out["rmb_only"] = bool(bundle.get("rmb_only", True))
    out["items"] = items
    out["generated_at"] = bundle["generated_at"]
    out["scan_ms"] = bundle["scan_ms"]
    out["errors"] = list(bundle["errors"])
    out.update(monitor.schedule_info())
    return out


def get_reconciliation(
    days: int = 60,
    target_date: Optional[str] = None,
    domain: str = "all",
    status: str = "all",
    refresh: bool = False,
    trigger_type: str = "auto",
    rmb_only: bool = True,
) -> dict[str, Any]:
    """获取业财对账结果(默认只核对人民币 CNY 口径; 支持切换全币种与近30天~近2年历史日)。"""
    rmb_flag = bool(rmb_only)
    window_days = normalize_window_days(days)
    if target_date and window_days < 730:
        td = monitor.parse_ymd(target_date)
        if td and td >= HISTORY_START_DATE:
            with _lock:
                cur_hit = _cache.get((window_days, rmb_flag))
            ref_hint = cur_hit[1]["ref_date"] if cur_hit else date.today()
            if (ref_hint - td).days >= window_days:
                window_days = 730
    cache_key = (window_days, rmb_flag)
    ttl = _ttl_for(window_days)
    now = time.time()
    if not refresh:
        with _lock:
            hit = _cache.get(cache_key)
            if hit and (now - hit[0]) < ttl:
                return _render_bundle(hit[1], target_date=target_date, domain=domain, status=status)

    with _lock:
        ev = _inflight.get(cache_key)
        if ev is None:
            ev = _inflight[cache_key] = threading.Event()
            runner = True
        else:
            runner = False

    if not runner:
        ev.wait(timeout=120)
        with _lock:
            hit = _cache.get(cache_key)
            if hit:
                return _render_bundle(hit[1], target_date=target_date, domain=domain, status=status)

    try:
        bundle = _run_reconcile_raw(window_days, trigger_type=trigger_type, rmb_only=rmb_flag)
        with _lock:
            _cache[cache_key] = (time.time(), bundle)
            if refresh:
                for k in list(_cache.keys()):
                    if k != cache_key:
                        _cache.pop(k, None)
        return _render_bundle(bundle, target_date=target_date, domain=domain, status=status)
    finally:
        if runner:
            ev.set()
            with _lock:
                _inflight.pop(cache_key, None)


def _subject_condition(patterns: list[str]) -> tuple[str, list[str]]:
    if not patterns:
        raise ValueError("规则缺少财务科目")
    clauses = []
    for pattern in patterns:
        _compile_subj_regex(pattern)
        clauses.append("SUBJ_ID LIKE ?" if "%" in pattern or "_" in pattern else "SUBJ_ID = ?")
    return "(" + " OR ".join(clauses) + ")", list(patterns)


def finance_scope(item: dict, rmb_only: bool) -> dict:
    field = item["fin_field"]
    asb = field in ASB_FIN_FIELDS
    observed = item["finance_snapshot_date"]
    if not observed:
        raise ValueError("所选日期之前没有已完成的月末快照")
    end = date.fromisoformat(observed)
    start = end.replace(month=1, day=1) if field in ASB_YTD_FIELDS else end
    if field in ("BAL_END", "RATIO_BAL_END"):
        amount = "BAL_END"
    elif field == "DAILY_AVG":
        amount = "DAILY_AVG"
    else:
        amount = "CUR_PRD_DEBIT_AMT" if "DEBIT" in field else "CUR_PRD_CRDT_AMT" if "CRDT" in field else "END_BAL"
    return {"table": item["fin_source"], "date_col": "ACONT_DT" if asb else "DATA_DT",
            "start": start.isoformat(), "end": end.isoformat(), "amount": amount,
            "divide_days": (end - start).days + 1 if field.startswith("ASB_YTD_AVG") else 1,
            "numerator": item["fin_subj_patterns"], "denominator": item["fin_denom_patterns"] if field == "RATIO_BAL_END" else [],
            "core": asb, "flow": field in ASB_FLOW_FIELDS, "rmb": bool(rmb_only and asb), "label": item["fin_field_label"],
            "rule_name": item["name"], "reference": item["fin_val"]}


def finance_conditions(scope: dict) -> tuple[str, list]:
    pats = list(dict.fromkeys(scope["numerator"] + scope["denominator"]))
    cond, args = _subject_condition(pats)
    where = f"{scope['date_col']} >= ? AND {scope['date_col']} <= ? AND {cond}"
    if scope["core"]:
        where += " AND DATA_SRC = '核心'"
    if scope["rmb"]:
        where += " AND " + RMB_ASB_CURR_CLAUSE
    return where, [scope["start"], scope["end"], *args]


def source_proof(scope: dict) -> dict:
    """独立从真实源表全量汇总；明细区的分页上限不参与计算。"""
    from decimal import Decimal
    where, args = finance_conditions(scope)
    sql = f"SELECT SUBJ_ID, SUM({scope['amount']}), COUNT(*) FROM dwd.{scope['table']} WHERE {where} GROUP BY SUBJ_ID"
    rows = db.fetch_all(sql, args)
    num, den = Decimal(0), Decimal(0)
    count = 0
    numerator_present = False
    for sid, value, n in rows:
        amount = Decimal(str(value or 0))
        count += int(n)
        if match_subj_patterns(str(sid).strip(), scope["numerator"]):
            num += amount
            numerator_present = True
        if scope["denominator"] and match_subj_patterns(str(sid).strip(), scope["denominator"]):
            den += amount
    if scope["denominator"]:
        result = num * 100 / den if den and numerator_present else None
    elif rows:
        result = num / scope["divide_days"]
    elif scope["flow"]:
        base = f"SELECT 1 FROM dwd.{scope['table']} WHERE {scope['date_col']} = ? AND DATA_SRC = '核心'"
        if scope["rmb"]:
            base += " AND " + RMB_ASB_CURR_CLAUSE
        result = Decimal(0) if db.fetch_all(base + " LIMIT 1", [scope["end"]]) else None
    else:
        result = None
    return {"rows": count, "sum": str(num), "denominator_sum": str(den) if scope["denominator"] else None,
            "value": str(result) if result is not None else None}


def resolve_finance_context(context: dict) -> dict:
    desired = str(context.get("date") or "")
    date.fromisoformat(desired)
    rmb = context.get("rmb_only", True)
    if not isinstance(rmb, bool):
        raise ValueError("币种条件无效")
    item = get_rule_detail(str(context.get("id") or ""), days=int(context.get("days") or 60),
                           target_date=desired, rmb_only=rmb)
    if item["target_date"] != desired:
        raise ValueError("所选对账日没有核查结果，请重新选择日期")
    return finance_scope(item, rmb)


def get_rule_detail(
    rule_id: str,
    days: int = 60,
    target_date: Optional[str] = None,
    rmb_only: bool = True,
) -> dict[str, Any]:
    """获取单条规则的完整对账详情(含历史序列、涉及科目明细、诊断结论)。"""
    data = get_reconciliation(days=days, target_date=target_date, refresh=False, rmb_only=rmb_only)
    for item in data["items"]:
        if item["id"] == rule_id:
            return item
    raise KeyError(f"未找到启用的业财对账规则: {rule_id}")


def cached_summary(days: int = 60, rmb_only: bool = True) -> dict[str, Any]:
    """非阻塞读取已缓存业财对账统计(供导航栏角标使用, 默认只核对人民币口径)。"""
    window_days = normalize_window_days(days)
    rmb_flag = bool(rmb_only)
    sched = monitor.schedule_info()
    with _lock:
        hit = _cache.get((window_days, rmb_flag))
    if not hit:
        return {
            "ready": False, "p0": 0, "p1": 0, "mismatch_total": 0,
            "matched": 0, "total_rules": 0, "rmb_only": rmb_flag, **sched,
        }
    res = hit[1]["default_result"]
    s = res["summary"]
    return {
        "ready": True,
        "rmb_only": rmb_flag,
        "p0": s["p0"],
        "p1": s["p1"],
        "mismatch_total": s["mismatch_total"],
        "matched": s["matched"],
        "total_rules": s["total_rules"],
        "pass_rate": s["pass_rate"],
        "ref_date": res["ref_date"],
        "target_date": res["target_date"],
        **sched,
    }
