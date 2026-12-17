# -*- coding: utf-8 -*-
"""ODS 贴源层、DWD 明细层与 DWS 指标层趋势规律异常监控与报警引擎。

设计原则:
1. 全只读扫描(严禁写库):
   - ODS 层:拆表查 information_schema 并结合治理库元信息补充中文表名与来源系统,跳过备份/临时表,
     并发按日统计各 ODS 贴源表最近 N 天批次行数,识别日频表窗口中间断档与尾部缺日、全量覆盖表当日缺失/停更、
     行数暴涨/骤降异动、脏日期与空表壳,明确指出哪一天缺数据。
   - DWD 层:拆表查 information_schema(规避 GBase 8a 元数据 JOIN 慢查询),跳过备份/临时表,
     并发按日统计各活跃 DWD 表最近 N 天行数,检测停更、断档缺失、行数暴涨/骤降异动与空表壳。
   - DWS 层:单条 GROUP BY (metric_code, data_dt) 聚合扫描 dws.dws_metric_val,
     结合 dws_metric_info 元信息检测数值倍增/归零/阶跃突变/量级错误、行数异动、
     日历日连续指标缺日、停更滞后、重复批次 etl_date、脏日期及整日全空 NULL。
2. 抗自稀释滚动检测:局部基线窗口排除中心 ±4 天(防止连续 3~4 天的 8× 膨胀污染自身中位数),
   同时区分日历日指标/交易日指标/全量覆盖表/偶发流水表,减少节假日与自然波动误报。
3. 进程内缓存 + 单飞锁 + 后台预热:前台打开预警页瞬时响应,支持按需手动重新扫描。
"""
from __future__ import annotations

import json
import logging
from functools import lru_cache
from pathlib import Path
import queue
import statistics
import subprocess
import threading
import time
from datetime import date, datetime, timedelta
from typing import Any, Callable, Optional

from . import app_config, db, gov_store

logger = logging.getLogger(__name__)

# 忽略明显备份/临时表
_SKIP_DWD_TOKENS = ("_bk", "_bak", "_tmp", "_temp", "_prev", "2024", "2025", "2026")
_SKIP_ODS_TOKENS = ("_bk", "_bak", "_tmp", "_temp", "_prev")
# 有同名 ODS 日调度且持续落批的正式表，名称中也可能包含 tmp/bak。
# 2026-12-15 质量预警核查：一次性历史补录表 / 已知遗留表 / 期初存量表不按日频缺日或脏日期告警
# （来源：运维变更记录/_调度巡检与双项缺陷修复_20261215 与 数据资源核实）
_ODS_ONE_OFF_TABLES = frozenset({
    "ods_jds_qt_qxmx_off",
    "ods_jds_acct_detail_hist_bl",
    "ods_jds_corp_detail_hist_bl",
    "ods_jds_credit_grant_hist_bl",
    "ods_jds_deposit_rate_hist_bl",
    "ods_jds_fund_cpty_hist_bl",
    "ods_jds_gskh_tech_hist_bl",
    "ods_jds_guarantee_rel_hist_bl",
    "ods_jds_internal_scope_hist_bl",
    "ods_jds_loan_agmt_hist_bl",
    "ods_jds_loan_note_hist_bl",
    "ods_jds_offbal_loan_hist_bl",
    "ods_jds_project_loan_detail_hist_bl",
    "ods_jds_project_loan_scope_hist_bl",
    "ods_jds_subj_close_hist_bl",
    "ods_mdm_htadmindivision",       # 主数据已知遗留表（3 张遗留表之一）
    "ods_ftms_corp_loan_stdbook_bl",  # 期初存量表，ETL_DATE 为永久有效业务日期 29991231（52 行）
})

# 2026-12-15 核实：以下 ODS 表与 STG 同源表均恒为 0 行（源系统未供数/未启用），非 ODS 装载故障，
# 不再产生空表预警；若后续启用供数，从本名单移除即可恢复监控。
_ODS_KNOWN_EMPTY_TABLES = frozenset({
    "ods_ftms_ti_guarrela", "ods_jds_bl_jzhgcj_ht", "ods_qxb_t_auctions", "ods_qxb_t_cases",
    "ods_qxb_t_huge_tax_punishment", "ods_qxb_t_mining_tags_scale", "ods_qxb_t_patents_info",
    "ods_tms_fsroreimentertainmx2", "ods_tms_tmzqcxsxx",
    "ods_ykbl_bbs_drawer_method", "ods_ykbl_bbs_external_units_info", "ods_ykbl_bbs_stat_actor",
    "ods_ykbl_bbs_stat_detail", "ods_ykbl_bbs_tx_contract", "ods_ykbl_bbs_tx_endorse",
    "ods_ykbl_bbs_tx_grnt", "ods_ykbl_bbs_tx_pledge", "ods_ykbl_bek_order_contract_info",
    "ods_ykbl_bfd_base_business_child", "ods_ykbl_bgw_account_manage", "ods_ykbl_bgw_actor_cdt",
    "ods_ykbl_bgw_bill_att", "ods_ykbl_bgw_credit_base", "ods_ykbl_bgw_credit_deduct",
    "ods_ykbl_bgw_credit_limit", "ods_ykbl_bgw_credit_list", "ods_ykbl_bgw_credit_redisc",
    "ods_ykbl_bgw_jpb_acpt_bill", "ods_ykbl_bgw_jpb_drawer_bill", "ods_ykbl_bgw_jpb_dsct_bill",
    "ods_ykbl_bgw_jpb_eos_bill", "ods_ykbl_bgw_trade_info", "ods_ykbl_bgw_trade_info_ext",
    "ods_ykbl_bgw_trade_info_ext_att", "ods_ykbl_bgw_tx_bill", "ods_ykbl_bme_bill_info",
    "ods_ykbl_bme_bt_credit", "ods_ykbl_bme_contract_info", "ods_ykbl_bme_ecds_amortize",
    "ods_ykbl_bme_enterprise_commitment", "ods_ykbl_bme_trade_registration", "ods_ykbl_bme_voucher_info",
    "ods_ykbl_bmg_account_manage", "ods_ykbl_bmg_risk_event", "ods_ykbl_bmg_risk_quote_manager",
    "ods_ykbl_bpp_pledge_allot_ledger", "ods_ykbl_bpp_pledge_ledger", "ods_ykbl_bpp_pledge_pool",
    "ods_ykbl_bpp_pledge_pool_bill", "ods_ykbl_bpp_pledge_pool_member", "ods_ykbl_bpp_pledge_pool_member_point",
    "ods_ykbl_bpp_pledge_pool_point", "ods_ykbl_bpp_pledge_pool_quote", "ods_ykbl_bpp_pledge_pool_quote_point",
    "ods_ykbl_bpp_pledge_pool_uquote", "ods_ykbl_bpp_pledge_pool_uquote_point", "ods_ykbl_bpp_pledge_quote_trade",
    "ods_ykbl_bpp_pledge_rate", "ods_ykbl_bst_attachment", "ods_ykbl_bst_trade_contract",
    "ods_ykbl_bst_trade_info", "ods_ykbl_bst_trade_invoice", "ods_ykbl_bst_trade_other",
    "ods_ykbl_ibb_credit_base", "ods_ykbl_ibb_credit_info", "ods_ykbl_ibb_credit_ledger",
    "ods_ykbl_ibb_off_line_rec", "ods_ykbl_ibb_tx_detail_his", "ods_ykbl_ibb_tx_detial_bill_his",
    "ods_ykbl_ibb_tx_oper", "ods_ykbl_set_business",
})

# 建成但尚无任何 DSMP 作业的空壳 DWD 表（2026-12-15 核实）：不产生空表预警
_DWD_KNOWN_EMPTY_TABLES = frozenset({
    "dwd_org_info", "dwd_sts_crd_five_lvl_type", "dwd_sts_tms_fin_invmt",
    "dwd_sts_tms_paybl", "dwd_sts_tms_recv",
})

# 已知基线扩容（非故障）：DWD_FIN_SUBJ_INFO v12 于 2026-12-10 追加 GLS7 总账全级次科目，
# 行数 400→1,145 且 subj_id 唯一；不产生行数异动告警。
_DWD_KNOWN_ROW_ANOMALY_EXEMPT = frozenset({"dwd_fin_subj_info"})

_ODS_SCHEDULED_TABLES_WITH_TEMP_NAMES = frozenset({
    "ods_ftms_corp_credit_execute_tmp",
    "ods_ftms_pub_sysctrl_bak_info",
    "ods_ftms_tmpuserkeybh",
    "ods_tms_tmpaymentsettlement",
    "ods_tms_tmpaymentsettlementbill",
    "ods_tms_tmpaymentsettlementdetail",
    "ods_tms_tmpaytverificattionrel",
})
# 只为已核实单批唯一语义的表检查键。跨批次再次出现同一键是正常的。
_ODS_BATCH_KEYS = {
    "ods_tms_dw_f_tm_balanceonbank": "ID",
    "ods_tms_bpsettlementandreceipt": "ID",
    "ods_ykbl_bst_bill_history": "HISTORY_ID",
}
_FLOW_DWD_PREFIXES = ("dwd_trd_", "dwd_trad_")

# 晚间批次表（DSMP 19:00 起批，如司库票据表与银行流水历史表），次日 20:00 前基准日按 T-2 计算，避免白天误报 T-1 缺日
_EVENING_BATCH_PREFIXES = ("ods_tms_tmbill", "dwd_sts_tms_bill_")
_EVENING_BATCH_EXACT = frozenset({"ods_tms_bpbanktransactiondetailhis"})
_EVENING_BATCH_READY_HOUR = 20

# 外部行情表按业务行情日(DATA_DATE/TRADE_DATE)分区统计，避免多日补采共用同一 ETL_DATE 触发缺日/暴涨误报
_ODS_BIZ_DATE_PREFIXES = ("ods_mkt_",)

# 短期货币市场头寸（正/逆回购、同业拆借）合约到期自然归零并持续>=3天属于正常业务，不判 P0 异常归零
_INTERMITTENT_POS_KEYWORDS = ("正回购", "逆回购", "同业拆入", "同业拆出")

_ODS_SOURCE_PREFIXES: tuple[tuple[str, str], ...] = (
    ("ods_ftms_", "核心业务系统"),
    ("ods_tms_", "司库管理系统"),
    ("ods_ykbl_", "票据管理系统"),
    ("ods_itr_", "外部工商司法风控"),
    ("ods_jds_", "同业投资与资金交易系统"),
    ("ods_qxb_", "启信宝企业征信"),
    ("ods_gls7_", "核心总账系统"),
    ("ods_mkt_", "外部金融行情"),
    ("ods_jqr_", "久其报表指标"),
    ("ods_rec_", "对账贴源"),
)

CATEGORY_LABELS: dict[str, str] = {
    "val_anomaly": "数值异动",
    "row_anomaly": "行数异动",
    "missing": "日期缺失",
    "stale": "停更滞后",
    "quiet_flow": "流水间隔观察",
    "dirty": "脏数据/空值",
    "empty": "空表",
}

SEVERITY_RANK = {"P0": 0, "P1": 1, "P2": 2}
LAYER_RANK = {"dws": 0, "dwd": 1, "ods": 2}


def _safe_int(v: Any) -> int:
    if v is None:
        return 0
    try:
        return int(v)
    except (TypeError, ValueError):
        return int(float(str(v)))


def _ods_source_sys(table_name: str, meta_sys: str = "") -> str:
    if meta_sys and str(meta_sys).strip():
        return str(meta_sys).strip()
    low = (table_name or "").lower()
    for pref, label in _ODS_SOURCE_PREFIXES:
        if low.startswith(pref):
            return label
    return "ODS贴源"


def _skip_ods_table(table_name: str) -> bool:
    low = table_name.lower()
    return (low not in _ODS_SCHEDULED_TABLES_WITH_TEMP_NAMES
            and any(tok in low for tok in _SKIP_ODS_TOKENS))


def _is_evening_batch_table(table_name: str) -> bool:
    low = (table_name or "").lower()
    return low in _EVENING_BATCH_EXACT or low.startswith(_EVENING_BATCH_PREFIXES)


@lru_cache(maxsize=1)
def _delivery_register() -> dict:
    with (Path(__file__).parent / "data" / "delivery_windows.json").open(encoding="utf-8") as src:
        return json.load(src)


_observed_delivery = None
_delivery_retry_at = 0.0
_delivery_lock = threading.Lock()


def _refresh_delivery_register(today: date) -> str:
    """随既有质量扫描刷新证据，复用同机 ADMS 的只读连接，现场独立部署可使用随包快照。"""
    global _observed_delivery, _delivery_retry_at
    with _delivery_lock:
        data = _observed_delivery or _delivery_register()
        if data["as_of"] == today.isoformat():
            return ""
        app = Path(__file__).resolve().parent.parent
        adms = app.parent / "adms-studio"
        interpreter = adms / ".venv" / "bin" / "python"
        unavailable = f"调度实绩尚未刷新，最近采集 {data['as_of']}。过期记录仅供查询。"
        if not interpreter.is_file() or not (adms / "db_dm.py").is_file() or time.monotonic() < _delivery_retry_at:
            return unavailable
        _delivery_retry_at = time.monotonic() + 3600
        try:
            with (app / "scripts" / "export_delivery_windows.py").open(encoding="utf-8") as script:
                run = subprocess.run([str(interpreter), "-", str(app)], stdin=script, cwd=adms, capture_output=True,
                                     text=True, encoding="utf-8", timeout=20, check=True)
            refreshed = json.loads(run.stdout)
            if refreshed["as_of"] != today.isoformat() or not isinstance(refreshed["objects"], dict) or not isinstance(refreshed["workflows"], dict):
                raise ValueError("批次证据日期或格式不符")
        except (OSError, subprocess.SubprocessError, ValueError, KeyError):
            logger.warning("调度实绩此次未刷新，现有证据日期 %s", data["as_of"])
            return unavailable
        _observed_delivery = refreshed
        return ""


def delivery_window(object_code: str, ref_date: date, now: Optional[datetime] = None, date_col: str = "") -> dict:
    cur = now or datetime.now()
    register = _observed_delivery or _delivery_register()
    workflow = register["objects"].get(object_code.lower()) or register["objects"].get(object_code.upper())
    group = register["workflows"].get(workflow)
    fresh = bool(group and abs((cur.date() - date.fromisoformat(register["as_of"])).days) <= 2)
    if _is_evening_batch_table(object_code):
        minute, lag = _EVENING_BATCH_READY_HOUR * 60, 1
        label, basis = "已核定晚批窗口", "司库晚批 19:00 起批，次日 20:00 后核查"
    elif (fresh and group.get("minute") is not None and ref_date <= date.fromisoformat(group["last"]) + timedelta(days=group["samples"])
          and date_col.upper() in ("ETL_DATE", "ETL_DT", "")):
        minute, lag = group["minute"], group["lag"]
        label = "按自然批次实绩核查"
        basis = (f"{workflow} · 自然日 T+{lag}；{group['first']} 至 {group['last']} 共 {group['samples']} 个成功批次，"
                 f"最晚完成窗口 {minute//60:02d}:{minute%60:02d}（上海时间）。工作流完成时刻用于核查，业务交付时限待确认。")
    elif fresh and group.get("start") and (group.get("minute") is None or "-" in object_code):
        basis = f"{workflow} 每天 {group['start']} 启动（上海时间，业务日 T+{group['lag']}）。"
        if group["samples"]:
            basis += f"最近成功的业务批次 {group['last']}，于 {group['last_end']} 完成。"
        else:
            basis += "近 15 天未查到自然调度成功批次。"
        return {"kind":"scheduled", "label":"已定位生产调度", "reference":ref_date.isoformat(),
                "basis":basis + "可据此核查上游运行和对象产出；业务交付时刻尚无登记。"}
    else:
        return {"kind": "unknown", "label": "应到时限待核", "reference": ref_date.isoformat(),
                "basis": (f"已采集 {workflow} 的批次规则（{register['as_of']}），当前日期或日期字段与该证据不匹配。" if group else "")
                         + "请核对来源的出数日历和批次规则后判定是否迟到。"}
    before = cur.hour * 60 + cur.minute < minute
    due = min(ref_date, cur.date() - timedelta(days=lag + int(before)))
    return {"kind": "registered" if _is_evening_batch_table(object_code) else "observed",
            "label": label, "reference": due.isoformat(), "basis": basis}


def _effective_ref_date(table_name: str, ref_date: date, now: Optional[datetime] = None, date_col: str = "") -> date:
    return date.fromisoformat(delivery_window(table_name, ref_date, now, date_col)["reference"])


def _attach_delivery(alerts, panels, ref_date, now=None):
    for alert in alerts:
        code = alert["object_code"]
        panel = panels.get(code, {})
        alert["batch_column"] = panel.get("date_col", "")
        if alert["category"] not in ("missing", "stale", "quiet_flow"):
            continue
        window = delivery_window(code, ref_date, now, panel.get("date_col", ""))
        if panel.get("source_basis"):
            window = {"kind":"source", "label":panel["source_label"], "reference":ref_date.isoformat(), "basis":panel["source_basis"]}
        if panel.get("metric_freq") == "月":
            window["basis"] = "按登记的月频核对已结束报告期。" + window["basis"]
        alert["delivery"] = window
        if window["kind"] in ("unknown", "scheduled", "source"):
            alert["date_summary"] = alert["date_summary"].replace("已停更", "距参考日").replace("停更于", "最近有数")
            alert["detail"] = alert["detail"].replace("应连续更新但缺失", "观察到无记录").replace("全量覆盖表", "当前仅见一个批次的表")
            if alert["category"] == "stale" and not alert.get("period_unit"):
                alert["category_label"] = "近期无记录"
                alert["detail"] = f"最近有数日期 {alert['latest_dt']}，到核查参考日 {window['reference']} 未见更新。"
            elif alert["category"] == "missing" and window["kind"] == "source":
                alert["category_label"] = "观察期无记录"
                alert["detail"] = f"所选日期字段在以下日期未见记录：{alert['date_summary']}。"
        days = [d for x in alert["anomaly_dates"] if (d := parse_ymd(x))]
        if days:
            observations = [row for row in alert["series"] if parse_ymd(row[0])]
            target = max(days)
            before = [row for row in observations if parse_ymd(row[0]) < target]
            after = [row for row in observations if parse_ymd(row[0]) > target]
            alert["adjacent"] = {"target": target.isoformat(), "before": before[-1] if before else None,
                                 "after": after[0] if after else None}
        if not alert.get("jump_start"):
            last = parse_ymd(alert["latest_dt"])
            interval = days or ([last, date.fromisoformat(window["reference"])] if last else [])
            alert["jump_start"], alert["jump_end"] = _jump_window(interval, date.fromisoformat(window["reference"]))
    return alerts


def _is_sustained_zero(records: list[dict[str, Any]], idx: int, min_days: int = 3) -> bool:
    """判断从 idx 起是否连续归零 >= min_days 天（或直至序列末尾连续归零 >= 2 天）。"""
    if idx < 0 or idx >= len(records):
        return False
    v = records[idx].get("sum")
    if v is None or abs(v) >= 1e-6:
        return False
    run = 0
    for j in range(idx, len(records)):
        sv = records[j].get("sum")
        if sv is not None and abs(sv) < 1e-6:
            run += 1
        else:
            break
    return run >= min_days or (idx + run == len(records) and run >= 2)


# --------------------------------------------------------------- 纯函数工具
def parse_ymd(raw: Any) -> Optional[date]:
    """解析 YYYYMMDD 或 YYYY-MM-DD 为 date;非法值返回 None。"""
    if raw is None:
        return None
    s = str(raw).strip()
    if len(s) == 8 and s.isdigit():
        s = f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    elif len(s) >= 10:
        s = s[:10]
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def compress_date_ranges(dts: list[date]) -> list[str]:
    """将日期列表压缩为连续区间表示(如 2026-10-25~2026-10-28(4天))。"""
    if not dts:
        return []
    ds = sorted(set(dts))
    out: list[str] = []
    s = p = ds[0]
    for d in ds[1:]:
        if (d - p).days == 1:
            p = d
        else:
            out.append(s.isoformat() if s == p else f"{s.isoformat()}~{p.isoformat()}({(p - s).days + 1}天)")
            s = p = d
    out.append(s.isoformat() if s == p else f"{s.isoformat()}~{p.isoformat()}({(p - s).days + 1}天)")
    return out


def _fmt_num(v: Optional[float]) -> str:
    if v is None:
        return "NULL"
    a = abs(v)
    if a >= 1e12:
        return f"{v / 1e12:.2f}万亿"
    if a >= 1e8:
        return f"{v / 1e8:.2f}亿"
    if a >= 1e4:
        return f"{v / 1e4:.2f}万"
    if abs(v - round(v)) < 1e-6:
        return f"{int(round(v)):,}"
    return f"{v:,.2f}"


def _iqr(vals: list[float]) -> float:
    if len(vals) < 4:
        return abs(max(vals) - min(vals)) if vals else 0.0
    qs = statistics.quantiles(vals, n=4)
    return qs[2] - qs[0]


def _make_alert(
    *,
    layer: str,
    severity: str,
    category: str,
    object_code: str,
    object_name: str,
    domain: str,
    anomaly_days: int,
    latest_dt: str,
    date_summary: str,
    detail: str,
    series: list[list[Any]],
    anomaly_dates: list[str],
    unit: str = "",
    jump_range: tuple[str, str] | None = None,
    sub_id: str = "",
) -> dict[str, Any]:
    aid = f"{layer}:{category}:{object_code}" + (f":{sub_id}" if sub_id else "")
    return {
        "id": aid,
        "layer": layer,
        "severity": severity,
        "category": category,
        "category_label": CATEGORY_LABELS.get(category, category),
        "object_code": object_code,
        "object_name": object_name or object_code,
        "domain": domain,
        "anomaly_days": int(anomaly_days),
        "latest_dt": latest_dt,
        "date_summary": date_summary,
        "detail": detail,
        "series": series[-380:],  # 最多返回 380 期趋势供图表渲染(支持近1年窗口)
        "anomaly_dates": sorted(set(anomaly_dates))[-120:],
        "unit": unit,
        "jump_start": jump_range[0] if jump_range else "",
        "jump_end": jump_range[1] if jump_range else "",
    }


def _jump_window(adates: list[date], ref_date: date) -> tuple[str, str]:
    if not adates:
        return ((ref_date - timedelta(days=30)).isoformat(), ref_date.isoformat())
    lo = min(adates) - timedelta(days=10)
    hi = min(ref_date, max(adates) + timedelta(days=10))
    return (lo.isoformat(), hi.isoformat())


# --------------------------------------------------------------- DWD 检测(纯函数)
def detect_dwd_alerts(
    table_panels: list[dict[str, Any]],
    ref_date: date,
    window_days: int = 60,
    now: Optional[datetime] = None,
) -> list[dict[str, Any]]:
    """根据 DWD 各表日级行数序列识别缺失、停更、行数异动与空表。纯函数,可单测。

    table_panels 每项:
      {"table": str, "comment": str, "date_col": str,
       "series": [(date_str, rows_cnt), ...], "hist_max_dt": str|None, "hist_rows": int}
    """
    alerts: list[dict[str, Any]] = []
    win_start = ref_date - timedelta(days=window_days)

    for tp in table_panels:
        tbl = tp["table"]
        cmt = tp.get("comment") or tbl
        is_flow = tbl.lower().startswith(_FLOW_DWD_PREFIXES)

        # 归一化有效日期序列
        day_map: dict[date, int] = {}
        dirty_dts: list[str] = []
        for raw_dt, cnt in tp.get("series") or []:
            d = parse_ymd(raw_dt)
            if d is None or d < date(2018, 1, 1) or d > ref_date + timedelta(days=2):
                dirty_dts.append(str(raw_dt))
                continue
            day_map[d] = day_map.get(d, 0) + int(cnt or 0)

        ordered = sorted(day_map.items())
        series_out = [[d.isoformat(), c] for d, c in ordered]

        if dirty_dts:
            alerts.append(_make_alert(
                layer="dwd", severity="P1", category="dirty",
                object_code=tbl, object_name=cmt, domain="DWD明细",
                anomaly_days=len(dirty_dts), latest_dt=ordered[-1][0].isoformat() if ordered else "",
                date_summary=", ".join(dirty_dts[:4]),
                detail=f"存在非法或越界批次日期：{', '.join(dirty_dts[:5])}",
                series=series_out, anomaly_dates=dirty_dts[:10], unit="行",
            ))

        eff_ref = _effective_ref_date(tbl, ref_date, now, tp.get("date_col", ""))
        if not ordered:
            hist_rows = int(tp.get("hist_rows") or 0)
            hist_max = str(tp.get("hist_max_dt") or "")
            if hist_rows == 0:
                alerts.append(_make_alert(
                    layer="dwd", severity="P2", category="empty",
                    object_code=tbl, object_name=cmt, domain="DWD明细",
                    anomaly_days=window_days, latest_dt="",
                    date_summary="全表 0 行",
                    detail="明细表当前为空表壳（0 行），尚无数据装载",
                    series=[], anomaly_dates=[], unit="行",
                ))
            else:
                hd = parse_ymd(hist_max)
                if not hd and not hist_max:
                    alerts.append(_make_alert(
                        layer="dwd", severity="P1", category="dirty", sub_id="blank_date",
                        object_code=tbl, object_name=cmt, domain="DWD明细",
                        anomaly_days=window_days, latest_dt="",
                        date_summary="批次日期列全为空",
                        detail=f"表内有 {_fmt_num(hist_rows)} 行数据，但批次日期列（{tp.get('date_col') or 'ETL_DATE'}）全为空值，无法按日追踪更新",
                        series=[], anomaly_dates=[], unit="行",
                    ))
                else:
                    lag = (eff_ref - hd).days if hd else window_days
                    alerts.append(_make_alert(
                        layer="dwd", severity="P1", category="stale",
                        object_code=tbl, object_name=cmt, domain="DWD明细",
                        anomaly_days=lag, latest_dt=hd.isoformat() if hd else hist_max,
                        date_summary=f"最新 {hd.isoformat() if hd else hist_max}（已停更 {lag} 天）",
                        detail=f"近 {window_days} 天无新增批次，历史最新批次停留在 {hd.isoformat() if hd else hist_max}（总行数 {_fmt_num(hist_rows)}）",
                        series=[], anomaly_dates=[], unit="行",
                    ))
            continue

        max_d = ordered[-1][0]
        min_d = ordered[0][0]
        latest_str = max_d.isoformat()


        # 1. 停更检测(近窗口活跃表突然停更 > 3 天)
        lag = (eff_ref - max_d).days
        if len(ordered) >= 5 and lag > 3:
            recent = [d for d, _ in ordered if d >= win_start]
            gaps = [(right-left).days for left, right in zip(recent, recent[1:])]
            usual_gap = max(gaps, default=0)
            quiet_flow = is_flow and usual_gap > 1 and len(gaps) >= 4 and lag <= usual_gap
            severity = "P2" if quiet_flow else ("P0" if lag >= 7 and not is_flow else "P1")
            note = (f"最近有交易记录的日期为 {latest_str}。截至核查日有 {lag} 天无流水，"
                    f"当前窗口已有最长 {usual_gap} 天的记录间隔。可从明细确认期间是否有业务发生。"
                    if quiet_flow else f"窗口内有 {len(recent)} 天存在批次，{latest_str} 之后连续 {lag} 天未见记录")
            alerts.append(_make_alert(
                layer="dwd", severity=severity, category="quiet_flow" if quiet_flow else "stale",
                object_code=tbl, object_name=cmt, domain="DWD明细",
                anomaly_days=lag, latest_dt=latest_str, date_summary=f"最近有数 {latest_str}（间隔 {lag} 天）",
                detail=note, series=series_out, anomaly_dates=[], unit="行",
            ))

        # 2. 日期缺失检测(连续日频非纯流水表;lag<=3 时一并检查尾部截至 eff_ref 的缺日)
        span_start = max(min_d, win_start)
        check_end = eff_ref if (lag <= 3 and max_d <= eff_ref) else max_d
        span_days = (check_end - span_start).days + 1
        if span_days >= 14:
            in_span = [d for d in day_map if span_start <= d <= check_end]
            cov = len(in_span) / span_days
            wknd_tot = sum(1 for k in range(span_days) if (span_start + timedelta(days=k)).weekday() >= 5)
            wknd_have = sum(1 for d in in_span if d.weekday() >= 5)
            if cov >= 0.75 and (wknd_have / wknd_tot if wknd_tot else 0) >= 0.50:
                miss = [
                    span_start + timedelta(days=k)
                    for k in range(span_days)
                    if (span_start + timedelta(days=k)) not in day_map
                ]
                if miss:
                    ranges = compress_date_ranges(miss)
                    sev = "P0" if len(miss) >= 3 and not is_flow else "P1"
                    alerts.append(_make_alert(
                        layer="dwd", severity=sev, category="missing",
                        object_code=tbl, object_name=cmt, domain="DWD明细",
                        anomaly_days=len(miss), latest_dt=latest_str,
                        date_summary="、".join(ranges[:5]) + (" 等" if len(ranges) > 5 else ""),
                        detail=f"日频连续表近 {window_days} 天缺失 {len(miss)} 天：{'、'.join(ranges[:6])}",
                        series=series_out, anomaly_dates=[d.isoformat() for d in miss], unit="行",
                    ))

        # 3. 行数暴涨/骤降异动检测(滚动邻域排除中心缓冲,短序列自适应缓冲)
        n = len(ordered)
        if n >= 8:
            buf = 4 if n >= 20 else 2
            min_nbr = 6 if n >= 20 else 5
            hits: list[tuple[date, int, float, float]] = []
            for i, (d, cnt) in enumerate(ordered):
                if d < win_start:
                    continue
                nbr = [ordered[j][1] for j in range(max(0, i - 14), max(0, i - buf))] + [
                    ordered[j][1] for j in range(min(n, i + buf + 1), min(n, i + 15))
                ]
                if len(nbr) < min_nbr:
                    continue
                med = float(statistics.median(nbr))
                if med < 10:
                    continue
                rel_iqr = _iqr([float(x) for x in nbr]) / med
                ratio = cnt / med
                if is_flow:
                    if rel_iqr <= 0.35 and ratio >= 4.0:
                        hits.append((d, cnt, med, ratio))
                else:
                    if rel_iqr <= 0.25 and (ratio >= 1.8 or (ratio <= 0.45 and d <= ref_date)):
                        hits.append((d, cnt, med, ratio))
            if hits and tbl not in _DWD_KNOWN_ROW_ANOMALY_EXEMPT:
                h_dates = [h[0] for h in hits]
                worst = max(hits, key=lambda h: max(h[3], 1.0 / max(h[3], 1e-6)))
                direction = "暴涨" if worst[3] >= 1.8 else "骤降"
                sev = "P0" if (worst[3] >= 2.5 or worst[3] <= 0.2) else "P1"
                ranges = compress_date_ranges(h_dates)
                alerts.append(_make_alert(
                    layer="dwd", severity=sev, category="row_anomaly",
                    object_code=tbl, object_name=cmt, domain="DWD明细",
                    anomaly_days=len(hits), latest_dt=latest_str,
                    date_summary="、".join(ranges[:5]),
                    detail=(
                        f"行数{direction}：峰值日 {worst[0].isoformat()} 为 {worst[1]:,} 行，"
                        f"同期基线约 {int(round(worst[2])):,} 行（{worst[3]:.2f}×）；涉及 {'、'.join(ranges[:4])}"
                    ),
                    series=series_out, anomaly_dates=[d.isoformat() for d in h_dates], unit="行",
                ))

    return _attach_delivery(alerts, {p["table"]: p for p in table_panels}, ref_date, now)


# --------------------------------------------------------------- ODS 检测(纯函数)
def detect_ods_alerts(
    table_panels: list[dict[str, Any]],
    ref_date: date,
    window_days: int = 60,
    now: Optional[datetime] = None,
) -> list[dict[str, Any]]:
    """根据 ODS 贴源层各表日级批次行数序列识别缺日、停更、行数异动、脏日期与空表。纯函数,可单测。

    同时适配 ODS 层两类典型装载模式:
    - 日分区历史累计表(len >= 2): 检测窗口内中间断档与尾部截至 ref_date 的缺日、停更及行数暴涨/骤降。
    - 全量覆盖单日表(len == 1): 仅保留最新 etl_date, 若滞后 1~3 天归类为「日期缺失(明确缺哪几天)」,
      滞后 > 3 天归类为「停更滞后」。
    """
    alerts: list[dict[str, Any]] = []
    win_start = ref_date - timedelta(days=window_days)

    for tp in table_panels:
        tbl = tp["table"]
        cmt = tp.get("comment") or tbl
        domain = _ods_source_sys(tbl, tp.get("domain") or "")

        day_map: dict[date, int] = {}
        dirty_dts: list[str] = []
        for raw_dt, cnt in tp.get("series") or []:
            d = parse_ymd(raw_dt)
            if d is None or d < date(2018, 1, 1) or d > ref_date + timedelta(days=2):
                dirty_dts.append(str(raw_dt))
                continue
            day_map[d] = day_map.get(d, 0) + _safe_int(cnt)

        ordered = sorted(day_map.items())
        series_out = [[d.isoformat(), c] for d, c in ordered]

        if dirty_dts:
            alerts.append(_make_alert(
                layer="ods", severity="P1", category="dirty",
                object_code=tbl, object_name=cmt, domain=domain,
                anomaly_days=len(dirty_dts), latest_dt=ordered[-1][0].isoformat() if ordered else "",
                date_summary=", ".join(dirty_dts[:4]),
                detail=f"存在非法或越界采集批次日期：{', '.join(dirty_dts[:5])}",
                series=series_out, anomaly_dates=dirty_dts[:10], unit="行",
            ))

        eff_ref = _effective_ref_date(tbl, ref_date, now, tp.get("date_col", ""))
        if not ordered:
            hist_rows = _safe_int(tp.get("hist_rows"))
            hist_max = str(tp.get("hist_max_dt") or "")
            if hist_rows == 0:
                alerts.append(_make_alert(
                    layer="ods", severity="P2", category="empty",
                    object_code=tbl, object_name=cmt, domain=domain,
                    anomaly_days=window_days, latest_dt="",
                    date_summary="全表 0 行",
                    detail="ODS 贴源表当前为空表壳（0 行），尚无数据装载",
                    series=[], anomaly_dates=[], unit="行",
                ))
            else:
                hd = parse_ymd(hist_max)
                if not hd and not hist_max:
                    alerts.append(_make_alert(
                        layer="ods", severity="P1", category="dirty", sub_id="blank_date",
                        object_code=tbl, object_name=cmt, domain=domain,
                        anomaly_days=window_days, latest_dt="",
                        date_summary="批次日期列全为空",
                        detail=f"表内有 {_fmt_num(hist_rows)} 行数据，但批次日期列（{tp.get('date_col') or 'ETL_DATE'}）全为空值，无法按日追踪更新",
                        series=[], anomaly_dates=[], unit="行",
                    ))
                else:
                    lag = (eff_ref - hd).days if hd else window_days
                    sev = "P1" if lag <= 45 else "P2"
                    alerts.append(_make_alert(
                        layer="ods", severity=sev, category="stale",
                        object_code=tbl, object_name=cmt, domain=domain,
                        anomaly_days=lag, latest_dt=hd.isoformat() if hd else hist_max,
                        date_summary=f"最新 {hd.isoformat() if hd else hist_max}（已停更 {lag} 天）",
                        detail=f"近 {window_days} 天无新增批次，历史最新批次停留在 {hd.isoformat() if hd else hist_max}（总行数 {_fmt_num(hist_rows)}）",
                        series=[], anomaly_dates=[], unit="行",
                    ))
            continue

        max_d = ordered[-1][0]
        min_d = ordered[0][0]
        latest_str = max_d.isoformat()

        lag = (eff_ref - max_d).days

        check = tp.get("batch_key")
        if check and (check["duplicates"] or check["nulls"]):
            alerts.append(_make_alert(
                layer="ods", severity="P0", category="dirty", sub_id="batch_key",
                object_code=tbl, object_name=cmt, domain=domain, anomaly_days=1,
                latest_dt=latest_str, date_summary=check["date"],
                detail=(f"{check['date']} 批次 {check['column']} 重复多出 "
                        f"{check['duplicates']:,} 行，空键 {check['nulls']:,} 行"),
                series=series_out, anomaly_dates=[check["date"]], unit="行",
            ))

        # A. 全量覆盖单日表(仅保留最新 1 个 etl_date 批次)
        if len(ordered) == 1:
            if 1 <= lag <= 3:
                miss = [max_d + timedelta(days=k) for k in range(1, lag + 1)]
                ranges = compress_date_ranges(miss)
                alerts.append(_make_alert(
                    layer="ods", severity="P1", category="missing", sub_id="tail_overwrite",
                    object_code=tbl, object_name=cmt, domain=domain,
                    anomaly_days=len(miss), latest_dt=latest_str,
                    date_summary="、".join(ranges),
                    detail=f"全量覆盖表最新批次停留在 {latest_str}，缺失最近 {len(miss)} 天批次：{'、'.join(ranges)}",
                    series=series_out, anomaly_dates=[d.isoformat() for d in miss], unit="行",
                ))
            elif lag > 3:
                sev = "P1" if lag <= 14 else "P2"
                alerts.append(_make_alert(
                    layer="ods", severity=sev, category="stale", sub_id="overwrite_stale",
                    object_code=tbl, object_name=cmt, domain=domain,
                    anomaly_days=lag, latest_dt=latest_str,
                    date_summary=f"最新 {latest_str}（已停更 {lag} 天）",
                    detail=f"全量覆盖表最新批次停留在 {latest_str}，已连续 {lag} 天未更新（当前 {_fmt_num(ordered[0][1])} 行）",
                    series=series_out, anomaly_dates=[], unit="行",
                ))
            continue

        # B. 多日分区表: 1. 停更检测
        if len(ordered) >= 5 and lag > 3:
            sev = "P0" if lag >= 7 else "P1"
            alerts.append(_make_alert(
                layer="ods", severity=sev, category="stale",
                object_code=tbl, object_name=cmt, domain=domain,
                anomaly_days=lag, latest_dt=latest_str,
                date_summary=f"停更于 {latest_str}（滞后 {lag} 天）",
                detail=f"窗口内原本持续采集（共 {len(ordered)} 天），但 {latest_str} 之后已连续 {lag} 天未更新",
                series=series_out, anomaly_dates=[], unit="行",
            ))
        elif len(ordered) < 5 and lag > 7:
            sev = "P1" if lag <= 14 else "P2"
            alerts.append(_make_alert(
                layer="ods", severity=sev, category="stale",
                object_code=tbl, object_name=cmt, domain=domain,
                anomaly_days=lag, latest_dt=latest_str,
                date_summary=f"最新 {latest_str}（已停更 {lag} 天）",
                detail=f"贴源表最新批次停留在 {latest_str}，已连续 {lag} 天无新批次入库",
                series=series_out, anomaly_dates=[], unit="行",
            ))

        # B.2 日期缺失检测(覆盖中间断档 + 尾部 1~3 天缺日; 排除纯交易日/非日频增量表)
        span_start = max(min_d, win_start)
        check_end = eff_ref if (lag <= 3 and max_d <= eff_ref) else max_d
        span_days = (check_end - span_start).days + 1
        if span_days >= 14:
            in_span = [d for d in day_map if span_start <= d <= check_end]
            cov = len(in_span) / span_days
            wknd_tot = sum(1 for k in range(span_days) if (span_start + timedelta(days=k)).weekday() >= 5)
            wknd_have = sum(1 for d in in_span if d.weekday() >= 5)
            if cov >= 0.70 and (wknd_have / wknd_tot if wknd_tot else 0) >= 0.50:
                miss = [
                    span_start + timedelta(days=k)
                    for k in range(span_days)
                    if (span_start + timedelta(days=k)) not in day_map
                ]
                if miss:
                    ranges = compress_date_ranges(miss)
                    sev = "P0" if len(miss) >= 3 else "P1"
                    alerts.append(_make_alert(
                        layer="ods", severity=sev, category="missing",
                        object_code=tbl, object_name=cmt, domain=domain,
                        anomaly_days=len(miss), latest_dt=latest_str,
                        date_summary="、".join(ranges[:5]) + (" 等" if len(ranges) > 5 else ""),
                        detail=f"日频贴源表近 {window_days} 天缺失 {len(miss)} 天：{'、'.join(ranges[:6])}",
                        series=series_out, anomaly_dates=[d.isoformat() for d in miss], unit="行",
                    ))

        # B.3 行数暴涨/骤降异动检测
        n = len(ordered)
        if n >= 8:
            buf = 4 if n >= 20 else 2
            min_nbr = 6 if n >= 20 else 5
            hits: list[tuple[date, int, float, float]] = []
            for i, (d, cnt) in enumerate(ordered):
                if d < win_start:
                    continue
                nbr = [ordered[j][1] for j in range(max(0, i - 14), max(0, i - buf))] + [
                    ordered[j][1] for j in range(min(n, i + buf + 1), min(n, i + 15))
                ]
                if len(nbr) < min_nbr:
                    continue
                med = float(statistics.median(nbr))
                if med < 10:
                    continue
                rel_iqr = _iqr([float(x) for x in nbr]) / med
                ratio = cnt / med
                if rel_iqr <= 0.25 and (ratio >= 1.8 or (ratio <= 0.45 and d <= ref_date)):
                    hits.append((d, cnt, med, ratio))
            if hits:
                h_dates = [h[0] for h in hits]
                worst = max(hits, key=lambda h: max(h[3], 1.0 / max(h[3], 1e-6)))
                direction = "暴涨" if worst[3] >= 1.8 else "骤降"
                sev = "P0" if (worst[3] >= 2.5 or worst[3] <= 0.2) else "P1"
                ranges = compress_date_ranges(h_dates)
                alerts.append(_make_alert(
                    layer="ods", severity=sev, category="row_anomaly",
                    object_code=tbl, object_name=cmt, domain=domain,
                    anomaly_days=len(hits), latest_dt=latest_str,
                    date_summary="、".join(ranges[:5]),
                    detail=(
                        f"行数{direction}：峰值日 {worst[0].isoformat()} 为 {worst[1]:,} 行，"
                        f"同期基线约 {int(round(worst[2])):,} 行（{worst[3]:.2f}×）；涉及 {'、'.join(ranges[:4])}"
                    ),
                    series=series_out, anomaly_dates=[d.isoformat() for d in h_dates], unit="行",
                ))

    return _attach_delivery(alerts, {p["table"]: p for p in table_panels}, ref_date, now)


# --------------------------------------------------------------- DWS 检测(纯函数)
def detect_dws_alerts(
    metric_panels: dict[str, dict[str, Any]],
    ref_date: date,
    window_days: int = 60,
    now: Optional[datetime] = None,
) -> list[dict[str, Any]]:
    """根据 DWS 指标日级聚合面板识别数值异动、行数异动、缺失、停更与脏数据。纯函数,可单测。

    metric_panels[code] = {
      "name": str, "domain": str, "unit": str,
      "all_min_dt": str, "all_max_dt": str, "all_days": int,
      "dirty_dates": [(raw_dt, cnt, sval), ...],
      "multi_etl": [(dt, etls, cnt), ...],
      "records": [{"dt": str, "cnt": int, "sum": float|None, "nulls": int, "etls": int}, ...]
    }
    """
    alerts: list[dict[str, Any]] = []
    win_start = ref_date - timedelta(days=window_days)
    win_start_str = win_start.isoformat()

    for code, mp in sorted(metric_panels.items()):
        nm = mp.get("name") or code
        domain = mp.get("domain") or "指标"
        unit = mp.get("unit") or ""
        recs = mp.get("records") or []
        norm = [r for r in recs if "2018-01-01" <= str(r["dt"]) <= (ref_date + timedelta(days=1)).isoformat()]
        norm.sort(key=lambda r: r["dt"])

        # 用于前端波形展示的近期序列
        win_recs = [r for r in norm if r["dt"] >= win_start_str]
        display_recs = win_recs if len(win_recs) >= 5 else norm[-60:]
        series_out = [[r["dt"], r["sum"], r["cnt"]] for r in display_recs]

        latest_str = norm[-1]["dt"] if norm else str(mp.get("all_max_dt") or "")
        is_ratio = any(w in nm for w in ("同比", "环比", "率", "占比", "增长", "变动"))
        is_flow = any(w in nm for w in (
            "发生额", "存入", "支取", "放款", "还款", "新增", "结清",
            "开出", "开立", "注销", "手续费", "笔数", "人次", "单数", "保费",
            "利息收入", "支付利息", "计提利息", "应付利息",
        ))
        is_count_name = any(w in nm for w in ("家数", "户数", "笔数", "单数", "人次", "车辆数")) and not is_ratio
        is_intermittent_pos = any(w in nm for w in _INTERMITTENT_POS_KEYWORDS) and not is_ratio

        # 1. 脏日期 & 重复 etl_date 批次
        dirty = mp.get("dirty_dates") or []
        all_max_d = parse_ymd(mp.get("all_max_dt"))
        if dirty and all_max_d is not None and (ref_date - all_max_d).days > 365:
            # 已停用超 1 年的历史指标，2000~2017 年合法历史日期属于正常存档，仅保留 NULL/非法/早于 2000/未来脏日期
            dirty = [
                item for item in dirty
                if (pd := parse_ymd(item[0])) is None or pd < date(2000, 1, 1) or pd > ref_date + timedelta(days=1)
            ]
        multi_etl = mp.get("multi_etl") or []
        if dirty:
            desc = "、".join(f"{d}({c}行)" for d, c, _ in dirty[:4])
            alerts.append(_make_alert(
                layer="dws", severity="P0", category="dirty", sub_id="dirty_date",
                object_code=code, object_name=nm, domain=domain,
                anomaly_days=len(dirty), latest_dt=latest_str,
                date_summary=desc,
                detail=f"存在异常脏日期记录（早于2018/未来日期/NULL日期）：{desc}",
                series=series_out, anomaly_dates=[str(d) for d, _, _ in dirty], unit=unit,
                jump_range=_jump_window([], ref_date),
            ))
        if multi_etl:
            recent_me = [x for x in multi_etl if str(x[0]) >= win_start_str] or multi_etl[-5:]
            me_dts = [d for x in recent_me if (d := parse_ymd(x[0])) is not None]
            max_e = max(int(x[1]) for x in multi_etl)
            alerts.append(_make_alert(
                layer="dws", severity="P0", category="dirty", sub_id="multi_etl",
                object_code=code, object_name=nm, domain=domain,
                anomaly_days=len(multi_etl), latest_dt=latest_str,
                date_summary=f"共 {len(multi_etl)} 天含多批次（最高 {max_e} 份）",
                detail=f"同一 data_dt 下重复写入多个 etl_date（如 {recent_me[-1][0]} 有 {recent_me[-1][1]} 份批次/{recent_me[-1][2]} 行），汇总会被成倍放大",
                series=series_out, anomaly_dates=[str(x[0]) for x in recent_me], unit=unit,
                jump_range=_jump_window(me_dts, ref_date),
            ))

        if not norm:
            continue

        dts = [date.fromisoformat(r["dt"]) for r in norm]
        max_dt = dts[-1]
        min_dt = dts[0]
        gaps = [(dts[i] - dts[i - 1]).days for i in range(1, len(dts))]
        med_gap = statistics.median(gaps) if gaps else 0
        is_eom = (
            sum(1 for d in dts if (d + timedelta(days=1)).day == 1) / len(dts) >= 0.7
            if len(dts) >= 4 else False
        )
        if len(dts) >= 20 and med_gap == 1:
            cadence = "daily"
        elif is_eom or (25 <= med_gap <= 35 and len(dts) >= 4):
            cadence = "monthly"
        elif 80 <= med_gap <= 100 and len(dts) >= 3:
            cadence = "quarterly"
        else:
            cadence = "sparse"

        # 2. 停更滞后
        obj_ref = _effective_ref_date(code, ref_date, now, mp.get("date_col", ""))
        lag = (obj_ref - max_dt).days
        stale_lim = 3 if cadence == "daily" else (45 if cadence == "monthly" else (110 if cadence == "quarterly" else 60))
        if mp.get("metric_freq") == "月":
            closed = min(ref_date, (now or datetime.now()).date() - timedelta(days=1))
            if (closed + timedelta(days=1)).day != 1:
                closed = closed.replace(day=1) - timedelta(days=1)
            periods = (closed.year-max_dt.year)*12 + closed.month-max_dt.month
            if periods > 0:
                month_ends = [closed]
                for _ in range(min(periods, 120)-1):
                    month_ends.append(month_ends[-1].replace(day=1)-timedelta(days=1))
                dates = [d.isoformat() for d in reversed(month_ends)]
                a = _make_alert(layer="dws", severity="P2", category="stale", object_code=code, object_name=nm,
                                domain=domain, anomaly_days=periods, latest_dt=latest_str, unit=unit, series=series_out,
                                date_summary=f"最近报告期 {latest_str[:7]}，其后 {periods} 个已结束月份无记录",
                                detail=f"最近有数为 {latest_str[:7]} 月报。截至 {closed}，其后已有 {periods} 个完整报告月无记录。",
                                anomaly_dates=dates, jump_range=(month_ends[-1].replace(day=1).isoformat(), closed.isoformat()))
                a.update(category_label="报告期缺数", period_unit="月")
                alerts.append(a)
        elif lag > stale_lim:
            sev = "P1" if lag <= 45 else "P2"
            alerts.append(_make_alert(
                layer="dws", severity=sev, category="stale",
                object_code=code, object_name=nm, domain=domain,
                anomaly_days=lag, latest_dt=latest_str,
                date_summary=f"最新 {latest_str}（已停更 {lag} 天）",
                detail=f"该指标最新数据停留在 {latest_str}，较基准日 {obj_ref.isoformat()} 已滞后 {lag} 天",
                series=series_out, anomaly_dates=[], unit=unit,
                jump_range=((max_dt - timedelta(days=30)).isoformat(), latest_str),
            ))

        # 3. 窗口内日期缺失(仅针对日历日连续指标:窗口内覆盖率 >= 75% 且含周末)
        span_start = max(min_dt, win_start)
        span_days = (max_dt - span_start).days + 1
        if span_days >= 14 and mp.get("metric_freq") != "月":
            in_span = [d for d in dts if span_start <= d <= max_dt]
            cov = len(in_span) / span_days
            wknd_tot = sum(1 for k in range(span_days) if (span_start + timedelta(days=k)).weekday() >= 5)
            wknd_have = sum(1 for d in in_span if d.weekday() >= 5)
            if cov >= 0.75 and (wknd_have / wknd_tot if wknd_tot else 0) >= 0.50:
                dset = set(in_span)
                miss = [
                    span_start + timedelta(days=k)
                    for k in range(span_days)
                    if (span_start + timedelta(days=k)) not in dset
                ]
                if miss and is_flow:
                    # 发生额/凭证事件类指标在无业务发生日合法产出 0 行；
                    # 仅在连续缺失 >= 3 天或窗口内累计缺失 >= 5 天时预警，避免零业务日误报
                    max_consec = 1
                    cur_consec = 1
                    for idx in range(1, len(miss)):
                        if (miss[idx] - miss[idx - 1]).days == 1:
                            cur_consec += 1
                            if cur_consec > max_consec:
                                max_consec = cur_consec
                        else:
                            cur_consec = 1
                    if len(miss) < 5 and max_consec < 3:
                        miss = []
                if miss:
                    ranges = compress_date_ranges(miss)
                    sev = "P0" if len(miss) >= 5 else "P1"
                    alerts.append(_make_alert(
                        layer="dws", severity=sev, category="missing",
                        object_code=code, object_name=nm, domain=domain,
                        anomaly_days=len(miss), latest_dt=latest_str,
                        date_summary="、".join(ranges[:5]) + (" 等" if len(ranges) > 5 else ""),
                        detail=f"近 {window_days} 天应连续更新但缺失 {len(miss)} 天：{'、'.join(ranges[:6])}",
                        series=series_out, anomaly_dates=[d.isoformat() for d in miss], unit=unit,
                        jump_range=_jump_window(miss, ref_date),
                    ))

        # 4. 整日 100% NULL(非比率指标在窗口内出现整天全空)
        if not is_ratio:
            null_days = [date.fromisoformat(r["dt"]) for r in win_recs if r["cnt"] > 0 and r["nulls"] == r["cnt"]]
            if null_days:
                ranges = compress_date_ranges(null_days)
                alerts.append(_make_alert(
                    layer="dws", severity="P0" if len(null_days) >= 3 else "P1", category="dirty", sub_id="all_null",
                    object_code=code, object_name=nm, domain=domain,
                    anomaly_days=len(null_days), latest_dt=latest_str,
                    date_summary="、".join(ranges[:5]),
                    detail=f"非比率指标在窗口内有 {len(null_days)} 天整日指标值全为 NULL：{'、'.join(ranges[:5])}",
                    series=series_out, anomaly_dates=[d.isoformat() for d in null_days], unit=unit,
                    jump_range=_jump_window(null_days, ref_date),
                ))

        # 5. 语义量级错误(名为「家数/户数/笔数」却出现万亿/十亿级或小数金额)
        if is_count_name and win_recs:
            absurd = [r for r in win_recs if r["sum"] is not None and abs(r["sum"]) >= 1e9]
            if absurd:
                adates = [date.fromisoformat(r["dt"]) for r in absurd]
                mx = max(absurd, key=lambda r: abs(r["sum"]))
                alerts.append(_make_alert(
                    layer="dws", severity="P0", category="val_anomaly", sub_id="magnitude",
                    object_code=code, object_name=nm, domain=domain,
                    anomaly_days=len(absurd), latest_dt=latest_str,
                    date_summary=f"窗口内持续异常（{len(absurd)} 天）",
                    detail=f"名称为计数类指标但数值高达 {_fmt_num(mx['sum'])}（{mx['dt']}，仅 {mx['cnt']} 行），疑似金额字段错配或错误累加",
                    series=series_out, anomaly_dates=[r["dt"] for r in absurd[-30:]], unit=unit,
                    jump_range=_jump_window(adates[-10:], ref_date),
                ))

        # 6. 数值趋势异动(窗口内局部滚动中位数 + 阶跃/归零检测)
        if len(norm) >= 15:
            val_hits: list[tuple[date, float, float, float]] = []
            row_hits: list[tuple[date, int, float, float]] = []
            n = len(norm)
            for i, r in enumerate(norm):
                if r["dt"] < win_start_str:
                    continue
                d = date.fromisoformat(r["dt"])
                nbr_idx = list(range(max(0, i - 14), max(0, i - 4))) + list(
                    range(min(n, i + 5), min(n, i + 15))
                )
                if len(nbr_idx) < 6:
                    continue

                # 6a. 行数异动
                nc = [norm[j]["cnt"] for j in nbr_idx]
                med_c = float(statistics.median(nc))
                if med_c >= 10:
                    c_rel_iqr = _iqr([float(x) for x in nc]) / med_c
                    if c_rel_iqr <= 0.15:
                        rc = r["cnt"] / med_c
                        if rc >= 1.8 or rc <= 0.45:
                            row_hits.append((d, r["cnt"], med_c, rc))

                # 6b. 数值异动
                if r["sum"] is None:
                    continue
                nv = [norm[j]["sum"] for j in nbr_idx if norm[j]["sum"] is not None]
                if len(nv) < 6:
                    continue
                med_v = float(statistics.median(nv))
                if abs(med_v) < 1e-6:
                    continue
                v_rel_iqr = _iqr(nv) / abs(med_v)
                rv = r["sum"] / med_v

                if not is_ratio and not is_flow:
                    if v_rel_iqr < 0.15 and (rv >= 1.5 or rv <= 0.5 or (med_v > 0 and r["sum"] < 0)):
                        if is_intermittent_pos and _is_sustained_zero(norm, i):
                            continue
                        val_hits.append((d, r["sum"], med_v, rv))
                elif not is_ratio:
                    if v_rel_iqr < 0.25 and (rv >= 10.0 or (med_v > 0 and r["sum"] < 0)):
                        val_hits.append((d, r["sum"], med_v, rv))
                else:
                    # 比率类仅抓「长期稳态非零突然归零」(如存贷款比例 41.87% -> 0.0)
                    if "比例" in nm or "比率" in nm:
                        if v_rel_iqr < 0.15 and abs(med_v) >= 1.0 and abs(r["sum"]) < 1e-6:
                            val_hits.append((d, r["sum"], med_v, 0.0))

            # 补充阶跃突变检测(如某天起断崖暴跌 10 倍或跳升 10 倍并持续，窗口中位数双侧会偏斜)
            if not is_ratio and not is_flow and not val_hits and len(win_recs) >= 6:
                for i in range(1, len(win_recs)):
                    a, b = win_recs[i - 1], win_recs[i]
                    if a["sum"] is None or b["sum"] is None or abs(a["sum"]) < 1e-6:
                        continue
                    ratio = b["sum"] / a["sum"]
                    if ratio >= 4.0 or (0 <= ratio <= 0.25):
                        # 验证跳变前3日相对平稳,排除随机噪声
                        pre = [win_recs[k]["sum"] for k in range(max(0, i - 4), i) if win_recs[k]["sum"] is not None]
                        med_pre = float(statistics.median(pre)) if pre else 0.0
                        if len(pre) >= 3 and abs(med_pre) > 1e-6 and (_iqr(pre) / abs(med_pre) < 0.15):
                            if is_intermittent_pos and _is_sustained_zero(win_recs, i):
                                continue
                            val_hits.append((date.fromisoformat(b["dt"]), b["sum"], a["sum"], ratio))

            if val_hits:
                h_dates = [h[0] for h in val_hits]
                worst = max(val_hits, key=lambda h: max(abs(h[3]), 1.0 / max(abs(h[3]), 1e-6)))
                if worst[3] == 0.0:
                    kind_txt = "异常归零"
                elif worst[3] >= 1.5:
                    kind_txt = f"异常飙升({worst[3]:.2f}×)"
                else:
                    kind_txt = f"异常骤降({worst[3]:.2f}×)"
                sev = "P0" if (worst[3] == 0.0 or worst[3] >= 2.0 or worst[3] <= 0.35) else "P1"
                ranges = compress_date_ranges(h_dates)
                alerts.append(_make_alert(
                    layer="dws", severity=sev, category="val_anomaly",
                    object_code=code, object_name=nm, domain=domain,
                    anomaly_days=len(val_hits), latest_dt=latest_str,
                    date_summary="、".join(ranges[:5]),
                    detail=(
                        f"数值{kind_txt}：{worst[0].isoformat()} 为 {_fmt_num(worst[1])}，"
                        f"同期基线约 {_fmt_num(worst[2])}；涉及 {'、'.join(ranges[:4])}"
                    ),
                    series=series_out, anomaly_dates=[d.isoformat() for d in h_dates], unit=unit,
                    jump_range=_jump_window(h_dates, ref_date),
                ))

            if row_hits:
                h_dates = [h[0] for h in row_hits]
                worst = max(row_hits, key=lambda h: max(h[3], 1.0 / max(h[3], 1e-6)))
                direction = "突增" if worst[3] >= 1.8 else "骤降"
                sev = "P0" if (worst[3] <= 0.15 or worst[3] >= 4.0) else "P1"
                ranges = compress_date_ranges(h_dates)
                alerts.append(_make_alert(
                    layer="dws", severity=sev, category="row_anomaly",
                    object_code=code, object_name=nm, domain=domain,
                    anomaly_days=len(row_hits), latest_dt=latest_str,
                    date_summary="、".join(ranges[:5]),
                    detail=(
                        f"记录行数{direction}：{worst[0].isoformat()} 为 {worst[1]:,} 行，"
                        f"基线约 {int(round(worst[2])):,} 行（{worst[3]:.2f}×）；涉及 {'、'.join(ranges[:4])}"
                    ),
                    series=series_out, anomaly_dates=[d.isoformat() for d in h_dates], unit=unit,
                    jump_range=_jump_window(h_dates, ref_date),
                ))

    return _attach_delivery(alerts, metric_panels, ref_date, now)


# --------------------------------------------------------------- 数据库只读采集层
def _collect_dws_panels(ref_date: date, window_days: int) -> tuple[dict[str, dict[str, Any]], int]:
    """高效采集 DWS 指标聚合面板(仅扫近窗口+缓冲 20 天;另单条 SQL 抓全历史停更/脏日期/多批次)。"""
    fetch_start = (ref_date - timedelta(days=window_days + 25)).isoformat()

    # 1. 元信息(去重)
    info_map: dict[str, dict[str, str]] = {}
    try:
        for mc, l1, l2, unit, freq in db.fetch_all(
            "SELECT metric_code, MAX(lvl1_type), MAX(lvl2_type), MAX(metric_unit), MAX(metric_freq) "
            "FROM dws.dws_metric_info WHERE COALESCE(is_del, '') != '1' GROUP BY metric_code"
        ):
            info_map[str(mc)] = {
                "domain": str(l1 or ""),
                "unit": str(unit or ""),
                "metric_freq": str(freq or ""),
            }
    except Exception:
        pass

    # 2. 全表指标边界(识别全部 181 指标含停更指标)
    bounds = db.fetch_all(
        "SELECT metric_code, MAX(metric_name), COUNT(DISTINCT data_dt), MIN(data_dt), MAX(data_dt) "
        "FROM dws.dws_metric_val GROUP BY metric_code"
    )
    panels: dict[str, dict[str, Any]] = {}
    for mc, nm, ndays, mn, mx in bounds:
        code = str(mc)
        meta = info_map.get(code, {})
        domain = meta.get("domain") or ("司库" if code.startswith("ST-") else "财司")
        panels[code] = {
            "name": str(nm or code),
            "domain": domain,
            "unit": meta.get("unit", ""),
            "metric_freq": meta.get("metric_freq", ""), "date_col": "DATA_DT",
            "all_days": int(ndays or 0),
            "all_min_dt": str(db.norm_cell(mn) or ""),
            "all_max_dt": str(db.norm_cell(mx) or ""),
            "dirty_dates": [],
            "multi_etl": [],
            "records": [],
        }

    # 3. 窗口日级聚合 + 脏日期(全历史脏日期很少,一并查出)
    hi_cut = (ref_date + timedelta(days=1)).isoformat()
    daily_rows = db.fetch_all(
        "SELECT metric_code, MAX(metric_name), data_dt, COUNT(*), SUM(val), "
        "SUM(CASE WHEN val IS NULL THEN 1 ELSE 0 END), COUNT(DISTINCT etl_date) "
        "FROM dws.dws_metric_val "
        "WHERE data_dt >= ? OR data_dt IS NULL OR data_dt < '2018-01-01' OR data_dt > ? "
        "GROUP BY metric_code, data_dt ORDER BY metric_code, data_dt",
        (fetch_start, hi_cut),
    )
    for mc, nm, dt, cnt, sval, ncnt, ecnt in daily_rows:
        code = str(mc)
        p = panels.get(code)
        if not p:
            continue
        if nm and p["name"] == code:
            p["name"] = str(nm)
        dt_s = str(db.norm_cell(dt)) if dt is not None else "NULL"
        c_int = int(cnt or 0)
        s_flt = float(sval) if sval is not None else None
        e_int = int(ecnt or 0)
        if dt is None or dt_s < "2018-01-01" or dt_s > hi_cut:
            p["dirty_dates"].append((dt_s, c_int, s_flt))
            continue
        if e_int > 1:
            p["multi_etl"].append((dt_s, e_int, c_int))
        p["records"].append({
            "dt": dt_s,
            "cnt": c_int,
            "sum": s_flt,
            "nulls": int(ncnt or 0),
            "etls": e_int,
        })

    # 4. 对停更在窗口之前的指标,补查其最近 30 天内数据以判定 cadence 及画趋势
    stale_codes = [c for c, p in panels.items() if not p["records"] and p["all_max_dt"]]
    if stale_codes:
        ph = ", ".join("?" * len(stale_codes))
        srows = db.fetch_all(
            f"SELECT metric_code, data_dt, COUNT(*), SUM(val), "
            f"SUM(CASE WHEN val IS NULL THEN 1 ELSE 0 END), COUNT(DISTINCT etl_date) "
            f"FROM dws.dws_metric_val WHERE metric_code IN ({ph}) "
            f"GROUP BY metric_code, data_dt ORDER BY metric_code, data_dt",
            stale_codes,
        )
        for mc, dt, cnt, sval, ncnt, ecnt in srows:
            code = str(mc)
            p = panels.get(code)
            if not p or dt is None:
                continue
            dt_s = str(db.norm_cell(dt))
            if dt_s < "2018-01-01" or dt_s > hi_cut:
                continue
            if int(ecnt or 0) > 1:
                p["multi_etl"].append((dt_s, int(ecnt), int(cnt or 0)))
            p["records"].append({
                "dt": dt_s,
                "cnt": int(cnt or 0),
                "sum": float(sval) if sval is not None else None,
                "nulls": int(ncnt or 0),
                "etls": int(ecnt or 0),
            })

    return panels, len(panels)


def _collect_dwd_panels(ref_date: date, window_days: int) -> tuple[list[dict[str, Any]], int]:
    """拆表查 information_schema + 6 线程并发统计全部活跃 DWD 表最近 N 天行数。"""
    tbls = db.fetch_all(
        "SELECT table_name, table_comment FROM information_schema.tables "
        "WHERE table_schema = 'dwd' AND table_type = 'BASE TABLE' ORDER BY table_name"
    )
    cols = db.fetch_all(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = 'dwd' AND UPPER(column_name) IN ('ETL_DATE', 'DATA_DT')"
    )
    col_map: dict[str, str] = {}
    for tn, cn in cols:
        tns, cns = str(tn), str(cn)
        if cns.upper() == "ETL_DATE" or tns not in col_map:
            col_map[tns] = cns

    targets: list[tuple[str, str, str]] = []
    for tn, cmt in tbls:
        tns = str(tn)
        low = tns.lower()
        if (tns not in col_map or any(tok in low for tok in _SKIP_DWD_TOKENS)
                or low in _DWD_KNOWN_EMPTY_TABLES):
            continue
        targets.append((tns, str(cmt or ""), col_map[tns]))

    fetch_start = ref_date - timedelta(days=window_days + 20)
    cut_ymd = fetch_start.strftime("%Y%m%d")
    cut_iso = fetch_start.isoformat()

    def _scan_table(item: tuple[str, str, str]) -> dict[str, Any]:
        tn, cmt, col = item
        cutoff = cut_ymd if col.upper() == "ETL_DATE" else cut_iso
        try:
            rows = db.fetch_all(
                f"SELECT `{col}`, COUNT(*) FROM dwd.`{tn}` "
                f"WHERE `{col}` >= ? GROUP BY `{col}` ORDER BY `{col}`",
                (cutoff,),
            )
            if not rows and col.upper() == "ETL_DATE":
                rows = db.fetch_all(
                    f"SELECT `{col}`, COUNT(*) FROM dwd.`{tn}` "
                    f"WHERE `{col}` >= ? GROUP BY `{col}` ORDER BY `{col}`",
                    (cut_iso,),
                )
            if rows:
                return {
                    "table": tn, "comment": cmt, "date_col": col,
                    "series": [(str(db.norm_cell(a)), int(b or 0)) for a, b in rows],
                    "hist_max_dt": None, "hist_rows": sum(int(b or 0) for _, b in rows),
                }
            # 窗口内无数据时查全表最大日期与总行数(区分停更与空表壳)
            mx = db.fetch_all(f"SELECT MAX(`{col}`), COUNT(*) FROM dwd.`{tn}`")[0]
            return {
                "table": tn, "comment": cmt, "date_col": col,
                "series": [],
                "hist_max_dt": str(db.norm_cell(mx[0]) or ""),
                "hist_rows": int(mx[1] or 0),
            }
        except Exception as exc:
            logger.warning("DWD 表扫描跳过 dwd.%s: %s", tn, exc)
            return {"table": tn, "scan_error": f"dwd.{tn} 批次统计失败，请重新扫描"}

    q: queue.Queue[tuple[int, tuple[str, str, str]]] = queue.Queue()
    for idx, item in enumerate(targets):
        q.put((idx, item))
    panels: list[dict[str, Any]] = [{} for _ in targets]

    def _worker() -> None:
        try:
            while True:
                try:
                    idx, item = q.get_nowait()
                except queue.Empty:
                    break
                try:
                    panels[idx] = _scan_table(item)
                finally:
                    q.task_done()
        finally:
            db.close_thread_connection()

    workers = [threading.Thread(target=_worker, daemon=True) for _ in range(min(6, max(1, len(targets))))]
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    return panels, len(targets)


def _load_ods_gov_meta() -> dict[str, dict[str, str]]:
    """从本地治理库补充 ODS 表的中文名与来源系统(只读,失败时优雅回退)。"""
    out: dict[str, dict[str, str]] = {}
    try:
        rows = gov_store.query_all(
            "SELECT table_name, custom_cn, db_comment, source_sys "
            "FROM meta_tables WHERE LOWER(schema_name) = 'ods'"
        )
        for r in rows:
            tn = str(r.get("table_name") or "").lower()
            if not tn:
                continue
            cn = str(r.get("custom_cn") or r.get("db_comment") or "").strip()
            src = str(r.get("source_sys") or "").strip()
            out[tn] = {"cn": cn, "source_sys": src}
    except Exception:
        pass
    return out


def _check_ods_batch_key(panel: dict[str, Any]) -> None:
    """用同一日期的行数校验两次读取，避免装载中的统计差异被报成重复。"""
    tn, col = panel["table"], panel["date_col"]
    key = _ODS_BATCH_KEYS.get(tn.lower())
    if not key or col.upper() != "ETL_DATE":
        return
    raw, expected = panel["series"][-1]
    batch = parse_ymd(raw)
    if batch is None:
        return
    try:
        counts = db.fetch_all(
            f"SELECT COUNT(*), COUNT(`{key}`), COUNT(DISTINCT `{key}`) "
            f"FROM ods.`{tn}` WHERE `{col}` = ?", (raw,),
        )[0]
        total, non_null, unique = map(int, counts)
        if total != expected or not 0 <= unique <= non_null <= total:
            raise ValueError("批次行数变化或键统计无效")
        panel["batch_key"] = {
            "column": key, "date": batch.isoformat(),
            "duplicates": non_null - unique, "nulls": total - non_null,
        }
    except Exception:
        logger.exception("ODS 批次键检核失败 ods.%s", tn)
        panel["scan_error"] = f"ods.{tn} {raw} 批次键检核失败，请重新扫描"


def _collect_ods_panels(ref_date: date, window_days: int) -> tuple[list[dict[str, Any]], int]:
    """拆表查 information_schema + 10 线程并发统计全部活跃 ODS 贴源表最近 N 天批次行数。"""
    tbls = db.fetch_all(
        "SELECT table_name, table_comment FROM information_schema.tables "
        "WHERE table_schema = 'ods' AND table_type = 'BASE TABLE' ORDER BY table_name"
    )
    cols = db.fetch_all(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = 'ods' AND UPPER(column_name) IN ('ETL_DATE', 'DATA_DT', 'ETL_DT', 'DATA_DATE', 'TRADE_DATE')"
    )
    col_map: dict[str, str] = {}
    for tn, cn in cols:
        tns, cns = str(tn), str(cn)
        cu = cns.upper()
        is_biz_tbl = tns.lower().startswith(_ODS_BIZ_DATE_PREFIXES)
        if not is_biz_tbl and cu in ("DATA_DATE", "TRADE_DATE"):
            continue
        cur = col_map.get(tns)
        if is_biz_tbl:
            if cu in ("DATA_DATE", "TRADE_DATE"):
                col_map[tns] = cns
            elif cur is None or (cur.upper() not in ("DATA_DATE", "TRADE_DATE") and cu == "ETL_DATE"):
                col_map[tns] = cns
        else:
            if cu == "ETL_DATE" or cur is None:
                col_map[tns] = cns

    gov_meta = _load_ods_gov_meta()
    targets: list[tuple[str, str, str, str]] = []
    for tn, cmt in tbls:
        tns = str(tn)
        low = tns.lower()
        if (tns not in col_map or _skip_ods_table(tns)
                or low in _ODS_ONE_OFF_TABLES or low in _ODS_KNOWN_EMPTY_TABLES):
            continue
        meta = gov_meta.get(low) or {}
        clean_cmt = str(cmt or "").strip() or meta.get("cn", "")
        src_sys = _ods_source_sys(tns, meta.get("source_sys", ""))
        targets.append((tns, clean_cmt, col_map[tns], src_sys))

    fetch_start = ref_date - timedelta(days=window_days + 20)
    cut_ymd = fetch_start.strftime("%Y%m%d")
    cut_iso = fetch_start.isoformat()

    def _scan_table(item: tuple[str, str, str, str]) -> dict[str, Any]:
        tn, cmt, col, src_sys = item
        cutoff = cut_ymd if col.upper() in ("ETL_DATE", "ETL_DT") else cut_iso
        try:
            rows = db.fetch_all(
                f"SELECT `{col}`, COUNT(*) FROM ods.`{tn}` "
                f"WHERE `{col}` >= ? GROUP BY `{col}` ORDER BY `{col}`",
                (cutoff,),
            )
            if rows:
                series = [(str(db.norm_cell(a)), _safe_int(b)) for a, b in rows]
                panel = {
                    "table": tn, "comment": cmt, "domain": src_sys, "date_col": col,
                    "series": series,
                    "hist_max_dt": None, "hist_rows": sum(c for _, c in series),
                }
                _check_ods_batch_key(panel)
                return panel
            mx = db.fetch_all(f"SELECT MAX(`{col}`), COUNT(*) FROM ods.`{tn}`")[0]
            return {
                "table": tn, "comment": cmt, "domain": src_sys, "date_col": col,
                "series": [],
                "hist_max_dt": str(db.norm_cell(mx[0]) or ""),
                "hist_rows": _safe_int(mx[1]),
            }
        except Exception as exc:
            logger.warning("ODS 表扫描失败 ods.%s: %s", tn, exc)
            return {"table": tn, "scan_error": f"ods.{tn} 批次统计失败，请重新扫描"}

    q: queue.Queue[tuple[int, tuple[str, str, str, str]]] = queue.Queue()
    for idx, item in enumerate(targets):
        q.put((idx, item))
    panels: list[dict[str, Any]] = [{} for _ in targets]

    def _worker() -> None:
        try:
            while True:
                try:
                    idx, item = q.get_nowait()
                except queue.Empty:
                    break
                try:
                    panels[idx] = _scan_table(item)
                finally:
                    q.task_done()
        finally:
            db.close_thread_connection()

    workers = [threading.Thread(target=_worker, daemon=True) for _ in range(min(10, max(1, len(targets))))]
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    return panels, len(targets)


# --------------------------------------------------------------- 缓存、定时调度与对外入口
_lock = threading.Lock()
_cache: dict[int, tuple[float, dict[str, Any]]] = {}
_inflight: dict[int, threading.Event] = {}
_DEFAULT_WINDOW = 60
_SCHEDULED_TTL = 26 * 3600.0  # 启用每日定时检核后默认窗口保活 26 小时,避免白天访客触发冷扫
_ADHOC_TTL = 6 * 3600.0       # 非默认窗口(30/90/365天)缓存 6 小时,并在每日定时检核后自动清空
_FALLBACK_TTL = 1800.0        # 未启用定时检核时回退为 30 分钟
_sched_lock = threading.Lock()
_sched_thread: Optional[threading.Thread] = None
_sched_stop = threading.Event()


def parse_schedule(spec: str) -> list[tuple[int, int]]:
    """解析 '10:00' 或 '10:00,16:30' 为有序 (hour, minute) 列表;'off'/'none' 返回空列表。"""
    raw = (spec or "").strip()
    if not raw or raw.lower() in ("off", "none", "false", "0"):
        return []
    slots: set[tuple[int, int]] = set()
    for part in raw.split(","):
        p = part.strip()
        if not p or ":" not in p:
            continue
        hh_s, mm_s = p.split(":", 1)
        try:
            hh, mm = int(hh_s), int(mm_s)
        except ValueError:
            continue
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            slots.add((hh, mm))
    return sorted(slots)


def next_scheduled_run(now: datetime, times: list[tuple[int, int]]) -> Optional[datetime]:
    """计算严格晚于 now 的下一次定时检核时间。"""
    if not times:
        return None
    for hh, mm in times:
        cand = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if cand > now:
            return cand
    hh, mm = times[0]
    tomorrow = now + timedelta(days=1)
    return tomorrow.replace(hour=hh, minute=mm, second=0, microsecond=0)


def schedule_info(now: Optional[datetime] = None) -> dict[str, Any]:
    """返回当前生效的定时检核配置与下一次计划执行时间。"""
    spec = app_config.alert_schedule()
    times = parse_schedule(spec)
    if not times:
        return {"schedule": "off", "schedule_label": "手动触发", "next_run_at": ""}
    cur = now or datetime.now()
    nxt = next_scheduled_run(cur, times)
    fmt_slots = " / ".join(f"{h:02d}:{m:02d}" for h, m in times)
    return {
        "schedule": ",".join(f"{h:02d}:{m:02d}" for h, m in times),
        "schedule_label": f"每天 {fmt_slots}",
        "next_run_at": nxt.strftime("%Y-%m-%d %H:%M:%S") if nxt else "",
    }


def clear_cache() -> None:
    with _lock:
        _cache.clear()


def _detect_ref_date() -> date:
    """以 dws.dws_metric_val 中合理的最新日期为基准日(忽略未来脏日期)。"""
    today = date.today()
    try:
        r = db.fetch_all(
            "SELECT MAX(data_dt) FROM dws.dws_metric_val WHERE data_dt <= ?",
            (today.isoformat(),),
        )
        if r and r[0][0]:
            d = parse_ymd(r[0][0])
            if d:
                return d
    except Exception:
        pass
    return today - timedelta(days=1)


# 不同来源的业务日期与入仓批次可以相差数月。字段来自生产表结构，值随扫描读取。
_SOURCE_DATE_PROFILES = {
    "ods_jqr_metric_val": ("ods", "DATA_DT", "", "报告期与入仓日", "报告期", "按久其报表发布批次核查，业务交付时刻尚无登记。"),
    "ods_mkt_market_rates": ("ods", "DATA_DATE", "RATE_TYPE", "分品种行情日期", "行情日", "按品种核对报价日历与入仓批次，统一交付时刻尚无登记。"),
    "dwd_trd_tms_vat_invc": ("dwd", "BILLINGTIME", "", "开票日与入仓日", "开票日", "按发票发生情况核对采集。当前登记中未定位到唯一的启用写入作业，交付时刻待来源方确认。"),
}


def _read_source_dates(panels):
    errors = []
    for panel in panels:
        table = panel["table"].lower()
        if table not in _SOURCE_DATE_PROFILES:
            continue
        schema, business, group, label, date_label, usage = _SOURCE_DATE_PROFILES[table]
        group_col = f"`{group}`, " if group else ""
        by = f" GROUP BY `{group}` ORDER BY `{group}`" if group else ""
        try:
            rows = db.fetch_all(f"SELECT {group_col}MAX(`{business}`),MAX(ETL_DATE) FROM {schema}.`{table}`{by}")
        except Exception:
            errors.append(f"{schema}.{table} 的业务日期与入仓日期未取到，请重新扫描")
            continue
        evidence = []
        for row in rows:
            prefix = f"{row[0]} " if group else ""
            biz, etl = parse_ymd(row[-2]), parse_ymd(row[-1])
            evidence.append(f"{prefix}最新{date_label} {biz or '未取得'}、最新入仓日 {etl or '未取得'}")
        panel.update(source_label=label, source_basis="；".join(evidence or ["未查到来源记录"])+"。"+usage)
    return errors


def _run_scan(window_days: int, now: Optional[datetime] = None) -> dict[str, Any]:
    t0 = time.time()
    ref_date = _detect_ref_date()

    now = now or datetime.now()
    table_ref = now.date() - timedelta(days=1)
    if db.current_backend() != "gbase" and ref_date and ref_date < table_ref:
        table_ref = ref_date
    evidence_notice = _refresh_delivery_register(now.date())

    # DWS、DWD、ODS 三层并行扫描
    dws_res: dict[str, Any] = {}
    dwd_res: dict[str, Any] = {}
    ods_res: dict[str, Any] = {}

    def _do_dws():
        try:
            panels, cnt = _collect_dws_panels(ref_date, window_days)
            dws_res["alerts"] = detect_dws_alerts(panels, ref_date, window_days, now)
            dws_res["checked"] = cnt
        except Exception as e:
            logger.exception("DWS 质量扫描失败")
            dws_res["error"] = str(e)
            dws_res["alerts"] = []
            dws_res["checked"] = 0
        finally:
            db.close_thread_connection()

    def _do_dwd():
        try:
            panels, _ = _collect_dwd_panels(table_ref, window_days)
            ready = [p for p in panels if "series" in p]
            errors = _read_source_dates(ready)
            dwd_res["alerts"] = detect_dwd_alerts(ready, table_ref, window_days, now)
            dwd_res["errors"] = errors + [p["scan_error"] for p in panels if p.get("scan_error")]
            dwd_res["checked"] = len(ready)
        except Exception as e:
            logger.exception("DWD 质量扫描失败")
            dwd_res["error"] = str(e)
            dwd_res["alerts"] = []
            dwd_res["checked"] = 0
        finally:
            db.close_thread_connection()

    def _do_ods():
        try:
            panels, _ = _collect_ods_panels(table_ref, window_days)
            ready = [p for p in panels if "series" in p]
            errors = _read_source_dates(ready)
            ods_res["alerts"] = detect_ods_alerts(ready, table_ref, window_days, now)
            ods_res["errors"] = errors + [p["scan_error"] for p in panels if p.get("scan_error")]
            ods_res["checked"] = len(ready)
        except Exception as e:
            logger.exception("ODS 质量扫描失败")
            ods_res["error"] = str(e)
            ods_res["alerts"] = []
            ods_res["checked"] = 0
        finally:
            db.close_thread_connection()

    th1 = threading.Thread(target=_do_dws)
    th2 = threading.Thread(target=_do_dwd)
    th3 = threading.Thread(target=_do_ods)
    th1.start(); th2.start(); th3.start()
    th1.join(); th2.join(); th3.join()

    all_alerts = (
        list(dws_res.get("alerts") or [])
        + list(dwd_res.get("alerts") or [])
        + list(ods_res.get("alerts") or [])
    )
    all_alerts.sort(key=lambda a: (
        SEVERITY_RANK.get(a["severity"], 9),
        LAYER_RANK.get(a["layer"], 9),
        -a["anomaly_days"],
        a["object_code"],
    ))

    summary = {
        "total": len(all_alerts),
        "p0": sum(1 for a in all_alerts if a["severity"] == "P0"),
        "p1": sum(1 for a in all_alerts if a["severity"] == "P1"),
        "p2": sum(1 for a in all_alerts if a["severity"] == "P2"),
        "dws_alerts": sum(1 for a in all_alerts if a["layer"] == "dws"),
        "dwd_alerts": sum(1 for a in all_alerts if a["layer"] == "dwd"),
        "ods_alerts": sum(1 for a in all_alerts if a["layer"] == "ods"),
        "dws_checked": int(dws_res.get("checked") or 0),
        "dwd_checked": int(dwd_res.get("checked") or 0),
        "ods_checked": int(ods_res.get("checked") or 0),
    }
    return {
        "ref_date": ref_date.isoformat(),
        "window_days": window_days,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "scan_ms": int((time.time() - t0) * 1000),
        "table_ref": table_ref.isoformat(), "delivery_notice": evidence_notice,
        "summary": summary,
        "alerts": all_alerts,
        "errors": [e for e in (dws_res.get("error"), dwd_res.get("error"), ods_res.get("error")) if e]
                  + ods_res.get("errors", []) + dwd_res.get("errors", []),
    }


def _ttl_for(window_days: int) -> float:
    has_sched = bool(parse_schedule(app_config.alert_schedule()))
    if not has_sched:
        return _FALLBACK_TTL
    return _SCHEDULED_TTL if window_days == _DEFAULT_WINDOW else _ADHOC_TTL


def get_alerts(days: int = 60, layer: str = "all", refresh: bool = False) -> dict[str, Any]:
    """获取指定时间窗口的 DWD+DWS 预警结果(带单飞去重、热替换缓存与定时检核信息)。"""
    window_days = days if days in (30, 60, 90, 365) else _DEFAULT_WINDOW
    ttl = _ttl_for(window_days)
    now = time.time()
    if not refresh:
        with _lock:
            hit = _cache.get(window_days)
            if hit and (now - hit[0]) < ttl:
                return _decorate(hit[1], layer)

    with _lock:
        ev = _inflight.get(window_days)
        if ev is None:
            ev = _inflight[window_days] = threading.Event()
            runner = True
        else:
            runner = False

    if not runner:
        ev.wait(timeout=120)
        with _lock:
            hit = _cache.get(window_days)
            if hit:
                return _decorate(hit[1], layer)

    try:
        res = _run_scan(window_days)
        with _lock:
            _cache[window_days] = (time.time(), res)
        return _decorate(res, layer)
    finally:
        if runner:
            ev.set()
            with _lock:
                _inflight.pop(window_days, None)


def start_scheduler(
    on_daily_before: Optional[Callable[[], None]] = None,
    on_daily_after: Optional[Callable[[], None]] = None,
) -> Optional[threading.Thread]:
    """启动进程内每日定时检核守护线程(默认每天 10:00 自动刷新目录、执行质量预警与业财对账)。"""
    global _sched_thread
    times = parse_schedule(app_config.alert_schedule())
    if not times:
        logger.info("质量预警定时检核已关闭 (MQ_ALERT_SCHEDULE=off)")
        return None
    with _sched_lock:
        if _sched_thread is not None and _sched_thread.is_alive():
            return _sched_thread
        _sched_stop.clear()

        def _loop() -> None:
            while not _sched_stop.is_set():
                cur_times = parse_schedule(app_config.alert_schedule())
                if not cur_times:
                    if _sched_stop.wait(timeout=300):
                        break
                    continue
                now = datetime.now()
                target = next_scheduled_run(now, cur_times)
                if target is None:
                    break
                logger.info("每日自动检核(质量预警+业财对账)下次执行时间: %s", target.strftime("%Y-%m-%d %H:%M:%S"))
                while not _sched_stop.is_set():
                    rem = (target - datetime.now()).total_seconds()
                    if rem <= 0:
                        break
                    if _sched_stop.wait(timeout=min(rem, 60.0)):
                        return
                if _sched_stop.is_set():
                    return
                logger.info("到达定时检核时间 %s，开始自动刷新目录、质量预警与业财对账", target.strftime("%H:%M"))
                if on_daily_before is not None:
                    try:
                        on_daily_before()
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("定时检核前置目录刷新失败(继续执行质量扫描): %s", exc)
                try:
                    res = get_alerts(days=_DEFAULT_WINDOW, refresh=True)
                    # 清空其他非默认窗口旧缓存,确保当天切换 30/90/365 天也能读到新批次数据
                    with _lock:
                        for k in list(_cache.keys()):
                            if k != _DEFAULT_WINDOW:
                                _cache.pop(k, None)
                    s = res["summary"]
                    logger.info(
                        "每日定时质量检核完成: DWS %d 指标 / DWD %d 表 / ODS %d 表, 共 %d 条预警(P0=%d, P1=%d), 耗时 %dms",
                        s["dws_checked"], s["dwd_checked"], s.get("ods_checked", 0), s["total"], s["p0"], s["p1"], res["scan_ms"],
                    )
                except Exception:  # noqa: BLE001
                    logger.exception("每日定时质量检核执行失败")
                if on_daily_after is not None:
                    try:
                        on_daily_after()
                    except Exception:  # noqa: BLE001
                        logger.exception("每日定时后置任务(业财对账)执行失败")
                # 防止同一分钟内重复触发
                if _sched_stop.wait(timeout=2.0):
                    return

        _sched_thread = threading.Thread(target=_loop, daemon=True, name="alert-scheduler")
        _sched_thread.start()
        return _sched_thread


def cached_summary(days: int = 60) -> dict[str, Any]:
    """非阻塞读取已缓存预警计数(供导航栏角标使用,不阻塞查询页首屏)。"""
    window_days = days if days in (30, 60, 90, 365) else _DEFAULT_WINDOW
    sched = schedule_info()
    with _lock:
        hit = _cache.get(window_days)
    if not hit:
        return {"ready": False, "p0": 0, "p1": 0, "total": 0, **sched}
    s = hit[1]["summary"]
    return {"ready": True, "p0": s["p0"], "p1": s["p1"], "total": s["total"], "ref_date": hit[1]["ref_date"], **sched}


def _decorate(data: dict[str, Any], layer: str) -> dict[str, Any]:
    out = dict(data)
    out.update(schedule_info())
    if layer in ("dwd", "dws", "ods"):
        out["alerts"] = [a for a in data["alerts"] if a["layer"] == layer]
    return out
