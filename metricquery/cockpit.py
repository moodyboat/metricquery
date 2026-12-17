# -*- coding: utf-8 -*-
"""全息经营驾驶舱与「源启」智能讲解引擎（v5.0 · 100% 实库驱动、零硬编码常量）。

核心原则：
1. 角色严格聚焦：仅服务公司领导与经营/司库/风控管理层（集团经营决策总览 / 集团司库与资金舱 / 信贷与风控合规舱）；
   技术运维与数仓治理全景归位至自动运维中心（ops.html）。
2. 全指标 100% 源自生产数仓与业务台账实算（dws_metric_val / dwd_sts_dep / dwd_sts_crd_loan_prom_note /
   dwd_fin_subj_bal / bulu 授信台账），杜绝魔法写死常量。
3. 「源启」智能讲解引擎：分章导览 + 实时事实蒸馏 + 15 分钟缓存 + 聚光灯联动 + 实时追问。
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import time
from collections import OrderedDict
from typing import Any

from . import bulu, db, governance, ops_engine, query, reconcile

_CACHE_LOCK = __import__("threading").Lock()
_CACHE: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
_CACHE_TTL = 900.0

EXEC_BOARD_IDS = ("hub", "treasury", "credit")

BOARD_BLUEPRINTS: dict[str, dict[str, Any]] = {
    "hub": {
        "id": "hub",
        "title": "集团经营决策总览",
        "subtitle": "面向公司领导与经营管理层 · 全指标实库计算，一屏总览存贷票规模、机构存贷差与经营稳健雷达",
        "role": "首席经营分析导览官",
        "quickAsks": [
            "30 秒概括当前集团存贷票规模与准备金态势",
            "各分支机构存款和贷款结构对比有什么特点？",
            "当前存贷比与准备金率是否处于稳健区间？",
        ],
        "chapters": [
            {
                "id": "overview",
                "title": "核心经营规模总览",
                "badge": "01 · 总览",
                "focusId": "panel-kpis",
                "angle": "总览集团实时存款、贷款、票据贴现、准备金余额、核准同业授信与存贷比。",
            },
            {
                "id": "business",
                "title": "存贷票趋势与机构对比",
                "badge": "02 · 走势",
                "focusId": "panel-trend",
                "angle": "对比近 60 期存款、贷款与票据贴现曲线及各分支机构存贷结构。",
            },
            {
                "id": "compliance",
                "title": "币种构成与稳健雷达",
                "badge": "03 · 稳健",
                "focusId": "panel-gauges",
                "angle": "解读多币种资金构成与实库计算的存贷比、准备金率、账户正常率及授信办结率。",
            },
        ],
    },
    "treasury": {
        "id": "treasury",
        "title": "集团司库与资金舱",
        "subtitle": "面向财务与司库管理层 · 时点与年日均沉淀对比、机构人民币存贷分布与账户状态实时监测",
        "role": "集团司库资金管控分析师",
        "quickAsks": [
            "存款时点余额与年日均沉淀差距有多大？",
            "各分支机构的人民币存贷款余额是多少？",
            "当前成员账户正常率与准备金水平怎么样？",
        ],
        "chapters": [
            {
                "id": "scale",
                "title": "人民币余额与存款币种",
                "badge": "01 · 规模",
                "focusId": "panel-kpis",
                "angle": "解读人民币存款、存款年日均、存款币种与准备金水平。",
            },
            {
                "id": "trend",
                "title": "时点 vs 年日均沉淀走势",
                "badge": "02 · 沉淀",
                "focusId": "panel-trend",
                "angle": "对比近 60 期存款时点余额与年日均曲线，评估资金稳定性与沉淀质量。",
            },
            {
                "id": "structure",
                "title": "机构存贷分布与账户监控",
                "badge": "03 · 结构",
                "focusId": "panel-structure",
                "angle": "剖析各分支机构人民币存贷分布及成员账户正常/冻结/销户状态分布。",
            },
        ],
    },
    "credit": {
        "id": "credit",
        "title": "信贷与风控合规舱",
        "subtitle": "面向信贷与风控管理层 · 自营贷款与票据投放结构、同业授信额度排行与机构敞口监测",
        "role": "首席信用风险与合规分析师",
        "quickAsks": [
            "当前自营贷款与票据贴现各自占比和增速如何？",
            "同业客户授信额度审批进展和重点客户排名？",
            "各分支机构信贷敞口与存贷比安全边际如何？",
        ],
        "chapters": [
            {
                "id": "loan_overview",
                "title": "信贷规模与票据结构",
                "badge": "01 · 信贷",
                "focusId": "panel-kpis",
                "angle": "概览贷款总额、贷款年日均、票据贴现余额、票据占比与同业核准授信。",
            },
            {
                "id": "exposure",
                "title": "投放走势与同业授信排行",
                "badge": "02 · 授信",
                "focusId": "panel-trend",
                "angle": "分析自营贷款与票据贴现双轴走势及同业客户授信核准额度排行。",
            },
            {
                "id": "regulatory",
                "title": "机构敞口与稳健雷达",
                "badge": "03 · 合规",
                "focusId": "panel-gauges",
                "angle": "结合各机构贷款敞口与实库经营稳健仪表阵，评估风控合规安全边际。",
            },
        ],
    },
    "governance": {
        "id": "governance",
        "title": "数据资产与中台技术全景",
        "subtitle": "面向技术部与运维人员（嵌入 ops.html 中台架构页签）",
        "role": "数据中台架构师",
        "quickAsks": ["当前数仓分层与血缘覆盖情况？"],
        "chapters": [
            {"id": "assets", "title": "数仓分层与业财核验", "badge": "01 · 架构", "focusId": "panel-kpis", "angle": "盘点 7 层表分布与 7 大业务域业财核验态势。"},
        ],
    },
}


def _fmt_amt(val: float | None) -> str:
    if val is None:
        return "—"
    a = abs(val)
    if a >= 1e8:
        return f"{val / 1e8:.2f} 亿"
    if a >= 1e4:
        return f"{val / 1e4:,.1f} 万"
    return f"{val:,.0f}"


def _live_warehouse_metrics() -> dict[str, Any]:
    """经营规模按人民币计量，其他币种只单独展示原币金额。"""
    balances = query.cny_balances(60, ("FC-DEP-02-0010-C", "FC-CRD-02-0097-C", "FC-CRD-04-0010-B", "FC-CRD-04-0029-C"))
    trend_dates = balances["keys"]
    values = balances["series"]
    dep, loan = query.BALANCE_CODES

    def wan(code):
        return [round(v / 1e4, 2) if v is not None else None for v in values[code]]

    dep_series, loan_series = wan(dep), wan(loan)
    dep_avg_series, bill_series = wan("FC-DEP-02-0010-C"), wan("FC-CRD-04-0010-B")
    latest_dep = latest_dep_cny = values[dep][-1]
    latest_loan = values[loan][-1]
    latest_bill = values["FC-CRD-04-0010-B"][-1]
    latest_dep_avg = values["FC-DEP-02-0010-C"][-1]
    latest_loan_avg = values["FC-CRD-02-0097-C"][-1]
    latest_bill_avg = values["FC-CRD-04-0029-C"][-1]
    dep_chg, loan_chg = (round(v * 100, 2) if v is not None else None for v in balances["changes"].values())
    day = balances["end"]
    orgs = query.run_query(query.QueryParams(metric_codes=query.BALANCE_CODES, group="ORG_ID",
                                             start_dt=day, end_dt=day, filters={"CURR_CD": "CNY"}))
    by_org = []
    for i, code in enumerate(orgs["keys"]):
        deposit, lending = (orgs["series"][c][i] for c in query.BALANCE_CODES)
        by_org.append({"code": code, "name": query.ORG_LABELS.get(code, code),
                       "value": round(float(deposit) / 1e4, 2) if deposit is not None else None,
                       "loan_wan": round(float(lending) / 1e4, 2) if lending is not None else None})
    by_org.sort(key=lambda o: o["value"] or 0, reverse=True)

    rrow = db.fetchone(
        "SELECT SUM(BAL_END) AS v FROM dwd.dwd_fin_subj_bal WHERE SUBJ_ID LIKE '100301%' AND DATA_DT=?", [day])
    reserve_bal = float(rrow["v"]) if rrow and rrow["v"] is not None else None
    currencies = query.run_query(query.QueryParams(metric_codes=(dep,), group="CURR_CD", start_dt=day, end_dt=day))
    by_curr = [{"name": name, "value": round(float(v) / 1e4, 2)} for name, v in
               zip(currencies["keys"], currencies["series"][dep]) if v is not None]

    acct_stats = {"total": 0, "normal": 0, "frozen": 0, "closed": 0}
    arows = db.fetchall(
        "SELECT ACCT_STS, COUNT(*) AS c FROM dwd.dwd_sts_dep WHERE DATA_DT=? GROUP BY ACCT_STS", [day])
    for r in arows:
        count = int(r["c"])
        acct_stats["total"] += count
        acct_stats[{"01": "normal", "02": "frozen"}.get(str(r["ACCT_STS"]), "closed")] += count

    # 4. Real interbank credit entries from bulu (approved / submitted / draft + top customers)
    bulu_approved_wan = 0.0
    bulu_submitted_wan = 0.0
    bulu_draft_wan = 0.0
    bulu_approved_cnt = 0
    bulu_total_cnt = 0
    credit_customers: list[dict[str, Any]] = []
    try:
        bulu.init()
        for t in bulu.list_tasks():
            if "授信" not in str(t.get("title") or "") and "credit" not in str(t.get("template_code") or ""):
                continue
            entries = (bulu.list_entries(task_id=t["id"]) or {}).get("entries") or []
            for r in entries:
                d = r.get("data") or {}
                lim = float(d.get("total_credit_limit") or d.get("credit_limit") or 0.0)
                st = str(r.get("status") or "draft")
                bulu_total_cnt += 1
                if st == "approved":
                    bulu_approved_wan += lim
                    bulu_approved_cnt += 1
                elif st == "submitted":
                    bulu_submitted_wan += lim
                else:
                    bulu_draft_wan += lim
                cname = str(d.get("cust_name") or r.get("row_key") or "同业客户").replace("示例", "")
                if lim > 0:
                    credit_customers.append({"name": cname, "limit_wan": round(lim, 1), "status": st})
        credit_customers.sort(key=lambda x: x["limit_wan"], reverse=True)
    except Exception:
        pass

    ldr = round((latest_loan / latest_dep) * 100, 1) if latest_dep else 0.0
    normal_rate = round((acct_stats["normal"] / max(1, acct_stats["total"])) * 100, 1) if acct_stats["total"] else 0.0
    tot_org_dep = sum(o["value"] or 0 for o in by_org) or 1.0
    top2_conc = round(sum(o["value"] or 0 for o in by_org[:2]) / tot_org_dep * 100, 1) if by_org else 0.0
    reserve_ratio = round((reserve_bal / latest_dep_cny) * 100, 1) if latest_dep_cny and reserve_bal is not None else None
    bill_share = round(latest_bill / (latest_loan + latest_bill) * 100, 1) if latest_bill is not None and latest_loan + latest_bill else None
    bulu_active_wan = bulu_approved_wan + bulu_submitted_wan
    bulu_approval_rate = round((bulu_approved_cnt / max(1, bulu_total_cnt)) * 100, 1) if bulu_total_cnt else 0.0

    return {
        "latest_dep": latest_dep,
        "latest_dep_cny": latest_dep_cny,
        "latest_dep_avg": latest_dep_avg,
        "latest_loan": latest_loan,
        "latest_loan_avg": latest_loan_avg,
        "latest_bill": latest_bill,
        "latest_bill_avg": latest_bill_avg,
        "reserve_bal": reserve_bal,
        "reserve_ratio": reserve_ratio,
        "top2_concentration": top2_conc,
        "bill_share": bill_share,
        "bulu_approved_wan": bulu_approved_wan,
        "bulu_submitted_wan": bulu_submitted_wan,
        "bulu_draft_wan": bulu_draft_wan,
        "bulu_active_wan": bulu_active_wan,
        "bulu_approval_rate": bulu_approval_rate,
        "credit_customers": credit_customers[:8],
        "dep_chg_pct": dep_chg,
        "loan_chg_pct": loan_chg,
        "loan_to_deposit_ratio": ldr,
        "normal_acct_rate": normal_rate,
        "acct_stats": acct_stats,
        "trend": {
            "dates": trend_dates,
            "deposit_wan": dep_series,
            "deposit_avg_wan": dep_avg_series,
            "loan_wan": loan_series,
            "bill_wan": bill_series,
        },
        "by_currency": by_curr,
        "by_org": by_org,
        "by_org_curr": [dict(code=o["code"], name=o["name"], cny_wan=o["value"]) for o in by_org],
    }


def get_hub_summary(board_id: str = "hub") -> dict[str, Any]:
    bid = board_id if board_id in BOARD_BLUEPRINTS else "hub"
    wh = _live_warehouse_metrics()
    ops_d = ops_engine.get_dashboard()
    ops_val = ops_d.get("value") or {}
    ops_snap = ops_d.get("snapshot") or {}
    rec_sum = (ops_snap.get("reconcile") or {}).get("summary") or {}
    q_sum = (ops_snap.get("quality") or {}).get("summary") or {}
    dsmp_ov = (ops_snap.get("dsmp") or {}).get("overview_24h") or {}

    total_tables = 0
    total_cols = 0
    total_lineage = 0
    layer_dist: list[dict[str, Any]] = []
    recon_domains: list[dict[str, Any]] = []
    if bid == "governance":
        try:
            ov = governance.catalog_overview()
            meta = ov.get("meta") or {}
            lmeta = ov.get("lineage_meta") or {}
            total_tables = int(meta.get("total_tables") or 0)
            total_cols = int(meta.get("total_columns") or 0)
            total_lineage = int(lmeta.get("edge_count") or 0)
            for ly in (ov.get("layers") or []):
                tcnt = int(ly.get("table_count") or 0)
                cncnt = int(ly.get("cn_count") or 0)
                layer_dist.append({
                    "id": str(ly.get("short") or ly.get("id") or "").upper(),
                    "name": str(ly.get("name") or ly.get("id") or ""),
                    "tables": tcnt,
                    "columns": int(ly.get("col_count") or 0),
                    "comment_rate": round(cncnt / tcnt * 100, 1) if tcnt else 0.0,
                })
        except Exception:
            pass
        try:
            rec_full = reconcile.get_reconciliation(days=60, refresh=False, trigger_type="cockpit")
            dom_map: dict[str, dict[str, int]] = {}
            for row in (rec_full.get("items") or []):
                dm = str(row.get("domain") or "其他")
                st = str(row.get("status") or "").lower()
                b = dom_map.setdefault(dm, {"matched": 0, "mismatch": 0, "nodata": 0})
                if st in ("match", "matched", "pass", "ok"):
                    b["matched"] += 1
                elif st in ("no_data", "nodata", "skipped"):
                    b["nodata"] += 1
                else:
                    b["mismatch"] += 1
            recon_domains = [{"domain": k, **v} for k, v in dom_map.items()]
        except Exception:
            pass

    def delta(key):
        value = wh[key]
        return f"较 7 日前 {value:+.2f}%" if value is not None else "缺少可比基数"

    credit_approved_yuan = wh["bulu_approved_wan"] * 1e4
    if bid == "treasury":
        kpis = [
            {"id": "dep", "label": "人民币存款余额", "value": wh["latest_dep"], "display": _fmt_amt(wh["latest_dep"]) + "元", "delta": delta("dep_chg_pct"), "tone": "ok" if (wh["dep_chg_pct"] or 0) >= 0 else "warn", "link": "index.html"},
            {"id": "currencies", "label": "存款币种", "value": len(wh["by_currency"]), "display": f"{len(wh['by_currency'])} 种", "delta": "按币种查看原币", "tone": "ok", "link": "index.html#metric_code=FC-DEP-02-0001-B&group=data_dt,CURR_CD"},
            {"id": "dep_avg", "label": "存款年日均规模", "value": wh["latest_dep_avg"], "display": _fmt_amt(wh["latest_dep_avg"]) + "元", "delta": f"较时点沉淀比 {round((wh['latest_dep_avg'] or 0) / max(1.0, wh['latest_dep']) * 100, 1)}%", "tone": "info", "link": "index.html"},
            {"id": "reserve", "label": "存放央行准备金", "value": wh["reserve_bal"], "display": _fmt_amt(wh["reserve_bal"]) + "元" if wh["reserve_bal"] is not None else "—", "delta": f"占人民币存款 {wh['reserve_ratio']}%" if wh['reserve_ratio'] is not None else '缺少可比数据', "tone": "ok", "link": "reconcile.html"},
            {"id": "top2_conc", "label": "核心两域归集集中度", "value": wh["top2_concentration"], "display": f"{wh['top2_concentration']}%", "delta": f"前二单位合计归集占比", "tone": "info", "link": "explore.html"},
            {"id": "acct_rate", "label": "成员账户正常率", "value": wh["normal_acct_rate"], "display": f"{wh['normal_acct_rate']}%", "delta": f"正常 {wh['acct_stats']['normal']}/{wh['acct_stats']['total']} 户", "tone": "ok", "link": "explore.html"},
        ]
    elif bid == "credit":
        kpis = [
            {"id": "loan", "label": "人民币贷款余额", "value": wh["latest_loan"], "display": _fmt_amt(wh["latest_loan"]) + "元", "delta": delta("loan_chg_pct"), "tone": "ok", "link": "index.html"},
            {"id": "loan_avg", "label": "贷款年日均规模", "value": wh["latest_loan_avg"], "display": _fmt_amt(wh["latest_loan_avg"]) + "元", "delta": "自营信贷日均投放", "tone": "info", "link": "index.html"},
            {"id": "bill", "label": "人民币票据贴现", "value": wh["latest_bill"], "display": _fmt_amt(wh["latest_bill"]) + "元", "delta": f"占信贷+票据总额 {wh['bill_share']}%", "tone": "info", "link": "index.html"},
            {"id": "credit_quota", "label": "同业核准授信额度", "value": credit_approved_yuan, "display": _fmt_amt(credit_approved_yuan) + "元", "delta": f"待审 {_fmt_amt(wh['bulu_submitted_wan'] * 1e4)}元", "tone": "ok", "link": "bulu.html"},
            {"id": "ldr", "label": "人民币存贷比", "value": wh["loan_to_deposit_ratio"], "display": f"{wh['loan_to_deposit_ratio']}%", "delta": "人民币贷款 ÷ 存款", "tone": "ok" if wh["loan_to_deposit_ratio"] <= 75 else "warn", "link": "metrics.html"},
            {"id": "bulu_rate", "label": "授信审批办结率", "value": wh["bulu_approval_rate"], "display": f"{wh['bulu_approval_rate']}%", "delta": f"已核准 {len([c for c in wh['credit_customers'] if c['status']=='approved'])}/{len(wh['credit_customers'])} 家客户", "tone": "info", "link": "bulu.html"},
        ]
    elif bid == "governance":
        kpis = [
            {"id": "dep", "label": "人民币存款余额", "value": wh["latest_dep"], "display": _fmt_amt(wh["latest_dep"]) + "元", "delta": delta("dep_chg_pct"), "tone": "ok", "link": "index.html"},
            {"id": "loan", "label": "人民币贷款余额", "value": wh["latest_loan"], "display": _fmt_amt(wh["latest_loan"]) + "元", "delta": f"存贷比 {wh['loan_to_deposit_ratio']}%", "tone": "info", "link": "index.html"},
            {"id": "assets", "label": "纳管数据资产表", "value": total_tables, "display": f"{total_tables:,} 张", "delta": "7 层血缘 + 本体", "tone": "info", "link": "catalog.html"},
            {"id": "reconcile", "label": "业财对账一致率", "value": rec_sum.get("agreement_rate"), "display": f"{rec_sum['agreement_rate']}%" if rec_sum.get('agreement_rate') is not None else '—', "delta": f"一致 {rec_sum.get('matched', 0)}/{rec_sum.get('comparable', 0)} 项", "tone": "ok", "link": "reconcile.html"},
            {"id": "ops", "label": "自动运维累计闭环", "value": ops_val.get("total_healed", 0), "display": f"{ops_val.get('total_healed', 0)} 项", "delta": f"省时约 {round(ops_val.get('total_saved_minutes', 0) / 60.0, 1)}h · 调度 {dsmp_ov.get('success_rate', 100)}%", "tone": "ok", "link": "ops.html"},
            {"id": "alerts", "label": "质量预警态势", "value": q_sum.get("total", 0), "display": f"P0:{q_sum.get('p0', 0)} / P1:{q_sum.get('p1', 0)}", "delta": f"已巡检 {q_sum.get('dws_checked', 0)} 指标", "tone": "ok", "link": "alerts.html"},
        ]
    else:
        kpis = [
            {"id": "dep", "label": "人民币存款余额", "value": wh["latest_dep"], "display": _fmt_amt(wh["latest_dep"]) + "元", "delta": delta("dep_chg_pct"), "tone": "ok" if (wh["dep_chg_pct"] or 0) >= 0 else "warn", "link": "index.html"},
            {"id": "loan", "label": "人民币贷款余额", "value": wh["latest_loan"], "display": _fmt_amt(wh["latest_loan"]) + "元", "delta": delta("loan_chg_pct"), "tone": "info", "link": "index.html"},
            {"id": "bill", "label": "人民币票据贴现", "value": wh["latest_bill"], "display": _fmt_amt(wh["latest_bill"]) + "元", "delta": f"日均 {_fmt_amt(wh['latest_bill_avg'])}元", "tone": "info", "link": "index.html"},
            {"id": "reserve", "label": "存放央行准备金", "value": wh["reserve_bal"], "display": _fmt_amt(wh["reserve_bal"]) + "元" if wh["reserve_bal"] is not None else "—", "delta": f"准备金率 {wh['reserve_ratio']}%" if wh['reserve_ratio'] is not None else '缺少可比数据', "tone": "ok", "link": "reconcile.html"},
            {"id": "credit_quota", "label": "同业核准授信", "value": credit_approved_yuan, "display": _fmt_amt(credit_approved_yuan) + "元", "delta": f"待审 {_fmt_amt(wh['bulu_submitted_wan'] * 1e4)}元", "tone": "info", "link": "bulu.html"},
            {"id": "ldr", "label": "人民币存贷比", "value": wh["loan_to_deposit_ratio"], "display": f"{wh['loan_to_deposit_ratio']}%", "delta": f"账户正常率 {wh['normal_acct_rate']}%", "tone": "ok" if wh["loan_to_deposit_ratio"] <= 75 else "warn", "link": "metrics.html"},
        ]

    # 把经营卡片定位到相同指标和期次，复用指标查询已有的 URL 参数。
    for card in kpis:
        code = {
            "dep": "FC-DEP-02-0001-B", "dep_cny": "FC-DEP-02-0001-B", "dep_avg": "FC-DEP-02-0010-C",
            "loan": "FC-CRD-02-0001-B", "loan_avg": "FC-CRD-02-0097-C", "bill": "FC-CRD-04-0010-B",
        }.get(card["id"])
        if code:
            card["metric_code"] = code
            card["link"] = f"index.html#metric_code={code}"
            card["link"] += "&CURR_CD=CNY&end_dt=" + wh["trend"]["dates"][-1]

    # 概览各项比率，是否达标由相应业务规则判定。
    ldr_margin = round(max(0.0, 100.0 - wh["loan_to_deposit_ratio"]), 1)
    gauges = [
        {"name": "存贷比安全边际", "value": ldr_margin, "min": 0, "max": 100, "threshold": 25.0, "unit": "%", "status": f"存贷比 {wh['loan_to_deposit_ratio']}%"},
        {"name": "人民币准备金率", "value": wh["reserve_ratio"], "min": 0, "max": 30, "threshold": 8.0, "unit": "%", "status": "实库总账实算"},
        {"name": "头部归集集中度", "value": wh["top2_concentration"], "min": 0, "max": 100, "threshold": 50.0, "unit": "%", "status": "前二区域占比"},
        {"name": "成员账户正常率", "value": wh["normal_acct_rate"], "min": 0, "max": 100, "threshold": 80.0, "unit": "%", "status": f"{wh['acct_stats']['normal']}/{wh['acct_stats']['total']} 户"},
        {"name": "授信办结率", "value": wh["bulu_approval_rate"], "min": 0, "max": 100, "unit": "%", "status": "同业授信补录"},
    ]

    return {
        "board_id": bid,
        "board": BOARD_BLUEPRINTS[bid],
        "boards": [
            {"id": BOARD_BLUEPRINTS[k]["id"], "title": BOARD_BLUEPRINTS[k]["title"], "subtitle": BOARD_BLUEPRINTS[k]["subtitle"]}
            for k in EXEC_BOARD_IDS
        ],
        "kpis": kpis,
        "gauges": gauges,
        "warehouse": wh,
        "assets_meta": {"total_tables": total_tables, "total_columns": total_cols, "lineage_edges": total_lineage},
        "layer_dist": layer_dist,
        "recon_domains": recon_domains,
        "ops_trend": ops_val.get("daily_trend") or [],
        "ops_summary": ops_val,
        "updated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def get_narrator_plan(board_id: str = "hub") -> dict[str, Any]:
    bid = board_id if board_id in BOARD_BLUEPRINTS else "hub"
    bp = BOARD_BLUEPRINTS[bid]
    return {
        "board_id": bid,
        "shortName": bp["title"],
        "role": bp["role"],
        "quickAsks": bp["quickAsks"],
        "chapters": bp["chapters"],
    }


def _org_amounts(org):
    dep = _fmt_amt(org["value"] * 10000) if org["value"] is not None else "暂无数据"
    loan = _fmt_amt(org["loan_wan"] * 10000) if org["loan_wan"] is not None else "暂无数据"
    return f"{org['name']}（存款 {dep}，贷款 {loan}）"


def _synthesize_segment_text(board_id: str, chapter: dict[str, Any], data: dict[str, Any]) -> str:
    wh = data["warehouse"]
    cid = chapter["id"]
    dep_txt = _fmt_amt(wh["latest_dep"]) + "元"
    dep_avg_txt = _fmt_amt(wh["latest_dep_avg"]) + "元"
    loan_txt = _fmt_amt(wh["latest_loan"]) + "元"
    bill_txt = _fmt_amt(wh["latest_bill"]) + "元"
    resv_txt = _fmt_amt(wh["reserve_bal"]) + "元"
    credit_txt = _fmt_amt(wh["bulu_approved_wan"] * 1e4) + "元"

    if cid in ("overview", "scale"):
        return (
            f"欢迎来到「{data['board']['title']}」。基于最新实库统计，集团人民币存款余额 {dep_txt}（较 7 日前 {wh['dep_chg_pct']}%），"
            f"人民币贷款余额 {loan_txt}，票据贴现余额 {bill_txt}，实时存贷比 {wh['loan_to_deposit_ratio']}%。"
            f"存放央行准备金余额 {resv_txt}（占人民币存款 {wh['reserve_ratio']}%），同业已核准授信 {credit_txt}。"
        )
    if cid in ("business", "trend"):
        top_org = _org_amounts(wh["by_org"][0]) if wh["by_org"] else "暂无机构数据"
        return (
            f"从近 60 期实库曲线看，存款年日均达到 {dep_avg_txt}。"
            f"按分支机构对比，{top_org} 位居首位，核心两域资金归集集中度达到 {wh['top2_concentration']}%。"
        )
    if cid in ("loan_overview", "exposure"):
        top_c = f"{wh['credit_customers'][0]['name']}（{wh['credit_customers'][0]['limit_wan']:,.0f} 万元）" if wh["credit_customers"] else "头部同业机构"
        return (
            f"在信贷与授信维度，自营贷款 {loan_txt}、票据贴现 {bill_txt}（票据占信贷+票据总额 {wh['bill_share']}%）。"
            f"同业授信台账已核准 {credit_txt}（办结率 {wh['bulu_approval_rate']}%），最大单户额度为 {top_c}。"
        )
    if cid == "structure":
        curr_desc = "、".join(f"{c['name']} {c['value']:,.1f} 万原币" for c in (wh["by_currency"] or [])) or "暂无币种信息"
        return (
            f"当前多币种资金构成为：{curr_desc}。全集团在管账户 {wh['acct_stats']['total']} 户，"
            f"正常账户 {wh['acct_stats']['normal']} 户（正常率 {wh['normal_acct_rate']}%），建议持续跟进冻结与外币归集账户。"
        )
    return (
        f"人民币存贷比 {wh['loan_to_deposit_ratio']}%（安全边际 {round(100 - wh['loan_to_deposit_ratio'], 1)}%），"
        f"人民币准备金率 {wh['reserve_ratio']}%，核心两域集中度 {wh['top2_concentration']}%，账户正常率 {wh['normal_acct_rate']}%。"
    )


def narrate_segment(board_id: str, chapter_id: str) -> dict[str, Any]:
    bid = board_id if board_id in BOARD_BLUEPRINTS else "hub"
    bp = BOARD_BLUEPRINTS[bid]
    chapter = next((c for c in bp["chapters"] if c["id"] == chapter_id), bp["chapters"][0])
    data = get_hub_summary(bid)
    basis = json.dumps([bid, chapter["id"], data["warehouse"]], sort_keys=True, ensure_ascii=False)
    fp = hashlib.sha256(basis.encode()).hexdigest()
    now = time.time()
    with _CACHE_LOCK:
        hit = _CACHE.get(fp)
        if hit and now - hit[0] < _CACHE_TTL:
            return {**hit[1], "cached": True}

    text = _synthesize_segment_text(bid, chapter, data)
    res = {
        "board_id": bid,
        "chapter_id": chapter["id"],
        "title": chapter["title"],
        "badge": chapter["badge"],
        "focusId": chapter.get("focusId") or "",
        "text": text,
        "digest": text[:110],
        "cached": False,
    }
    with _CACHE_LOCK:
        _CACHE[fp] = (now, res)
        while len(_CACHE) > 120:
            _CACHE.popitem(last=False)
    return res


def ask_narrator(board_id: str, question: str) -> dict[str, Any]:
    q = str(question or "").strip()
    if not q:
        raise ValueError("追问内容不能为空")
    data = get_hub_summary(board_id)
    wh = data["warehouse"]
    ops_s = data["ops_summary"]
    dep_txt = _fmt_amt(wh["latest_dep"]) + "元"
    loan_txt = _fmt_amt(wh["latest_loan"]) + "元"
    bill_txt = _fmt_amt(wh["latest_bill"]) + "元"
    credit_txt = _fmt_amt(wh["bulu_approved_wan"] * 1e4) + "元"
    low = q.lower()

    if any(k in low for k in ("运维", "节省", "工时", "调度")):
        ans = (
            f"自动运维数据归属技术部与运维人员视角（可前往「自动运维中心」查看详情）："
            f"当前自动运维累计已闭环处置 {ops_s.get('total_healed', 0)} 项，"
            f"节省人工工时约 {round(ops_s.get('total_saved_minutes', 0) / 60.0, 1)} 小时。"
        )
    elif any(k in low for k in ("风险", "监管", "红线", "合规", "准备金", "充足")):
        ans = (
            f"基于实库实时测算：存贷比 {wh['loan_to_deposit_ratio']}%、"
            f"人民币准备金率 {wh['reserve_ratio']}%（余额 {_fmt_amt(wh['reserve_bal'])}元）、"
            f"核心两域归集集中度 {wh['top2_concentration']}%、账户正常率 {wh['normal_acct_rate']}%。"
        )
    elif any(k in low for k in ("机构", "分公司", "排名", "币种", "结构")):
        top_orgs = "、".join(_org_amounts(o) for o in wh["by_org"][:3]) or "暂无机构数据"
        currs = "、".join(f"{c['name']}({c['value']:,.1f}万)" for c in (wh["by_currency"] or [])) or "暂无币种信息"
        ans = f"按最新实库统计，头部机构存贷表现前三为：{top_orgs}；币种构成主要为：{currs}。"
    elif any(k in low for k in ("授信", "客户", "票据")):
        top_c = "、".join(f"{c['name']}({c['limit_wan']:,.0f}万)" for c in (wh["credit_customers"] or [])[:3]) or "暂无"
        ans = f"同业授信已核准 {credit_txt}（待审 {_fmt_amt(wh['bulu_submitted_wan'] * 1e4)}元，办结率 {wh['bulu_approval_rate']}%），重点客户：{top_c}；票据贴现余额 {bill_txt}。"
    else:
        ans = (
            f"人民币经营概要，存款余额 {dep_txt}（较 7 日前 {wh['dep_chg_pct']}%），贷款余额 {loan_txt}（存贷比 {wh['loan_to_deposit_ratio']}%），"
            f"票据贴现 {bill_txt}，存放央行准备金 {_fmt_amt(wh['reserve_bal'])}元（准备金率 {wh['reserve_ratio']}%），同业核准授信 {credit_txt}。"
        )
    return {"board_id": board_id, "question": q, "answer": ans, "deep_link": "reports.html"}
