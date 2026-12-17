# -*- coding: utf-8 -*-
"""数据质量检核与修复月度报告：聚合、智能分析、查看与下载。

数据口径（全部来自生产只读数据源 / 本地治理库，不编造）：
1. 质量检核规则（本平台 `quality_rules`）：本月各次运行中最新一次结果作为月末状态，
   并按本月首轮与最新轮对比给出已修复/新增/持续未通过规则数。
2. 质量预警（本平台 `monitor`）：生成报告时点的 DWD/ODS/DWS 趋势预警快照。
3. 业财对账（本平台 `reconcile`）：78 项对账规则差异、严重级别、诊断标签与来源表。
4. 智能运维与数据智能体平台自动运维台账（`ops-agent.db`，只读）：全部真实处理措施（调度自愈/重跑、
   质量复扫、业财对账验算与 AI 归因、技术自愈、bf 迁移、DAS 审批）、问题台账与 AI 诊断。
5. 中台原数据管控平台（达梦 `gdgp_dataquality` / `gdgp_datamakeup`，经同机 adms-studio 只读连接）：
   原平台规则结果快照、问题下发/审核流转、规则导入日志、原平台报告任务与数据补录平台载体。
6. 账务调账（GBase `dwd.dwd_trad_oth_vchr_entry` 凭证摘要含“调账”的凭证、`ads.ads_manual_adjust`
   手工调整项与 `rec.rec_jds_qt_qxmx_off` 表外欠息调整明细）。

智能分析：优先调用智能运维与数据智能体平台 AI 桥接（`yuanqi-ai-bridge`，模型 `AIZTTYTSC`）基于统计事实
生成中文分析；同时汇聚自动运维台账中已有的 AI 根因诊断。AI 不可用时回退为规则引擎摘要，
并在报告中显式标记状态，不静默伪装为 AI 结果。

按月自动生成：每日定时任务中 `ensure_monthly_report()` 在月首补齐上一个月终稿；页面/接口
也支持按需生成任意已开始月份（本月为快照稿）。
"""
from __future__ import annotations

import html
import io
import json
import logging
import os
import re
import sqlite3
import subprocess
import threading
import time
import urllib.request
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Optional

from . import app_config, db, docx_writer, gov_store, quality_rules, xlsx_writer

logger = logging.getLogger(__name__)

FEATURE_START_MONTH = "2026-12"
_YUANQI_BRUCE_ENV = "MQ_YUANQI_BRIDGE_URL"
_DEFAULT_BRIDGE_URL = "http://127.0.0.1:8921"
_DEFAULT_CREDENTIALS = "/data/app/yuanqi-agent/dsh-home/.credentials.yaml"
_DEFAULT_OPS_DB = "/data/app/yuanqi-agent/dsh-home/ops-agent.db"

_SCHEMA_LOCK = threading.Lock()
_SCHEMA_PATH = ""
_BG_LOCK = threading.Lock()
_BG_STATE: dict[str, Any] = {"running": False, "month": "", "started_at": "", "finished_at": "", "error": "", "result_month": ""}

_REPORT_SQL = """
CREATE TABLE IF NOT EXISTS dq_reports (
    month TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    period_start TEXT NOT NULL,
    period_end TEXT NOT NULL,
    generated_at TEXT NOT NULL,
    generator TEXT NOT NULL,
    ai_status TEXT NOT NULL DEFAULT '',
    ai_model TEXT NOT NULL DEFAULT '',
    ai_error TEXT NOT NULL DEFAULT '',
    is_final INTEGER NOT NULL DEFAULT 0,
    summary_json TEXT NOT NULL DEFAULT '{}',
    payload_json TEXT NOT NULL
);
"""

ACTION_LABELS = {
    "dsmp_gate_fix": "调度元数据门禁修复",
    "dsmp_zombie_recover": "0 子任务僵尸流唤醒",
    "dsmp_rerun_failure": "调度失败实例原生重跑",
    "quality_refresh": "质量预警复扫消警",
    "quality_upstream_rerun": "质量预警上游重跑",
    "reconcile_refresh": "业财对账重算",
    "reconcile_proof_diag": "业财差异源表验算与 AI 归因",
    "tech_service_restart": "自研应用假死自愈",
    "tech_log_diag": "日志报错聚类诊断",
    "bf_migrate_table": "临时表无损迁移 bf 库",
    "bf_restore_table": "从 bf 库恢复表",
    "das_approve_publish": "DAS 接口发布审批",
    "das_approve_offline": "DAS 接口下线审批",
}
CATEGORY_LABELS = {
    "dsmp": "调度问题处置",
    "quality": "质量预警处置",
    "reconcile": "业财对账处置",
    "tech": "技术故障处置",
    "bf_migrate": "临时表治理",
    "das": "数据服务审批",
}
ISSUE_CATEGORY_LABELS = {
    "dsmp": "调度问题",
    "quality": "质量预警",
    "reconcile": "业财差异",
    "tech": "技术故障",
}
DIAGNOSTIC_CAUSE_LABELS = {
    "fixed_residual": "长期固定尾差",
    "diff_p1": "轻度偏离",
    "fin_lag_1d": "总账错期(+1天)",
    "metric_lag_1d": "指标错期(+1天)",
    "missing_metric": "指标缺失",
    "missing_fin": "财务侧缺失",
    "matched": "已匹配",
}
_ADJUST_KEYWORDS = ("调账", "错账", "错选", "手工调整", "红冲", "冲销", "冲正")


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _ensure_schema() -> None:
    global _SCHEMA_PATH
    gov_store.ensure_initialized()
    path = str(gov_store.db_path())
    with _SCHEMA_LOCK:
        if _SCHEMA_PATH == path:
            return
        conn = gov_store._connect()
        try:
            conn.executescript(_REPORT_SQL)
            conn.commit()
        finally:
            conn.close()
        _SCHEMA_PATH = path


def _as_int(v: Any) -> int:
    if v is None:
        return 0
    try:
        return int(float(str(v)))
    except (TypeError, ValueError):
        return 0


def _as_float(v: Any) -> float:
    if v is None:
        return 0.0
    try:
        return float(str(v))
    except (TypeError, ValueError):
        return 0.0


def _json_loads(raw: Any, default: Any = None) -> Any:
    if isinstance(raw, (dict, list)):
        return raw
    if raw is None or raw == "":
        return default if default is not None else {}
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return default if default is not None else {}


def _validate_month(month: Optional[str]) -> str:
    m = str(month or "").strip()
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", m):
        raise ValueError("月份格式须为 YYYY-MM")
    return m


def _month_bounds(month: str) -> dict[str, Any]:
    m = _validate_month(month)
    y, mm = int(m[:4]), int(m[5:7])
    start = date(y, mm, 1)
    end_next = date(y + 1, 1, 1) if mm == 12 else date(y, mm + 1, 1)
    end = end_next - timedelta(days=1)
    today = date.today()
    cur_month = today.strftime("%Y-%m")
    return {
        "month": m,
        "label": f"{y}年{mm}月",
        "start": start.isoformat(),
        "end": end.isoformat(),
        "end_exclusive": end_next.isoformat(),
        "start_ymd": start.strftime("%Y%m%d"),
        "end_exclusive_ymd": end_next.strftime("%Y%m%d"),
        "is_current": m == cur_month,
        "is_final": m < cur_month,
        "as_of": today.isoformat(),
    }


def _ops_db_path() -> Path:
    custom = (
        os.environ.get("MQ_OPS_AGENT_DB")
        or os.environ.get("MQ_OPS_DB")
        or os.environ.get("YUANQI_OPS_DB")
        or ""
    ).strip()
    if custom:
        return Path(custom)
    return app_config.ops_db_path()


def _credentials_file() -> Path:
    return Path(os.environ.get("MQ_YUANQI_CREDENTIALS") or _DEFAULT_CREDENTIALS)


# ------------------------------------------------------------------ 1. 质量检核规则统计
def collect_rule_stats(month: str) -> dict[str, Any]:
    _ensure_schema()
    m = _validate_month(month)
    runs = gov_store.query_all(
        "SELECT * FROM dq_rule_runs WHERE SUBSTR(started_at,1,7)=? ORDER BY id", (m,)
    )
    if not runs:
        return {
            "available": False, "reason": "本月尚无质量检核规则执行记录",
            "rounds": [], "total_rules": 0, "evaluated": 0, "pass_cnt": 0, "fail_cnt": 0,
            "error_cnt": 0, "no_data_cnt": 0, "violation_rows": 0,
            "first_fail_cnt": 0, "resolved_cnt": 0, "newly_failed_cnt": 0, "persisting_fail_cnt": 0,
            "failed_by_type": {}, "failed_by_layer": {}, "failed_by_domain": {}, "failed_by_severity": {},
            "top_findings": [], "errors": [],
        }
    first_run, latest_run = runs[0], runs[-1]

    def _results(run_id: int) -> list[dict[str, Any]]:
        return gov_store.query_all(
            "SELECT res.rule_id, res.status, res.total_rows, res.checked_rows, res.violation_rows, "
            "res.violation_rate, res.data_date, res.detail_json, res.error_msg, res.sql_text, "
            "r.name, r.rule_type, r.layer, r.schema_name, r.table_name, r.column_name, "
            "r.code_domain, r.code_ref, r.severity, r.source "
            "FROM dq_rule_results res JOIN dq_rules r ON r.id=res.rule_id WHERE res.run_id=?", (run_id,)
        )

    latest_rows = _results(latest_run["id"])
    first_rows = latest_rows if first_run["id"] == latest_run["id"] else _results(first_run["id"])
    first_map = {r["rule_id"]: r for r in first_rows}
    latest_map = {r["rule_id"]: r for r in latest_rows}

    status_cnt = Counter(r["status"] for r in latest_rows)
    failed_rows = [r for r in latest_rows if r["status"] == "fail"]
    error_rows = [r for r in latest_rows if r["status"] == "error"]
    violation_total = sum(_as_int(r["violation_rows"]) for r in latest_rows)

    resolved = newly_failed = persisting = first_fail = 0
    for rid, last in latest_map.items():
        prev = first_map.get(rid)
        prev_fail = bool(prev and prev["status"] == "fail")
        last_fail = last["status"] == "fail"
        if prev_fail:
            first_fail += 1
        if prev_fail and last_fail:
            persisting += 1
        elif prev_fail and not last_fail and last["status"] == "pass":
            resolved += 1
        elif not prev_fail and last_fail:
            newly_failed += 1
    for rid, prev in first_map.items():
        if prev["status"] == "fail" and rid not in latest_map:
            first_fail += 1
            resolved += 1
    if len(runs) == 1:
        # 单轮检核没有可比的上一轮，不把未通过项误标为“持续未通过/已修复”
        first_fail = status_cnt.get("fail", 0)
        resolved = newly_failed = persisting = 0

    by_type: Counter[str] = Counter()
    by_layer: Counter[str] = Counter()
    by_domain: Counter[str] = Counter()
    by_severity: Counter[str] = Counter()
    for r in failed_rows:
        rt = r.get("rule_type") or "other"
        by_type[quality_rules.RULE_TYPES.get(rt, {}).get("label", rt)] += 1
        by_layer[r.get("layer") or "other"] += 1
        cd = r.get("code_domain") or ""
        if cd:
            by_domain[quality_rules.CODE_DOMAINS.get(cd, cd)] += 1
        by_severity[r.get("severity") or "P1"] += 1

    top_findings = []
    for r in sorted(failed_rows, key=lambda x: _as_int(x.get("violation_rows")), reverse=True)[:25]:
        detail = _json_loads(r.get("detail_json"), {})
        samples = []
        for s in (detail.get("samples") or [])[:5]:
            if isinstance(s, dict):
                if "keys" in s:
                    samples.append({"value": ", ".join(f"{k}={v}" for k, v in s["keys"].items()), "count": s.get("count", 0), "reason": "重复键"})
                else:
                    samples.append({"value": str(s.get("value", "")), "count": s.get("count", 0), "reason": s.get("reason", "")})
        rt = r.get("rule_type") or ""
        top_findings.append({
            "id": r.get("rule_id"), "name": r.get("name") or "",
            "rule_type": rt, "rule_type_label": quality_rules.RULE_TYPES.get(rt, {}).get("label", rt),
            "layer": r.get("layer") or "", "table": r.get("table_name") or "",
            "column": r.get("column_name") or "", "code_domain": r.get("code_domain") or "",
            "code_domain_label": quality_rules.CODE_DOMAINS.get(r.get("code_domain") or "", r.get("code_domain") or ""),
            "code_ref": r.get("code_ref") or "", "severity": r.get("severity") or "P1",
            "total_rows": _as_int(r.get("total_rows")), "checked_rows": _as_int(r.get("checked_rows")),
            "violation_rows": _as_int(r.get("violation_rows")),
            "violation_rate": _as_float(r.get("violation_rate")),
            "data_date": r.get("data_date") or "", "samples": samples,
        })
    rounds = [{
        "id": x["id"], "started_at": x["started_at"], "finished_at": x["finished_at"],
        "trigger_type": x["trigger_type"], "rule_count": _as_int(x["rule_count"]),
        "pass_cnt": _as_int(x["pass_cnt"]), "fail_cnt": _as_int(x["fail_cnt"]),
        "error_cnt": _as_int(x["error_cnt"]), "nodata_cnt": _as_int(x["nodata_cnt"]),
        "total_violation_rows": _as_int(x["total_violation_rows"]), "elapsed_ms": _as_int(x["elapsed_ms"]),
    } for x in runs]
    return {
        "available": True,
        "rounds": rounds,
        "round_count": len(runs),
        "first_run_at": first_run["started_at"], "latest_run_at": latest_run["started_at"],
        "first_run_id": first_run["id"], "latest_run_id": latest_run["id"],
        "total_rules": len(latest_rows),
        "evaluated": len(latest_rows),
        "pass_cnt": status_cnt.get("pass", 0), "fail_cnt": status_cnt.get("fail", 0),
        "error_cnt": status_cnt.get("error", 0), "no_data_cnt": status_cnt.get("no_data", 0),
        "violation_rows": violation_total,
        "single_round": len(runs) == 1,
        "first_fail_cnt": first_fail, "resolved_cnt": resolved,
        "newly_failed_cnt": newly_failed, "persisting_fail_cnt": persisting,
        "failed_by_type": dict(by_type), "failed_by_layer": dict(by_layer),
        "failed_by_domain": dict(by_domain), "failed_by_severity": dict(by_severity),
        "top_findings": top_findings,
        "errors": [{"id": r.get("rule_id"), "name": r.get("name"), "error": r.get("error_msg")} for r in error_rows[:20]],
    }


# ------------------------------------------------------------------ 2. 质量趋势预警快照
def collect_alert_stats(month: str) -> dict[str, Any]:
    from . import monitor
    try:
        data = monitor.get_alerts(days=60, layer="all", refresh=False)
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "reason": f"质量预警快照获取失败: {exc}"}
    alerts = data.get("alerts") or []
    summary = data.get("summary") or {}
    sev_rank = {"P0": 0, "P1": 1, "P2": 2}
    layer_rank = {"dws": 0, "dwd": 1, "ods": 2}
    top = sorted(alerts, key=lambda a: (sev_rank.get(a.get("severity"), 9), layer_rank.get(a.get("layer"), 9),
                                        -_as_int(a.get("anomaly_days")), a.get("object_code") or ""))[:20]
    return {
        "available": True,
        "is_snapshot": True,
        "note": f"质量预警为生成报告时点的最新扫描快照（generated_at={data.get('generated_at')}），非历史逐月回溯。",
        "ref_date": data.get("ref_date"), "generated_at": data.get("generated_at"),
        "scan_ms": _as_int(data.get("scan_ms")),
        "summary": summary,
        "total": _as_int(summary.get("total")), "p0": _as_int(summary.get("p0")),
        "p1": _as_int(summary.get("p1")), "p2": _as_int(summary.get("p2")),
        "dws_alerts": _as_int(summary.get("dws_alerts")), "dwd_alerts": _as_int(summary.get("dwd_alerts")),
        "ods_alerts": _as_int(summary.get("ods_alerts")),
        "by_category": dict(Counter((a.get("category_label") or a.get("category") or "其他") for a in alerts)),
        "by_layer": {k: v for k, v in Counter((a.get("layer") or "other") for a in alerts).items()},
        "top_alerts": [{
            "id": a.get("id"), "severity": a.get("severity"), "layer": a.get("layer"),
            "category": a.get("category"), "category_label": a.get("category_label"),
            "object_code": a.get("object_code"), "object_name": a.get("object_name"),
            "anomaly_days": a.get("anomaly_days"), "date_summary": a.get("date_summary"),
            "detail": str(a.get("detail") or "")[:500],
        } for a in top],
        "errors": list(data.get("errors") or [])[:10],
    }


# ------------------------------------------------------------------ 3. 业财对账差异
def collect_reconcile_stats(month: str) -> dict[str, Any]:
    from . import reconcile
    try:
        data = reconcile.get_reconciliation(days=60, refresh=False, trigger_type="auto")
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "reason": f"业财对账结果获取失败: {exc}"}
    summary = data.get("summary") or {}
    items = data.get("items") or []
    mismatches = []
    for x in items:
        status = x.get("status")
        sev = x.get("severity")
        if status == "matched" or sev not in ("P0", "P1"):
            continue
        diag = x.get("diagnostic") or {}
        kind = diag.get("kind") or ""
        mismatches.append({
            "id": x.get("id"), "name": x.get("name"), "domain": x.get("domain"),
            "metric_code": x.get("metric_code"), "metric_val": x.get("metric_adj", x.get("metric_val")),
            "fin_val": x.get("fin_val"), "diff": x.get("diff"), "diff_pct": x.get("diff_pct"),
            "unit": x.get("unit") or "元", "status": status, "severity": sev,
            "fin_source": x.get("fin_source"),
            "diagnostic_kind": kind,
            "diagnostic_label": DIAGNOSTIC_CAUSE_LABELS.get(kind, diag.get("label") or kind or "待核查"),
            "diagnostic_detail": str(diag.get("detail") or "")[:400],
            "caliber_note": str(x.get("caliber_note") or "")[:400],
        })
    diag_counter = Counter(m["diagnostic_label"] for m in mismatches)
    domain_counter = Counter(m.get("domain") or "其他" for m in mismatches)
    matched_cnt = _as_int(summary.get("matched"))
    mismatch_cnt = _as_int(summary.get("mismatch_total"))
    active_cnt = matched_cnt + mismatch_cnt
    eff_pass_rate = round(matched_cnt / active_cnt * 100.0, 1) if active_cnt > 0 else _as_float(summary.get("pass_rate"))
    return {
        "available": True,
        "is_snapshot": True,
        "note": f"业财对账为生成报告时点的最新基准日快照（基准日 {data.get('target_date') or data.get('ref_date')}），通过率按有效有数规则（{matched_cnt}/{active_cnt}）计算。",
        "ref_date": data.get("ref_date"), "target_date": data.get("target_date"),
        "generated_at": data.get("generated_at"), "rmb_only": data.get("rmb_only", True),
        "summary": summary,
        "total_rules": _as_int(summary.get("total_rules")),
        "matched": matched_cnt,
        "mismatch_total": mismatch_cnt,
        "p0": _as_int(summary.get("p0")), "p1": _as_int(summary.get("p1")),
        "missing_cnt": _as_int(summary.get("missing_cnt")),
        "shift_suspected_cnt": _as_int(summary.get("shift_suspected_cnt")),
        "pass_rate": eff_pass_rate,
        "mismatches": mismatches,
        "by_domain": dict(domain_counter),
        "by_diagnostic": dict(diag_counter),
        "systemic_alerts": data.get("systemic_alerts") or [],
        "errors": list(data.get("errors") or [])[:10],
    }


# ------------------------------------------------------------------ 4. 智能运维与数据智能体平台运维台账
def collect_ops_stats(month: str) -> dict[str, Any]:
    path = _ops_db_path()
    if not path.is_file():
        return {"available": False, "reason": f"未找到自动运维台账 {path}"}
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=8)
        conn.row_factory = sqlite3.Row
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "reason": f"自动运维台账不可读: {exc}"}
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        m = _validate_month(month)
        actions: list[dict[str, Any]] = []
        if "ops_actions" in tables:
            for r in conn.execute(
                "SELECT id, run_id, action_date, category, action_type, target, mode, actor, status, summary, "
                "before_json, after_json, rollback_sql, saved_minutes, created_at FROM ops_actions "
                "WHERE SUBSTR(COALESCE(action_date,created_at),1,7)=? ORDER BY created_at DESC", (m,)
            ):
                d = dict(r)
                after = _json_loads(d.get("after_json"), {})
                before = _json_loads(d.get("before_json"), {})
                diag = {}
                proof = after.get("proof") if isinstance(after, dict) else None
                if isinstance(proof, dict) and isinstance(proof.get("diagnostic"), dict):
                    diag = proof["diagnostic"]
                elif isinstance(after, dict) and isinstance(after.get("diagnostic"), dict):
                    diag = after["diagnostic"]
                d["after"] = after
                d["before"] = before
                d["after_json"] = None
                d["before_json"] = None
                d["ai_diagnosis"] = str((after or {}).get("ai_diagnosis") or "").strip()
                d["diagnostic_kind"] = str(diag.get("kind") or "")
                d["diagnostic_label"] = DIAGNOSTIC_CAUSE_LABELS.get(d["diagnostic_kind"], str(diag.get("label") or ""))
                d["diagnostic_detail"] = str(diag.get("detail") or "")[:300]
                d["action_label"] = ACTION_LABELS.get(d.get("action_type") or "", d.get("action_type") or "")
                d["category_label"] = CATEGORY_LABELS.get(d.get("category") or "", d.get("category") or "")
                d["saved_minutes"] = _as_int(d.get("saved_minutes"))
                actions.append(d)

        issues: list[dict[str, Any]] = []
        if "ops_issues" in tables:
            for r in conn.execute(
                "SELECT issue_key, category, severity, title, target, status, detail_json, ai_diagnosis, "
                "suggested_action, last_action_id, occurrences, first_seen_at, last_seen_at, resolved_at, resolved_by "
                "FROM ops_issues WHERE SUBSTR(first_seen_at,1,7)=? OR SUBSTR(last_seen_at,1,7)=? OR SUBSTR(resolved_at,1,7)=? "
                "ORDER BY last_seen_at DESC", (m, m, m)
            ):
                d = dict(r)
                d["category_label"] = ISSUE_CATEGORY_LABELS.get(d.get("category") or "", d.get("category") or "")
                d["occurrences"] = _as_int(d.get("occurrences"))
                issues.append(d)

        das_events: list[dict[str, Any]] = []
        if "ops_das_events" in tables:
            for r in conn.execute(
                "SELECT event_key, audit_id, interface_id, api_name, version, audit_type, status, reason, "
                "completed_at, event_date FROM ops_das_events WHERE SUBSTR(COALESCE(event_date,completed_at),1,7)=? "
                "ORDER BY completed_at DESC", (m,)
            ):
                das_events.append(dict(r))

        runs: list[dict[str, Any]] = []
        if "ops_runs" in tables:
            for r in conn.execute(
                "SELECT id, run_date, trigger_mode, scope, actor, started_at, finished_at, status, "
                "actions_auto, actions_manual, issues_open, saved_minutes, summary_text, ai_brief "
                "FROM ops_runs WHERE SUBSTR(run_date,1,7)=? ORDER BY started_at DESC", (m,)
            ):
                runs.append(dict(r))
        briefs: list[dict[str, Any]] = []
        if "ops_daily_briefs" in tables:
            for r in conn.execute(
                "SELECT stat_date, brief_text, generated_at FROM ops_daily_briefs WHERE SUBSTR(stat_date,1,7)=? "
                "ORDER BY stat_date DESC", (m,)
            ):
                briefs.append(dict(r))
    except Exception as exc:  # noqa: BLE001
        logger.warning("读取自动运维台账失败: %s", exc)
        return {"available": False, "reason": f"自动运维台账读取失败: {exc}"}
    finally:
        conn.close()

    act_by_cat = Counter(a.get("category") or "" for a in actions)
    act_by_type = Counter(a.get("action_type") or "" for a in actions)
    act_by_mode = Counter(a.get("mode") or "" for a in actions)
    act_by_status = Counter(a.get("status") or "" for a in actions)
    diagnosed_actions = [a for a in actions if a.get("ai_diagnosis")]
    diag_label_counter = Counter(a["diagnostic_label"] for a in actions if a.get("diagnostic_label"))
    saved_minutes = sum(a.get("saved_minutes", 0) for a in actions)
    issue_by_cat = Counter(i.get("category") or "" for i in issues)
    issue_by_status = Counter(i.get("status") or "" for i in issues)
    issue_by_sev = Counter(i.get("severity") or "" for i in issues)
    resolved_in_month = [i for i in issues if str(i.get("resolved_at") or "").startswith(m)]
    open_issues = [i for i in issues if i.get("status") == "open"]
    auto_resolved = [i for i in issues if i.get("status") == "auto_resolved"]

    def _issue_items(cat: str) -> list[dict[str, Any]]:
        out = []
        for i in issues:
            if i.get("category") != cat:
                continue
            out.append({
                "issue_key": i.get("issue_key"), "category": i.get("category"),
                "category_label": i.get("category_label"), "severity": i.get("severity"),
                "title": i.get("title"), "target": i.get("target"), "status": i.get("status"),
                "occurrences": i.get("occurrences"), "first_seen_at": i.get("first_seen_at"),
                "last_seen_at": i.get("last_seen_at"), "resolved_at": i.get("resolved_at"),
                "ai_diagnosis": (i.get("ai_diagnosis") or "")[:600],
                "suggested_action": i.get("suggested_action") or "",
            })
        return out

    def _action_items(cat: str) -> list[dict[str, Any]]:
        return [{
            "id": a.get("id"), "action_date": a.get("action_date"), "category": a.get("category"),
            "category_label": a.get("category_label"), "action_type": a.get("action_type"),
            "action_label": a.get("action_label"), "target": a.get("target"), "mode": a.get("mode"),
            "status": a.get("status"), "summary": a.get("summary"),
            "saved_minutes": a.get("saved_minutes"), "diagnostic_label": a.get("diagnostic_label"),
            "diagnostic_detail": a.get("diagnostic_detail"), "ai_diagnosis": a.get("ai_diagnosis")[:600],
        } for a in actions if a.get("category") == cat]

    ai_diagnoses = [{
        "issue_key": i.get("issue_key"), "category": i.get("category"),
        "category_label": i.get("category_label"), "severity": i.get("severity"),
        "title": i.get("title"), "target": i.get("target"), "status": i.get("status"),
        "ai_diagnosis": i.get("ai_diagnosis"),
    } for i in issues if i.get("ai_diagnosis")][:15]

    return {
        "available": True,
        "month": m,
        "actions": {
            "total": len(actions), "auto": _as_int(act_by_mode.get("auto", 0)),
            "manual": _as_int(act_by_mode.get("manual", 0)),
            "by_category": dict(act_by_cat), "by_action_type": dict(act_by_type),
            "by_mode": dict(act_by_mode), "by_status": dict(act_by_status),
            "saved_minutes": saved_minutes,
            "ai_diagnosis_cnt": len(diagnosed_actions),
            "diagnostic_labels": dict(diag_label_counter),
            "items": [{
                "id": a.get("id"), "action_date": a.get("action_date"),
                "category": a.get("category"), "category_label": a.get("category_label"),
                "action_type": a.get("action_type"), "action_label": a.get("action_label"),
                "target": a.get("target"), "mode": a.get("mode"), "status": a.get("status"),
                "summary": a.get("summary"), "saved_minutes": a.get("saved_minutes"),
                "diagnostic_label": a.get("diagnostic_label"), "diagnostic_detail": a.get("diagnostic_detail"),
                "ai_diagnosis": (a.get("ai_diagnosis") or "")[:400],
            } for a in actions[:80]],
        },
        "issues": {
            "total": len(issues), "open": len(open_issues), "auto_resolved": len(auto_resolved),
            "resolved_in_month": len(resolved_in_month),
            "by_category": dict(issue_by_cat), "by_status": dict(issue_by_status),
            "by_severity": dict(issue_by_sev),
            "items": [{
                "issue_key": i.get("issue_key"), "category": i.get("category"),
                "category_label": i.get("category_label"), "severity": i.get("severity"),
                "title": i.get("title"), "target": i.get("target"), "status": i.get("status"),
                "occurrences": i.get("occurrences"), "first_seen_at": i.get("first_seen_at"),
                "last_seen_at": i.get("last_seen_at"), "resolved_at": i.get("resolved_at"),
                "ai_diagnosis": (i.get("ai_diagnosis") or "")[:400],
                "suggested_action": i.get("suggested_action") or "",
            } for i in issues[:80]],
            "resolved_items": [{
                "issue_key": i.get("issue_key"), "title": i.get("title"), "target": i.get("target"),
                "category": i.get("category"), "category_label": i.get("category_label"),
                "severity": i.get("severity"), "status": i.get("status"),
                "resolved_at": i.get("resolved_at"),
            } for i in resolved_in_month[:30]],
        },
        "schedule": {
            "action_count": _as_int(act_by_cat.get("dsmp", 0)),
            "issue_count": _as_int(issue_by_cat.get("dsmp", 0)),
            "resolved_issue_count": sum(1 for i in issues if i.get("category") == "dsmp" and i.get("status") == "auto_resolved"),
            "actions": _action_items("dsmp"),
            "issues": _issue_items("dsmp"),
        },
        "tech": {
            "action_count": _as_int(act_by_cat.get("tech", 0)),
            "issue_count": _as_int(issue_by_cat.get("tech", 0)),
            "actions": _action_items("tech"),
            "issues": _issue_items("tech"),
        },
        "quality": {
            "action_count": _as_int(act_by_cat.get("quality", 0)),
            "issue_count": _as_int(issue_by_cat.get("quality", 0)),
            "resolved_issue_count": sum(1 for i in issues if i.get("category") == "quality" and i.get("status") == "auto_resolved"),
            "actions": _action_items("quality"),
            "issues": _issue_items("quality"),
        },
        "reconcile": {
            "action_count": _as_int(act_by_cat.get("reconcile", 0)),
            "issue_count": _as_int(issue_by_cat.get("reconcile", 0)),
            "actions": _action_items("reconcile"),
            "issues": _issue_items("reconcile"),
            "diagnostic_labels": {
                a.get("diagnostic_label") or "未分类": 1
                for a in actions if a.get("category") == "reconcile" and a.get("diagnostic_label")
            },
        },
        "bf": {"action_count": _as_int(act_by_cat.get("bf_migrate", 0)), "actions": _action_items("bf_migrate")},
        "das": {
            "action_count": _as_int(act_by_cat.get("das", 0)),
            "event_count": len(das_events),
            "events": das_events[:30],
            "actions": _action_items("das"),
        },
        "runs": {"count": len(runs), "latest": runs[0] if runs else None},
        "briefs": briefs[:5],
        "ai_diagnoses": ai_diagnoses,
    }


# ------------------------------------------------------------------ 5. 中台原管控平台与补录平台
_DM_SCRIPT = r'''
import json, sys
import db_dm
month = sys.argv[1] if len(sys.argv) > 1 else ""
out = {}
def q(name, sql, params=None):
    try:
        rows = db_dm.query(sql, params or None)
        out[name] = {"ok": True, "rows": rows}
    except Exception as e:
        out[name] = {"ok": False, "error": str(e)[:200]}

q("audit_month",
  "SELECT EXECUTE_STATUS, AUDIT_STATUS, COUNT(*) AS N FROM gdgp_dataquality.T_AUDIT_RECORD "
  "WHERE SUBSTR(CAST(CREATE_TIME AS VARCHAR(20)),1,7)=? GROUP BY EXECUTE_STATUS, AUDIT_STATUS", [month])
q("audit_all", "SELECT COUNT(*) AS N, MIN(CREATE_TIME) AS FIRST_AT, MAX(CREATE_TIME) AS LAST_AT FROM gdgp_dataquality.T_AUDIT_RECORD")
q("imp_month",
  "SELECT LOG_TYPE, LOG_RESULT, COUNT(*) AS N FROM gdgp_dataquality.T_IMP_LOG "
  "WHERE SUBSTR(CAST(CREATE_TIME AS VARCHAR(20)),1,7)=? GROUP BY LOG_TYPE, LOG_RESULT", [month])
q("imp_all", "SELECT COUNT(*) AS N FROM gdgp_dataquality.T_IMP_LOG")
q("question_cnt", "SELECT COUNT(*) AS N FROM gdgp_dataquality.T_QUESTION_REGISTRATION")
q("flow_cnt", "SELECT COUNT(*) AS N FROM gdgp_dataquality.T_FLOW_INFO")
q("cur_snapshot",
  "SELECT CK_RESULT, COUNT(*) AS N, SUM(COALESCE(CG_CHECK_DETAIL_SUM,0)) AS BAD, "
  "MIN(CG_STAR_TIME) AS FIRST_AT, MAX(CG_STAR_TIME) AS LAST_AT FROM gdgp_dataquality.T_CHECK_RESULT_CUR "
  "GROUP BY CK_RESULT")
q("cur_by_class",
  "SELECT c.CK_NAME, COUNT(*) AS N, SUM(CASE WHEN res.CK_RESULT=0 THEN 1 ELSE 0 END) AS FAIL_N "
  "FROM gdgp_dataquality.T_CHECK_RESULT_CUR res "
  "JOIN gdgp_dataquality.T_CHECK_RULE r ON r.ID=res.CG_RULE_ID "
  "LEFT JOIN gdgp_dataquality.T_CHECK_RULE_CLS c ON c.ID=r.CK_RULE_TYPE_ID "
  "GROUP BY c.CK_NAME ORDER BY N DESC")
q("log_month",
  "SELECT COUNT(*) AS N FROM gdgp_dataquality.T_CHECK_RESULT_LOG "
  "WHERE SUBSTR(CAST(CREATE_TIME AS VARCHAR(20)),1,7)=?", [month])
q("makeup_tasks", "SELECT COUNT(*) AS N FROM gdgp_datamakeup.DM_TASK_BASIC_CONFIG_INFO WHERE DELETED=0")
q("makeup_tasks_month",
  "SELECT COUNT(*) AS N FROM gdgp_datamakeup.DM_TASK_BASIC_CONFIG_INFO WHERE DELETED=0 "
  "AND SUBSTR(CAST(CREATE_TIME AS VARCHAR(20)),1,7)=?", [month])
q("makeup_templates", "SELECT COUNT(*) AS N FROM gdgp_datamakeup.DM_SUPPLEMENT_TEMPLATE_INFO WHERE DELETED=0")
q("makeup_tables", "SELECT COUNT(*) AS N FROM gdgp_datamakeup.DM_SUPPLEMENT_TABLE_INFO WHERE DELETED=0")
q("makeup_files", "SELECT COUNT(*) AS N FROM gdgp_datamakeup.DM_SUPPLEMENT_FILE_INFO")
q("makeup_indexes", "SELECT COUNT(*) AS N FROM gdgp_datamakeup.DM_SUPPLEMENT_INDEX_INFO")
q("report_tasks", "SELECT COUNT(*) AS N FROM gdgp_dataquality.T_REPORT_TASK")
q("report_tasks_month",
  "SELECT COUNT(*) AS N FROM gdgp_dataquality.T_REPORT_TASK WHERE SUBSTR(CAST(CREATE_TIME AS VARCHAR(20)),1,7)=?", [month])
q("report_files", "SELECT COUNT(*) AS N FROM gdgp_dataquality.T_REPORT_FILE")
print(json.dumps(out, ensure_ascii=False))
'''


def collect_middle_platform_stats(month: str) -> dict[str, Any]:
    m = _validate_month(month)
    app_dir = Path(__file__).resolve().parent.parent
    adms = Path(os.environ.get("MQ_ADMS_DIR") or (app_dir.parent / "adms-studio"))
    interpreter = adms / ".venv" / "bin" / "python"
    if not interpreter.is_file() or not (adms / "db_dm.py").is_file():
        return {"available": False, "reason": f"未找到同机 adms-studio 达梦只读连接（{adms}）"}
    try:
        run = subprocess.run(
            [str(interpreter), "-", m], input=_DM_SCRIPT, cwd=str(adms), capture_output=True,
            text=True, encoding="utf-8", timeout=45, check=True,
        )
        line = (run.stdout or "").strip().splitlines()[-1] if (run.stdout or "").strip() else "{}"
        raw = json.loads(line)
    except Exception as exc:  # noqa: BLE001
        logger.warning("中台原管控平台统计读取失败: %s", exc)
        return {"available": False, "reason": f"中台原管控平台（达梦）读取失败: {exc}"}

    def _rows(name: str) -> list[dict[str, Any]]:
        item = raw.get(name) or {}
        return item.get("rows", []) if item.get("ok") else []

    def _one(name: str, key: str = "N") -> int:
        rows = _rows(name)
        return _as_int(rows[0].get(key)) if rows else 0

    cur_rows = _rows("cur_snapshot")
    cur_pass = sum(_as_int(r.get("N")) for r in cur_rows if str(r.get("CK_RESULT")) == "1")
    cur_fail = sum(_as_int(r.get("N")) for r in cur_rows if str(r.get("CK_RESULT")) == "0")
    cur_bad = sum(_as_int(r.get("BAD")) for r in cur_rows)
    cur_first = min((str(r.get("FIRST_AT")) for r in cur_rows if r.get("FIRST_AT")), default="")
    cur_last = max((str(r.get("LAST_AT")) for r in cur_rows if r.get("LAST_AT")), default="")
    audit_rows = _rows("audit_month")
    audit_by_status = [{
        "execute_status": r.get("EXECUTE_STATUS"), "audit_status": r.get("AUDIT_STATUS"),
        "count": _as_int(r.get("N")),
    } for r in audit_rows]
    audit_all = _rows("audit_all")
    audit_all_cnt = _as_int(audit_all[0].get("N")) if audit_all else 0
    audit_first = str(audit_all[0].get("FIRST_AT") or "") if audit_all else ""
    audit_last = str(audit_all[0].get("LAST_AT") or "") if audit_all else ""
    imp_rows = _rows("imp_month")
    imp_by_result = [{"log_type": r.get("LOG_TYPE"), "result": r.get("LOG_RESULT"), "count": _as_int(r.get("N"))} for r in imp_rows]
    errors = [f"{k}: {(v or {}).get('error')}" for k, v in raw.items() if isinstance(v, dict) and not v.get("ok")]
    return {
        "available": True,
        "month": m,
        "note": "原中台数据管控平台与补录平台台账，通过同机 adms-studio 只读达梦连接采集；原平台最近结果为快照，与本月新平台规则口径不同，单独列示不叠加。",
        "audit_records": {
            "month_count": sum(x["count"] for x in audit_by_status),
            "by_status": audit_by_status,
            "all_time_count": audit_all_cnt,
            "first_at": audit_first, "last_at": audit_last,
        },
        "rule_import_logs": {
            "month_count": sum(x["count"] for x in imp_by_result),
            "by_result": imp_by_result,
            "all_time_count": _one("imp_all"),
        },
        "quality_results_snapshot": {
            "total": cur_pass + cur_fail, "pass_cnt": cur_pass, "fail_cnt": cur_fail,
            "violation_rows": cur_bad, "first_at": cur_first, "last_at": cur_last,
            "by_class": [{
                "name": r.get("CK_NAME") or "未分类", "total": _as_int(r.get("N")),
                "fail_cnt": _as_int(r.get("FAIL_N")),
            } for r in _rows("cur_by_class")],
        },
        "log_month_count": _one("log_month"),
        "question_registration_count": _one("question_cnt"),
        "flow_count": _one("flow_cnt"),
        "makeup_platform": {
            "active_tasks": _one("makeup_tasks"), "month_new_tasks": _one("makeup_tasks_month"),
            "active_templates": _one("makeup_templates"), "active_tables": _one("makeup_tables"),
            "files": _one("makeup_files"), "indexes": _one("makeup_indexes"),
        },
        "report_tasks": {
            "total": _one("report_tasks"), "month_new": _one("report_tasks_month"),
            "files": _one("report_files"),
        },
        "errors": errors[:10],
    }


# ------------------------------------------------------------------ 6. 账务调账与手工调整
def collect_adjustment_stats(month: str) -> dict[str, Any]:
    b = _month_bounds(month)
    out: dict[str, Any] = {"available": True, "month": month, "errors": []}

    def _safe(name: str, fn):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            out["errors"].append(f"{name}: {str(exc)[:180]}")
            logger.warning("调账统计读取失败 %s: %s", name, exc)
            return None

    def _voucher_summary():
        rows = db.fetch_all(
            "SELECT COUNT(*), COUNT(DISTINCT VCHR_ENTRY_VCHR_NO), "
            "COALESCE(SUM(CASE WHEN VCHR_ENTRY_AMT > 0 THEN VCHR_ENTRY_AMT ELSE 0 END), 0), "
            "COALESCE(SUM(ABS(VCHR_ENTRY_AMT)), 0), "
            "SUM(CASE WHEN VCHR_ENTRY_SUMR LIKE '%错%' THEN 1 ELSE 0 END), MIN(VCHR_DT), MAX(VCHR_DT) "
            "FROM dwd.dwd_trad_oth_vchr_entry WHERE VCHR_DT >= ? AND VCHR_DT < ? "
            "AND VCHR_ENTRY_SUMR LIKE '%调账%'",
            (b["start"], b["end_exclusive"]),
        )
        r = rows[0] if rows else None
        if not r:
            return {"entries": 0, "vouchers": 0, "debit_amount": 0.0, "abs_amount": 0.0,
                    "error_related_entries": 0, "min_dt": "", "max_dt": ""}
        return {
            "entries": _as_int(r[0]), "vouchers": _as_int(r[1]),
            "debit_amount": _as_float(r[2]), "abs_amount": _as_float(r[3]),
            "error_related_entries": _as_int(r[4]),
            "min_dt": str(r[5] or ""), "max_dt": str(r[6] or ""),
        }

    def _voucher_days():
        rows = db.fetch_all(
            "SELECT VCHR_DT, COUNT(*), COUNT(DISTINCT VCHR_ENTRY_VCHR_NO) FROM dwd.dwd_trad_oth_vchr_entry "
            "WHERE VCHR_DT >= ? AND VCHR_DT < ? AND VCHR_ENTRY_SUMR LIKE '%调账%' "
            "GROUP BY VCHR_DT ORDER BY VCHR_DT DESC LIMIT 15", (b["start"], b["end_exclusive"])
        )
        return [{"date": str(r[0] or ""), "entries": _as_int(r[1]), "vouchers": _as_int(r[2])} for r in rows]

    def _voucher_samples():
        rows = db.fetch_all(
            "SELECT VCHR_ENTRY_VCHR_NO, VCHR_DT, VCHR_ENTRY_SUMR, VCHR_ENTRY_AMT, SUBJ_ID, BOOK_DR_CR_FLAG "
            "FROM dwd.dwd_trad_oth_vchr_entry WHERE VCHR_DT >= ? AND VCHR_DT < ? "
            "AND VCHR_ENTRY_SUMR LIKE '%调账%' ORDER BY VCHR_DT DESC, VCHR_ENTRY_ENTRY_NO LIMIT 12",
            (b["start"], b["end_exclusive"]),
        )
        return [{
            "voucher_no": str(r[0] or ""), "date": str(r[1] or ""), "summary": str(r[2] or "")[:300],
            "amount": _as_float(r[3]), "subject": str(r[4] or ""), "dc": str(r[5] or ""),
        } for r in rows]

    def _manual_adjust():
        total = db.fetch_all(
            "SELECT COUNT(*), COUNT(DISTINCT KM_XL), MIN(DATA_DT), MAX(DATA_DT) FROM ads.ads_manual_adjust"
        )[0]
        month_rows = db.fetch_all(
            "SELECT COUNT(*), COUNT(DISTINCT KM_XL) FROM ads.ads_manual_adjust WHERE SUBSTR(ETL_DATE,1,6)=?",
            (month.replace("-", ""),),
        )[0]
        latest = db.fetch_all(
            "SELECT KM_XL, QM_YE, DATA_DT FROM ads.ads_manual_adjust ORDER BY ETL_DATE DESC, KM_XL LIMIT 15"
        )
        return {
            "all_rows": _as_int(total[0]), "distinct_items": _as_int(total[1]),
            "min_data_dt": str(total[2] or ""), "max_data_dt": str(total[3] or ""),
            "month_rows": _as_int(month_rows[0]), "month_distinct_items": _as_int(month_rows[1]),
            "latest_items": [{"item": str(r[0] or ""), "value": str(r[1] or ""), "data_dt": str(r[2] or "")} for r in latest],
        }

    def _off_balance_interest():
        month_row = db.fetch_all(
            "SELECT COUNT(*), COALESCE(SUM(CAST(COALESCE(NULLIF(BWJXJE,''),'0') AS DECIMAL(20,2))), 0) "
            "FROM rec.rec_jds_qt_qxmx_off WHERE SUBSTR(JXRQ,1,7)=?", (month,)
        )[0]
        latest = db.fetch_all(
            "SELECT SUBSTR(JXRQ,1,7) AS ym, COUNT(*) AS n FROM rec.rec_jds_qt_qxmx_off "
            "GROUP BY SUBSTR(JXRQ,1,7) ORDER BY ym DESC LIMIT 1"
        )
        return {
            "month_rows": _as_int(month_row[0]), "month_amount": _as_float(month_row[1]),
            "latest_month": str(latest[0][0]) if latest else "", "latest_month_rows": _as_int(latest[0][1]) if latest else 0,
        }

    out["voucher_adjustments"] = _safe("voucher_summary", _voucher_summary) or {}
    out["voucher_by_day"] = _safe("voucher_days", _voucher_days) or []
    out["voucher_samples"] = _safe("voucher_samples", _voucher_samples) or []
    out["manual_adjust"] = _safe("manual_adjust", _manual_adjust) or {}
    out["off_balance_interest"] = _safe("off_balance_interest", _off_balance_interest) or {}
    out["note"] = ("账务调账按凭证摘要含“调账”的凭证统计（dwd.dwd_trad_oth_vchr_entry，VCHR_DT 落在本月），"
                   "金额规模取正向分录合计、另附分录绝对值合计；ads.ads_manual_adjust 为预算执行手工调整项最新快照。")
    return out


# ------------------------------------------------------------------ 7. 汇总与智能分析
def _rule_runs_in_month(month: str) -> list[dict[str, Any]]:
    try:
        return gov_store.query_all(
            "SELECT * FROM recon_runs WHERE SUBSTR(executed_at,1,7)=? ORDER BY id DESC", (month,)
        )
    except Exception:  # noqa: BLE001
        return []


def _build_problem_categories(rules: dict[str, Any], alerts: dict[str, Any], rec: dict[str, Any],
                              ops: dict[str, Any], middle: dict[str, Any], adj: dict[str, Any]) -> list[dict[str, Any]]:
    cats: list[dict[str, Any]] = []
    ft = rules.get("failed_by_type") or {}
    enum_count = _as_int(ft.get("码值合法性", 0))
    key_count = _as_int(ft.get("非空", 0)) + _as_int(ft.get("唯一性", 0))
    len_count = _as_int(ft.get("长度", 0))
    other_count = max(0, _as_int(rules.get("fail_cnt", 0)) - enum_count - key_count - len_count)

    def _top_rules(rule_type_label: str) -> list[str]:
        return [x["name"] for x in (rules.get("top_findings") or []) if x.get("rule_type_label") == rule_type_label][:3]

    if enum_count or rules.get("available"):
        cats.append({
            "key": "rule_enum", "label": "码值/枚举合规问题", "count": enum_count,
            "unit": "条规则", "severity": "P1", "source": "质量检核规则",
            "examples": _top_rules("码值合法性"),
            "note": "字段取值不在联动的标准码表/字段枚举范围内或码值字典缺口、落标失配。",
        })
    if key_count or rules.get("available"):
        cats.append({
            "key": "rule_keys", "label": "主键/非空与唯一性问题", "count": key_count,
            "unit": "条规则", "severity": "P1", "source": "质量检核规则",
            "examples": _top_rules("非空") + _top_rules("唯一性"),
            "note": "声明主键字段空值或联合主键重复。",
        })
    if len_count or other_count:
        cats.append({
            "key": "rule_length", "label": "字段长度/其他字段规则", "count": len_count + other_count,
            "unit": "条规则", "severity": "P2", "source": "质量检核规则",
            "examples": _top_rules("长度"),
            "note": "标准长度（如统一社会信用代码 18 位）或其他字段级规则未通过。",
        })
    if alerts.get("available"):
        cats.append({
            "key": "trend_alerts", "label": "质量趋势预警", "count": _as_int(alerts.get("total", 0)),
            "unit": "项预警", "severity": "P0/P1", "source": "质量预警扫描",
            "examples": [f"[{a.get('severity')}] {a.get('object_name') or a.get('object_code')}" for a in (alerts.get("top_alerts") or [])[:3]],
            "note": "DWS/DWD/ODS 数值异动、行数异动、缺日、停更、脏数据与空表预警。",
        })
    if rec.get("available"):
        cats.append({
            "key": "reconcile", "label": "业财对账差异", "count": _as_int(rec.get("mismatch_total", 0)),
            "unit": "项规则", "severity": f"P0={rec.get('p0', 0)}/P1={rec.get('p1', 0)}",
            "source": "业财对账",
            "examples": [f"{m.get('domain')}·{m.get('name')}（差额 {m.get('diff')}）" for m in (rec.get("mismatches") or [])[:3]],
            "note": "业务指标与总账科目余额差异，可能来自口径差、错期、固定尾差或手工调账。",
        })
    if ops.get("available"):
        sched = ops.get("schedule") or {}
        cats.append({
            "key": "schedule", "label": "调度问题", "count": _as_int(sched.get("issue_count", 0)),
            "unit": "项", "severity": "P1", "source": "自动运维智能体",
            "examples": [i.get("title") for i in (sched.get("issues") or [])[:3]],
            "note": "调度失败/元数据门禁/僵尸实例等，自动运维智能体自动重跑或修复。",
        })
        tech = ops.get("tech") or {}
        cats.append({
            "key": "tech", "label": "技术/服务故障", "count": _as_int(tech.get("issue_count", 0)),
            "unit": "项", "severity": "P2", "source": "自动运维智能体",
            "examples": [i.get("title") for i in (tech.get("issues") or [])[:3]],
            "note": "自研应用假死与日志报错聚类。",
        })
    if middle.get("available"):
        snap = middle.get("quality_results_snapshot") or {}
        cats.append({
            "key": "old_platform", "label": "原管控平台存量未通过（快照）", "count": _as_int(snap.get("fail_cnt", 0)),
            "unit": "条规则", "severity": "存量", "source": "中台原管控平台",
            "examples": [f"{x.get('name')}（未通过 {x.get('fail_cnt')} / {x.get('total')}）"
                         for x in (snap.get("by_class") or []) if _as_int(x.get("fail_cnt")) > 0][:3],
            "note": f"原平台最近结果快照截至 {snap.get('last_at') or '—'}，单独列示不与新平台规则叠加。",
        })
    if adj.get("available"):
        va = adj.get("voucher_adjustments") or {}
        cats.append({
            "key": "account_adjustment", "label": "账务调账记录", "count": _as_int(va.get("entries", 0)),
            "unit": "笔分录", "severity": "观察项", "source": "总账凭证",
            "examples": [f"{x.get('date')} {x.get('summary')[:40]}（{x.get('amount')}）" for x in (adj.get("voucher_samples") or [])[:3]],
            "note": f"凭证摘要含“调账”的分录，涉及 {va.get('vouchers', 0)} 张凭证、借方金额 {va.get('debit_amount', 0):,.2f} 元；属于处理/成因线索而非质量问题计数。",
        })
    return cats


def _build_channel_summary(rules: dict[str, Any], alerts: dict[str, Any], rec: dict[str, Any],
                           ops: dict[str, Any], middle: dict[str, Any], adj: dict[str, Any],
                           recon_runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    channels: list[dict[str, Any]] = []
    if rules.get("available"):
        channels.append({
            "channel": "quality_rules", "label": "质量检核规则执行",
            "count": rules.get("round_count", 0), "unit": "轮",
            "status": "ok",
            "detail": f"本月 {rules.get('round_count', 0)} 轮、覆盖 {rules.get('evaluated', 0)} 条规则；"
                      f"最新通过 {rules.get('pass_cnt', 0)} / 未通过 {rules.get('fail_cnt', 0)} / 异常 {rules.get('error_cnt', 0)} / 无数据 {rules.get('no_data_cnt', 0)}；"
                      f"首轮未通过 {rules.get('first_fail_cnt', 0)} 条，已转为通过 {rules.get('resolved_cnt', 0)} 条。",
        })
    if ops.get("available"):
        a = ops.get("actions") or {}
        for cat, key in (("dsmp", "schedule"), ("quality", "quality"), ("reconcile", "reconcile"), ("tech", "tech")):
            sub = ops.get(key) or {}
            channels.append({
                "channel": f"ops_{cat}", "label": CATEGORY_LABELS.get(cat, cat),
                "count": _as_int(sub.get("action_count", 0)), "unit": "次措施",
                "status": "ok",
                "detail": f"执行 {sub.get('action_count', 0)} 次；关联问题 {sub.get('issue_count', 0)} 项"
                          + (f"，自动闭环 {sub.get('resolved_issue_count', 0)} 项" if sub.get("resolved_issue_count") is not None else ""),
            })
        bf = ops.get("bf") or {}
        channels.append({
            "channel": "ops_bf", "label": "临时表治理（bf 库）",
            "count": _as_int(bf.get("action_count", 0)), "unit": "次措施", "status": "ok",
            "detail": "临时表无损迁移/恢复至 bf 库并留存回滚 SQL。",
        })
        das = ops.get("das") or {}
        channels.append({
            "channel": "ops_das", "label": "DAS 数据服务审批",
            "count": _as_int(das.get("event_count", 0)), "unit": "笔",
            "status": "ok", "detail": f"DAS 审批事件 {das.get('event_count', 0)} 笔，动作 {das.get('action_count', 0)} 次。",
        })
        ch = ops.get("issues") or {}
        channels.append({
            "channel": "ops_issues", "label": "自动运维问题台账闭环",
            "count": _as_int(ch.get("auto_resolved", 0)), "unit": "项自动闭环",
            "status": "ok",
            "detail": f"台账问题 {ch.get('total', 0)} 项（待关注 {ch.get('open', 0)} / 自动闭环 {ch.get('auto_resolved', 0)}），本月解决 {ch.get('resolved_in_month', 0)} 项。",
        })
    if middle.get("available"):
        au = middle.get("audit_records") or {}
        imp = middle.get("rule_import_logs") or {}
        mk = middle.get("makeup_platform") or {}
        channels.append({
            "channel": "gdgp_audit", "label": "原管控平台问题下发/审核流转",
            "count": _as_int(au.get("month_count", 0)), "unit": "条记录",
            "status": "ok",
            "detail": f"本月 {au.get('month_count', 0)} 条；历史累计 {au.get('all_time_count', 0)} 条"
                      f"（{au.get('first_at') or '—'} ~ {au.get('last_at') or '—'}）。",
        })
        channels.append({
            "channel": "gdgp_import", "label": "原管控平台规则导入",
            "count": _as_int(imp.get("month_count", 0)), "unit": "条记录",
            "status": "ok", "detail": f"本月 {imp.get('month_count', 0)} 条，历史累计 {imp.get('all_time_count', 0)} 条。",
        })
        channels.append({
            "channel": "gdgp_makeup", "label": "数据补录平台",
            "count": _as_int(mk.get("active_tasks", 0)), "unit": "个在用任务",
            "status": "ok",
            "detail": f"在用任务 {mk.get('active_tasks', 0)} 个（本月新增 {mk.get('month_new_tasks', 0)}）、模板 {mk.get('active_templates', 0)} 个、补录表 {mk.get('active_tables', 0)} 张、文件 {mk.get('files', 0)}、索引 {mk.get('indexes', 0)}。",
        })
        rt = middle.get("report_tasks") or {}
        channels.append({
            "channel": "gdgp_report", "label": "原管控平台报告任务",
            "count": _as_int(rt.get("total", 0)), "unit": "个任务",
            "status": "ok", "detail": f"历史报告任务 {rt.get('total', 0)} 个（本月新增 {rt.get('month_new', 0)}），报告文件 {rt.get('files', 0)} 个。",
        })
    if adj.get("available"):
        va = adj.get("voucher_adjustments") or {}
        ma = adj.get("manual_adjust") or {}
        channels.append({
            "channel": "voucher_adjust", "label": "账务调账凭证",
            "count": _as_int(va.get("entries", 0)), "unit": "笔分录",
            "status": "ok",
            "detail": f"涉及 {va.get('vouchers', 0)} 张凭证，借方金额 {va.get('debit_amount', 0):,.2f} 元，"
                      f"其中涉“错”摘要 {va.get('error_related_entries', 0)} 笔。",
        })
        channels.append({
            "channel": "manual_adjust", "label": "预算执行手工调整项",
            "count": _as_int(ma.get("month_rows", 0)), "unit": "行",
            "status": "ok",
            "detail": f"本月快照行 {ma.get('month_rows', 0)}（{ma.get('month_distinct_items', 0)} 项）；"
                      f"最新数据日 {ma.get('max_data_dt') or '—'}，累计 {ma.get('distinct_items', 0)} 项。",
        })
    if recon_runs:
        channels.append({
            "channel": "recon_runs", "label": "业财对账重算记录",
            "count": len(recon_runs), "unit": "次",
            "status": "ok", "detail": "本月业财对账运行记录。",
        })
    return channels


def _collect_narrative_facts(payload: dict[str, Any]) -> dict[str, Any]:
    """压缩为给智能运维与数据智能体平台使用的统计事实（不含大字段）。"""
    rules = payload.get("rules") or {}
    alerts = payload.get("alerts") or {}
    rec = payload.get("reconcile") or {}
    ops = payload.get("ops") or {}
    middle = payload.get("middle_platform") or {}
    adj = payload.get("adjustments") or {}
    facts = {
        "月份": payload.get("month_label"),
        "统计区间": f"{payload.get('period_start')} ~ {payload.get('period_end')}",
        "数据截至": payload.get("as_of"),
        "质量规则检核": {
            "规则总数": rules.get("total_rules"), "未通过规则": rules.get("fail_cnt"),
            "通过规则": rules.get("pass_cnt"), "异常规则": rules.get("error_cnt"),
            "无数据规则": rules.get("no_data_cnt"), "问题行合计": rules.get("violation_rows"),
            "本月轮次": rules.get("round_count"), "首轮未通过": rules.get("first_fail_cnt"),
            "已转为通过": rules.get("resolved_cnt"), "新增未通过": rules.get("newly_failed_cnt"),
            "持续未通过": rules.get("persisting_fail_cnt"),
            "按类型": rules.get("failed_by_type"), "按层级": rules.get("failed_by_layer"),
            "按码值来源": rules.get("failed_by_domain"),
            "重点未通过规则": [{"名称": x.get("name"), "问题行": x.get("violation_rows"),
                           "问题率": x.get("violation_rate"),
                           "样例": [s.get("value") for s in (x.get("samples") or [])[:3]]}
                          for x in (rules.get("top_findings") or [])[:10]],
        },
        "质量趋势预警快照": {
            "总数": alerts.get("total"), "P0": alerts.get("p0"), "P1": alerts.get("p1"), "P2": alerts.get("p2"),
            "按层级": alerts.get("by_layer"), "按类型": alerts.get("by_category"),
            "重点预警": [{"级别": a.get("severity"), "对象": a.get("object_name") or a.get("object_code"),
                       "类型": a.get("category_label"), "说明": (a.get("detail") or "")[:120]}
                      for a in (alerts.get("top_alerts") or [])[:8]],
        },
        "业财对账": {
            "总规则": rec.get("total_rules"), "匹配": rec.get("matched"), "差异": rec.get("mismatch_total"),
            "P0": rec.get("p0"), "P1": rec.get("p1"), "通过率": rec.get("pass_rate"),
            "诊断分类": rec.get("by_diagnostic"), "按域": rec.get("by_domain"),
            "差异明细": [{"规则": m.get("name"), "域": m.get("domain"), "差额": m.get("diff"),
                       "诊断": m.get("diagnostic_label"), "说明": (m.get("diagnostic_detail") or "")[:120]}
                      for m in (rec.get("mismatches") or [])[:10]],
        },
        "自动运维处理措施": {
            "本月措施总数": (ops.get("actions") or {}).get("total"),
            "自动": (ops.get("actions") or {}).get("auto"),
            "手工": (ops.get("actions") or {}).get("manual"),
            "按类别": (ops.get("actions") or {}).get("by_category"),
            "按动作": (ops.get("actions") or {}).get("by_action_type"),
            "节省分钟": (ops.get("actions") or {}).get("saved_minutes"),
            "问题台账": {k: (ops.get("issues") or {}).get(k) for k in ("total", "open", "auto_resolved", "resolved_in_month")},
            "调度问题": {"问题数": (ops.get("schedule") or {}).get("issue_count"), "措施数": (ops.get("schedule") or {}).get("action_count"),
                     "问题": [{"标题": i.get("title"), "状态": i.get("status")} for i in (ops.get("schedule") or {}).get("issues", [])[:5]]},
            "质量处置": {"措施数": (ops.get("quality") or {}).get("action_count"), "问题数": (ops.get("quality") or {}).get("issue_count")},
            "业财处置": {"措施数": (ops.get("reconcile") or {}).get("action_count"), "问题数": (ops.get("reconcile") or {}).get("issue_count"),
                      "诊断标签": (ops.get("reconcile") or {}).get("diagnostic_labels")},
            "已有AI诊断": [{"标题": d.get("title"), "诊断": (d.get("ai_diagnosis") or "")[:180]} for d in (ops.get("ai_diagnoses") or [])[:8]],
        },
        "中台原管控平台与补录": {
            "原平台结果快照": middle.get("quality_results_snapshot"),
            "原平台下发记录": middle.get("audit_records"),
            "原平台导入日志": middle.get("rule_import_logs"),
            "补录平台": middle.get("makeup_platform"),
        },
        "账务调账与手工调整": {
            "调账凭证": adj.get("voucher_adjustments"),
            "调账样例": [{"日期": x.get("date"), "摘要": (x.get("summary") or "")[:100], "金额": x.get("amount")}
                     for x in (adj.get("voucher_samples") or [])[:6]],
            "预算执行手工调整项": {k: (adj.get("manual_adjust") or {}).get(k) for k in ("distinct_items", "max_data_dt", "month_rows", "month_distinct_items")},
        },
        "问题分类": payload.get("problem_categories"),
    }
    return facts


def _load_yuanqi_api_key() -> str:
    env_key = os.environ.get("AI_ZHONGTAI_API_KEY", "").strip()
    if env_key:
        return env_key
    path = _credentials_file()
    if not path.is_file():
        return ""
    try:
        txt = path.read_text(encoding="utf-8", errors="ignore")
        try:
            import yaml  # type: ignore
            obj = yaml.safe_load(txt) or {}
            refs = obj.get("refs") if isinstance(obj, dict) else {}
            val = (refs or {}).get("AI_ZHONGTAI_API_KEY") or (obj.get("AI_ZHONGTAI_API_KEY") if isinstance(obj, dict) else "")
            if isinstance(val, str) and val.strip():
                return val.strip()
        except Exception:  # noqa: BLE001
            pass
        unwrapped = re.sub(r"\\\r?\n[ \t]*", "", txt)
        m = re.search(r"AI_ZHONGTAI_API_KEY\s*:\s*['\"]?([^\s'\"\r\n]+)", unwrapped)
        if m:
            return m.group(1).strip()
    except OSError:
        pass
    return ""


def _call_yuanqi_ai(prompt: str, max_tokens: int = 1400, timeout: int = 120) -> tuple[str, dict[str, Any]]:
    """调用智能运维与数据智能体平台 AI 桥接（yuanqi-ai-bridge）生成月度智能分析。"""
    cfg = app_config.ai_llm_config()
    bridge = (os.environ.get(_YUANQI_BRUCE_ENV) or cfg.get("base_url") or _DEFAULT_BRIDGE_URL).rstrip("/")
    model = os.environ.get("MQ_YUANQI_MODEL") or cfg.get("model") or "enterprise-analyst"
    token = _load_yuanqi_api_key() or cfg.get("api_key", "")
    meta = {"provider": "数据智能体分析引擎", "model": model, "endpoint": bridge,
            "status": "unavailable", "error": ""}
    if not token:
        meta["error"] = "未配置外部大模型 API 令牌，已切换为内置规则分析引擎"
        return "", meta
    body = json.dumps({
        "model": model,
        "messages": [
            {"role": "system", "content": "你是企业数据中台的资深数据质量与治理专家。只能依据给定统计事实写中文分析，严禁编造数字；"
                                          "若本月仅 1 轮规则检核，不可推断修复趋势。用精炼、可执行的结论，条理清晰。"},
            {"role": "user", "content": prompt[:12000]},
        ],
        "temperature": 0.2,
        "max_tokens": max_tokens,
    }, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        f"{bridge}/v1/chat/completions", data=body,
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"},
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=timeout) as resp:
            obj = json.loads(resp.read().decode("utf-8", "replace"))
            choices = obj.get("choices") or []
            text = ""
            if choices:
                text = str((choices[0].get("message") or {}).get("content") or "").strip()
            text = re.sub(r"^```(?:markdown|md)?\s*", "", text)
            text = re.sub(r"\s*```$", "", text)
            if not text:
                meta["error"] = "智能运维与数据智能体平台返回空内容"
                return "", meta
            meta["status"] = "generated"
            return text, meta
    except Exception as exc:  # noqa: BLE001
        meta["error"] = str(exc)[:300]
        logger.warning("智能运维与数据智能体平台 AI 调用失败: %s", exc)
        return "", meta


def _build_ai_prompt(payload: dict[str, Any]) -> str:
    facts = _collect_narrative_facts(payload)
    return (
        f"请根据以下《{payload.get('month_label')} 数据质量检核与修复月度统计》事实数据，撰写面向中台管理层的中文智能分析报告。\n"
        "输出要求：使用 Markdown，按以下四个二级标题组织，观点必须引用事实中的数字和代表性对象：\n"
        "## 一、总体结论（3-5 句，覆盖问题规模、修复成效、总体判断）\n"
        "## 二、原始问题画像与主要成因（区分：标准码值与枚举字典问题、主键/约束问题、调度问题导致、账务调账/手工调整导致、业财口径与固定尾差、技术故障；指出各自数量与代表对象）\n"
        "## 三、修复与处置成效（统计自动运维智能体与中台各渠道处理措施：调度重跑、质量复扫、业财验算与 AI 归因、技术自愈、bf 迁移、DAS 审批、原管控平台下发/导入、数据补录、账务调账；说明已闭环/仍待处理）\n"
        "## 四、重点风险与下月建议（3-5 条可执行建议，聚焦仍未闭环的高影响项）\n\n"
        "【统计事实 JSON】\n" + json.dumps(facts, ensure_ascii=False, default=str)[:11000]
    )


def _fmt_kv_counts(d: Any, unit: str = "项", label_map: dict[str, str] | None = None) -> str:
    if not isinstance(d, dict) or not d:
        return ""
    parts = []
    for k, v in d.items():
        if v is None or v == 0:
            continue
        lbl = (label_map or {}).get(str(k), str(k))
        parts.append(f"{lbl} {v} {unit}")
    return "、".join(parts)


_OPS_CAT_CN = {
    "dsmp": "调度自愈", "schedule": "调度自愈", "quality": "质量复扫",
    "reconcile": "业财核对", "das": "数据服务审批", "tech": "服务自愈",
    "bf_migrate": "表结构迁移", "other": "其他处置",
}


def _fallback_narrative(payload: dict[str, Any], reason: str) -> str:
    r = payload.get("rules") or {}
    a = payload.get("alerts") or {}
    rc = payload.get("reconcile") or {}
    o = payload.get("ops") or {}
    ad = payload.get("adjustments") or {}
    m = payload.get("middle_platform") or {}
    va = ad.get("voucher_adjustments") or {}
    ma = ad.get("manual_adjust") or {}
    ops_a = o.get("actions") or {}
    ops_i = o.get("issues") or {}
    sched = o.get("schedule") or {}
    domain_txt = _fmt_kv_counts(r.get("failed_by_domain"), "条")
    diag_txt = _fmt_kv_counts(rc.get("by_diagnostic"), "项")
    ops_cat_txt = _fmt_kv_counts(ops_a.get("by_category"), "项", _OPS_CAT_CN)
    total_rc = rc.get("total_rules") or 0
    lines = [
        "## 一、总体结论",
        f"- 本月质量检核规则最新一轮未通过 {r.get('fail_cnt', 0)} 条、问题行 {r.get('violation_rows', 0):,}；"
        f"质量趋势预警快照 {a.get('total', '—')} 项（P0 {a.get('p0', '—')} / P1 {a.get('p1', '—')}）；"
        f"业财对账共 {total_rc} 项规则，存在差异 {rc.get('mismatch_total', '—')} 项（通过率 {rc.get('pass_rate', '—')}%）。",
        f"- 自动运维智能体本月记录处理措施 {ops_a.get('total', 0)} 项，问题台账 {ops_i.get('total', 0)} 项（自动闭环 {ops_i.get('auto_resolved', 0)} 项，待关注 {ops_i.get('open', 0)} 项）。",
        "## 二、原始问题画像与主要成因",
        f"- 码值/枚举合规问题 {r.get('failed_by_type', {}).get('码值合法性', 0)} 条规则"
        + (f"（来源分布：{domain_txt}）" if domain_txt else "（当前未触发码值越界违规）")
        + "，需关注候选码值字典缺口与标准落标一致性。",
        f"- 主键/非空与唯一性问题 {r.get('failed_by_type', {}).get('非空', 0) + r.get('failed_by_type', {}).get('唯一性', 0)} 条规则；"
        f"字段长度问题 {r.get('failed_by_type', {}).get('长度', 0)} 条规则。",
        f"- 调度问题：记录 {sched.get('issue_count', 0)} 项，已触发调度自愈/重跑 {sched.get('action_count', 0)} 次。",
        f"- 账务调账：本月凭证摘要含“调账”的分录 {va.get('entries', 0)} 笔（{va.get('vouchers', 0)} 张凭证，借方金额 {va.get('debit_amount', 0):,.2f} 元）；"
        f"预算执行手工调整项最新数据日 {ma.get('max_data_dt', '—')}，共 {ma.get('distinct_items', 0)} 项。",
        f"- 业财差异诊断归因：{diag_txt or '当前活跃规则全部核对一致，无未解释差异'}。",
        "## 三、修复与处置成效",
        f"- 质量规则：本月 {r.get('round_count', 0)} 轮；首轮未通过 {r.get('first_fail_cnt', 0)} 条，最新轮已恢复通过 {r.get('resolved_cnt', 0)} 条，新增未通过 {r.get('newly_failed_cnt', 0)} 条。",
        f"- 自动运维处置分布：{ops_cat_txt or '本月暂无自动处置流水'}；累计预计节省人工排查 {ops_a.get('saved_minutes', 0)} 分钟。",
        f"- 管控与补录协同：问题下发/审核本月 {m.get('audit_records', {}).get('month_count', 0)} 条（历史累计 {m.get('audit_records', {}).get('all_time_count', 0)} 条），"
        f"最近结果快照未通过 {m.get('quality_results_snapshot', {}).get('fail_cnt', 0)} 条；补录平台在用任务 {m.get('makeup_platform', {}).get('active_tasks', 0)} 个。",
        "## 四、重点风险与下月建议",
        "- 优先核对未通过码值规则的字段枚举/标准映射，确认是字典缺口还是数据漂移，避免长期误报或漏报。",
        "- 对主键空值/重复与业财差异项逐项建立整改台账，明确责任人与销项口径。",
        "- 持续跟踪调度失败重跑与调账凭证，形成“发现问题—自动处置—复检销项”的月度闭环。",
        f"\n> 说明：当前由内置规则引擎基于当月实库统计事实自动生成（{reason}）。",
    ]
    return "\n".join(lines)


def collect_month_payload(month: str, use_ai: bool = True) -> dict[str, Any]:
    _ensure_schema()
    b = _month_bounds(month)
    sources: list[dict[str, Any]] = []

    def _collect(name: str, fn):
        t0 = time.perf_counter()
        try:
            data = fn(month)
            ok = bool(data.get("available", True))
            sources.append({
                "name": name, "status": "ok" if ok else "unavailable",
                "elapsed_ms": int((time.perf_counter() - t0) * 1000),
                "detail": data.get("reason") or data.get("note") or "",
            })
            return data
        except Exception as exc:  # noqa: BLE001
            logger.exception("月度报告数据源采集失败 %s", name)
            sources.append({"name": name, "status": "error", "elapsed_ms": int((time.perf_counter() - t0) * 1000),
                            "detail": str(exc)[:300]})
            return {"available": False, "reason": str(exc)[:300]}

    rules = _collect("质量检核规则（metricquery）", collect_rule_stats)
    alerts = _collect("质量趋势预警（metricquery）", collect_alert_stats)
    rec = _collect("业财对账（metricquery）", collect_reconcile_stats)
    ops = _collect("自动运维智能体台账（ops-agent）", collect_ops_stats)
    middle = _collect("中台原管控平台与补录平台（达梦）", collect_middle_platform_stats)
    adjustments = _collect("账务调账与手工调整（GBase）", collect_adjustment_stats)
    recon_runs = _rule_runs_in_month(month) if b["month"] else []

    problem_categories = _build_problem_categories(rules, alerts, rec, ops, middle, adjustments)
    channels = _build_channel_summary(rules, alerts, rec, ops, middle, adjustments, recon_runs)

    r = rules if rules.get("available") else {}
    a = alerts if alerts.get("available") else {}
    rc = rec if rec.get("available") else {}
    op = ops if ops.get("available") else {}
    mid = middle if middle.get("available") else {}
    adj = adjustments if adjustments.get("available") else {}
    va = adj.get("voucher_adjustments") or {}
    ma = adj.get("manual_adjust") or {}
    ops_actions = op.get("actions") or {}
    ops_issues = op.get("issues") or {}
    schedule = op.get("schedule") or {}
    tech = op.get("tech") or {}
    snap = mid.get("quality_results_snapshot") or {}
    mk = mid.get("makeup_platform") or {}

    kpis = {
        "rule_total": _as_int(r.get("total_rules")),
        "rule_fail_cnt": _as_int(r.get("fail_cnt")),
        "rule_violation_rows": _as_int(r.get("violation_rows")),
        "rule_pass_cnt": _as_int(r.get("pass_cnt")),
        "rule_error_cnt": _as_int(r.get("error_cnt")),
        "rule_no_data_cnt": _as_int(r.get("no_data_cnt")),
        "rule_resolved_cnt": _as_int(r.get("resolved_cnt")),
        "rule_newly_failed_cnt": _as_int(r.get("newly_failed_cnt")),
        "rule_round_count": _as_int(r.get("round_count")),
        "alert_total": _as_int(a.get("total")),
        "alert_p0": _as_int(a.get("p0")),
        "alert_p1": _as_int(a.get("p1")),
        "reconcile_total_rules": _as_int(rc.get("total_rules")),
        "reconcile_matched": _as_int(rc.get("matched")),
        "reconcile_mismatch": _as_int(rc.get("mismatch_total")),
        "reconcile_p0": _as_int(rc.get("p0")),
        "reconcile_p1": _as_int(rc.get("p1")),
        "reconcile_pass_rate": _as_float(rc.get("pass_rate")),
        "ops_actions_total": _as_int(ops_actions.get("total")),
        "ops_actions_auto": _as_int(ops_actions.get("auto")),
        "ops_saved_minutes": _as_int(ops_actions.get("saved_minutes")),
        "ops_issues_total": _as_int(ops_issues.get("total")),
        "ops_issues_open": _as_int(ops_issues.get("open")),
        "ops_issues_auto_resolved": _as_int(ops_issues.get("auto_resolved")),
        "ops_issues_resolved_in_month": _as_int(ops_issues.get("resolved_in_month")),
        "schedule_issue_cnt": _as_int(schedule.get("issue_count")),
        "schedule_action_cnt": _as_int(schedule.get("action_count")),
        "tech_issue_cnt": _as_int(tech.get("issue_count")),
        "tech_action_cnt": _as_int(tech.get("action_count")),
        "adjust_voucher_cnt": _as_int(va.get("vouchers")),
        "adjust_entry_cnt": _as_int(va.get("entries")),
        "adjust_debit_amount": _as_float(va.get("debit_amount")),
        "manual_adjust_items": _as_int(ma.get("distinct_items")),
        "manual_adjust_max_dt": ma.get("max_data_dt") or "",
        "old_platform_fail_snapshot": _as_int(snap.get("fail_cnt")),
        "old_platform_snapshot_as_of": snap.get("last_at") or "",
        "middle_audit_month": _as_int((mid.get("audit_records") or {}).get("month_count")),
        "middle_audit_all_time": _as_int((mid.get("audit_records") or {}).get("all_time_count")),
        "makeup_active_tasks": _as_int(mk.get("active_tasks")),
    }
    payload = {
        "month": b["month"], "month_label": b["label"], "title": f"{b['label']}数据质量检核与修复报告",
        "period_start": b["start"], "period_end": b["end"], "as_of": b["as_of"],
        "is_current": b["is_current"], "is_final": b["is_final"],
        "generated_at": _now(), "kpis": kpis,
        "rules": rules, "alerts": alerts, "reconcile": rec, "ops": ops,
        "middle_platform": middle, "adjustments": adjustments, "recon_runs": recon_runs,
        "problem_categories": problem_categories,
        "remediation": {
            "channels": channels,
            "rule_remediation": {
                "round_count": _as_int(r.get("round_count")),
                "first_fail_cnt": _as_int(r.get("first_fail_cnt")),
                "latest_fail_cnt": _as_int(r.get("fail_cnt")),
                "resolved_cnt": _as_int(r.get("resolved_cnt")),
                "newly_failed_cnt": _as_int(r.get("newly_failed_cnt")),
                "persisting_fail_cnt": _as_int(r.get("persisting_fail_cnt")),
                "single_round": bool(r.get("single_round")),
                "rounds": r.get("rounds") or [],
            },
            "ops_actions": ops_actions,
            "ops_issues": ops_issues,
            "schedule": schedule, "tech": tech, "quality": op.get("quality") or {},
            "reconcile": op.get("reconcile") or {}, "bf": op.get("bf") or {}, "das": op.get("das") or {},
            "middle_platform": middle, "adjustments": adjustments,
        },
        "cause_analysis": {
            "schedule_related": {
                "issue_count": _as_int(schedule.get("issue_count")),
                "action_count": _as_int(schedule.get("action_count")),
                "items": schedule.get("issues") or [],
            },
            "account_adjustment_related": {
                "voucher_entries": _as_int(va.get("entries")),
                "voucher_count": _as_int(va.get("vouchers")),
                "debit_amount": _as_float(va.get("debit_amount")),
                "error_related_entries": _as_int(va.get("error_related_entries")),
                "manual_adjust_items": _as_int(ma.get("distinct_items")),
                "samples": adj.get("voucher_samples") or [],
            },
            "code_standard_related": {
                "failed_rule_count": _as_int((r.get("failed_by_type") or {}).get("码值合法性", 0)),
                "by_domain": r.get("failed_by_domain") or {},
            },
            "constraint_related": {
                "failed_rule_count": _as_int((r.get("failed_by_type") or {}).get("非空", 0)) + _as_int((r.get("failed_by_type") or {}).get("唯一性", 0)),
            },
            "reconcile_caliber_related": {
                "mismatch_total": _as_int(rc.get("mismatch_total")),
                "by_diagnostic": rc.get("by_diagnostic") or {},
            },
            "tech_related": {
                "issue_count": _as_int(tech.get("issue_count")),
                "action_count": _as_int(tech.get("action_count")),
            },
        },
        "sources": sources,
    }

    # 智能分析：智能运维与数据智能体平台 + 已有 AI 诊断
    ai_diagnoses = (op.get("ai_diagnoses") or []) if op else []
    if use_ai:
        prompt = _build_ai_prompt(payload)
        text, meta = _call_yuanqi_ai(prompt)
    else:
        text, meta = "", {"provider": "企业数据智能体分析引擎", "model": os.environ.get("MQ_YUANQI_MODEL", "enterprise-analyst"),
                          "endpoint": os.environ.get(_YUANQI_BRUCE_ENV, _DEFAULT_BRIDGE_URL), "status": "disabled", "error": ""}
    if not text:
        reason = meta.get("error") or "未启用 AI 生成"
        text = _fallback_narrative(payload, reason)
        meta["status"] = "fallback"
    payload["ai"] = {
        "status": meta.get("status"),
        "provider": meta.get("provider"),
        "model": meta.get("model"),
        "endpoint": meta.get("endpoint"),
        "error": meta.get("error") or "",
        "narrative": text,
        "generated_at": _now(),
        "diagnoses": ai_diagnoses,
    }
    return payload


# ------------------------------------------------------------------ 持久化与对外 API
def _summary_from_payload(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "kpis": payload.get("kpis") or {},
        "ai_status": (payload.get("ai") or {}).get("status"),
        "ai_model": (payload.get("ai") or {}).get("model"),
        "generated_at": payload.get("generated_at"),
        "as_of": payload.get("as_of"),
        "is_final": bool(payload.get("is_final")),
        "month_label": payload.get("month_label"),
    }


def generate_report(month: Optional[str] = None, force: bool = False, use_ai: bool = True,
                    finalize: Optional[bool] = None) -> dict[str, Any]:
    _ensure_schema()
    m = _validate_month(month or date.today().strftime("%Y-%m"))
    if m > date.today().strftime("%Y-%m"):
        raise ValueError("不能生成未来月份的报告")
    if not force:
        existing = _get_row(m)
        if existing:
            return _json_loads(existing["payload_json"], {})
    payload = collect_month_payload(m, use_ai=use_ai)
    if finalize is not None:
        payload["is_final"] = bool(finalize)
    elif not payload.get("is_current"):
        payload["is_final"] = True
    title = payload["title"]
    ai = payload.get("ai") or {}
    now = payload.get("generated_at") or _now()
    conn = gov_store._connect()
    try:
        conn.execute(
            "INSERT OR REPLACE INTO dq_reports(month,title,period_start,period_end,generated_at,generator,"
            "ai_status,ai_model,ai_error,is_final,summary_json,payload_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (m, title, payload["period_start"], payload["period_end"], now,
             "yuanqi_ai" if ai.get("status") == "generated" else "rules_fallback",
             ai.get("status") or "", ai.get("model") or "", ai.get("error") or "",
             1 if payload.get("is_final") else 0,
             json.dumps(_summary_from_payload(payload), ensure_ascii=False),
             json.dumps(payload, ensure_ascii=False, default=str)),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    logger.info("月度质量报告生成完成: month=%s rules_fail=%s ai=%s",
                m, (payload.get("kpis") or {}).get("rule_fail_cnt"), ai.get("status"))
    return payload


def _get_row(month: str) -> Optional[dict[str, Any]]:
    _ensure_schema()
    return gov_store.query_one("SELECT * FROM dq_reports WHERE month=?", (_validate_month(month),))


def get_report(month: Optional[str] = None) -> Optional[dict[str, Any]]:
    _ensure_schema()
    if month:
        row = _get_row(month)
        return _json_loads(row["payload_json"], None) if row else None
    row = gov_store.query_one("SELECT * FROM dq_reports ORDER BY month DESC LIMIT 1")
    return _json_loads(row["payload_json"], None) if row else None


def list_reports() -> dict[str, Any]:
    _ensure_schema()
    rows = gov_store.query_all("SELECT month,title,generated_at,ai_status,ai_model,is_final,summary_json FROM dq_reports ORDER BY month DESC")
    months = [{
        "month": r["month"], "title": r["title"], "generated_at": r["generated_at"],
        "ai_status": r["ai_status"], "ai_model": r["ai_model"], "is_final": bool(r["is_final"]),
        "summary": _json_loads(r.get("summary_json"), {}),
    } for r in rows]
    current = date.today().strftime("%Y-%m")
    return {"months": months, "current_month": current, "feature_start_month": FEATURE_START_MONTH,
            "running": background_status()}


def ensure_monthly_report(today: Optional[date] = None, use_ai: bool = True) -> dict[str, Any]:
    """月首自动补齐上一自然月终稿（只在功能上线月份及之后自动生成）。"""
    _ensure_schema()
    t = today or date.today()
    prev = (t.replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
    if prev < FEATURE_START_MONTH:
        return {"generated": False, "month": prev, "reason": "早于功能上线月份"}
    if _get_row(prev):
        return {"generated": False, "month": prev, "reason": "已存在"}
    payload = generate_report(prev, force=True, use_ai=use_ai, finalize=True)
    return {"generated": True, "month": prev, "title": payload.get("title"),
            "rule_fail_cnt": (payload.get("kpis") or {}).get("rule_fail_cnt")}


def start_background_generate(month: Optional[str] = None, force: bool = True, use_ai: bool = True) -> dict[str, Any]:
    _ensure_schema()
    m = _validate_month(month or date.today().strftime("%Y-%m"))
    with _BG_LOCK:
        if _BG_STATE.get("running"):
            return {"started": False, "running": True, "state": dict(_BG_STATE)}
        _BG_STATE.update({"running": True, "month": m, "started_at": _now(), "finished_at": "",
                          "error": "", "result_month": ""})

    def _job() -> None:
        try:
            payload = generate_report(m, force=force, use_ai=use_ai)
            with _BG_LOCK:
                _BG_STATE.update({"running": False, "finished_at": _now(), "result_month": m})
        except Exception as exc:  # noqa: BLE001
            logger.exception("后台生成月度质量报告失败")
            with _BG_LOCK:
                _BG_STATE.update({"running": False, "finished_at": _now(), "error": str(exc)[:300]})

    threading.Thread(target=_job, daemon=True, name="dq-report-generator").start()
    return {"started": True, "running": True, "state": dict(_BG_STATE)}


def background_status() -> dict[str, Any]:
    with _BG_LOCK:
        return dict(_BG_STATE)


# ------------------------------------------------------------------ 渲染与下载
def _md_to_html(md_text: str) -> str:
    lines = str(md_text or "").splitlines()
    out: list[str] = []
    in_ul = False
    in_ol = False
    for raw in lines:
        line = raw.rstrip()
        if not line.strip():
            if in_ul:
                out.append("</ul>"); in_ul = False
            if in_ol:
                out.append("</ol>"); in_ol = False
            continue
        def _inline(s: str) -> str:
            s = html.escape(s)
            s = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", s)
            s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
            return s
        if line.startswith("### "):
            if in_ul: out.append("</ul>"); in_ul = False
            if in_ol: out.append("</ol>"); in_ol = False
            out.append(f"<h4>{_inline(line[4:])}</h4>")
        elif line.startswith("## "):
            if in_ul: out.append("</ul>"); in_ul = False
            if in_ol: out.append("</ol>"); in_ol = False
            out.append(f"<h3>{_inline(line[3:])}</h3>")
        elif line.startswith("# "):
            if in_ul: out.append("</ul>"); in_ul = False
            if in_ol: out.append("</ol>"); in_ol = False
            out.append(f"<h2>{_inline(line[2:])}</h2>")
        elif re.match(r"^\s*[-*]\s+", line):
            if in_ol: out.append("</ol>"); in_ol = False
            if not in_ul: out.append("<ul>"); in_ul = True
            item_text = re.sub(r"^\s*[-*]\s+", "", line)
            out.append("<li>" + _inline(item_text) + "</li>")
        elif re.match(r"^\s*\d+[.)]\s+", line):
            if in_ul: out.append("</ul>"); in_ul = False
            if not in_ol: out.append("<ol>"); in_ol = True
            item_text = re.sub(r"^\s*\d+[.)]\s+", "", line)
            out.append("<li>" + _inline(item_text) + "</li>")
        elif line.startswith(">"):
            if in_ul: out.append("</ul>"); in_ul = False
            if in_ol: out.append("</ol>"); in_ol = False
            out.append(f"<blockquote>{_inline(line.lstrip('> '))}</blockquote>")
        else:
            if in_ul: out.append("</ul>"); in_ul = False
            if in_ol: out.append("</ol>"); in_ol = False
            out.append(f"<p>{_inline(line)}</p>")
    if in_ul: out.append("</ul>")
    if in_ol: out.append("</ol>")
    return "\n".join(out)


def _md_to_blocks(md_text: str, *, base_level: int = 2) -> list[dict[str, Any]]:
    """把 AI 生成的 Markdown 叙述转成文档块（保留 **加粗** 与 `代码` 行内标记）。"""
    blocks: list[dict[str, Any]] = []
    lines = str(md_text or "").splitlines()
    para: list[str] = []
    i = 0

    def flush_para() -> None:
        nonlocal para
        if not para:
            return
        text = " ".join(x.strip() for x in para if x.strip()).strip()
        para = []
        if text:
            blocks.append({"type": "paragraph", "text": text})

    while i < len(lines):
        raw = lines[i].rstrip()
        line = raw.strip()
        if not line:
            flush_para(); i += 1; continue
        if line.startswith("```"):
            flush_para(); i += 1
            code_lines = []
            while i < len(lines) and not lines[i].strip().startswith("```"):
                code_lines.append(lines[i]); i += 1
            i += 1
            if code_lines:
                blocks.append({"type": "note", "text": "\n".join(code_lines)})
            continue
        m = re.match(r"^(#{1,4})\s+(.*)$", line)
        if m:
            flush_para()
            level = min(3, max(1, len(m.group(1)) - 1 + base_level - 1))
            blocks.append({"type": "heading", "level": level, "text": m.group(2).strip()})
            i += 1; continue
        if re.match(r"^\s*[-*]\s+", raw):
            flush_para()
            items = []
            while i < len(lines) and re.match(r"^\s*[-*]\s+", lines[i]):
                items.append(re.sub(r"^\s*[-*]\s+", "", lines[i]).strip()); i += 1
            blocks.append({"type": "bullets", "items": items})
            continue
        if re.match(r"^\s*\d+[.)]\s+", raw):
            flush_para()
            items = []
            while i < len(lines) and re.match(r"^\s*\d+[.)]\s+", lines[i]):
                items.append(re.sub(r"^\s*\d+[.)]\s+", "", lines[i]).strip()); i += 1
            blocks.append({"type": "numbered", "items": items})
            continue
        if line.startswith(">"):
            flush_para()
            blocks.append({"type": "note", "text": line.lstrip("> ").strip()})
            i += 1; continue
        para.append(line)
        i += 1
    flush_para()
    return blocks


def _fmt_money(v: Any) -> str:
    n = _as_float(v)
    return f"{n:,.2f}"


def build_report_document(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """构造 Word/预览共用的报告文档块模型。"""
    k = payload.get("kpis") or {}
    ai = payload.get("ai") or {}
    rs = payload.get("rules") or {}
    rule_pass_cnt = _as_int(k.get("rule_pass_cnt", rs.get("pass_cnt", 0)))
    rule_fail_cnt = _as_int(k.get("rule_fail_cnt", rs.get("fail_cnt", 0)))
    rule_error_cnt = _as_int(k.get("rule_error_cnt", rs.get("error_cnt", 0)))
    rule_nodata_cnt = _as_int(k.get("rule_no_data_cnt", rs.get("no_data_cnt", 0)))
    blocks: list[dict[str, Any]] = [
        {"type": "title", "text": payload.get("title") or "数据质量检核与修复报告"},
        {"type": "subtitle", "text": (
            f"统计区间：{payload.get('period_start')} ~ {payload.get('period_end')}（数据截至 {payload.get('as_of')}）  |  "
            f"生成时间：{payload.get('generated_at')}  |  状态：{'月度终稿' if payload.get('is_final') else '本月快照'}  |  "
            f"智能分析：{'智能运维与数据智能体平台生成' if ai.get('status') == 'generated' else '规则引擎兜底摘要'}"
            f"（{ai.get('provider') or '—'} / {ai.get('model') or '—'}）"
        )},
        {"type": "heading", "level": 1, "text": "关键指标总览"},
        {"type": "table", "headers": ["指标", "数值", "说明"], "widths": [24, 26, 50], "rows": [
            ["质量检核规则", f"{k.get('rule_total', 0)} 条", f"本月 {k.get('rule_round_count', 0)} 轮；通过 {rule_pass_cnt} / 未通过 {rule_fail_cnt} / 异常 {rule_error_cnt} / 无数据 {rule_nodata_cnt}"],
            ["规则未通过问题行", f"{k.get('rule_violation_rows', 0):,} 行", f"已恢复通过 {k.get('rule_resolved_cnt', 0)} 条，新增未通过 {k.get('rule_newly_failed_cnt', 0)} 条"],
            ["质量趋势预警快照", f"{k.get('alert_total', 0)} 项", f"P0 {k.get('alert_p0', 0)} / P1 {k.get('alert_p1', 0)}"],
            ["业财对账差异", f"{k.get('reconcile_mismatch', 0)} 项", f"总规则 {k.get('reconcile_total_rules', 0)}，匹配 {k.get('reconcile_matched', 0)}，通过率 {k.get('reconcile_pass_rate', 0)}%（P0 {k.get('reconcile_p0', 0)} / P1 {k.get('reconcile_p1', 0)}）"],
            ["自动运维智能体措施", f"{k.get('ops_actions_total', 0)} 项", f"自动 {k.get('ops_actions_auto', 0)} 项；问题台账 {k.get('ops_issues_total', 0)} 项（自动闭环 {k.get('ops_issues_auto_resolved', 0)} / 待关注 {k.get('ops_issues_open', 0)}）；节省 {k.get('ops_saved_minutes', 0)} 分钟"],
            ["调度问题 / 处置", f"{k.get('schedule_issue_cnt', 0)} / {k.get('schedule_action_cnt', 0)}", f"技术故障 {k.get('tech_issue_cnt', 0)} 项 / 处置 {k.get('tech_action_cnt', 0)} 次"],
            ["账务调账凭证", f"{k.get('adjust_voucher_cnt', 0)} 张 / {k.get('adjust_entry_cnt', 0)} 笔", f"正向分录金额 {_fmt_money(k.get('adjust_debit_amount', 0))} 元；预算执行手工调整项 {k.get('manual_adjust_items', 0)} 项（最新数据日 {k.get('manual_adjust_max_dt') or '—'}）"],
            ["原管控平台存量快照", f"未通过 {k.get('old_platform_fail_snapshot', 0)} 条", f"快照截至 {k.get('old_platform_snapshot_as_of') or '—'}；原平台累计下发 {k.get('middle_audit_all_time', 0)} 条，补录平台在用任务 {k.get('makeup_active_tasks', 0)} 个"],
        ], "right_cols": []},
        {"type": "heading", "level": 1, "text": "一、智能分析"},
    ]
    blocks += _md_to_blocks(ai.get("narrative") or "", base_level=2)
    diagnoses = ai.get("diagnoses") or []
    if diagnoses:
        blocks.append({"type": "heading", "level": 2, "text": f"自动运维台账已有 AI 根因诊断（{len(diagnoses)} 条）"})
        blocks.append({
            "type": "table", "headers": ["问题", "类别", "级别", "状态", "AI 根因诊断"],
            "widths": [20, 10, 6, 9, 55], "right_cols": [],
            "rows": [[d.get("title") or "", d.get("category_label") or "", d.get("severity") or "",
                      d.get("status") or "", str(d.get("ai_diagnosis") or "")[:500]] for d in diagnoses[:15]],
        })
    cats = payload.get("problem_categories") or []
    blocks += [
        {"type": "heading", "level": 1, "text": "二、原始质量问题统计与分类"},
        {"type": "paragraph", "text": "各来源独立分列统计，避免跨台账重复计数；质量预警与业财对账为生成时点最新快照，原管控平台为存量快照。"},
        {"type": "table", "headers": ["分类", "数量", "单位", "级别", "来源", "说明", "代表样例"],
         "widths": [16, 8, 8, 7, 12, 28, 30], "right_cols": [1],
         "rows": [[c.get("label") or "", _as_int(c.get("count")), c.get("unit") or "", c.get("severity") or "",
                   c.get("source") or "", str(c.get("note") or ""),
                   "；".join(str(x) for x in (c.get("examples") or []) if x)[:300]]
                  for c in cats]},
    ]
    findings = ((payload.get("rules") or {}).get("top_findings") or [])[:20]
    blocks += [
        {"type": "heading", "level": 1, "text": "三、质量检核规则重点未通过（Top 20）"},
        {"type": "table", "headers": ["规则", "类型", "层级", "检核对象", "码值联动", "问题行", "问题率", "违规样例"],
         "widths": [26, 9, 6, 18, 13, 8, 7, 24], "right_cols": [5, 6],
         "rows": [[f.get("name") or "", f.get("rule_type_label") or "", str(f.get("layer") or "").upper(),
                   f"{f.get('table') or ''}.{f.get('column') or ''}",
                   (f.get("code_domain_label") or "—") + (f" / {f.get('code_ref')}" if f.get("code_ref") else ""),
                   _as_int(f.get("violation_rows")), f"{_as_float(f.get('violation_rate')) * 100:.2f}%",
                   "；".join(f"{s.get('value')}×{s.get('count')}" for s in (f.get("samples") or [])[:3])]
                  for f in findings]},
    ]
    rem = payload.get("remediation") or {}
    channels = rem.get("channels") or []
    blocks += [
        {"type": "heading", "level": 1, "text": "四、修复情况与中台全部处理措施"},
        {"type": "heading", "level": 2, "text": "4.1 处理渠道汇总"},
        {"type": "table", "headers": ["渠道", "数量", "单位", "说明"], "widths": [24, 10, 12, 57], "right_cols": [1],
         "rows": [[c.get("label") or "", _as_int(c.get("count")), c.get("unit") or "", c.get("detail") or ""] for c in channels]},
    ]
    ops_actions = ((payload.get("ops") or {}).get("actions") or {}).get("items") or []
    if ops_actions:
        blocks += [
            {"type": "heading", "level": 2, "text": "4.2 自动运维智能体执行流水"},
            {"type": "table", "headers": ["日期", "类别", "动作", "对象", "模式/状态", "摘要", "节省(分)"],
             "widths": [9, 12, 18, 18, 9, 30, 6], "right_cols": [6],
             "rows": [[a.get("action_date") or "", a.get("category_label") or "", a.get("action_label") or "",
                       a.get("target") or "", f"{a.get('mode') or ''}/{a.get('status') or ''}",
                       a.get("summary") or "", _as_int(a.get("saved_minutes")) if a.get("saved_minutes") else ""]
                      for a in ops_actions[:40]]},
        ]
    resolved = ((payload.get("ops") or {}).get("issues") or {}).get("resolved_items") or []
    if resolved:
        blocks += [
            {"type": "heading", "level": 2, "text": "4.3 本月自动闭环问题"},
            {"type": "table", "headers": ["问题", "类别", "级别", "状态", "解决时间"], "widths": [44, 14, 8, 16, 18],
             "rows": [[i.get("title") or "", i.get("category_label") or "", i.get("severity") or "",
                       i.get("status") or "", i.get("resolved_at") or ""] for i in resolved[:30]]},
        ]
    mismatches = (payload.get("reconcile") or {}).get("mismatches") or []
    if mismatches:
        blocks += [
            {"type": "heading", "level": 2, "text": "4.4 业财对账差异与源表验算诊断"},
            {"type": "table", "headers": ["业务域", "规则", "级别", "差额", "诊断", "说明"],
             "widths": [10, 20, 6, 10, 14, 46], "right_cols": [3],
             "rows": [[m.get("domain") or "", m.get("name") or "", m.get("severity") or "",
                       str(m.get("diff")), m.get("diagnostic_label") or "",
                       (m.get("diagnostic_detail") or m.get("caliber_note") or "")[:300]] for m in mismatches]},
        ]
    adj = payload.get("adjustments") or {}
    va = adj.get("voucher_adjustments") or {}
    ma = adj.get("manual_adjust") or {}
    blocks += [
        {"type": "heading", "level": 1, "text": "五、账务调账与手工调整"},
        {"type": "paragraph", "text": (
            f"本月凭证摘要含“调账”的凭证 {_as_int(va.get('vouchers'))} 张 / {_as_int(va.get('entries'))} 笔分录，"
            f"正向分录合计 {_fmt_money(va.get('debit_amount'))} 元（分录绝对值合计 {_fmt_money(va.get('abs_amount'))} 元），"
            f"涉“错”摘要 {_as_int(va.get('error_related_entries'))} 笔；"
            f"预算执行手工调整项 {_as_int(ma.get('distinct_items'))} 项（最新数据日 {ma.get('max_data_dt') or '—'}）。"
        )},
        {"type": "table", "headers": ["日期", "凭证号", "摘要", "金额", "科目", "方向"], "widths": [12, 20, 42, 12, 10, 8],
         "right_cols": [3],
         "rows": [[x.get("date") or "", x.get("voucher_no") or "", x.get("summary") or "",
                   _fmt_money(x.get("amount")), x.get("subject") or "", x.get("dc") or ""]
                  for x in (adj.get("voucher_samples") or [])[:12]] or [["—", "—", "本月无含“调账”摘要的凭证", "", "", ""]]},
        {"type": "note", "text": adj.get("note") or ""},
    ]
    mid = payload.get("middle_platform") or {}
    snap = mid.get("quality_results_snapshot") or {}
    blocks += [
        {"type": "heading", "level": 1, "text": "六、中台原管控平台与补录平台台账"},
        {"type": "paragraph", "text": (
            f"原平台最近结果快照：通过 {_as_int(snap.get('pass_cnt'))} / 未通过 {_as_int(snap.get('fail_cnt'))}"
            f"（截至 {snap.get('last_at') or '—'}）；问题下发/审核累计 {_as_int((mid.get('audit_records') or {}).get('all_time_count'))} 条"
            f"（本月 {_as_int((mid.get('audit_records') or {}).get('month_count'))} 条）；规则导入日志累计 {_as_int((mid.get('rule_import_logs') or {}).get('all_time_count'))} 条；"
            f"补录平台在用任务 {_as_int((mid.get('makeup_platform') or {}).get('active_tasks'))} 个、模板 {_as_int((mid.get('makeup_platform') or {}).get('active_templates'))} 个、"
            f"补录表 {_as_int((mid.get('makeup_platform') or {}).get('active_tables'))} 张；原平台报告任务 {_as_int((mid.get('report_tasks') or {}).get('total'))} 个。"
        )},
    ]
    classes = [x for x in (snap.get("by_class") or []) if _as_int(x.get("fail_cnt")) > 0]
    blocks.append({
        "type": "table", "headers": ["原管控平台规则类", "总规则数", "未通过数"], "widths": [50, 25, 25], "right_cols": [1, 2],
        "rows": [[x.get("name") or "", _as_int(x.get("total")), _as_int(x.get("fail_cnt"))] for x in classes] or [["暂无原平台快照数据", "", ""]],
    })
    blocks += [
        {"type": "heading", "level": 1, "text": "七、数据来源与生成说明"},
        {"type": "table", "headers": ["数据来源", "状态", "耗时(ms)", "说明"], "widths": [26, 10, 10, 60], "right_cols": [2],
         "rows": [[s.get("name") or "", s.get("status") or "", _as_int(s.get("elapsed_ms")), s.get("detail") or ""]
                  for s in (payload.get("sources") or [])]},
        {"type": "note", "text": (
            "本报告所有统计由生产只读数据源与本地治理库自动汇总；智能分析由智能运维与数据智能体平台生成或显式标记为规则引擎兜底，不编造数据。"
            "质量预警与业财对账为生成时点快照；原管控平台快照与本月新平台规则口径不同，单独列示不叠加；账务调账仅作成因/处理线索，不混入质量问题总数。"
        )},
    ]
    return blocks


def render_report_docx(payload: dict[str, Any]) -> bytes:
    return docx_writer.build_docx(build_report_document(payload), title=str(payload.get("title") or "数据质量检核与修复报告"))


def render_report_preview_html(payload: dict[str, Any]) -> str:
    return docx_writer.blocks_to_html(build_report_document(payload), title=str(payload.get("title") or "数据质量检核与修复报告"))


def render_report_markdown(payload: dict[str, Any]) -> str:
    k = payload.get("kpis") or {}
    ai = payload.get("ai") or {}
    lines = [
        f"# {payload.get('title')}",
        "",
        f"- 统计区间：{payload.get('period_start')} ~ {payload.get('period_end')}（数据截至 {payload.get('as_of')}）",
        f"- 生成时间：{payload.get('generated_at')}；状态：{'月度终稿' if payload.get('is_final') else '本月快照'}",
        f"- 智能分析来源：{ai.get('provider') or '—'}（模型 {ai.get('model') or '—'}，状态 {ai.get('status') or '—'}）",
        "",
        "## 关键指标",
        "",
        f"- 质量检核规则：{k.get('rule_total', 0)} 条，最新未通过 {k.get('rule_fail_cnt', 0)} 条，问题行 {k.get('rule_violation_rows', 0):,}；本月 {k.get('rule_round_count', 0)} 轮，已恢复通过 {k.get('rule_resolved_cnt', 0)} 条",
        f"- 质量趋势预警快照：{k.get('alert_total', 0)} 项（P0 {k.get('alert_p0', 0)} / P1 {k.get('alert_p1', 0)}）",
        f"- 业财对账：差异 {k.get('reconcile_mismatch', 0)} 项（P0 {k.get('reconcile_p0', 0)} / P1 {k.get('reconcile_p1', 0)}），通过率 {k.get('reconcile_pass_rate', 0)}%",
        f"- 自动运维智能体：处理措施 {k.get('ops_actions_total', 0)} 项，问题台账 {k.get('ops_issues_total', 0)} 项（自动闭环 {k.get('ops_issues_auto_resolved', 0)}，待关注 {k.get('ops_issues_open', 0)}），预计节省 {k.get('ops_saved_minutes', 0)} 分钟",
        f"- 调度问题：{k.get('schedule_issue_cnt', 0)} 项，处置 {k.get('schedule_action_cnt', 0)} 次；技术故障：{k.get('tech_issue_cnt', 0)} 项，处置 {k.get('tech_action_cnt', 0)} 次",
        f"- 账务调账：{k.get('adjust_voucher_cnt', 0)} 张凭证 / {k.get('adjust_entry_cnt', 0)} 笔分录，借方金额 {k.get('adjust_debit_amount', 0):,.2f} 元；预算执行手工调整项 {k.get('manual_adjust_items', 0)} 项",
        "",
        "## 原始质量问题分类",
        "",
        "| 分类 | 数量 | 单位 | 来源 | 说明 | 代表样例 |",
        "|---|---:|---|---|---|---|",
    ]
    for c in payload.get("problem_categories") or []:
        ex = "；".join(str(x) for x in (c.get("examples") or []) if x)[:200].replace("|", "/")
        lines.append(f"| {c.get('label')} | {c.get('count')} | {c.get('unit')} | {c.get('source')} | {str(c.get('note') or '').replace('|','/')} | {ex} |")
    lines += ["", "## 智能分析（智能运维与数据智能体平台）", "", ai.get("narrative") or "", ""]
    if ai.get("diagnoses"):
        lines += ["### 自动运维台账已有 AI 诊断", ""]
        for d in ai["diagnoses"][:12]:
            lines.append(f"- **{d.get('title')}**（{d.get('category_label')} / {d.get('status')}）：{str(d.get('ai_diagnosis') or '').replace(chr(10), ' ')[:240]}")
    lines += ["", "## 修复与处理措施", "", "| 渠道 | 数量 | 单位 | 说明 |", "|---|---:|---|---|"]
    for ch in (payload.get("remediation") or {}).get("channels") or []:
        lines.append(f"| {ch.get('label')} | {ch.get('count')} | {ch.get('unit')} | {str(ch.get('detail') or '').replace('|','/')} |")
    lines += ["", "## 重点未通过规则（Top 20）", "", "| 规则 | 类型 | 问题行 | 问题率 | 样例 |", "|---|---|---:|---:|---|"]
    for f in (payload.get("rules") or {}).get("top_findings", [])[:20]:
        samples = "；".join(str(s.get("value")) for s in (f.get("samples") or [])[:3])
        lines.append(f"| {f.get('name')} | {f.get('rule_type_label')} | {f.get('violation_rows')} | {f.get('violation_rate')} | {samples.replace('|','/')} |")
    lines += ["", "## 数据来源与生成说明", ""]
    for s in payload.get("sources") or []:
        lines.append(f"- {s.get('name')}：{s.get('status')}（{s.get('elapsed_ms')}ms）{('· ' + str(s.get('detail') or '')) if s.get('detail') else ''}")
    lines.append("")
    return "\n".join(lines)


def render_report_html(payload: dict[str, Any]) -> str:
    esc = html.escape
    k = payload.get("kpis") or {}
    ai = payload.get("ai") or {}
    def _kpi(label: str, value: Any) -> str:
        return f'<div class="kpi"><div class="k">{esc(str(label))}</div><div class="v">{esc(str(value))}</div></div>'
    kpi_html = "".join([
        _kpi("规则未通过", k.get("rule_fail_cnt", 0)),
        _kpi("问题行合计", f"{k.get('rule_violation_rows', 0):,}"),
        _kpi("质量预警快照", f"{k.get('alert_total', 0)}（P0 {k.get('alert_p0', 0)}）"),
        _kpi("业财对账差异", f"{k.get('reconcile_mismatch', 0)}（P0 {k.get('reconcile_p0', 0)}）"),
        _kpi("自动运维措施", k.get("ops_actions_total", 0)),
        _kpi("自动闭环问题", k.get("ops_issues_auto_resolved", 0)),
        _kpi("调度问题 / 处置", f"{k.get('schedule_issue_cnt', 0)} / {k.get('schedule_action_cnt', 0)}"),
        _kpi("调账凭证", f"{k.get('adjust_voucher_cnt', 0)} 张"),
    ])
    cat_rows = "".join(
        f"<tr><td>{esc(str(c.get('label')))}</td><td class='num'>{esc(str(c.get('count')))}</td>"
        f"<td>{esc(str(c.get('unit')))}</td><td>{esc(str(c.get('source')))}</td>"
        f"<td>{esc(str(c.get('note') or ''))}</td><td>{esc('；'.join(str(x) for x in (c.get('examples') or []) if x))}</td></tr>"
        for c in (payload.get("problem_categories") or [])
    )
    rule_rows = "".join(
        f"<tr><td>{esc(str(f.get('name')))}</td><td>{esc(str(f.get('rule_type_label')))}</td>"
        f"<td class='num'>{esc(str(f.get('violation_rows')))}</td><td class='num'>{esc(str(round(_as_float(f.get('violation_rate')) * 100, 2)) + '%')}</td>"
        f"<td>{esc('；'.join(str(s.get('value')) for s in (f.get('samples') or [])[:3]))}</td></tr>"
        for f in (payload.get("rules") or {}).get("top_findings", [])[:25]
    )
    ch_rows = "".join(
        f"<tr><td>{esc(str(c.get('label')))}</td><td class='num'>{esc(str(c.get('count')))}</td>"
        f"<td>{esc(str(c.get('unit')))}</td><td>{esc(str(c.get('detail') or ''))}</td></tr>"
        for c in (payload.get("remediation") or {}).get("channels") or []
    )
    ai_rows = "".join(
        f"<tr><td>{esc(str(d.get('title')))}</td><td>{esc(str(d.get('category_label')))}</td>"
        f"<td>{esc(str(d.get('status')))}</td><td>{esc(str(d.get('ai_diagnosis') or '')[:500])}</td></tr>"
        for d in (ai.get("diagnoses") or [])[:15]
    )
    src_rows = "".join(
        f"<tr><td>{esc(str(s.get('name')))}</td><td>{esc(str(s.get('status')))}</td>"
        f"<td class='num'>{esc(str(s.get('elapsed_ms')))} ms</td><td>{esc(str(s.get('detail') or ''))}</td></tr>"
        for s in (payload.get("sources") or [])
    )
    ai_note = "由智能运维与数据智能体平台生成" if ai.get("status") == "generated" else "AI 不可用/未启用，以下为规则引擎汇总摘要"
    return f"""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{esc(str(payload.get('title')))}</title>
<style>
body{{font-family:-apple-system,"Microsoft YaHei","PingFang SC",sans-serif;color:#1f2937;margin:0;background:#f5f7fa}}
main{{max-width:1120px;margin:0 auto;padding:32px 28px 60px;background:#fff}}
h1{{font-size:24px;margin:0 0 6px}}h2{{font-size:18px;margin:28px 0 10px;border-left:4px solid #315efb;padding-left:10px}}
h3{{font-size:16px;margin:18px 0 8px}}h4{{font-size:14px;margin:12px 0 6px}}
.meta{{color:#6b7280;font-size:12.5px;line-height:1.8}}
.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin:18px 0}}
.kpi{{border:1px solid #e5e7eb;border-radius:8px;padding:10px 12px;background:#fafbfc}}
.kpi .k{{font-size:12px;color:#6b7280}}.kpi .v{{font-size:20px;font-weight:650;margin-top:4px;font-variant-numeric:tabular-nums}}
table{{width:100%;border-collapse:collapse;font-size:12.5px;margin:8px 0 14px}}
th,td{{border:1px solid #e5e7eb;padding:7px 8px;text-align:left;vertical-align:top;word-break:break-word}}
th{{background:#f3f4f6;font-weight:600}}td.num{{text-align:right;font-variant-numeric:tabular-nums}}
.note{{background:#fff8e6;border:1px solid #f5d58a;padding:10px 12px;border-radius:6px;font-size:12.5px}}
.ai{{border:1px solid #dbe4ff;background:#f6f9ff;border-radius:8px;padding:14px 18px;line-height:1.75;font-size:13.5px}}
.ai blockquote{{margin:8px 0;padding:6px 12px;border-left:3px solid #94a3b8;color:#475569;background:#fff}}
code{{background:#f1f5f9;padding:1px 4px;border-radius:3px}}
@media print{{body{{background:#fff}}main{{max-width:none;padding:0}}}}
</style></head><body><main>
<h1>{esc(str(payload.get('title')))}</h1>
<div class="meta">统计区间：{esc(str(payload.get('period_start')))} ~ {esc(str(payload.get('period_end')))}（数据截至 {esc(str(payload.get('as_of')))}） ·
生成时间：{esc(str(payload.get('generated_at')))} · 状态：{'月度终稿' if payload.get('is_final') else '本月快照'} ·
智能分析：{esc(ai_note)}（{esc(str(ai.get('provider') or ''))} / {esc(str(ai.get('model') or ''))}）</div>
<div class="kpis">{kpi_html}</div>
<h2>一、智能分析（智能运维与数据智能体平台）</h2>
<div class="ai">{_md_to_html(ai.get('narrative') or '')}</div>
{f'<h3>自动运维台账已有 AI 诊断</h3><table><thead><tr><th>问题</th><th>类别</th><th>状态</th><th>AI 根因诊断</th></tr></thead><tbody>{ai_rows}</tbody></table>' if ai_rows else ''}
<h2>二、原始质量问题统计与分类</h2>
<table><thead><tr><th>分类</th><th>数量</th><th>单位</th><th>来源</th><th>说明</th><th>代表样例</th></tr></thead><tbody>{cat_rows}</tbody></table>
<h2>三、质量检核规则重点未通过（Top 25）</h2>
<table><thead><tr><th>规则</th><th>类型</th><th>问题行</th><th>问题率</th><th>样例</th></tr></thead><tbody>{rule_rows}</tbody></table>
<h2>四、修复与中台全部处理措施统计</h2>
<table><thead><tr><th>渠道</th><th>数量</th><th>单位</th><th>说明</th></tr></thead><tbody>{ch_rows}</tbody></table>
<h2>五、数据来源与生成说明</h2>
<table><thead><tr><th>数据来源</th><th>状态</th><th>耗时</th><th>说明</th></tr></thead><tbody>{src_rows}</tbody></table>
<div class="note">本报告所有统计由生产只读数据源与本地治理库自动汇总；智能分析由智能运维与数据智能体平台生成或显式标记为规则引擎兜底，不编造数据。</div>
</main></body></html>"""


def build_report_xlsx(payload: dict[str, Any]) -> bytes:
    k = payload.get("kpis") or {}
    ai = payload.get("ai") or {}
    sheets: list[dict[str, Any]] = []
    kpi_rows = [
        ["报告月份", payload.get("month"), ""],
        ["统计区间", f"{payload.get('period_start')} ~ {payload.get('period_end')}", ""],
        ["数据截至", payload.get("as_of"), ""],
        ["生成时间", payload.get("generated_at"), ""],
        ["报告状态", "月度终稿" if payload.get("is_final") else "本月快照", ""],
        ["质量规则未通过", k.get("rule_fail_cnt", 0), "条"],
        ["质量规则问题行", k.get("rule_violation_rows", 0), "行"],
        ["质量规则本月轮次", k.get("rule_round_count", 0), "轮"],
        ["质量规则已恢复通过", k.get("rule_resolved_cnt", 0), "条"],
        ["质量规则新增未通过", k.get("rule_newly_failed_cnt", 0), "条"],
        ["质量趋势预警快照", k.get("alert_total", 0), "项"],
        ["预警 P0 / P1", f"{k.get('alert_p0', 0)} / {k.get('alert_p1', 0)}", "项"],
        ["业财对账差异", k.get("reconcile_mismatch", 0), "项"],
        ["业财对账 P0 / P1", f"{k.get('reconcile_p0', 0)} / {k.get('reconcile_p1', 0)}", "项"],
        ["业财对账通过率", k.get("reconcile_pass_rate", 0), "%"],
        ["自动运维处理措施", k.get("ops_actions_total", 0), "项"],
        ["自动运维问题台账", k.get("ops_issues_total", 0), "项"],
        ["已自动闭环问题", k.get("ops_issues_auto_resolved", 0), "项"],
        ["待关注问题", k.get("ops_issues_open", 0), "项"],
        ["调度问题 / 处置", f"{k.get('schedule_issue_cnt', 0)} / {k.get('schedule_action_cnt', 0)}", "项 / 次"],
        ["技术故障 / 处置", f"{k.get('tech_issue_cnt', 0)} / {k.get('tech_action_cnt', 0)}", "项 / 次"],
        ["账务调账凭证", k.get("adjust_voucher_cnt", 0), "张"],
        ["账务调账分录", k.get("adjust_entry_cnt", 0), "笔"],
        ["调账借方金额", k.get("adjust_debit_amount", 0), "元"],
        ["预算执行手工调整项", k.get("manual_adjust_items", 0), "项"],
        ["原管控平台存量未通过（快照）", k.get("old_platform_fail_snapshot", 0), "条"],
        ["原平台快照时间", k.get("old_platform_snapshot_as_of", ""), ""],
        ["智能分析来源", ai.get("provider") or "", ""],
        ["智能分析模型", ai.get("model") or "", ""],
        ["智能分析状态", ai.get("status") or "", ""],
    ]
    sheets.append({"name": "报告总览", "headers": ["指标", "数值", "单位"], "rows": kpi_rows, "widths": [30, 42, 12]})
    cat_rows = [[
        c.get("key"), c.get("label"), c.get("count"), c.get("unit"), c.get("severity"),
        c.get("source"), "；".join(str(x) for x in (c.get("examples") or []) if x), c.get("note"),
    ] for c in payload.get("problem_categories") or []]
    sheets.append({"name": "原始问题分类", "headers": ["分类编码", "分类", "数量", "单位", "级别", "来源", "代表样例", "说明"],
                   "rows": cat_rows, "widths": [18, 24, 12, 12, 12, 20, 50, 50], "int_cols": {2}})
    rule_rows = []
    for f in (payload.get("rules") or {}).get("top_findings", []):
        samples = "；".join(f"{s.get('value')}({s.get('count')})" for s in (f.get("samples") or [])[:4])
        rule_rows.append([f.get("id"), f.get("name"), f.get("rule_type_label"), f.get("layer"), f.get("table"),
                          f.get("column"), f.get("code_domain_label"), f.get("code_ref"), f.get("severity"),
                          f.get("total_rows"), f.get("checked_rows"), f.get("violation_rows"),
                          f"{_as_float(f.get('violation_rate'))*100:.2f}%", samples])
    sheets.append({"name": "规则未通过明细", "headers": ["规则编码", "规则名称", "规则类型", "层级", "表", "字段", "码值联动", "码值引用",
                                                     "级别", "总行数", "受检行", "问题行", "问题率", "样例"],
                   "rows": rule_rows, "widths": [18, 46, 14, 10, 28, 22, 18, 20, 8, 14, 14, 14, 12, 46],
                   "int_cols": {9, 10, 11}})
    action_rows = []
    for a in ((payload.get("ops") or {}).get("actions") or {}).get("items", []):
        action_rows.append([a.get("action_date"), a.get("category_label"), a.get("action_label"), a.get("target"),
                            a.get("mode"), a.get("status"), a.get("summary"), a.get("saved_minutes"),
                            a.get("diagnostic_label"), a.get("ai_diagnosis")])
    sheets.append({"name": "处理措施台账", "headers": ["日期", "类别", "动作", "对象", "模式", "状态", "摘要", "节省分钟",
                                                     "诊断标签", "AI诊断"],
                   "rows": action_rows, "widths": [12, 18, 26, 34, 10, 10, 50, 12, 18, 60], "int_cols": {7}})
    ch_rows = [[c.get("channel"), c.get("label"), c.get("count"), c.get("unit"), c.get("status"), c.get("detail")]
               for c in (payload.get("remediation") or {}).get("channels") or []]
    sheets.append({"name": "中台处理措施汇总", "headers": ["渠道编码", "渠道", "数量", "单位", "状态", "说明"],
                   "rows": ch_rows, "widths": [20, 30, 12, 14, 10, 80], "int_cols": {2}})
    adj = payload.get("adjustments") or {}
    va = adj.get("voucher_adjustments") or {}
    ma = adj.get("manual_adjust") or {}
    adj_rows = [
        ["调账凭证张数", va.get("vouchers", 0), "张", "本月"],
        ["调账分录笔数", va.get("entries", 0), "笔", "本月"],
        ["调账借方金额", va.get("debit_amount", 0), "元", "本月"],
        ["调账含错摘要分录", va.get("error_related_entries", 0), "笔", "本月"],
        ["预算执行手工调整项", ma.get("distinct_items", 0), "项", f"最新数据日 {ma.get('max_data_dt') or '—'}"],
        ["表外欠息调整明细本月行数", (adj.get("off_balance_interest") or {}).get("month_rows", 0), "行", "rec.rec_jds_qt_qxmx_off"],
    ]
    for s in adj.get("voucher_samples") or []:
        adj_rows.append([s.get("date"), s.get("voucher_no"), s.get("summary"), s.get("amount"), s.get("subject"), s.get("dc")])
    sheets.append({"name": "调账与手工调整", "headers": ["指标/日期", "凭证号/数量", "摘要/单位", "金额", "科目", "方向"],
                   "rows": adj_rows, "widths": [26, 22, 60, 16, 16, 10]})
    narrative_lines = [[line] for line in str(ai.get("narrative") or "").splitlines()]
    sheets.append({"name": "智能分析", "headers": ["内容"], "rows": narrative_lines, "widths": [120]})
    diag_rows = [[d.get("title"), d.get("category_label"), d.get("severity"), d.get("status"), d.get("target"),
                  d.get("ai_diagnosis"), d.get("suggested_action")] for d in (ai.get("diagnoses") or [])]
    sheets.append({"name": "AI根因诊断", "headers": ["问题", "类别", "级别", "状态", "对象", "AI诊断", "建议动作"],
                   "rows": diag_rows, "widths": [36, 14, 8, 14, 28, 70, 36]})
    src_rows = [[s.get("name"), s.get("status"), s.get("elapsed_ms"), s.get("detail")] for s in payload.get("sources") or []]
    sheets.append({"name": "数据来源", "headers": ["数据源", "状态", "耗时(ms)", "说明"],
                   "rows": src_rows, "widths": [36, 14, 12, 70], "int_cols": {2}})
    return xlsx_writer.build_xlsx(sheets)


def report_download(month: str, fmt: str = "html") -> tuple[bytes, str, str]:
    payload = get_report(_validate_month(month))
    if not payload:
        raise KeyError("报告尚未生成")
    if not isinstance(fmt, str) or not fmt.strip():
        fmt = "docx"
    fmt = fmt.strip().lower()
    if fmt in ("docx", "word"):
        return render_report_docx(payload), f"数据质量月度报告_{month}.docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    if fmt == "preview":
        return render_report_preview_html(payload).encode("utf-8"), f"数据质量月度报告_{month}_preview.html", "text/html; charset=utf-8"
    if fmt == "html":
        return render_report_html(payload).encode("utf-8"), f"数据质量月度报告_{month}.html", "text/html; charset=utf-8"
    if fmt == "xlsx":
        return build_report_xlsx(payload), f"数据质量月度报告_{month}.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    if fmt in ("md", "markdown"):
        return render_report_markdown(payload).encode("utf-8"), f"数据质量月度报告_{month}.md", "text/markdown; charset=utf-8"
    raise ValueError("格式仅支持 docx / html / xlsx / md")
