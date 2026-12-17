"""源启只读巡检。使用现有业务服务，记录每批任务的触发方式、交接和证据。"""
from __future__ import annotations

import datetime as dt
import json
import logging
import math
import time
from typing import Any
from urllib.parse import urlencode

from . import agent_hub, governance, inspection_review, monitor, quality_rules, query, reconcile

log = logging.getLogger(__name__)
TRIGGERS = {"startup": "启动自动巡检", "schedule": "定时巡检", "manual": "手动复查"}
# 不对原币金额跨币种求和。与指标查询共用同一日期和币种条件。
BALANCE_CODES = query.BALANCE_CODES


def _link(label, href):
    return {"label": label, "href": href}


def _deposit_changes(result):
    """只展示两端机构齐全、按分汇总与同批余额一致的存款变动。"""
    start, end = result["start"], result["end"]
    code = BALANCE_CODES[0]
    if result["keys"][0] != start or result["series"][code][0] is None:
        raise ValueError("缺少七日前余额")
    grouped = query.run_query(query.QueryParams(
        metric_codes=(code,), group="data_dt,ORG_ID", start_dt=start, end_dt=end, filters={"CURR_CD": "CNY"}))
    if grouped.get("truncated"):
        raise ValueError("机构查询结果被截断")
    paired = {start: {}, end: {}}
    for (day, org), amount in zip(grouped["key_parts"], grouped["series"][code], strict=True):
        if day not in paired:
            continue
        if not org or amount is None or org in paired[day]:
            raise ValueError("机构分组不完整")
        paired[day][org] = float(amount)
    if not paired[start] or paired[start].keys() != paired[end].keys():
        raise ValueError("两期机构范围不同")
    for i, day in [(0, start), (-1, end)]:
        if round(math.fsum(paired[day].values()), 2) != round(result["series"][code][i], 2):
            raise ValueError("机构金额与汇总余额不一致")
    rows = [{"code": key, "name": query.ORG_LABELS.get(key, key),
             "before": value, "after": paired[end][key], "delta": round(paired[end][key] - value, 2)}
            for key, value in paired[start].items()]
    return sorted(rows, key=lambda row: -abs(row["delta"]))


def _analyst(context):
    result = query.cny_balances(days=8)
    dates, start, end = result["dates"], result["start"], result["end"]
    evidence, changes = [], []
    for code in BALANCE_CODES:
        name = result["metrics"][code]["metric_name"]
        current = result["series"][code][-1]
        rate = result["changes"][code]
        change = f"{rate:+.2%}" if rate is not None else "缺少可比基数"
        changes.append(f"{name.removesuffix('余额')} {change}")
        evidence.append(f"{name} {current / 10000:,.2f} 万元，较 7 日前 {change}")
    context["date"] = end
    args = urlencode({"metric_code": ",".join(BALANCE_CODES), "CURR_CD": "CNY", "start_dt": start, "end_dt": end})
    different = dates[0] != dates[1]
    if different:
        evidence.append(f"最新期次不同，存款 {dates[0]}，贷款 {dates[1]}，按较早日期比较")
    observations = {"dates": result["keys"], "balances": result["series"], "date": end,
                    "start": start, "changes": result["changes"]}
    try:
        orgs = _deposit_changes(result)
        observations["orgs"] = orgs
        if len(orgs) > 1 and len({row["delta"] for row in orgs}) == 1:
            evidence.append(f"{len(orgs)} 家机构的人民币存款变动相同，每家 {orgs[0]['delta']:+,.2f} 元")
        else:
            evidence.append(f"人民币存款变动绝对值最大的一家为{orgs[0]['name']}，变动 {orgs[0]['delta']:+,.2f} 元")
    except Exception:
        log.warning("机构存款两期核对未完成", exc_info=True)
        observations["org_error"] = "机构明细未能与两期余额核对，请查阅分组数据"
        evidence.append(observations["org_error"])
    return {"observations": observations,
            "summary": " · ".join(changes), "source": f"指标查询 · 人民币 · {start} 至 {end}",
            "attention": different or None in result["changes"].values() or "org_error" in observations, "evidence": evidence,
            "links": [_link("核对趋势", "index.html#" + args)], "metrics": list(BALANCE_CODES)}


def _auditor(context):
    result = reconcile.get_reconciliation(days=60, refresh=False, trigger_type="agent_tool")
    stats, date = result["summary"], result["target_date"]
    issues = [item for item in result["items"] if item["severity"] in ("P0", "P1")]
    issues.sort(key=lambda item: (item["severity"], -abs(item.get("diff_pct") or 0), item["id"]))
    active = stats["comparable"]
    evidence = [f"全部 {stats['total_rules']} 项，一致 {stats['matched']} 项，无数据 {stats['total_rules'] - active} 项"]
    links = []
    if context.get("date") and context["date"] != date:
        evidence.append(f"对账日期与存贷指标日期 {context['date']} 不同")
    # 金额、差异和窗口来自同一次对账，回看时不能和另一次查询拼接。
    cases = []
    for item in issues:
        case = {key: item.get(key) for key in (
            "id", "name", "target_date", "severity", "unit", "metric_adj", "fin_val", "diff", "diff_pct",
            "metric_code", "metric_name", "metric_dim_desc", "fin_expr_label", "status", "finance_snapshot_date",
        )}
        case.update(domain=item.get("domain"), diagnosis=(item.get("diagnostic") or {}).get("detail"))
        case["series"] = [row[:6] for row in item.get("series", []) if row[0] <= date][-60:]
        cases.append(case)
        if len(cases) > 3:
            continue  # 执行日志仅摘要，清单与逐日证据完整入库。
        evidence.append(f"{item['name']} · {case['diagnosis'] or item['severity']}")
        args = urlencode({"rule": item["id"], "date": date})
        links.append(_link("核验" + item["name"], "reconcile.html?" + args))
    if result.get("errors"):
        evidence.append("部分数据采集失败，请检查对账页面的采集提示")
    return {"observations": {"cases": cases, "date": date, "matched": stats["matched"],
                             "comparable": active, "total": stats["total_rules"], "issues": len(issues),
                             "critical": sum(c["severity"] == "P0" for c in cases), "incomplete": bool(result.get("errors"))},
            "summary": f"{active} 项有结果 · {len(issues)} 项差异" if active else "本期没有可比结果",
            "attention": bool(issues or not active or result.get("errors") or context.get("date", date) != date),
            "source": f"业财对账 · 人民币 · {date}", "evidence": evidence,
            "links": links or [_link("查看对账", "reconcile.html")],
            "metrics": [item["metric_code"] for item in issues if item.get("metric_code")]}


def _ops(context):
    alerts = monitor.get_alerts(days=60, refresh=False)
    summary = quality_rules.summary()
    status = summary["by_status"]
    failed, errors = status.get("fail", 0), status.get("error", 0)
    alert_count = alerts["summary"]["total"]
    sources, links, findings = {}, [], []
    evidence = [f"启用 {summary['active_rules']} 条，未通过 {failed} 条，执行异常 {errors} 条，未运行 {status.get('never', 0)} 条",
                f"{alerts['ref_date']} 趋势预警 {alert_count} 项"]
    for kind, count, label in (("fail", failed, "排查未通过规则"), ("error", errors, "检查执行异常")):
        if not count:
            continue
        links.append(_link(label, "rules.html?status=" + kind))
        seen = set()
        page = 1
        while len(seen) < count:
            result = quality_rules.list_rules(status=kind, page=page, page_size=200)
            if result.get("total", count) != count or not result["items"]:
                raise ValueError("检核结果在巡检期间发生变化，请重新巡检")
            for rule in result["items"]:
                if rule["id"] in seen:
                    raise ValueError("检核分页重复，请重新巡检")
                seen.add(rule["id"])
                table = rule["schema_name"] + "." + rule["table_name"]
                if kind == "fail":
                    sources.setdefault(table, []).append(rule["name"])
                row = {key: rule.get(key) for key in (
                    "id", "table_name", "schema_name", "column_name", "name", "last_checked_rows",
                    "last_violation_rows", "last_data_date", "last_run_at", "description", "severity",
                    "layer", "rule_type_label", "last_violation_rate",
                )}
                row["kind"] = kind
                findings.append(row)
            page += 1
        if len(seen) != count:
            raise ValueError("检核分页与总数不一致")
    if alert_count or alerts.get("errors"):
        links.append(_link("检查预警", "alerts.html"))
    if alerts.get("errors"):
        evidence.append("部分预警采集失败，结果不完整")
    for alert in alerts.get("alerts", []):
        row = {key: alert.get(key) for key in (
            "id", "object_code", "object_name", "category_label", "layer", "severity", "domain", "detail",
            "anomaly_days", "date_summary", "latest_dt", "series", "anomaly_dates", "unit",
        )}
        row.update(kind="alert", name=alert["object_name"])
        findings.append(row)
    if len(findings) != failed + errors + alert_count:
        raise ValueError("预警明细与总数不一致")
    findings.sort(key=lambda f: (f.get("severity") or "P1", -(f.get("last_violation_rows") or 0), f["id"]))
    context["rules"] = sources
    context["tables"] = list(sources)
    if sources:
        evidence.append(f"已将 {len(sources)} 张问题表交给数仓架构师追踪血缘")
    last = summary.get("last_run") or {}
    return {"observations": {"failed": failed, "errors": errors, "total": summary["active_rules"],
                             "passed": status.get("pass", 0), "alerts": alert_count, "findings": findings,
                             "incomplete": bool(alerts.get("errors")), "never": status.get("never", 0)},
            "summary": f"{failed} 条未通过 · {errors} 条执行异常" if last else "尚无检核记录",
            "attention": bool(failed or errors or status.get("never") or alert_count or alerts.get("errors") or not last),
            "source": "质量规则最近结果 · " + (last.get("finished_at") or "暂无完成时间"),
            "evidence": evidence, "links": links or [_link("查看规则", "rules.html")], "tables": context["tables"]}


def _architect(context):
    if "tables" not in context:
        return {"summary": "未收到检核结果", "status": "blocked", "source": "自动运维官",
                "evidence": ["需先取得质量检核结果，再追踪下游指标。"], "links": [_link("查看规则", "rules.html")]}
    tables = context["tables"]
    if not tables:
        return {"summary": "没有需追踪的问题表", "source": "自动运维官 · 未通过规则",
                "status": "skipped", "evidence": ["本轮没有未通过规则关联的表，未执行血缘追踪。"], "links": []}
    links, evidence, metrics, sources, missing = [], [], {}, [], 0
    for table, focus, direct in governance.table_outputs(tables):
        name = (focus or {}).get("cn") or table
        if focus is None:
            missing += 1
        metrics.update({m["metric_code"]: m["metric_name"] for m in direct})
        sources.append({"name": name, "table": table, "metrics": {m["metric_code"]: m["metric_name"] for m in direct},
                        "rules": context["rules"][table], "missing": focus is None})
    sources.sort(key=lambda src: (not src["missing"], -len(src["metrics"]), src["table"]))
    for src in sources[:3]:
        if src["missing"]:
            evidence.append(f"{src['table']} 未找到血缘节点，请核查目录")
        else:
            evidence.append(f"{src['name']} · 关联 {len(src['metrics'])} 项指标")
            links.append(_link(src["name"] + "血缘", "lineage.html#node=" + src["table"]))
    if missing:
        evidence.append(f"有 {missing} 张表未找到血缘节点")
    evidence.append("血缘表示依赖关系。请核对问题字段与指标加工逻辑，再判断数值是否受影响。")
    return {"summary": f"追踪 {len(tables) - missing} 张表 · 关联 {len(metrics)} 项指标",
            "attention": bool(missing or metrics), "source": "血缘图谱 · 直接关联指标去重",
            "evidence": evidence, "links": links or [_link("检查血缘", "lineage.html")],
            "metrics": sorted(metrics), "tables": tables, "sources": sources, "unmapped": missing}


CHECKS = (
    ("analyst", "比较存贷余额", _analyst),
    ("auditor", "核验业财差异", _auditor),
    ("ops", "筛查质量问题", _ops),
    ("architect", "追踪下游指标", _architect),
)


TEAMS = {"business": ("analyst", "auditor"), "warehouse": ("ops", "architect")}


def _scope(space):
    """既能查到对应的独立批次，也能从原有全量批次中提取本团队的步骤。"""
    if not space:
        return "", ()
    return (" AND EXISTS (SELECT 1 FROM json_each(agent_inspections.steps) "
            "WHERE json_extract(value, '$.role') IN (?,?))", TEAMS[space])


def _expire(conn):
    # 进程意外退出时保留已完成的步骤，防止旧批次永远显示为运行中。
    cutoff = (dt.datetime.now(agent_hub.TZ_CN) - dt.timedelta(minutes=15)).isoformat(timespec="seconds")
    expired = conn.execute("SELECT id FROM agent_inspections WHERE status='running' AND updated_at<?", (cutoff,)).fetchone()
    if expired:
        conn.execute("UPDATE agent_inspections SET status='interrupted' WHERE status='running' AND updated_at<?", (cutoff,))


def reserve(trigger: str, space: str | None = None) -> int | None:
    if trigger not in TRIGGERS:
        raise ValueError("未知巡检触发方式")
    with agent_hub._agent_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _expire(conn)
        scope, values = _scope(space)
        if conn.execute("SELECT 1 FROM agent_inspections WHERE status='running'" + scope, values).fetchone():
            return None
        now = agent_hub._now_iso()
        steps = [{"role": role, "name": agent_hub.AGENT_PERSONAS[role]["name"], "task": task,
                  "status": "queued", "links": [], "evidence": []} for role, task, _ in CHECKS
                 if not space or role in TEAMS[space]]
        cur = conn.execute("INSERT INTO agent_inspections(trigger,started_at,updated_at,status,steps) VALUES(?,?,?,'running',?)",
                           (trigger, now, now, json.dumps(steps, ensure_ascii=False)))
        return cur.lastrowid


def _save(batch_id, steps, status="running", items=None):
    with agent_hub._agent_conn() as conn:
        result = conn.execute("UPDATE agent_inspections SET updated_at=?,steps=?,status=? WHERE id=? AND status='running'",
                              (agent_hub._now_iso(), json.dumps(steps, ensure_ascii=False), status, batch_id))
        if result.rowcount and items:
            inspection_review.store(conn, batch_id, items)
        return result.rowcount == 1


def execute(batch_id: int):
    with agent_hub._agent_conn() as conn:
        steps = json.loads(conn.execute("SELECT steps FROM agent_inspections WHERE id=?", (batch_id,)).fetchone()[0])
    context: dict[str, Any] = {}
    checks = {role: check for role, _, check in CHECKS}
    for step in steps:
        step.update(status="running", started_at=agent_hub._now_iso())
        if not _save(batch_id, steps):
            return
        start = time.perf_counter()
        items = None
        try:
            data = checks[step["role"]](context)
            items = inspection_review.prepare(step["role"], data)
            step.update(data)
            step["status"] = data.get("status") or ("attention" if data.get("attention") else "complete")
        except Exception as exc:
            log.exception("巡检 %s 的 %s 步骤失败", batch_id, step["role"])
            step.update(status="failed", summary="读取失败，请重试",
                        evidence=[f"{step['task']}未完成（{type(exc).__name__}），请核查服务日志中的批次 {batch_id}。"])
        step.update(finished_at=agent_hub._now_iso(), elapsed_ms=round((time.perf_counter() - start) * 1000))
        if not _save(batch_id, steps, items=items):
            return
    _save(batch_id, steps, "partial" if any(s["status"] == "failed" for s in steps) else "complete")


def automatic(trigger: str, space: str | None = None):
    try:
        batch_id = reserve(trigger, space)
        if batch_id is not None:
            execute(batch_id)
        else:
            log.info("已有巡检执行中，本轮 %s 不重复执行", trigger)
    except Exception:
        log.exception("自动巡检执行失败，触发方式 %s", trigger)


def run_teams(trigger: str):
    for space in TEAMS:
        automatic(trigger, space)


def overview(batch_id: int | None = None, space: str | None = None):
    with agent_hub._agent_conn() as conn:
        _expire(conn)
        if not conn.in_transaction:
            conn.execute("BEGIN")
        scope, values = _scope(space)
        history = [dict(row) for row in conn.execute(
            "SELECT id,trigger,started_at,updated_at,status FROM agent_inspections WHERE 1=1"
            + scope + " ORDER BY id DESC LIMIT 20", values)]
        for item in history:
            item["trigger_label"] = TRIGGERS[item["trigger"]]
        current = next((r.copy() for r in history if r["id"] == batch_id), None) if batch_id else (history[0].copy() if history else None)
        if current:
            current["steps"] = json.loads(conn.execute("SELECT steps FROM agent_inspections WHERE id=?", (current["id"],)).fetchone()[0])
            if space:
                current["steps"] = [s for s in current["steps"] if s["role"] in TEAMS[space]]
                if current["status"] == "partial" and not any(s["status"] == "failed" for s in current["steps"]):
                    current["status"] = "complete"
            if current["status"] == "interrupted":
                for step in current["steps"]:
                    if step["status"] in ("queued", "running"):
                        step.update(status="interrupted", summary="巡检中断，未取得结果")
    return {"current": current, "history": history, "schedule": monitor.schedule_info()}
