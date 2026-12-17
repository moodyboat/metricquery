"""Recurring checks for the two workspaces. Repair only reversible derived state."""

import datetime as dt
import json
import logging
import time
from decimal import Decimal

from . import agent_hub, agent_inspections, gov_store, quality_rules, reconcile, yuanqi

ZONE = dt.timezone(dt.timedelta(hours=8))
LABELS = {"deposit": "存款日批", "loan": "贷款日批"}
FIXABLE = {
    "origin": "调度来源标记",
    "task_group": "任务组缺失",
    "worker_group": "执行组缺失",
    "flow_name": "开发流程名称空白",
}
INTERVAL = {"lending": 30, "deposit": 30, "loan": 30, "rules": 300, "standards": 300, "finance": 300}
log = logging.getLogger(__name__)


def now():
    return dt.datetime.now(ZONE)


def schema(c):
    c.execute("""CREATE TABLE IF NOT EXISTS watch_latest (
        task TEXT PRIMARY KEY, space TEXT NOT NULL, updated INTEGER NOT NULL, data TEXT NOT NULL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS watch_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT NOT NULL, space TEXT NOT NULL,
        created INTEGER NOT NULL, status TEXT NOT NULL, message TEXT NOT NULL)""")


def record(task, report):
    space = "business" if task == "finance" else "warehouse"
    stamp = int(time.time())
    with agent_hub._agent_conn() as c:
        schema(c)
        c.execute("BEGIN IMMEDIATE")
        old = c.execute("SELECT data FROM watch_latest WHERE task=?", (task,)).fetchone()
        previous = json.loads(old[0]) if old else {}
        events = [("fixed", x) for x in report.get("fixed", [])]
        if report.get("issues") != previous.get("issues"):
            if report.get("issues"):
                events.append(("open", "、".join(report["issues"])[:350]))
            elif previous.get("issues") and not events:
                events.append(("resolved", "本轮复查未再发现上次异常"))
        if events:
            c.executemany(
                "INSERT INTO watch_events(task,space,created,status,message) VALUES(?,?,?,?,?)",
                [(task, space, stamp, state, text) for state, text in events],
            )
        c.execute(
            "INSERT OR REPLACE INTO watch_latest VALUES(?,?,?,?)",
            (task, space, stamp, json.dumps(report, ensure_ascii=False, default=str)),
        )


def read(space):
    with agent_hub._agent_conn() as c:
        schema(c)
        latest = c.execute("SELECT * FROM watch_latest WHERE space=? ORDER BY task", (space,)).fetchall()
        events = c.execute(
            "SELECT * FROM watch_events WHERE space=? ORDER BY id DESC LIMIT 12", (space,)
        ).fetchall()
    checks = {}
    for row in latest:
        task = row["task"]
        interval = INTERVAL[task]
        checks[task] = {
            **json.loads(row["data"]),
            "checked": dt.datetime.fromtimestamp(row["updated"], ZONE).isoformat(),
            "interval": interval,
            "stale": time.time() - row["updated"] > interval * 2 + 15,
        }
    history = [
        {**dict(row), "time": dt.datetime.fromtimestamp(row["created"], ZONE).isoformat()} for row in events
    ]
    return {"checks": checks, "events": history}


def audit_note(case):
    """Use the same as-of values and signs that the reconciliation engine displayed."""
    day = case["target_date"]
    account = case.get("fin_expr_label") or "未指定科目"
    unit = case.get("unit") or ""
    desc = f"{day}，{case['name']}，总账科目 {account}。"
    a, b = case.get("metric_adj"), case.get("fin_val")
    if a is None or b is None or case.get("status") in ("missing_metric", "missing_fin"):
        missing = "业务指标" if a is None or case.get("status") == "missing_metric" else "总账"
        return desc + f"{missing}缺数，无法计算可比差额。请核对取数批次和入账日期后重跑，缺数不能按零处理。"
    delta = Decimal(str(a)) - Decimal(str(b))
    direction = "低于" if delta < 0 else "高于" if delta > 0 else "等于"
    desc += f"业务口径 {a:,.2f} {unit}，总账 {b:,.2f} {unit}。"
    if delta:
        desc += f"业务数{direction}总账 {abs(delta):,.2f} {unit}"
        if case.get("diff_pct") is not None:
            desc += f"，差异率 {case['diff_pct']:+.2%}"
        desc += "。"
    prev = [r for r in case.get("series", []) if r[0] < day and r[1] is not None and r[2] is not None]
    if prev:
        prior = max(prev, key=lambda r: r[0])
        desc += f"上一个可比日 {prior[0]}，" + (
            "两边一致。" if prior[1] == prior[2] else f"差额 {prior[1]-prior[2]:+,.2f} {unit}。"
        )
    if case.get("finance_snapshot_date") and case["finance_snapshot_date"] != day:
        desc += f"总账快照来自 {case['finance_snapshot_date']}，须先核对是否错期。"
    return desc + f"原因待核实。请按机构核对 {account} 的当日发生额、期末余额与业务明细，检查冲正和跨日入账。"


def finance():
    data = reconcile.get_reconciliation(days=60, refresh=True, trigger_type="schedule")
    stats = data["summary"]
    cases = []
    for item in data["items"]:
        if item["severity"] not in ("P0", "P1") and item.get("status") != "mismatch":
            continue
        cases.append(
            dict(
                id=item["id"],
                name=item["name"],
                severity=item["severity"],
                note=audit_note(item),
                metric=item.get("metric_code"),
                subject=item.get("fin_expr_label"),
                scope=item.get("metric_dim_desc"),
                business=item.get("metric_adj"),
                ledger=item.get("fin_val"),
                diff=item.get("diff"),
                unit=item.get("unit"),
            )
        )
    issues = [c["name"] for c in cases]
    if data.get("errors"):
        issues.append("部分对账数据未取到")
    if not stats["comparable"]:
        issues.append("没有可比结果")
    agent_inspections.automatic("schedule", "business")
    return dict(
        title="业财核验",
        date=data["target_date"],
        cases=cases,
        issues=issues,
        matched=stats["matched"],
        total=stats["total_rules"],
        comparable=stats["comparable"],
        missing=stats["total_rules"] - stats["comparable"],
    )


def standards():
    """Only fill blank catalog bindings that have one unambiguous registered standard."""
    gov_store.ensure_initialized()
    issues, fixed = [], []
    conn = gov_store._connect()
    try:
        conn.execute("""CREATE TABLE IF NOT EXISTS standard_binding_audit (
         id INTEGER PRIMARY KEY, changed TEXT, object_id TEXT, previous TEXT, current TEXT)""")
        conn.execute("BEGIN IMMEDIATE")
        mapping = conn.execute("""SELECT lower(m.schema_name||'.'||m.table_name) tid,upper(m.column_name) col,
          m.de_code,m.code_set,e.code_set expected,c.name, e.name element,m.issue
          FROM std_field_mappings m LEFT JOIN std_elements e ON e.code=m.de_code
          LEFT JOIN std_codesets c ON c.no=m.code_set WHERE m.side='中台'""").fetchall()
        groups = {}
        for row in mapping:
            groups.setdefault((row["tid"], row["col"]), []).append(row)
        for (tid, col), rules in groups.items():
            label = tid + "." + col
            r = rules[0]
            if (
                len(rules) != 1
                or not r["element"]
                or r["issue"]
                or r["code_set"] != r["expected"]
                or not r["name"]
            ):
                issues.append(label + " 标准映射需人工确认")
                continue
            clause = " FROM meta_columns WHERE table_id=? AND upper(column_name)=?"
            found = conn.execute("SELECT de_code,code_set,code_set_name" + clause, (tid, col)).fetchall()
            if len(found) != 1:
                issues.append(label + " 目录字段缺失或重复")
                continue
            before = tuple(found[0])
            after = (r["de_code"], r["code_set"], r["name"])
            if before == after:
                continue
            if any(old and old != new for old, new in zip(before, after)):
                issues.append(label + " 已有绑定与台账冲突")
                continue
            conn.execute(
                "UPDATE meta_columns SET de_code=?,code_set=?,code_set_name=? WHERE table_id=? AND upper(column_name)=?",
                (*after, tid, col),
            )
            check = conn.execute("SELECT de_code,code_set,code_set_name" + clause, (tid, col)).fetchone()
            if tuple(check) != after:
                raise RuntimeError("binding readback failed")
            aid = conn.execute(
                "INSERT INTO standard_binding_audit(changed,object_id,previous,current) VALUES (?,?,?,?)",
                (now().isoformat(), label, json.dumps(before), json.dumps(after)),
            ).lastrowid
            fixed.append(f"{label} 缺少标准绑定，已按唯一映射补齐{r['name']}标准并回读，记录 #{aid}")
        conn.commit()
    finally:
        conn.close()
    return dict(title="标准落标", issues=issues, fixed=fixed, checked_fields=len(groups))


def rules():
    result = quality_rules.run_all(trigger="schedule", max_workers=2)
    issues = []
    if not result["rule_count"]:
        issues.append("没有启用质量规则")
    for field, label in (
        ("fail_cnt", "未通过"),
        ("error_cnt", "执行异常"),
        ("nodata_cnt", "无数据"),
        ("skipped_cnt", "跳过"),
    ):
        if result[field]:
            issues.append(str(result[field]) + " 条" + label)
    agent_inspections.automatic("schedule", "warehouse")
    return dict(
        title="质量检核",
        issues=issues,
        run_id=result["run_id"],
        total=result["rule_count"],
        passed=result["pass_cnt"],
        violations=result["total_violation_rows"],
    )


def overdue(value, seconds):
    if not value:
        return False
    return (now().replace(tzinfo=None) - dt.datetime.fromisoformat(value)).total_seconds() > seconds


def pipeline(dataset):
    status = yuanqi.invoke("inspect", dataset)
    issues, fixed = [], []
    inst, pending = status["instance"], status["pending"]
    running = inst.get("state") in (0, 1, 2, 4)
    for port, label in (("master", "调度主节点"), ("worker", "调度执行节点"), ("api", "调度接口")):
        if not status["native_ports"].get(port):
            issues.append(label + "未监听")
    if not status["dsmp"]:
        issues.append("缺少调度定义")
    if inst.get("state") in (5, 6, 9):
        issues.append(f"调度实例 #{inst['id']} 失败或终止，请核对运行日志")
    if running and overdue(inst.get("start_time"), 300):
        issues.append(f"实例 #{inst['id']} 运行超过 5 分钟")
    if pending and overdue(pending.get("start_time"), 120):
        issues.append(f"命令 #{pending['id']} 排队超过 2 分钟")
    drift = set(status["issues"])
    idle = not running and not pending
    if drift and idle and drift <= FIXABLE.keys() and not issues:
        result = yuanqi.invoke("repair", dataset)
        status = yuanqi.invoke("inspect", dataset)
        if not status["issues"] and result["repaired"]:
            fixed.append(
                "、".join(FIXABLE[k] for k in result["repaired"])
                + f"已修复并复查，回执 #{result['audit_id']}"
            )
        drift = set(status["issues"])
    issues.extend(FIXABLE.get(k, k) for k in sorted(drift))
    q = status["quality"]
    if int(q["missing"] or 0) or not q["source_rows"]:
        issues.append("来源缺少必要字段或为空，等待核实")
    if idle and not issues and (q["bad_rows"] or q["bad_days"]):
        try:
            result = yuanqi.invoke("repair_data", dataset)
            check = yuanqi.invoke("inspect", dataset)["quality"]
            if not check["bad_rows"] and not check["bad_days"]:
                fixed.append(
                    f"{q['bad_rows']} 行明细、{q['bad_days']} 天汇总不符，已重建并逐日对账，回执 #{result['audit_id']}"
                )
            q = check
        except RuntimeError as error:
            issues.append(str(error))
    if q["bad_rows"] or q["bad_days"]:
        issues.append(f"明细 {q['bad_rows']} 行、日汇总 {q['bad_days']} 天不一致")
    return dict(
        title=LABELS[dataset],
        issues=issues,
        fixed=fixed,
        instance=inst.get("id"),
        state=inst.get("state"),
        queued=pending.get("id"),
        last_run=status["last_run"].get("id"),
        quality=q,
    )


def pg_health():
    v = yuanqi.invoke("pg_status", "lending")
    inst, run, pending = v["instance"], v["last_run"], v["pending"]
    issues = list(v["issues"])
    if v.get("model", {}).get("valid") is False:
        issues.append("最近 STG 与当前 ODS 或指标汇总不一致")
    if not v["online"]:
        issues.append("未启用每日采集")
    if inst.get("state") in (5, 6, 9):
        issues.append(f"实例 #{inst['id']} 失败或终止")
    if pending and overdue(pending.get("start_time"), 120):
        issues.append(f"命令 #{pending['id']} 排队超时")
    if inst.get("state") in (0, 1, 2, 4) and overdue(inst.get("start_time"), 300):
        issues.append("执行超过 5 分钟")
    if not run.get("verified") or (inst.get("state") == 7 and run.get("instance_id") != inst["id"]):
        issues.append("未找到匹配的验收批次")
    elif (now() - dt.datetime.fromisoformat(run["loaded_at"])).total_seconds() > 25 * 3600:
        issues.append("最近成功采集已超过 25 小时")
    return dict(
        title="信贷业务库",
        issues=issues,
        instance=inst.get("id"),
        state=inst.get("state"),
        queued=pending.get("id"),
        last_run=run,
        source=v["source"],
        online=v["online"],
        next_at=v["timer"].get("next_at"),
    )


def loop():
    import fcntl

    if yuanqi.mode() != "operate":
        raise RuntimeError("未配置源启运维权限")
    with agent_hub._agent_db_path().with_suffix(".watch.lock").open("a") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yuanqi.actor.set("watch")
        jobs = {
            "lending": pg_health,
            "deposit": lambda: pipeline("deposit"),
            "loan": lambda: pipeline("loan"),
            "standards": standards,
            "rules": rules,
            "finance": finance,
        }
        due = dict.fromkeys(jobs, 0)
        while True:
            for task, fn in jobs.items():
                if time.monotonic() < due[task]:
                    continue
                due[task] = time.monotonic() + INTERVAL[task]
                try:
                    report = fn()
                except Exception as exc:
                    log.exception("Watch task %s failed", task)
                    report = {"issues": ["检查未完成，请核对服务日志（" + type(exc).__name__ + "）"]}
                record(task, report)
            time.sleep(max(0.2, min(due.values()) - time.monotonic()))


if __name__ == "__main__":
    loop()
