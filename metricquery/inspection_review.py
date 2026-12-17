"""按批次保留核查对象，分离大体量证据、工作区列表及个人阅读状态。"""
from __future__ import annotations

import csv
import io
import json
import math

from . import agent_hub, bdap_identity

MARKS = {"pending": "待阅", "watch": "关注", "read": "已阅"}
ORDERS = {
    "priority": "CASE WHEN i.priority='' THEN 'ZZ' ELSE i.priority END, i.score DESC, i.item",
    "largest": "i.score DESC, CASE WHEN i.priority='' THEN 'ZZ' ELSE i.priority END, i.item",
    "name": "i.title, i.item",
}


def _entry(key, title, subtitle, category, area, priority, score, tags, data):
    labels = [title, subtitle, category, area or "", priority or "", key]
    tokens = " ".join(str(x or "") for x in labels + list(tags))
    return (key, *labels[:5], score, tokens, json.dumps(data, ensure_ascii=False, allow_nan=False))


def prepare(role, data):
    """将完整证据从轮询摘要抽出。调用方在同一事务写入索引和批次状态。"""
    rows = []
    obs = data.get("observations", {})
    if role == "auditor":
        cases = obs.get("cases", [])
        for c in cases:
            pct = c["diff_pct"]
            rows.append(_entry(c["id"], c["name"], c.get("fin_expr_label") or c["id"],
                               {"missing_metric": "指标缺数", "missing_fin": "总账缺数"}.get(c["status"], "金额差异"),
                               c.get("domain"), c["severity"], abs(pct) if pct is not None else None,
                               (c["metric_code"], c["metric_dim_desc"]), c))
        if cases:
            obs["cases"] = cases[:1]
    elif role == "ops":
        findings = obs.get("findings", [])
        for f in findings:
            alert = f["kind"] == "alert"
            area = f.get("object_code") if alert else f["schema_name"] + "." + f["table_name"]
            category = {"alert": "趋势预警", "error": "执行异常", "fail": "检核未通过"}[f["kind"]]
            kind_label = f.get("rule_type_label") or f["name"].split(" · ")[0]
            col = f.get("column_name") or ""
            title = f["name"] if alert else (f"{kind_label} · {col}" if col else f"{kind_label} · {f['table_name']}")
            sub = f.get("category_label") if alert else area
            rows.append(_entry(f["kind"] + ":" + f["id"], title, sub or area, category, area, f.get("severity") or "P1",
                               f.get("last_violation_rows"), (f["name"], f.get("domain"), f.get("layer")), f))
        if findings:
            obs["findings"] = findings[:24]
    elif role == "architect":
        sources = data.get("sources", [])
        for src in sources:
            metrics = src["metrics"]
            category = "缺少映射" if src["missing"] else ("产出指标" if metrics else "无直接产出")
            rows.append(_entry(src["table"], src["name"], src["table"], category, src["table"].split(".")[0],
                               "P1" if src["missing"] else "", None if src["missing"] else len(metrics),
                               [*src["rules"], *metrics, *metrics.values()], src))
        if sources:
            data["sources"] = [dict(s, rules=s["rules"][:5], rule_count=len(s["rules"]),
                                    metrics=dict(list(s["metrics"].items())[:36]), metric_count=len(s["metrics"]))
                               for s in sources[:4]]
    elif role == "analyst":
        orgs = obs.get("orgs", [])
        if orgs:
            obs["net"] = round(math.fsum(org["delta"] for org in orgs), 2)
        rank, previous = 0, None
        for i, org in enumerate(orgs, 1):
            change = org["delta"]
            if abs(change) != previous:
                rank, previous = i, abs(change)
            org.update(rank=rank, metric_code=data["metrics"][0], overall=obs["net"])
            category = "增加" if change > 0 else ("减少" if change < 0 else "持平")
            rows.append(_entry(org["code"], org["name"], org["code"], category, "", "", abs(change), (), org))
        if orgs:
            obs["orgs"] = orgs[:6]
    if role == "auditor" and len(rows) > 1:
        data["radar"] = [{"key": row[0], "label": row[1], "level": row[5]} for row in rows[:40]]
    data["item_count"] = len(rows)
    return [(role, *row) for row in rows]


def store(conn, batch, items):
    conn.executemany(
        "INSERT INTO inspection_items(batch,role,item,title,subtitle,category,area,priority,score,keywords,detail) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?)", ((batch, *item) for item in items))


def _where(batch, role, filters):
    params = [bdap_identity.operator(), batch, role]
    sql = (" FROM inspection_items i LEFT JOIN inspection_marks m ON i.batch=m.batch AND i.role=m.role "
           "AND i.item=m.item AND m.actor=? WHERE i.batch=? AND i.role=?")
    for field, expression in (("category", "i.category"), ("priority", "i.priority"),
                              ("mark", "COALESCE(m.mark,'pending')"), ("area", "i.area")):
        if filters.get(field):
            sql += f" AND {expression}=?"
            params.append(filters[field])
    for token in filters.get("q", "").strip().split()[:12]:
        sql += " AND instr(lower(i.keywords),lower(?))>0"
        params.append(token)
    return sql, params


def _header(conn, batch, role):
    record = conn.execute("SELECT started_at,steps FROM agent_inspections WHERE id=?", (batch,)).fetchone()
    if record:
        step = next((s for s in json.loads(record["steps"]) if s["role"] == role), None)
        if step is not None:
            return record["started_at"], step
    raise KeyError("找不到这个批次的智能体记录")


def page(batch, role, filters, number, size, item=""):
    base, args = _where(batch, role, {})
    where, params = _where(batch, role, filters)
    order = ORDERS[filters.get("sort", "priority")]
    with agent_hub._agent_conn() as conn:
        conn.execute("BEGIN")
        started, step = _header(conn, batch, role)
        counts = {k: 0 for k in MARKS}
        categories, levels = {}, {}
        for category, priority, mark, n in conn.execute(
                "SELECT i.category,i.priority,COALESCE(m.mark,'pending'),COUNT(*)" + base +
                " GROUP BY i.category,i.priority,m.mark", args):
            counts[mark] += n
            categories[category] = categories.get(category, 0) + n
            if priority:
                levels[priority] = levels.get(priority, 0) + n
        total = conn.execute("SELECT COUNT(*)" + where, params).fetchone()[0]
        pages = max(1, math.ceil(total / size))
        if item:
            rank = conn.execute("SELECT pos FROM (SELECT i.item,row_number() OVER (ORDER BY " + order +
                                ") AS pos" + where + ") WHERE item=?", [*params, item]).fetchone()
            if rank:
                number = (rank["pos"] - 1) // size + 1
        number = min(number, pages)
        rows = [dict(r) for r in conn.execute(
            "SELECT i.item,i.title,i.subtitle,i.category,i.area,i.priority,i.score,COALESCE(m.mark,'pending') mark" +
            where + " ORDER BY " + order + " LIMIT ? OFFSET ?", [*params, size, (number - 1) * size])]
        selected = next((row for row in rows if row["item"] == item), rows[0] if rows else None)
        detail = None
        if selected:
            detail = json.loads(conn.execute("SELECT detail FROM inspection_items WHERE batch=? AND role=? AND item=?",
                                             (batch, role, selected["item"])).fetchone()[0])
            if role == "ops" and detail["kind"] in ("fail", "error"):
                src = conn.execute("SELECT title,score,category FROM inspection_items "
                                   "WHERE batch=? AND role='architect' AND item=?", (batch, selected["area"])).fetchone()
                if src:
                    detail["downstream"] = dict(src)
        obs = step.get("observations", {})
        return {"batch": batch, "role": role, "started": started, "source": step.get("source"), "status": step["status"],
                "dates": [obs.get("start"), obs.get("date")], "legacy": "item_count" not in step,
                "counts": counts, "categories": categories, "levels": levels, "total": total,
                "page": number, "pages": pages, "rows": rows, "selected": selected, "detail": detail}


def mark_items(batch, role, items, mark):
    """一次核阅仅作用于该用户明确选择的条目。任何一个不存在则整组不写。"""
    actor = bdap_identity.operator()
    keys = set(items)
    with agent_hub._agent_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        fields = ",".join("?" for _ in keys)
        count = conn.execute("SELECT COUNT(*) FROM inspection_items WHERE batch=? AND role=? "
                             f"AND item IN ({fields})", [batch, role, *keys]).fetchone()[0]
        if count != len(keys):
            raise KeyError("所选记录不存在，请刷新当前批次")
        now = agent_hub._now_iso()
        conn.executemany("INSERT OR REPLACE INTO inspection_marks(batch,role,item,actor,mark,updated_at) "
                         "VALUES(?,?,?,?,?,?)", ((batch, role, item, actor, mark, now) for item in keys))
    return {"updated": count, "mark": mark}


def ensure_batch(batch, role):
    with agent_hub._agent_conn() as conn:
        _header(conn, batch, role)


def export_rows(batch, role, filters):
    where, params = _where(batch, role, filters)
    order = ORDERS[filters.get("sort", "priority")]
    mapping = {
        "ops": {"id": "编号", "last_data_date": "数据日", "last_checked_rows": "扫描行", "last_violation_rows": "异常行",
                "latest_dt": "预警日期", "detail": "预警依据"},
        "architect": {"rules": "检核规则", "metrics": "直接产出指标"},
        "auditor": {"target_date": "对账日", "unit": "单位", "metric_adj": "指标值", "fin_val": "总账值", "diff": "差额",
                    "diff_pct": "差异率", "metric_code": "指标编码"},
        "analyst": {"before": "期初存款（元）", "after": "期末存款（元）", "delta": "存款变动（元）"},
    }[role]
    def line(values):
        buf = io.StringIO()
        csv.writer(buf).writerow("'" + s if isinstance(s, str) and s.lstrip().startswith(("=", "+", "-", "@"))
                                 else s for s in values)
        return buf.getvalue()

    yield "\ufeff" + line(["批次", "名称", "对象", "类别", "范围", "优先级", "核阅状态", *mapping.values()])
    with agent_hub._agent_conn() as conn:
        _header(conn, batch, role)
        for row in conn.execute("SELECT i.*,COALESCE(m.mark,'pending') mark" + where + " ORDER BY " + order, params):
            detail = json.loads(row["detail"])
            if role == "architect":
                detail["rules"] = "、".join(detail["rules"])
                detail["metrics"] = "、".join(f"{k} {v}" for k, v in detail["metrics"].items())
            yield line([batch, row["title"], row["subtitle"], row["category"], row["area"], row["priority"],
                        MARKS[row["mark"]], *(detail.get(key) for key in mapping)])
