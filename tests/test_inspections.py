"""巡检的持久化、上下游交接、金额口径和工作入口。"""
from concurrent.futures import ThreadPoolExecutor

import pytest

from metricquery import agent_hub, agent_inspections as inspections, navigation, query, studio_hub


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("MQ_AGENT_DB", str(tmp_path / "runs.db"))
    monkeypatch.setenv("MQ_ALERT_SCHEDULE", "off")
    return inspections


def test_pages_are_synchronized():
    items = [page for _, _, page in navigation.pages()]
    assert {p.href for p in items} == {f.name for f in navigation.WEB.glob("*.html")}
    for page in items:
        html = (navigation.WEB / page.href).read_text(encoding="utf-8")
        assert navigation.sync_page(html, page) == html
        assert navigation.navigation_html(page).count('aria-current="page"') == 1


def test_inspection_api_reservation_history_and_expiry(store, monkeypatch, portal_client):
    def result(_):
        return {"summary": "完成"}

    monkeypatch.setattr(store, "CHECKS", [(role, task, result) for role, task, _ in store.CHECKS])
    path = "/api/agent/inspections"
    assert portal_client.get(path).json()["data"]["current"] is None
    with ThreadPoolExecutor(max_workers=3) as pool:
        ids = list(pool.map(store.reserve, ["manual", "startup", "schedule"]))
    assert ids.count(None) == 2
    assert portal_client.post(path).status_code == 409
    with agent_hub._agent_conn() as conn:
        conn.execute("UPDATE agent_inspections SET updated_at='2020-01-01T00:00:00+08:00'")
    oldest = portal_client.get(path).json()["data"]["current"]
    assert oldest["status"] == "interrupted"
    assert all(s["status"] == "interrupted" for s in oldest["steps"])
    accepted = portal_client.post(path)
    assert accepted.status_code == 202
    data = portal_client.get(path).json()["data"]
    assert data["current"]["id"] == accepted.json()["data"]["id"]
    assert data["current"]["trigger"] == "manual"
    assert data["current"]["status"] == "complete"
    assert len(data["history"]) == 2
    assert portal_client.get(path + '?batch_id=1').json()["data"]["current"] == oldest
    assert portal_client.get(path + '?batch_id=99').status_code == 404


def test_failure_is_visible_and_downstream_does_not_invent_evidence(store, monkeypatch):
    def fail(_):
        raise ValueError("connection details")

    monkeypatch.setattr(store, "CHECKS", [
        ("analyst", "比较", fail), ("auditor", "复核", lambda _: {"summary": "已复核"}),
        ("ops", "筛查", fail), store.CHECKS[-1],
    ])
    store.automatic("schedule")
    run = store.overview()["current"]
    assert run["status"] == "partial"
    assert [s["status"] for s in run["steps"]] == ["failed", "complete", "failed", "blocked"]
    assert "connection details" not in str(run)
    assert store._architect({"tables": []})["status"] == "skipped"


def test_failed_rules_are_grouped_by_source_and_metrics_deduplicated(store, monkeypatch):
    monkeypatch.setattr(store.monitor, "get_alerts", lambda **kw: {"summary": {"total": 0}, "ref_date": "2026-12-15"})
    monkeypatch.setattr(store.quality_rules, "summary", lambda: {
        "by_status": {"fail": 3}, "active_rules": 5, "last_run": {"finished_at": "2026-12-15"}})
    monkeypatch.setattr(store.quality_rules, "list_rules", lambda **kw: {
        "items": [{"id": f"r{i}", "schema_name": "dwd", "table_name": t, "name": f"规则 {i}"} for i, t in enumerate(["a", "a", "b"])]})

    # 与完整血缘图共享相同的直接产出规则，不为每一张表执行图遍历。
    nodes = {t: {"id": t, "name": t, "cn": t, "node_type": "table"} for t in ("dwd.a", "dwd.b")}
    nodes.update({"metric.DEP": {"id": "metric.DEP", "name": "DEP", "cn": "存款", "node_type": "metric"},
                  "metric.UP": {"id": "metric.UP", "name": "UP", "cn": "上游", "node_type": "metric"}})
    monkeypatch.setattr(store.governance, "_get_lineage_index", lambda: {
        "nodes": nodes, "in_edges": {"dwd.a": [{"src": "metric.UP"}]},
        "out_edges": {"dwd.a": [{"tgt": "metric.DEP"}], "dwd.b": [{"tgt": "metric.DEP"}]}})
    context = {}
    assert store._ops(context)["tables"] == ["dwd.a", "dwd.b"]
    result = store._architect(context)
    assert result["metrics"] == ["DEP"]
    assert result["sources"][0]["rules"] == ["规则 0", "规则 1"]
    assert result["attention"]


def test_cny_balance_uses_calendar_date_and_no_default_increase(monkeypatch):
    a, b = query.BALANCE_CODES
    monkeypatch.setattr(query, "catalog", lambda: [
        {"metric_code": code, "metric_name": code, "max_dt": end}
        for code, end in [(a, "2026-12-16"), (b, "2026-12-15")]])

    def run(params):
        assert params.filters == {"CURR_CD": "CNY"}
        assert params.start_dt == "2026-12-08" and params.end_dt == "2026-12-15"
        return {"keys": [params.start_dt, "2026-12-09", params.end_dt], "series": {a: [20, 21, 22], b: [None, 3, 4]}}

    monkeypatch.setattr(query, "run_query", run)
    result = inspections._analyst({})
    assert "+10.00%" in result["summary"] and "缺少可比基数" in result["summary"]
    assert result["attention"] and "CURR_CD=CNY" in result["links"][0]["href"]


def test_todos_preserve_rule_date_and_individual_review_targets():
    data = studio_hub._portal_todos({
        "reconcile_mismatches": [{"id": "r1", "name": "核对", "status": "missing_metric", "diff": 10, "severity": "P0"}],
        "reconcile_date": "2026-12-15",
        "pending_tasks": [{"id": i, "count": i, "title": str(i)} for i in (1, 2)],
        "qr_summary": {"fail": 3, "error": 1},
    })
    assert len(set(row["href"] for row in data)) == len(data) == 5
    assert data[0]["href"] == "reconcile.html?rule=r1&date=2026-12-15"
    assert data[0]["detail"] == "缺少指标数据"
    assert data[-1]["href"] == "rules.html?status=error"



def test_workspace_reservations_and_projections(store, monkeypatch, portal_client):
    calls = []
    def check(key):
        def invoke(context):
            calls.append(key)
            return {"summary": key}
        return invoke

    monkeypatch.setattr(store, "CHECKS", [(key, task, check(key)) for key, task, _ in store.CHECKS])
    store.automatic("schedule")
    path = "/api/agent/inspections"
    def current(space, extra=""):
        return portal_client.get(path + "?space=" + space + extra).json()["data"]["current"]
    for space, team in store.TEAMS.items():
        assert [s["role"] for s in current(space)["steps"]] == list(team)
    calls.clear()
    tech = store.reserve("manual", "warehouse")
    assert store.reserve("manual", "warehouse") is None
    assert portal_client.post(path + "?space=business").status_code == 202
    assert calls == ["analyst", "auditor"]
    assert current("warehouse")["id"] == tech
    store.execute(tech)
    assert calls == ["analyst", "auditor", "ops", "architect"]
    assert current("warehouse")["status"] == "complete"
    assert current("business")["id"] != tech
    assert portal_client.get(f"{path}?space=business&batch_id={tech}").status_code == 404
    assert portal_client.post(path + "?space=invalid").status_code == 422


def test_scoped_search_and_sessions(store, portal_client):
    def paths(space):
        groups = portal_client.get("/api/agent/search?space=" + space).json()["data"]["groups"]
        return {i["href"] for group in groups for i in group["items"]}

    business, warehouse = paths("business"), paths("warehouse")
    assert {"cockpit.html", "reconcile.html", "portal.html#desk"} <= business
    assert {"ops.html", "lineage.html", "rules.html", "metrics.html?space=warehouse"} <= warehouse
    assert not business.intersection(warehouse)
    assert portal_client.get("/warehouse", follow_redirects=False).headers["location"] == "web/portal.html?space=warehouse"
    with agent_hub._agent_conn() as conn:
        for key in ("analyst", "architect"):
            conn.execute("INSERT INTO agent_sessions VALUES (?,?,?,?)", (key, key, "a", "a"))
            conn.execute("INSERT INTO agent_messages(id,session_id,role,content,meta_json,created_at) "
                         "VALUES (?,?,'assistant','',json_object('persona', json_object('id',?)),'a')",
                         (key, key, key))
    assert [s["id"] for s in agent_hub.list_sessions(space="warehouse")] == ["architect"]
    assert agent_hub.clear_sessions("business") == 1
    assert [s["id"] for s in agent_hub.list_sessions()] == ["architect"]


def test_audit_stores_paired_values_and_missing_days(store, monkeypatch):
    series = [["2026-12-13", None, None, None, None, "OK"], ["2026-12-14", 9, 10, -1, -.1, "P0"],
              ["2026-12-15", 11, 11, 0, 0, "OK"]]
    monkeypatch.setattr(store.reconcile, "get_reconciliation", lambda **kw: {
        "target_date": "2026-12-14", "summary": {"total_rules": 1, "matched": 0, "comparable": 1},
        "items": [{"id": "r", "name": "核验", "severity": "P0", "diagnostic": {"detail": "差异"},
                   "series": series, "diff": -1}]})
    item = store._auditor({})["observations"]["cases"][0]
    assert item["series"] == series[:2]
    assert item["diff"] == -1



def test_contribution_requires_consistent_start_and_end(monkeypatch):
    code = query.BALANCE_CODES[0]
    before, after = "2026-12-08", "2026-12-15"
    total = {"start": before, "end": after, "keys": [before, after], "series": {code: [100, 140]}}
    rows = {"key_parts": [[before, "a"], [before, "b"], [after, "b"], [after, "a"]],
            "series": {code: [10, 90, 100, 40]}}

    def grouped(params):
        assert params.group == "data_dt,ORG_ID" and params.filters == {"CURR_CD": "CNY"}
        return rows

    monkeypatch.setattr(query, "run_query", grouped)
    assert [o["delta"] for o in inspections._deposit_changes(total)] == [30, 10]
    rows["series"][code][-1] = 39
    with pytest.raises(ValueError, match="汇总余额"):
        inspections._deposit_changes(total)
    rows["key_parts"][-1][1] = "c"
    with pytest.raises(ValueError, match="机构范围"):
        inspections._deposit_changes(total)
    rows["truncated"] = True
    with pytest.raises(ValueError, match="截断"):
        inspections._deposit_changes(total)


def test_automatic_teams_are_independent(store, monkeypatch):
    monkeypatch.setattr(store, "CHECKS", [(key, task, lambda _: {}) for key, task, _ in store.CHECKS])
    current = store.reserve("manual", "business")
    store.run_teams("schedule")
    assert store.overview(space="business")["current"]["id"] == current
    assert store.overview(space="warehouse")["current"]["status"] == "complete"



@pytest.mark.parametrize("space", ["business", "warehouse"])
def test_chat_uses_only_workspace_results_and_actions(store, monkeypatch, space):
    def tool(name, args):
        assert name == "ops_quality_reconcile"
        assert args["mode"] == ("reconcile" if space == "business" else "alerts")
        return {"ok": True, "result": {
            "reconcile_summary": {"matched": 0, "mismatch_total": 0, "p0": 0, "p1": 0},
            "reconcile_mismatches": [], "alerts_summary": {"total": 3}}}

    monkeypatch.setattr(agent_hub, "invoke_tool", tool)
    monkeypatch.setattr(store.quality_rules, "summary", lambda: {
        "by_status": {"fail": 3, "pass": 24}, "active_rules": 27})
    reply = agent_hub.chat("核对业财差异" if space == "business" else "检核规则", page_context={"space": space})
    assert "PZ-202612" not in reply["answer"]
    actions = [item.get("action") for item in reply["actions"]]
    if space == "business":
        assert "无可比项" in str(reply["visuals"])
        assert "run_dq_rules" not in actions and "refresh_reconcile" in actions
    else:
        assert "启用 27 条" in reply["answer"]
        assert "run_dq_rules" in actions and "refresh_reconcile" not in actions


def test_review_high_volume_pagination_marks_and_actor_isolation(store, monkeypatch, portal_client):
    """验证移除前 100 条规则与前 10 张表截断后，全量落库、分页、筛选、核阅及用户/批次隔离。"""
    tables = [f"tbl_{i:02d}" for i in range(1, 15)]  # 14 张问题表 (>10)
    all_rules = [
        {"id": f"QR-{i:03d}", "schema_name": "dwd", "table_name": tables[(i - 1) % len(tables)],
         "column_name": f"COL_{i:03d}", "name": f"规则_{i:03d}", "rule_type_label": "非空",
         "severity": "P0" if i <= 25 else "P1", "layer": "dwd",
         "last_checked_rows": 1000, "last_violation_rows": 200 - i}
        for i in range(1, 126)  # 125 条未通过规则 (>100)
    ]

    def paged_rules(status="fail", page=1, page_size=200, **_kw):
        assert status == "fail"
        start = (page - 1) * page_size
        return {"total": len(all_rules), "items": all_rules[start:start + page_size]}

    monkeypatch.setattr(store.monitor, "get_alerts", lambda **kw: {"summary": {"total": 0}, "alerts": [], "ref_date": "2026-12-15"})
    monkeypatch.setattr(store.quality_rules, "summary", lambda: {
        "by_status": {"fail": len(all_rules), "error": 0, "pass": 10}, "active_rules": 135,
        "last_run": {"finished_at": "2026-12-17 10:00:00"}})
    monkeypatch.setattr(store.quality_rules, "list_rules", paged_rules)

    # 12 张表有血缘映射，2 张表（tbl_13 / tbl_14）缺失映射
    nodes = {f"dwd.{t}": {"id": f"dwd.{t}", "name": t, "cn": f"中文表_{t}", "node_type": "table"} for t in tables[:12]}
    out_edges = {}
    for idx, t in enumerate(tables[:12], 1):
        m_id = f"metric.M_{idx:02d}"
        nodes[m_id] = {"id": m_id, "name": f"M_{idx:02d}", "cn": f"指标_{idx:02d}", "node_type": "metric"}
        out_edges[f"dwd.{t}"] = [{"tgt": m_id}]
    monkeypatch.setattr(store.governance, "_get_lineage_index", lambda: {
        "nodes": nodes, "in_edges": {}, "out_edges": out_edges})

    batch1 = store.reserve("manual", "warehouse")
    store.execute(batch1)

    # 摘要截断，但数据库全量保留 125 条规则与 14 张表
    ov = store.overview(batch1, "warehouse")["current"]
    step_ops = next(s for s in ov["steps"] if s["role"] == "ops")
    step_arch = next(s for s in ov["steps"] if s["role"] == "architect")
    assert step_ops["item_count"] == 125 and len(step_ops["observations"]["findings"]) == 24
    assert step_arch["item_count"] == 14 and step_arch["unmapped"] == 2 and len(step_arch["sources"]) == 4

    # 翻到第 6 页查第 101-120 条规则，并检索第 118 条规则
    p6 = portal_client.get(f"/api/agent/inspections/{batch1}/items?space=warehouse&role=ops&page=6&size=20").json()["data"]
    assert p6["total"] == 125 and p6["page"] == 6 and p6["pages"] == 7 and len(p6["rows"]) == 20
    hit = portal_client.get(f"/api/agent/inspections/{batch1}/items?space=warehouse&role=ops&q=QR-118").json()["data"]
    assert hit["total"] == 1 and hit["rows"][0]["item"] == "fail:QR-118"
    assert hit["detail"]["downstream"]["title"] == "中文表_tbl_06"

    # 架构师查第 10 张之后的表及缺少映射优先级排序（P1 排在无 priority 的表前面）
    arch_prio = portal_client.get(
        f"/api/agent/inspections/{batch1}/items?space=warehouse&role=architect&sort=priority&size=20"
    ).json()["data"]
    assert arch_prio["total"] == 14
    assert [r["item"] for r in arch_prio["rows"][:2]] == ["dwd.tbl_13", "dwd.tbl_14"]
    assert all(r["category"] == "缺少映射" for r in arch_prio["rows"][:2])

    # 核阅标记、撤销、整组原子性校验与多用户隔离
    actor = {"name": "alice"}
    monkeypatch.setattr("metricquery.bdap_identity.operator", lambda: actor["name"])
    r_bad = portal_client.post(
        f"/api/agent/inspections/{batch1}/marks?space=warehouse&role=ops",
        json={"items": ["fail:QR-001", "fail:DOES-NOT-EXIST"], "mark": "read"},
    )
    assert r_bad.status_code == 404
    r_ok = portal_client.post(
        f"/api/agent/inspections/{batch1}/marks?space=warehouse&role=ops",
        json={"items": ["fail:QR-001", "fail:QR-118"], "mark": "read"},
    )
    assert r_ok.status_code == 200 and r_ok.json()["data"]["updated"] == 2
    alice_counts = portal_client.get(f"/api/agent/inspections/{batch1}/items?space=warehouse&role=ops").json()["data"]["counts"]
    assert alice_counts == {"pending": 123, "watch": 0, "read": 2}

    actor["name"] = "bob"
    bob_counts = portal_client.get(f"/api/agent/inspections/{batch1}/items?space=warehouse&role=ops").json()["data"]["counts"]
    assert bob_counts == {"pending": 125, "watch": 0, "read": 0}

    # 相同问题在新批次重新核对，不沿用旧批已阅
    actor["name"] = "alice"
    batch2 = store.reserve("manual", "warehouse")
    store.execute(batch2)
    b2_counts = portal_client.get(f"/api/agent/inspections/{batch2}/items?space=warehouse&role=ops").json()["data"]["counts"]
    assert b2_counts == {"pending": 125, "watch": 0, "read": 0}


def test_review_cross_space_legacy_and_csv_export(store, portal_client):
    """验证跨岗位拒绝、旧批次兼容、CSV 防公式注入与无效批次导出返回 404。"""
    import json
    from metricquery import inspection_review

    with agent_hub._agent_conn() as conn:
        # 批次 1：legacy（无 item_count）
        conn.execute(
            "INSERT INTO agent_inspections(id,trigger,started_at,updated_at,status,steps) VALUES(1,'manual','2026-12-16T09:00:00+08:00','2026-12-16T09:00:00+08:00','complete',?)",
            (json.dumps([{"role": "auditor", "name": "业财审计官", "task": "核验", "status": "attention"}], ensure_ascii=False),),
        )
        # 批次 2：含潜在 CSV 公式前缀的标题
        step = {"role": "auditor", "name": "业财审计官", "task": "核验", "status": "attention",
                "observations": {"date": "2026-12-15", "cases": [
                    {"id": "R1", "name": "=SUM(A1:A2)", "severity": "P0", "status": "mismatch",
                     "diff_pct": -0.05, "diff": -100, "metric_adj": 900, "fin_val": 1000, "unit": "元",
                     "metric_code": "M1", "metric_dim_desc": "CNY", "fin_expr_label": "1001", "target_date": "2026-12-15"}
                ]}}
        items = inspection_review.prepare("auditor", step)
        conn.execute(
            "INSERT INTO agent_inspections(id,trigger,started_at,updated_at,status,steps) VALUES(2,'manual','2026-12-17T09:00:00+08:00','2026-12-17T09:00:00+08:00','complete',?)",
            (json.dumps([step], ensure_ascii=False),),
        )
        inspection_review.store(conn, 2, items)

    # 跨岗位访问拦截
    assert portal_client.get("/api/agent/inspections/2/items?space=warehouse&role=auditor").status_code == 404
    assert portal_client.post("/api/agent/inspections/2/marks?space=warehouse&role=auditor", json={"items": ["R1"], "mark": "read"}).status_code == 404

    # legacy 批次标识
    legacy = portal_client.get("/api/agent/inspections/1/items?space=business&role=auditor").json()["data"]
    assert legacy["legacy"] is True and legacy["rows"] == []

    # CSV 导出防公式注入 + 无效批次返回 404
    csv_resp = portal_client.get("/api/agent/inspections/2/items?space=business&role=auditor&export=1")
    assert csv_resp.status_code == 200
    assert "'=SUM(A1:A2)" in csv_resp.text
    assert portal_client.get("/api/agent/inspections/999/items?space=business&role=auditor&export=1").status_code == 404
