import asyncio
import json

import pytest
from starlette.requests import Request

from metricquery import agent_watch as watch, portal_access, yuanqi


@pytest.mark.parametrize(
    "space,other,page", [("business", "warehouse", "ops.html"), ("warehouse", "business", "cockpit.html")]
)
def test_role_isolation(space, other, page):
    def check(path, qs="", data=None):
        async def receive():
            return {"type": "http.request", "body": json.dumps(data).encode()}

        req = Request(
            {
                "type": "http",
                "path": path,
                "query_string": qs.encode(),
                "method": "POST" if data else "GET",
                "headers": [],
            },
            receive,
        )
        return asyncio.run(portal_access.check(req, space))

    assert check("/web/" + page).status_code == 403
    assert check("/web/portal.html").headers["location"].endswith("space=" + space)
    assert check("/api/agent/watch", "space=" + space) is None
    assert check("/api/agent/watch", "space=" + other).status_code == 403
    assert check("/api/agent/chat", data={"page_context": {"space": other}}).status_code == 403
    assert check("/api/agent/chat", data={"page_context": {"space": space}}) is None
    if space == "business":
        for path in ("execute", "services/loan/mq_daily"):
            assert check("/api/agent/yuanqi/" + path).status_code == 403


def test_difference_and_missing_are_not_interchangeable():
    case = dict(
        target_date="2026-12-16",
        name="余额",
        fin_expr_label="100301",
        unit="元",
        metric_adj=96,
        fin_val=100,
        diff_pct=-0.04,
        series=[["2026-12-15", 101, 101]],
    )
    note = watch.audit_note(case)
    assert all(s in note for s in ("100301", "低于总账 4.00", "-4.00%", "上一个可比日", "原因待核实"))
    assert "无法计算" in watch.audit_note(dict(case, fin_val=None))
    assert "高于总账" in watch.audit_note(dict(case, fin_val=0, diff_pct=None))


def test_monitor_journal_scope_dedup_and_freshness(monkeypatch, tmp_path):
    monkeypatch.setenv("MQ_AGENT_DB", str(tmp_path / "checks.db"))
    for _ in range(2):
        watch.record("loan", dict(issues=["任务异常"]))
    assert len(watch.read("warehouse")["events"]) == 1
    watch.record("loan", dict(issues=[]))
    assert watch.read("warehouse")["events"][0]["status"] == "resolved"
    assert not watch.read("business")["checks"]
    monkeypatch.setattr(watch.time, "time", lambda: 4102444800)
    assert watch.read("warehouse")["checks"]["loan"]["stale"]


@pytest.mark.parametrize(
    "drift,state,repair",
    [("origin", 7, True), ("sql_changed", 7, False), ("task_changed", 7, False), ("worker_group", 1, False)],
)
def test_monitor_stops_at_conflicts(monkeypatch, drift, state, repair):
    actions = []

    def execute(action, dataset):
        actions.append(action)
        if action == "repair":
            return {"repaired": [drift], "audit_id": 43}
        return dict(
            instance={"id": 1, "state": state},
            pending={},
            native_ports=dict(master=True, worker=True, api=True),
            dsmp={"version": 1},
            issues=[drift] if len(actions) == 1 else [],
            quality=dict(source_rows=2, missing=0, bad_rows=0, bad_days=0),
            last_run={},
        )

    monkeypatch.setattr(yuanqi, "invoke", execute)
    result = watch.pipeline("loan")
    assert bool(result["fixed"]) == repair
    assert actions == (["inspect", "repair", "inspect"] if repair else ["inspect"])
