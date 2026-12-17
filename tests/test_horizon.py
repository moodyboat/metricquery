"""Contracts for the two independent product views."""

import pytest

from metricquery import agent_hub, kb, query


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("MQ_AGENT_DB", str(tmp_path / "answers.db"))
    monkeypatch.setenv("MQ_KBASE_DIR", str(tmp_path / "notes"))


def test_metric_selection_retains_dates_currency_and_identifiers(isolated, monkeypatch):
    calls = []
    rows = [{"metric_code": k, "metric_name": "指标" + k, "metric_unit": "元",
             "max_dt": "2026-12-15", "valid_dim": "CURR_CD"} for k in ("A", "B")]
    monkeypatch.setattr(query, "catalog", lambda: rows)

    def read(p):
        calls.append(p)
        return {"keys": ["2026-12-09", "2026-12-15"], "series": {p.metric_codes[0]: [120, 110]}}

    monkeypatch.setattr(query, "run_query", read)
    result = agent_hub.chat("比较选择的指标", page_context={"space": "business", "selection": ["A", "B"], "days": 7})
    assert len(calls) == 2 and all(p.filters == {"CURR_CD": "CNY"} and p.start_dt == "2026-12-09" for p in calls)
    assert [r["result"]["metric"]["code"] for r in result["tools"]] == ["A", "B"]
    assert len(agent_hub.list_sessions(space="business")) == 1
    assert not agent_hub.list_sessions(space="warehouse")

    def offline(p):
        assert p.filters == {"CURR_CD": "CNY"}
        raise ValueError("查询失败")

    monkeypatch.setattr(query, "run_query", offline)
    assert not agent_hub.invoke_tool("data_metric_query", {"metric_code": "A"})["ok"]


def test_governance_reads_both_directions_per_table(isolated, monkeypatch):
    def trace(node, direction, depth, max_nodes):
        assert depth == 1
        data = ({"src": "a", "tgt": node} if direction == "up" else {"src": node, "tgt": "b"})
        return {"focus_id": node, "focus": {}, "edges": [data, data], "truncated": direction == "up"}

    monkeypatch.setattr(agent_hub.governance, "trace_lineage", trace)
    result = agent_hub.chat("追踪依赖", page_context={"space": "warehouse", "selection": ["t1", "t2"]})
    assert [t["result"]["focus_id"] for t in result["tools"]] == ["t1", "t2"]
    for t in result["tools"]:
        assert t["result"]["downstream"] == ["b"]
        assert t["result"]["upstream"] == ["a"]
        assert t["result"]["truncated"]
    assert not agent_hub.list_sessions(space="business")


def test_documents_separated_before_result_limit(isolated):
    for space in ("business", "warehouse"):
        target = kb.target_folder(space, None)
        kb.save_uploaded_file(target, space + ".txt", b"workspace-test-2026")
    for space in ("business", "warehouse"):
        items = kb.list_items(search="workspace-test-2026", space=space)
        assert [i["name"] for i in items["files"]] == [space + ".txt"]
        assert [i["name"] for i in kb.search_documents("workspace-test-2026", 1, space)] == [space + ".txt"]
    with pytest.raises(ValueError):
        kb.target_folder("warehouse", kb.target_folder("business", None))
