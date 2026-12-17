"""Use an offline protocol fixture for repeatable tests, never a developer's key."""
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from metricquery import agent_hub, app_config, harness_runtime as runtime


@pytest.fixture
def configured(monkeypatch, tmp_path):
    monkeypatch.setenv("MQ_AGENT_DB", str(tmp_path / "agent.db"))
    cfg = {"model": "deepseek-flash", "api_key": "offline-test", "base_url": "http://127.0.0.1"}
    monkeypatch.setattr(app_config, "ai_llm_config", lambda *, agent=False: cfg if agent else {})
    return cfg


@pytest.mark.parametrize("space,mode", [("warehouse", "alerts"), ("business", "reconcile")])
def test_model_tool_scope_history_and_errors(configured, monkeypatch, space, mode):
    calls = []
    requests = []

    def dispatch(request, execute, redact):
        requests.append(json.loads(request["prompt"]))
        allowed = {t["name"]: t["parameters"] for t in request["tools"]}
        assert ("data_metric_query" in allowed) == (space == "business")
        assert ("dev_ontology_assets" in allowed) == (space == "warehouse")
        for name, args in [("bash", {}), ("read_image", {}), ("ops_quality_reconcile", {"mode": "both"})]:
            with pytest.raises(ValueError):
                runtime._call(allowed, {"name": name, "args": args}, execute)
        runtime._call(allowed, {"name": "ops_quality_reconcile", "args": {}}, execute)
        return "已检查"

    def invoke(name, args):
        calls.append((name, args))
        return {"tool": name, "ok": True, "result": {}}

    monkeypatch.setattr(runtime, "_run", dispatch)
    monkeypatch.setattr(agent_hub, "invoke_tool", invoke)
    context = {"space": space}
    answer = agent_hub.chat("第一次", page_context=context)
    sid = answer["session_id"]
    agent_hub.chat("重新检查", session_id=sid, page_context=context)
    assert calls == [("ops_quality_reconcile", {"mode": mode})] * 2
    assert requests[1]["历史对话"] == [{"role": "user", "content": "第一次"}, {"role": "assistant", "content": "已检查"}]
    assert agent_hub.get_session_messages(sid)[-1]["mode"] == "deepseek_harness"
    with pytest.raises(ValueError):
        agent_hub.chat("继续", session_id=sid, page_context={"space": "business" if space == "warehouse" else "warehouse"})


def test_missing_dsh_does_not_report_success(configured, monkeypatch):
    monkeypatch.setattr(runtime.worker, "ready", lambda: False)
    assert agent_hub.get_overview()["engine_mode"] == "harness_unavailable"
    with pytest.raises(RuntimeError, match="DeepSeek Harness"):
        agent_hub.chat("存款余额", page_context={"space": "business"})
    assert agent_hub.list_sessions() == []


@pytest.mark.skipif(not runtime.worker.ready(), reason="需要本地安装 DeepSeek Harness")
def test_real_sdk_emits_only_allowed_tools_and_returns_tool_result(configured, monkeypatch):
    received = []

    class Endpoint(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            received.append(payload)
            done = len(received) > 1
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()

            def send(kind, **kw):
                obj = json.dumps(dict(type=kind, **kw))
                self.wfile.write(f"event: {kind}\ndata: {obj}\n\n".encode())

            send("message_start", message=dict(id="test", type="message", role="assistant", content=[],
                 model="deepseek-flash", stop_reason=None, stop_sequence=None,
                 usage=dict(input_tokens=10, output_tokens=0)))
            block = dict(type="text", text="") if done else dict(type="tool_use", id="call_001", name="data_metric_query", input={})
            delta = dict(type="text_delta", text="ok") if done else dict(
                type="input_json_delta", partial_json=json.dumps({"metric_code": "TEST", "days": 7}))
            send("content_block_start", index=0, content_block=block)
            send("content_block_delta", index=0, delta=delta)
            send("content_block_stop", index=0)
            send("message_delta", delta=dict(stop_reason="end_turn" if done else "tool_use", stop_sequence=None),
                 usage=dict(output_tokens=8))
            send("message_stop")

    def invoke(name, args):
        assert args == {"metric_code": "TEST", "days": 7}
        return {"ok": True, "tool": name, "result": {"value": 1234567}}

    monkeypatch.setattr(agent_hub, "invoke_tool", invoke)
    with HTTPServer(("127.0.0.1", 0), Endpoint) as server:
        configured["base_url"] = f"http://127.0.0.1:{server.server_port}"
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            result = agent_hub.chat("TEST", page_context={"space": "business"})
        finally:
            server.shutdown()
    assert len(received) == 2
    assert {t["name"] for t in received[0]["tools"]} == {t["name"] for t in runtime.tools_for("business")}
    assert "1234567" in json.dumps(received[1]["messages"])
    assert result["answer"] == "ok" and result["tools"][0]["result"]["value"] == 1234567
