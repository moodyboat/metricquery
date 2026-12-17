import hashlib
import hmac
import json

import pytest
from fastapi import HTTPException

from metricquery import agent_api, harness_runtime, yuanqi


def test_module_scoping(monkeypatch):
    for mode, actions in (("", set()), ("observe", {"inspect"}), ("operate", {"inspect", *yuanqi.CHANGES})):
        monkeypatch.setenv("MQ_YUANQI_MODE", mode)
        for space in ("warehouse", "business"):
            exposed = {i["name"][7:] for i in harness_runtime.tools_for(space) if i["name"].startswith("yuanqi_")}
            assert exposed == (actions if space == "warehouse" else set())
    with pytest.raises(HTTPException) as err:
        agent_api.yuanqi_status("business")
    assert err.value.status_code == 404


@pytest.fixture
def signing(tmp_path, monkeypatch):
    file = tmp_path / "test.key"
    key = bytes(range(32))
    file.write_bytes(key)
    file.chmod(0o600)
    monkeypatch.setenv("MQ_YUANQI_MODE", "operate")
    monkeypatch.setenv("MQ_YUANQI_KEY_FILE", str(file))
    return key


@pytest.mark.parametrize("case", ["valid", "wrong_nonce", "wrong_dataset", "wrong_action", "missing_audit", "tampered"])
def test_receipt_binding(case, signing, monkeypatch):
    def respond(raw, mac):
        assert hmac.compare_digest(mac, hmac.new(signing, raw, hashlib.sha256).hexdigest())
        command = json.loads(raw)
        assert command["dataset"] == "loan" and command["action"] == "submit"
        response = {"action": "inspect" if case == "wrong_action" else "submit",
                    "dataset": "deposit" if case == "wrong_dataset" else "loan"}
        if case != "missing_audit":
            response["audit_id"] = 5
        payload = json.dumps({"ok": True, "result": response}).encode()
        nonce = "bogus" if case == "wrong_nonce" else command["nonce"]
        proof = hmac.new(signing, nonce.encode() + payload, hashlib.sha256).hexdigest()
        return payload + (b" " if case == "tampered" else b""), proof

    monkeypatch.setattr(yuanqi, "_send", respond)
    receipt = yuanqi.trace("yuanqi_submit", {"dataset": "loan"})
    assert receipt["ok"] is (case == "valid")
    if case == "valid":
        assert receipt["result"]["audit_id"] == 5
    else:
        assert "result" not in receipt


def test_block_unscoped_commands(signing, monkeypatch):
    monkeypatch.setattr(yuanqi, "_send", lambda *_: pytest.fail("unexpected connection"))
    assert not yuanqi.trace("yuanqi_submit", {"dataset": "loan", "sql": "SELECT 1"})["ok"]
    assert not yuanqi.trace("yuanqi_repair", {"dataset": "unknown"})["ok"]
    monkeypatch.setenv("MQ_YUANQI_MODE", "observe")
    assert not yuanqi.trace("yuanqi_submit", {"dataset": "loan"})["ok"]
