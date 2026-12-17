import hashlib
import hmac
import json

import pytest
from fastapi import HTTPException

from metricquery import agent_api, harness_runtime, yuanqi


def test_module_scoping(monkeypatch):
    for mode, actions in (
        ("", set()),
        ("observe", set(yuanqi.READS)),
        ("operate", {*yuanqi.READS, *yuanqi.CHANGES}),
    ):
        monkeypatch.setenv("MQ_YUANQI_MODE", mode)
        for space in ("warehouse", "business"):
            exposed = {
                i["name"][7:] for i in harness_runtime.tools_for(space) if i["name"].startswith("yuanqi_")
            }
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
    monkeypatch.setattr(yuanqi, "_current_rows", lambda dataset: [["2026-12-16", "org", "12.0000"]])
    return key


@pytest.mark.parametrize(
    "case", ["valid", "wrong_nonce", "wrong_dataset", "wrong_action", "missing_audit", "tampered"]
)
def test_receipt_binding(case, signing, monkeypatch):
    def respond(raw, mac):
        assert hmac.compare_digest(mac, hmac.new(signing, raw, hashlib.sha256).hexdigest())
        command = json.loads(raw)
        assert command["dataset"] == "loan" and command["action"] == "submit"
        response = {
            "action": "inspect" if case == "wrong_action" else "submit",
            "dataset": "deposit" if case == "wrong_dataset" else "loan",
        }
        if case != "missing_audit":
            response["audit_id"] = 5
        payload = json.dumps({"ok": True, "result": response}).encode()
        nonce = "bogus" if case == "wrong_nonce" else command["nonce"]
        proof = hmac.new(signing, nonce.encode() + payload, hashlib.sha256).hexdigest()
        return payload + (b" " if case == "tampered" else b""), proof

    monkeypatch.setattr(yuanqi, "_send", respond)
    monkeypatch.setattr(yuanqi, "perform", yuanqi.invoke)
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


@pytest.mark.parametrize(
    "field,value",
    [
        ("batch_ref", "different"),
        ("instance_id", 4),
        ("source_rows", 2),
        ("flow_version", 1),
        ("engine", "SQL"),
    ],
)
def test_must_match_this_native_run(field, value):
    receipt = dict(batch_ref="job", dataset="loan", ddp={"version": 2}, source_rows=3, instance={"id": 4})
    run = dict(batch_ref="job", instance_id=5, engine="DSMP", days=1, source_rows=3, flow_version=2)
    snapshot = dict(dataset="loan", instance=dict(id=5, state=7), last_run=run)
    assert yuanqi.completed(receipt, snapshot)
    run[field] = value
    assert not yuanqi.completed(receipt, snapshot)


@pytest.mark.parametrize(
    "bad",
    [
        {"api_id": "other"},
        {"fields": "a,b"},
        {"biz_date": "2026-02-31"},
        {"sql": "select 1"},
        {"actor": "other"},
        {"endpoint": "foo"},
    ],
)
def test_service_grants_reject_untrusted_parameters(bad, signing, monkeypatch):
    params = dict(dataset="loan", fields="summary", api_id="mq_balance")
    monkeypatch.setattr(yuanqi, "_send", lambda *_: pytest.fail("unexpected connection"))
    assert not yuanqi.trace("yuanqi_build_api", {**params, **bad})["ok"]
    assert not yuanqi.trace("yuanqi_call_api", params)["ok"]


def test_current_source_error_blocks_submit(monkeypatch):
    from metricquery import db

    monkeypatch.setenv("MQ_YUANQI_MODE", "operate")
    monkeypatch.setattr(db, "current_backend", lambda: "unavailable")
    monkeypatch.setattr(yuanqi, "_send", lambda *_: pytest.fail("unexpected connection"))
    with pytest.raises(RuntimeError, match="指标库"):
        yuanqi.invoke("submit", "loan")


def test_pg_commands_and_role_scopes(signing, monkeypatch):
    bad = lambda *_: pytest.fail("invalid arguments should be rejected before connecting")
    monkeypatch.setattr(yuanqi, "_send", bad)
    monkeypatch.setattr(yuanqi, "_current_rows", bad)
    for action, k, opts in [
        ("pg_sync", "loan", {"daily_at": "02:00"}),
        ("pg_sync", "lending", {"daily_at": "25:00"}),
        ("pg_sync", "lending", {"daily_at": "02:00", "sql": "query"}),
        ("pg_sync", "lending", {}),
        ("pg_model", "lending", {"dsn": "test"}),
        ("extract", "lending", {}),
        ("pg_metrics", "lending", {"group": "raw"}),
    ]:
        with pytest.raises(ValueError):
            yuanqi.invoke(action, k, **opts)
    assert not yuanqi.trace(
        "yuanqi_pg_enable", {"dataset": "lending", "daily_at": "02:00", "batch_ref": "1" * 32}
    )["ok"]
    monkeypatch.setenv("MQ_YUANQI_MODE", "observe")
    with pytest.raises(ValueError):
        yuanqi.invoke("pg_model", "lending")
    with pytest.raises(ValueError):
        yuanqi.invoke("pg_sync", "lending", daily_at="02:00")


def test_pg_timer_only_after_reconciled_matching_batch(signing, monkeypatch):
    import copy

    receipt = dict(
        dataset="lending", batch_ref="c" * 32, daily_at="02:00", instance={"id": 8}, audit_id=8, errors=0
    )
    run = dict(
        instance_id=9,
        batch_ref="c" * 32,
        flow_version=1,
        engine="DSMP",
        verified=True,
        tables=[
            dict(source="lending." + name, source_rows=2, stg_rows=2, ods_rows=2)
            for name in ("loan_contract", "repayment")
        ],
    )
    state = dict(dataset="lending", instance={"id": 9, "state": 7}, last_run=run, errors=0)
    assert yuanqi.pg_verified(receipt, state)
    for key, value in [
        ("instance_id", 8),
        ("batch_ref", "b" * 32),
        ("flow_version", 0),
        ("verified", False),
        ("engine", "adapter"),
    ]:
        bad = copy.deepcopy(state)
        bad["last_run"][key] = value
        assert not yuanqi.pg_verified(receipt, bad)
    bad = copy.deepcopy(state)
    bad["last_run"]["tables"][1]["stg_rows"] = 3
    assert not yuanqi.pg_verified(receipt, bad)
    calls = []

    def invoke(action, dataset, **kw):
        calls.append(action)
        if action == "pg_status":
            return state
        assert action == "pg_enable" and kw == dict(batch_ref=receipt["batch_ref"], daily_at="02:00")
        return dict(**state, audit_id=9, online=True, timer=dict(cron_expression="0 0 2 * * ?"))

    monkeypatch.setattr(yuanqi, "invoke", invoke)
    monkeypatch.setattr(yuanqi.time, "sleep", lambda s: None)
    verified = yuanqi.finish_pg(receipt)
    assert (
        verified["execution_confirmed"] and verified["schedule_audit_id"] == 9 and verified["audit_id"] == 8
    )
    state["instance"]["state"] = 6
    with pytest.raises(RuntimeError):
        yuanqi.finish_pg(receipt)
    assert calls == ["pg_status", "pg_enable", "pg_status"]


def test_portal_project_native_role():
    from metricquery import portal_access as access

    for path in access.NATIVE_OPERATIONS:
        assert access.check_native(path + "x", {"roles": [{"code": "HU_OPERATIONS_PROJ"}]}) is None
        for roles in [[], ["HU_ANALYSIS"], ["HU_ANALYSIS", "HU_OPERATIONS_PROJ"]]:
            assert access.check_native(path + "x", {"roles": [{"code": r} for r in roles]}).status_code == 403


def test_lending_analysis_offers_no_governance_tools(signing, monkeypatch):
    def run(request, execute, redact):
        names = {t["name"] for t in request["tools"]}
        if request["space"] == "business":
            assert "lending_analysis" in names and not any(k.startswith("yuanqi_") for k in names)
        else:
            assert {"yuanqi_pg_status", "yuanqi_pg_model", "yuanqi_pg_sync"} <= names
            assert not {"lending_analysis", "yuanqi_pg_enable", "sched_monitor"} & names

    monkeypatch.setattr(harness_runtime, "_run", run)
    for space in ("business", "warehouse"):
        harness_runtime.run({}, "核对", {"name": "test"}, {"space": space}, [], None, lambda x: x)


def test_ticket_burst_and_denial():
    import asyncio
    import time
    from metricquery import portal_access

    calls = []

    def lookup(*args):
        calls.append(args[2]["bdaptoken"])
        if len(calls) == 1:
            return 500, {}, b""
        if len(calls) > 2:
            return 401, {}, b""
        return 200, {}, b'{"code":200,"data":{"id":"account"}}'

    async def resolve():
        verify = portal_access.TicketVerifier(lookup)
        ticket = (time.time() + 60, "session", {})
        result = await asyncio.gather(*(verify.resolve(ticket, allow_cache=True) for _ in range(12)))
        assert all(v == {"id": "account"} for v in result)
        assert len(calls) == 2
        with pytest.raises(PermissionError):
            await verify.resolve(ticket)
        with pytest.raises(PermissionError):
            await verify.resolve(ticket, allow_cache=True)

    asyncio.run(resolve())
