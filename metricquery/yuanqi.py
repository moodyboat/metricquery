"""Signed host-side client for an isolated Yuanqi test installation.

No vendor login, SQL, arbitrary URLs or shell commands cross the DSH tool boundary.
The trusted launcher chooses the instance and its access level.
"""
from __future__ import annotations

import hashlib
import hmac
import http.client
import json
import os
import secrets
import time
from pathlib import Path

DATASETS = ("deposit", "loan")
READS = {"inspect": "读取源启的实际监听状态、定义、版本、任务组、调度实例和验收结果。"}
CHANGES = {
    "configure": "在 HU 测试项目创建或回读集成、开发、调度和数据服务草稿。定时不自动上线。",
    "collect": "用测试适配器实际采集、执行日汇总并对账。此操作不经过源启执行器。",
    "verify": "按源启服务草稿中的 SQL 复核最新一天。不会发布 API。",
    "submit": "向源启调度器提交一次指定测试流程，提交后用 inspect 查实例和运行记录。",
    "repair": "修复测试项目已定位的名称空白、来源标识或任务组问题，事务内回读。",
}
ERRORS = {
    "busy": "已有任务执行中，请先查实例。",
    "scheduler_unavailable": "调度主节点或执行节点未就绪，未提交命令。",
    "manual_review": "对象处于运行、锁定或版本冲突状态，需要人工复核。",
    "readback_failed": "回读不一致，已回滚本次配置。",
    "not_configured": "该测试流程尚未配置。",
    "requires_repair": "存在配置差异，请先检查。",
    "no_result": "尚未生成测试结果。",
}
POLICY = (
    "源启中台只使用 yuanqi_ 工具，不能以资产样例、旧巡检记录或其他工具推断运行状态。"
    "仅能操作 HU 合成数据的存款 deposit、贷款 loan 日批。优先 inspect 查证。"
    "仅在本轮用户明确要求时执行变更。只问状态或方案时禁止写入。"
    "标明适配器、草稿、原生执行的区别。端口监听不代表业务可用，提交命令不代表已执行。"
    "报告变更须有成功回执及编号。未提供变更工具时说明当前操作范围。"
)


def mode() -> str:
    value = os.environ.get("MQ_YUANQI_MODE", "")
    return value if value in ("observe", "operate") else ""


def operations():
    return {**READS, **CHANGES} if mode() == "operate" else READS.copy() if mode() else {}


def specifications():
    return [
        {"name": "yuanqi_" + key, "description": description,
         "parameters": {"type": "object", "additionalProperties": False,
                        "required": ["dataset"], "properties": {
                            "dataset": {"type": "string", "enum": list(DATASETS), "maxLength": 7,
                                        "description": "存款日批 deposit，贷款日批 loan"}}}}
        for key, description in operations().items()
    ]


def _send(body: bytes, signature: str):
    # Deliberately no proxy, redirect, or model-specified destination.
    conn = http.client.HTTPConnection(os.environ["MQ_YUANQI_HOST"], 18692, timeout=12)
    try:
        conn.request("POST", "/v1/execute", body, {
            "Content-Type": "application/json", "X-Lab-Signature": signature})
        response = conn.getresponse()
        raw = response.read(65537)
        if response.status != 200 or len(raw) > 65536:
            raise ValueError("invalid response")
        return raw, response.getheader("X-Lab-Signature") or ""
    finally:
        conn.close()


def invoke(action: str, dataset: str):
    if action not in operations() or dataset not in DATASETS:
        raise ValueError("请求超出当前源启测试项目的权限")
    try:
        path = Path(os.environ["MQ_YUANQI_KEY_FILE"])
        if path.stat().st_mode & 0o077:
            raise ValueError("key permissions")
        key = path.read_bytes()
        if len(key) < 32:
            raise ValueError("key length")
        nonce = secrets.token_hex(16)
        body = json.dumps(dict(action=action, dataset=dataset, nonce=nonce, at=time.time())).encode()
        signature = hmac.new(key, body, hashlib.sha256).hexdigest()
        raw, signed = _send(body, signature)
        expected = hmac.new(key, nonce.encode() + raw, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, signed):
            raise ValueError("response signature")
        reply = json.loads(raw)
        if reply.get("ok") is True:
            result = reply["result"]
            if result["action"] != action or result["dataset"] != dataset:
                raise ValueError("receipt mismatch")
            if action in CHANGES and not result.get("audit_id"):
                raise ValueError("missing audit")
            return result
    except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError, AttributeError):
        raise RuntimeError("源启未返回有效签名回执，请先核查状态，避免重复提交。") from None
    raise RuntimeError(ERRORS.get(reply.get("error"), "源启拒绝操作或执行异常，请核对运行日志。"))


def trace(name, args):
    started = time.monotonic()
    event = {"tool": name}
    try:
        if not name.startswith("yuanqi_") or set(args) != {"dataset"}:
            raise ValueError("源启工具参数错误")
        result = invoke(name[7:], args["dataset"])
        event.update(ok=True, result=result)
    except (RuntimeError, ValueError) as exc:
        event.update(ok=False, error=str(exc))
    event["elapsed_ms"] = round((time.monotonic() - started) * 1000)
    return event
