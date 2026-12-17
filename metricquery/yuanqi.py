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
import re
from datetime import date
from contextvars import ContextVar
import secrets
import time
from pathlib import Path

actor = ContextVar("yuanqi_actor", default=None)
DATASETS = ("deposit", "loan")
READS = {
    "pg_status": "只读检查 HU PostgreSQL 信贷业务库、源启采集映射、STG 和 ODS 规范、最近批次、定时时间与实例。",
    "call_api": "按接口 ID 和可选的业务日期，试调本项目未发布的 GET 接口，返回当日结果并与来源核对。",
    "inspect": "读取源启的实际监听状态、定义、版本、任务组、调度实例和验收结果。",
}
CHANGES = {
    "pg_model": "根据 PG 已采集信贷合同和还款的真实字段、约束、映射与批次核验结果自动建模，梳理指标体系，写入或复核版本。仅用户明确要求建立、梳理或更新时调用。",
    "pg_sync": "仅接到明确采集并安排定时的指令时使用。一次创建或复用源启集成映射和开发版本、运行信贷 PG 合同及还款全量采集、核验 STG 与 ODS 并启用 DSMP 每日定时。",
    "build_api": "开发存款、贷款余额或 PG 信贷已入账还款本金的按日查询接口。写入源启 API 工厂 V1 草稿，带 biz_date 入参、SQL 和返回字段，试调对账。只在明确要求开发或创建接口时使用。",
    "configure": "在 HU 测试项目创建或回读集成、开发、调度和数据服务草稿。定时不自动上线。",
    "extract": "从当前指标库读取人民币明细，按源启数据集成任务映射入库并逐行对账。",
    "develop": "按日直接汇总。在源启开发保存 SQL 版本并由适配器试跑，逐日核对笔数和金额。相同版本仅试跑。",
    "develop_org": "先分机构再按日汇总。在源启开发保存 SQL 版本并由适配器试跑和对账。相同版本仅试跑。",
    "collect": "用测试适配器实际采集、执行日汇总并对账。此操作不经过源启执行器。",
    "verify": "按源启服务草稿中的 SQL 复核最新一天。不会发布 API。",
    "submit": "向源启调度器提交一次指定测试流程，提交后用 inspect 查实例和运行记录。",
    "repair_data": "仅在当前来源与已采集批次逐行相同时重建不一致的落地明细和日汇总，不写源表。",
    "repair": "修复测试项目已定位的名称空白、来源标识或任务组问题，事务内回读。",
}
ERRORS = {
    "model_required": "尚未建模或模型结构已变化，请由治理岗复核模型。",
    "missing_dictionary": "业务字段释义不完整，请先核对字典。",
    "invalid_clock": "每日调度时间请使用 24 小时制 HH:MM。",
    "invalid_api": "接口 ID 需为 mq_ 开头的小写英文标识，不能使用保留名称。",
    "api_conflict": "该接口不存在、已发布或定义不同，请检查接口 ID 和返回字段。",
    "invalid_date": "业务日期格式应为 YYYY-MM-DD。",
    "missing_actor": "请通过有开发权限的中台账号登录。",
    "source_changed": "来源已变化，请先核实采集批次。",
    "no_change": "没有需要修复的数据。",
    "source_unavailable": "指标库未返回可用明细，已停止操作。",
    "mapping_changed": "集成任务映射与所选资产不符。",
    "sql_changed": "开发节点与已保存的 SQL 版本不一致。",
    "extract_required": "落库明细与采集来源不一致，请先重新采集。",
    "reconcile_failed": "结果与来源不符，已回滚。",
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
    "HU 合成数据有两个独立来源。指标库存款 deposit、贷款 loan 日批用 inspect 查证。"
    "PG 或 PostgreSQL 信贷业务库 lending 的合同与还款的采集只用 pg_status 和 pg_sync，禁止使用指标日批工具。"
    "明确要求采集并定时时一次调用 pg_sync，默认北京时间每日 02:00，不重复提交。查状态或仅问规范只用 pg_status。"
    "说明 STG 按批次加源主键保留原样快照，ODS 按业务主键合并，只接受更新时间推进的变更，源端缺行不推断删除。"
    "说明来源、落表、计数、实例号、回执及下一次触发时间。未返回 online 和 execution_confirmed 时不得称为已采集并启用定时。"
    "仅在本轮用户明确要求时执行变更。只问状态或方案时禁止写入。"
    "标明适配器、草稿、原生执行的区别。端口监听不代表业务可用，提交命令不代表已执行。"
    "PG 信贷自动建模和指标体系梳理都用 pg_model 一次完成，请先加载 enterprise-ontology 技能。只读查模型用 pg_status。"
    "综合任务按用户要求依次调用 pg_sync、pg_model、build_api，任一步失败停止，不重复写入。不要用其他库的贷款指标。"
    "PG 信贷还款接口也用 build_api 和 call_api，dataset=lending，限已入账本金和笔数，排除冲正。无需重新采集。"
    "用户要求开发数据服务接口时使用 build_api，已有日汇总就直接开发，不重复提交调度。"
    "需要查某天用 call_api。试调是门户保护的 SQL 适配器，不能称为原生网关发布。"
    "返回接口 ID、入参、实测数据与回执。接口 ID 未指定时选择明确的英文名称。"
    "仅指标日批全流程须串行调用 extract、指定的 develop 或 develop_org、submit、verify。submit 仅调用一次，"
    "仅 execution_confirmed=true 时能确认调度成功。任一步骤失败就停止，不得重试写入或使用 collect 替代。"
    "报告变更须有成功回执及编号。未提供变更工具时说明当前操作范围。"
)


def mode() -> str:
    value = os.environ.get("MQ_YUANQI_MODE", "")
    return value if value in ("observe", "operate") else ""


def operations():
    return {**READS, **CHANGES} if mode() == "operate" else READS.copy() if mode() else {}


def specifications():
    specs = []
    for key, description in operations().items():
        props = {
            "dataset": {
                "type": "string",
                "enum": list(DATASETS),
                "maxLength": 7,
                "description": "存款日批 deposit，贷款日批 loan",
            }
        }
        required = ["dataset"]
        if key in ("pg_status", "pg_sync", "pg_model"):
            props["dataset"] = {
                "type": "string",
                "enum": ["lending"],
                "maxLength": 7,
                "description": "仅限 PG 信贷业务库",
            }
        if key == "pg_sync":
            props["daily_at"] = {
                "type": "string",
                "maxLength": 5,
                "description": "上海时区，24 小时制 HH:MM。未指定使用 02:00。",
            }
            required.append("daily_at")
        if key in ("build_api", "call_api"):
            props["dataset"]["enum"].append("lending")
            props["dataset"]["description"] += "，PG 已入账还款本金 lending"
            props["api_id"] = {
                "type": "string",
                "maxLength": 47,
                "description": "以 mq_ 开头的小写英文、数字和下划线标识，例 mq_loan_balance",
            }
            props["biz_date"] = {
                "type": "string",
                "maxLength": 10,
                "description": "YYYY-MM-DD，不指定时使用最新有数据的日期",
            }
            required.append("api_id")
        if key == "build_api":
            props["fields"] = {
                "type": "string",
                "enum": ["summary", "balance", "count"],
                "maxLength": 7,
                "description": "summary 返回笔数和余额，balance 只返回余额，count 只返回笔数，均包含业务日期",
            }
            required.append("fields")
        specs.append(
            {
                "name": "yuanqi_" + key,
                "description": description,
                "parameters": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": required,
                    "properties": props,
                },
            }
        )
    return specs


def validate_options(action, options):
    if action == "pg_metrics":
        if set(options) != {"group"} or options["group"] not in ("day", "org", "total"):
            raise ValueError("请选择按日、机构或汇总")
        return
    if action in ("pg_sync", "pg_enable"):
        required = {"daily_at"} if action == "pg_sync" else {"daily_at", "batch_ref"}
        if (
            set(options) != required
            or not isinstance(options["daily_at"], str)
            or not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", options["daily_at"])
        ):
            raise ValueError(ERRORS["invalid_clock"])
        if action == "pg_enable" and not re.fullmatch(r"[0-9a-f]{32}", str(options["batch_ref"])):
            raise ValueError("无效采集批次")
        return
    if action not in ("build_api", "call_api"):
        if options:
            raise ValueError("源启工具参数错误")
        return
    required = {"api_id", "fields"} if action == "build_api" else {"api_id"}
    if not required <= set(options) <= required | {"biz_date"}:
        raise ValueError("源启接口参数错误")
    code = options["api_id"]
    if not isinstance(code, str) or not re.fullmatch(r"mq_[a-z][a-z0-9_]{2,43}", code):
        raise ValueError(ERRORS["invalid_api"])
    if "fields" in options and options["fields"] not in ("summary", "balance", "count"):
        raise ValueError("未知返回字段")
    if "biz_date" in options:
        try:
            if date.fromisoformat(options["biz_date"]).isoformat() != options["biz_date"]:
                raise ValueError()
        except (ValueError, TypeError):
            raise ValueError(ERRORS["invalid_date"]) from None


def _send(body: bytes, signature: str):
    # Deliberately no proxy, redirect, or model-specified destination.
    conn = http.client.HTTPConnection(os.environ["MQ_YUANQI_HOST"], 18692, timeout=12)
    try:
        conn.request(
            "POST", "/v1/execute", body, {"Content-Type": "application/json", "X-Lab-Signature": signature}
        )
        response = conn.getresponse()
        raw = response.read(65537)
        if response.status != 200 or len(raw) > 65536:
            raise ValueError("invalid response")
        return raw, response.getheader("X-Lab-Signature") or ""
    finally:
        conn.close()


SOURCE_ACTIONS = {"repair_data", "extract", "collect", "submit", "configure"}


def _current_rows(dataset):
    """Read local CNY facts. The model cannot supply SQL, a database or rows."""
    from . import db, query
    from decimal import Decimal

    code = dict(zip(DATASETS, query.BALANCE_CODES))[dataset]
    try:
        if db.current_backend() != "pymysql":
            raise ValueError("unknown source")
        with db.connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT data_dt, JSON_UNQUOTE(JSON_EXTRACT(dim,'$.ORG_ID')), val
                FROM dws.dws_metric_val
                WHERE metric_code=%s AND JSON_UNQUOTE(JSON_EXTRACT(dim,'$.CURR_CD'))='CNY'
                ORDER BY 1, 2, 3 LIMIT 50001
            """,
                (code,),
            )
            results = cursor.fetchall()
        if not 0 < len(results) <= 50000:
            raise ValueError("invalid size")
        rows = []
        for day, org, value in results:
            amount = Decimal(str(value))
            if (
                not day
                or not org
                or org == "null"
                or not amount.is_finite()
                or amount != amount.quantize(Decimal(".0001"))
            ):
                raise ValueError("invalid fact")
            rows.append([str(day), org, format(amount, ".4f")])
        return rows
    except Exception:
        raise RuntimeError(ERRORS["source_unavailable"]) from None


def invoke(action: str, dataset: str, **options):
    pg = action in ("pg_status", "pg_sync", "pg_enable", "pg_model", "pg_metrics")
    allowed = (
        action in operations()
        or (action == "pg_metrics" and bool(mode()))
        or (action == "pg_enable" and mode() == "operate")
    )
    permitted = (
        ("lending",) if pg else DATASETS + (("lending",) if action in ("build_api", "call_api") else ())
    )
    if not allowed or dataset not in permitted:
        raise ValueError("请求超出当前源启测试项目的权限")
    validate_options(action, options)
    extra = {"rows": _current_rows(dataset)} if action in SOURCE_ACTIONS else {}
    try:
        path = Path(os.environ["MQ_YUANQI_KEY_FILE"])
        if path.stat().st_mode & 0o077:
            raise ValueError("key permissions")
        key = path.read_bytes()
        if len(key) < 32:
            raise ValueError("key length")
        nonce = secrets.token_hex(16)
        body = json.dumps(
            dict(
                action=action,
                dataset=dataset,
                nonce=nonce,
                at=time.time(),
                options=options,
                actor=actor.get(),
                **extra,
            )
        ).encode()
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
            if action == "pg_metrics" and (
                result.get("verified") is not True or result.get("group") != options.get("group")
            ):
                raise ValueError("incorrect aggregate")
            if action == "pg_model" and not (
                result["model"]["valid"] and result["model"]["version"] and result["model"]["fingerprint"]
            ):
                raise ValueError("model readback failed")
            if pg and "daily_at" in options and result.get("daily_at") != options["daily_at"]:
                raise ValueError("wrong schedule")
            if (
                not pg
                and options
                and (
                    result.get("api_id") != options["api_id"]
                    or result.get("verified") is not True
                    or ("biz_date" in options and result["record"]["biz_date"] != options["biz_date"])
                )
            ):
                raise ValueError("incorrect API receipt")
            if (action in CHANGES or action == "pg_enable") and not result.get("audit_id"):
                raise ValueError("missing audit")
            return result
    except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError, AttributeError):
        raise RuntimeError("源启未返回有效签名回执，请先核查状态，避免重复提交。") from None
    raise RuntimeError(ERRORS.get(reply.get("error"), "源启拒绝操作或执行异常，请核对运行日志。"))


def completed(receipt, snapshot):
    instance, run = snapshot.get("instance", {}), snapshot.get("last_run", {})
    return bool(
        receipt.get("batch_ref")
        and receipt["batch_ref"] == run.get("batch_ref")
        and receipt.get("dataset") == snapshot.get("dataset")
        and instance.get("id")
        and instance["id"] != receipt.get("instance", {}).get("id")
        and instance["id"] == run.get("instance_id")
        and instance.get("state") == 7
        and run.get("engine") == "DSMP"
        and run.get("flow_version")
        and run["flow_version"] == receipt.get("ddp", {}).get("version")
        and run.get("source_rows") == receipt.get("source_rows")
        and run.get("days")
    )


def pg_verified(receipt, status):
    run = status.get("last_run", {})
    inst = status.get("instance", {})
    tables = run.get("tables") or []
    return bool(
        receipt.get("batch_ref")
        and receipt["batch_ref"] == run.get("batch_ref")
        and status.get("dataset") == receipt.get("dataset") == "lending"
        and inst.get("id")
        and inst["id"] != receipt.get("instance", {}).get("id")
        and inst["id"] == run.get("instance_id")
        and inst.get("state") == 7
        and run.get("verified") is True
        and run.get("engine") == "DSMP"
        and run.get("flow_version") == 1
        and len(tables) == 2
        and {r["source"] for r in tables} == {"lending.loan_contract", "lending.repayment"}
        and all(r["source_rows"] > 0 and r["source_rows"] == r["stg_rows"] == r["ods_rows"] for r in tables)
    )


def finish_pg(receipt):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        time.sleep(1)
        status = invoke("pg_status", "lending")
        if pg_verified(receipt, status):
            try:
                final = invoke(
                    "pg_enable", "lending", daily_at=receipt["daily_at"], batch_ref=receipt["batch_ref"]
                )
            except RuntimeError as exc:
                raise RuntimeError(f"采集回执 #{receipt['audit_id']} 已核对，定时未确认。{exc}") from None
            h, m = map(int, receipt["daily_at"].split(":"))
            if (
                not pg_verified(receipt, final)
                or not final.get("online")
                or final.get("timer", {}).get("cron_expression") != f"0 {m} {h} * * ?"
            ):
                raise RuntimeError("采集结果已核对，定时回读不一致，请查看源启调度。")
            return {
                **receipt,
                **final,
                "action": "pg_sync",
                "schedule_audit_id": final["audit_id"],
                "audit_id": receipt["audit_id"],
                "execution_confirmed": True,
            }
        if status["errors"] > receipt["errors"] or (
            status["instance"].get("id") != receipt["instance"].get("id")
            and status["instance"].get("state") in (5, 6, 9)
        ):
            break
    raise RuntimeError(
        f"采集回执 #{receipt['audit_id']} 已提交，未核实本次产出，未变更定时。请查 DSMP 实例。"
    )


def perform(action, dataset, **options):
    result = invoke(action, dataset, **options)
    if action == "pg_sync":
        return finish_pg(result)
    if action != "submit":
        return result
    # A command receipt only proves enqueue. The worker records the batch and native instance.
    deadline = time.monotonic() + 32
    while time.monotonic() < deadline:
        time.sleep(1)
        try:
            status = invoke("inspect", dataset)
        except RuntimeError:
            break
        if completed(result, status):
            return {
                **result,
                "execution_confirmed": True,
                "instance": status["instance"],
                "last_run": status["last_run"],
                "evidence": status["evidence"],
                "pending": {},
                "scope": "源启调度实例与本次命令、开发版本、产出已核对",
            }
        if status.get("errors", 0) > result.get("errors", 0) or (
            status["instance"].get("id") != result["instance"].get("id")
            and status["instance"].get("state") in (5, 6, 9)
        ):
            break
    raise RuntimeError(
        f"命令 #{result['command_id']} 已提交，尚未核实本次产出。请刷新查看实例，避免重复提交。"
    )


def trace(name, args):
    started = time.monotonic()
    event = {"tool": name}
    try:
        if not name.startswith("yuanqi_") or name[7:] not in operations() or "dataset" not in args:
            raise ValueError("源启工具参数错误")
        result = perform(name[7:], args["dataset"], **{k: v for k, v in args.items() if k != "dataset"})
        event.update(ok=True, result=result)
    except (RuntimeError, ValueError, TypeError) as exc:
        event.update(ok=False, error=str(exc))
    event["elapsed_ms"] = round((time.monotonic() - started) * 1000)
    return event
