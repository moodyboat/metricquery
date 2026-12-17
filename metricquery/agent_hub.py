# -*- coding: utf-8 -*-
"""企业数据智能体工作台 — 提炼自智能体平台 v1.6.0（MCP 工具底座 + 跨库只读护栏 + 技能库 + 沙箱落盘 + 多轮对话引擎）。"""
from __future__ import annotations

import csv
import datetime as dt
import io
import json
import os
import re
import sqlite3
import time
import urllib.parse
import urllib.request
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from . import navigation, harness_runtime, yuanqi
from . import app_config, bulu, db, gov_store, governance, kb, monitor, ops_engine, quality_report, quality_rules, query, reconcile, sql_formatter

TZ_CN = dt.timezone(dt.timedelta(hours=8))

# =========================================================================
# 4 Specialist Agent Personas (Auto-Routed or Manually Selected)
# =========================================================================
AGENT_PERSONAS: dict[str, dict[str, str]] = {
    "analyst": {
        "id": "analyst",
        "name": "问数分析师",
        "title": "指标多维洞察与只读 SQL 专员",
        "color": "#315efb",
        "tagline": "自然语言问数 · 自动图表 · 多币种/机构下钻 · 跨库只读 SQL",
    },
    "auditor": {
        "id": "auditor",
        "name": "业财审计官",
        "title": "业财核验、调账溯源与质量检核专员",
        "color": "#d97706",
        "tagline": "业财核验 · 总账与业务指标对比 · 差额复核",
    },
    "ops": {
        "id": "ops",
        "name": "自动运维官",
        "title": "全栈巡检、调度自愈与资产归档专员",
        "color": "#059669",
        "tagline": "五大自治引擎 · 调度重跑 · 日志聚类 · bf 库四步无损归档",
    },
    "architect": {
        "id": "architect",
        "name": "数仓架构师",
        "title": "7 层血缘、企业本体与研发规范专员",
        "color": "#7c3aed",
        "tagline": "元数据血缘穿透 · 实体本体 · SQL 红线体检 · 知识库 SOP 沉淀",
    },
}

# =========================================================================
# Read-only SQL Guardrail (ported from db-mcp-server.py)
# =========================================================================
ALLOWED_FIRST_TOKENS = {"SELECT", "WITH", "SHOW", "DESC", "DESCRIBE", "EXPLAIN"}
FORBIDDEN_KEYWORDS_RE = re.compile(
    r"\b("
    r"INSERT|UPDATE|DELETE|MERGE|UPSERT|REPLACE|"
    r"DROP|TRUNCATE|ALTER|CREATE|RENAME|COMMENT|"
    r"GRANT|REVOKE|DENY|"
    r"CALL|EXEC|EXECUTE|BEGIN|DECLARE|DO|"
    r"COMMIT|ROLLBACK|SAVEPOINT|LOCK|UNLOCK|"
    r"LOAD|COPY|IMPORT|EXPORT|BACKUP|RESTORE|"
    r"SHUTDOWN|KILL|PURGE|FLASHBACK|ANALYZE|VACUUM|"
    r"DBMS_SQL|UTL_FILE|UTL_HTTP|XP_CMDSHELL"
    r")\b",
    re.IGNORECASE,
)
FORBIDDEN_PHRASES_RE = re.compile(
    r"\bINTO\s+(OUTFILE|DUMPFILE)\b|\bSELECT\b[\s\S]*\bFOR\s+UPDATE\b",
    re.IGNORECASE,
)
SECRET_REDACT_RE = re.compile(
    r"(password|passwd|pwd|secret|token|authorization)\s*[:=]\s*['\"]?[^\s'\",;}{]+",
    re.IGNORECASE,
)


def redact_text(text: str) -> str:
    cleaned = SECRET_REDACT_RE.sub(r"\1=[REDACTED]", str(text or ""))
    return re.sub(r"\bsk-[a-zA-Z0-9_-]{16,}", "[REDACTED]", cleaned)


def strip_sql_comments_and_strings(sql: str) -> str:
    """词法剥离注释与字符串字面量，便于做防绕过关键字扫描。"""
    out: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if ch == "-" and nxt == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            out.append(" ")
            continue
        if ch == "#":
            i += 1
            while i < n and sql[i] != "\n":
                i += 1
            out.append(" ")
            continue
        if ch == "/" and nxt == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i = min(n, i + 2)
            out.append(" ")
            continue
        if ch == "'":
            i += 1
            while i < n:
                if sql[i] == "'" and i + 1 < n and sql[i + 1] == "'":
                    i += 2
                    continue
                if sql[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                if sql[i] == "'":
                    i += 1
                    break
                i += 1
            out.append(" '' ")
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def validate_readonly_sql(sql: str) -> tuple[bool, str]:
    raw = str(sql or "").strip()
    if not raw:
        return False, "SQL 不能为空"
    cleaned = strip_sql_comments_and_strings(raw).strip()
    if not cleaned:
        return False, "SQL 仅包含注释"
    # 拦截多语句注入
    parts = [p.strip() for p in cleaned.split(";") if p.strip()]
    if len(parts) > 1:
        return False, "安全护栏拦截：禁止一次提交多条 SQL 语句"
    stmt = parts[0]
    first_tok = (stmt.split(None, 1)[0] if stmt else "").upper()
    if first_tok not in ALLOWED_FIRST_TOKENS:
        return False, f"安全护栏拦截：仅允许只读语句 ({', '.join(sorted(ALLOWED_FIRST_TOKENS))})，拒绝 {first_tok}"
    m = FORBIDDEN_KEYWORDS_RE.search(stmt)
    if m:
        return False, f"安全护栏拦截：检测到禁止写/DDL/过程关键词 `{m.group(1).upper()}`"
    m2 = FORBIDDEN_PHRASES_RE.search(stmt)
    if m2:
        return False, f"安全护栏拦截：检测到禁止短语 `{m2.group(0)}`"
    return True, "OK"


# =========================================================================
# 13 Enterprise Read-Only MCP Tools Registry
# =========================================================================
MCP_TOOLS: list[dict[str, Any]] = [
    # --- platform MCP (9 tools) ---
    {
        "name": "ops_health_overview",
        "server": "platform_mcp",
        "category": "运维体检",
        "readonly": True,
        "summary": "获取平台全栈服务健康探针、主机负载、自动运维 ROI 统计与待处置工单总览",
        "params": {},
        "example": {},
    },
    {
        "name": "ops_inspect_logs",
        "server": "platform_mcp",
        "category": "运维体检",
        "readonly": True,
        "summary": "检索脱敏后的高频技术报错聚类与 AI 处置建议（自动过滤口令与令牌）",
        "params": {"keyword": "可选过滤关键词"},
        "example": {"keyword": ""},
    },
    {
        "name": "ops_quality_reconcile",
        "server": "platform_mcp",
        "category": "质量与对账",
        "readonly": True,
        "summary": "实时查询 DWS/DWD/ODS 数据质量预警及 78 项业财对账差异明细",
        "params": {"mode": "alerts | reconcile | both"},
        "example": {"mode": "both"},
    },
    {
        "name": "sched_monitor",
        "server": "platform_mcp",
        "category": "调度监控",
        "readonly": True,
        "summary": "查看 24 小时调度成功率、元数据门禁核查（task_group_id/worker_group_id）与失败实例清单",
        "params": {"action": "overview | failures"},
        "example": {"action": "overview"},
    },
    {
        "name": "dev_ontology_assets",
        "server": "platform_mcp",
        "category": "本体与资产",
        "readonly": True,
        "summary": "检索企业金融本体对象、物理表结构、字段注释、码值分布与上下游血缘关系",
        "params": {"keyword": "表名/字段/对象关键词", "action": "search | list_objects | trace", "node_id": "血缘起点"},
        "example": {"keyword": "存款", "action": "search"},
    },
    {
        "name": "dev_sql_assist",
        "server": "platform_mcp",
        "category": "数仓研发",
        "readonly": True,
        "summary": "执行 SQL 规范化格式化、GBase 8a/MySQL 方言红线检查（标量子查询/顶层 CTE/安全护栏）",
        "params": {"sql": "待分析或格式化的 SQL"},
        "example": {"sql": "SELECT curr_cd, SUM(dpst_bal) AS total_bal FROM dwd.dwd_sts_dep WHERE data_dt = '2026-12-15' GROUP BY curr_cd"},
    },
    {
        "name": "data_metric_query",
        "server": "platform_mcp",
        "category": "指标问数",
        "readonly": True,
        "summary": "在线查询实库指标目录、近期趋势、多维分组聚合与两期异动贡献度对比",
        "params": {"keyword": "指标名称或编码（如 存款余额 / 贷款余额）", "group": "可选分组维度（如 data_dt / CURR_CD / ORG_ID）", "days": "查询天数默认30"},
        "example": {"keyword": "存款余额", "group": "CURR_CD", "days": 30},
    },
    {
        "name": "kb_search",
        "server": "platform_mcp",
        "category": "知识库",
        "readonly": True,
        "summary": "在企业团队共享知识库中跨目录检索技术规范、业务口径与运维 SOP 文档",
        "params": {"keyword": "检索关键词"},
        "example": {"keyword": "对账"},
    },
    {
        "name": "cockpit_inspect",
        "server": "platform_mcp",
        "category": "驾驶舱",
        "readonly": True,
        "summary": "探查全息驾驶舱在营主题大屏、核心经营 KPI 实时快照与下钻清单",
        "params": {"board_id": "可选主题大屏 ID"},
        "example": {},
    },
    # --- cross-db MCP (4 tools) ---
    {
        "name": "db_list_sources",
        "server": "cross_db_mcp",
        "category": "跨库只读",
        "readonly": True,
        "summary": "列出平台已注册的多源只读数据库连接与当前在线状态",
        "params": {},
        "example": {},
    },
    {
        "name": "db_search_tables",
        "server": "cross_db_mcp",
        "category": "跨库只读",
        "readonly": True,
        "summary": "跨业务库按关键词检索物理表/视图名称、分层与中文注释",
        "params": {"keyword": "表名或中文关键词", "schema": "可选库名 ods/dwd/dws/dim/bf"},
        "example": {"keyword": "dep", "schema": "dwd"},
    },
    {
        "name": "db_describe_table",
        "server": "cross_db_mcp",
        "category": "跨库只读",
        "readonly": True,
        "summary": "高密度输出物理表字段类型、中文注释与前 5 行脱敏样本预览",
        "params": {"schema": "库名", "table": "表名"},
        "example": {"schema": "dwd", "table": "dwd_sts_dep"},
    },
    {
        "name": "db_query",
        "server": "cross_db_mcp",
        "category": "跨库只读",
        "readonly": True,
        "summary": "执行受严格只读词法护栏保护的单条 SQL 查询（拦截全部写/DDL/多语句），支持一键安全落盘至沙箱 CSV",
        "params": {"sql": "单条 SELECT/SHOW/DESC 查询", "limit": "最大返回行数(<=200)", "export_csv": "是否落盘至安全沙箱 _data/*.csv"},
        "example": {"sql": "SELECT CURR_CD, COUNT(*) AS cnt, ROUND(SUM(DPST_BAL)/10000,2) AS bal_wan FROM dwd.dwd_sts_dep GROUP BY CURR_CD", "limit": 20, "export_csv": False},
    },
]


def _agent_db_path() -> Path:
    env_p = os.environ.get("MQ_AGENT_DB", "").strip()
    p = Path(env_p) if env_p else (app_config.ROOT_DIR / "data" / "agent.db")
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def _workspace_data_dir() -> Path:
    d = app_config.ROOT_DIR / "data" / "agent_workspace" / "_data"
    d.mkdir(parents=True, exist_ok=True)
    return d


@contextmanager
def _agent_conn():
    conn = sqlite3.connect(str(_agent_db_path()), timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS agent_inspections (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                trigger TEXT NOT NULL,
                started_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                status TEXT NOT NULL,
                steps TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS inspection_items (
                batch INTEGER NOT NULL, role TEXT NOT NULL, item TEXT NOT NULL,
                title TEXT NOT NULL, subtitle TEXT NOT NULL, category TEXT NOT NULL, area TEXT NOT NULL,
                priority TEXT NOT NULL, score REAL, keywords TEXT NOT NULL, detail TEXT NOT NULL,
                PRIMARY KEY(batch, role, item)
            );
            CREATE INDEX IF NOT EXISTS idx_inspection_order ON inspection_items(batch,role,priority,score DESC,item);
            CREATE TABLE IF NOT EXISTS inspection_marks (
                batch INTEGER NOT NULL, role TEXT NOT NULL, item TEXT NOT NULL, actor TEXT NOT NULL,
                mark TEXT NOT NULL, updated_at TEXT NOT NULL,
                PRIMARY KEY(batch, role, item, actor)
            );
            CREATE TABLE IF NOT EXISTS agent_sessions (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS agent_messages (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                tools_json TEXT NOT NULL DEFAULT '[]',
                suggestions_json TEXT NOT NULL DEFAULT '[]',
                links_json TEXT NOT NULL DEFAULT '[]',
                meta_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_agent_msg_sess ON agent_messages(session_id, created_at);
            """
        )
        cols = {r[1] for r in conn.execute("PRAGMA table_info(agent_messages)").fetchall()}
        if "meta_json" not in cols:
            conn.execute("ALTER TABLE agent_messages ADD COLUMN meta_json TEXT NOT NULL DEFAULT '{}'")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _now_iso() -> str:
    return dt.datetime.now(TZ_CN).isoformat(timespec="seconds")


def list_skills(category: str = "", keyword: str = "") -> dict[str, Any]:
    path = Path(__file__).resolve().parent / "data" / "agent_skills.json"
    if not path.is_file():
        return {"total": 0, "count": 0, "categories": [], "skills": []}
    obj = json.loads(path.read_text(encoding="utf-8"))
    all_skills = obj.get("skills") or []
    cats: dict[str, int] = {}
    for s in all_skills:
        c = s.get("category") or "其他"
        cats[c] = cats.get(c, 0) + 1
    out = all_skills
    if category:
        out = [s for s in out if s.get("category") == category]
    if keyword:
        kw = keyword.strip().lower()
        out = [
            s for s in out
            if kw in (s.get("id") or "").lower()
            or kw in (s.get("name") or "").lower()
            or kw in (s.get("description") or "").lower()
        ]
    return {
        "total": len(all_skills),
        "count": len(out),
        "categories": [{"name": k, "count": v} for k, v in sorted(cats.items(), key=lambda x: -x[1])],
        "skills": out,
    }


def list_workspace_files() -> list[dict[str, Any]]:
    d = _workspace_data_dir()
    items = []
    for p in sorted(d.glob("*"), key=lambda x: x.stat().st_mtime, reverse=True):
        if p.is_file():
            st = p.stat()
            items.append({
                "name": p.name,
                "size_bytes": st.st_size,
                "updated_at": dt.datetime.fromtimestamp(st.st_mtime, TZ_CN).isoformat(timespec="seconds"),
            })
    return items[:50]


def read_workspace_file(filename: str) -> tuple[Path, str]:
    safe = Path(filename).name
    if not safe or safe != filename or safe.startswith("."):
        raise ValueError("非法沙箱文件名")
    p = (_workspace_data_dir() / safe).resolve()
    if p.parent != _workspace_data_dir().resolve() or not p.is_file():
        raise FileNotFoundError("沙箱文件不存在")
    return p, safe


def lint_sql_rules(sql: str) -> list[dict[str, str]]:
    """检查 GBase 8a / 企业数仓 SQL 五大红线规范。"""
    cleaned = strip_sql_comments_and_strings(sql or "")
    issues: list[dict[str, str]] = []
    if re.match(r"^\s*WITH\b", cleaned, re.I):
        issues.append({"level": "WARN", "rule": "BI顶层CTE红线", "msg": "BI 数据集 SQL 建议避免顶层 WITH CTE，以防外层分页包裹报错。"})
    if re.search(r"SELECT\b[\s\S]{0,600}\(\s*SELECT\b", cleaned, re.I) and not re.search(r"\bFROM\s*\(\s*SELECT\b", cleaned, re.I):
        issues.append({"level": "ERROR", "rule": "标量子查询红线", "msg": "检测到疑似 SELECT 列表标量子查询，建议改写为 LEFT JOIN 派生表以兼容 MPP 列存引擎。"})
    if re.search(r"\bSELECT\s+\*\b", cleaned, re.I):
        issues.append({"level": "WARN", "rule": "通配符投影提示", "msg": "生产加工与视图脚本建议显式列出字段并附中文注释，避免上游加列破坏下游血缘。"})
    if re.search(r"\b(CREATE\s+TABLE|DROP\s+TABLE)\s+(?!tmp\.|bf\.)", cleaned, re.I):
        issues.append({"level": "WARN", "rule": "备份表归集红线", "msg": "临时表与备份表请统一建于 tmp / bf 库，禁止在业务库保留备份副本。"})
    if not issues:
        issues.append({"level": "PASS", "rule": "SQL红线体检", "msg": "未检出方言冲突或架构红线问题。"})
    return issues


def invoke_tool(tool_name: str, args: dict[str, Any] | None = None) -> dict[str, Any]:
    """真实执行 13 个企业只读 MCP 工具之一，并返回结构化结果与耗时。"""
    t0 = time.perf_counter()
    params = dict(args or {})
    name = str(tool_name or "").strip()

    try:
        if name == "ops_health_overview":
            d = ops_engine.get_dashboard()
            snap = d["snapshot"]
            res = {
                "value": d["value"],
                "host": (snap.get("tech") or {}).get("host"),
                "services": (snap.get("tech") or {}).get("nacos_cluster"),
                "dsmp_24h": (snap.get("dsmp") or {}).get("overview_24h"),
                "open_issues_top5": (d.get("issues") or [])[:5],
            }

        elif name == "ops_inspect_logs":
            kw = str(params.get("keyword") or "").strip().lower()
            d = ops_engine.get_dashboard()
            clusters = (d["snapshot"].get("tech") or {}).get("log_clusters") or []
            if kw:
                clusters = [c for c in clusters if kw in json.dumps(c, ensure_ascii=False).lower()]
            res = {"total": len(clusters), "clusters": clusters}

        elif name == "ops_quality_reconcile":
            mode = str(params.get("mode") or "both").lower()
            res: dict[str, Any] = {}
            if mode in ("alerts", "both"):
                a = monitor.get_alerts(days=60, refresh=False)
                res["alerts_summary"] = a.get("summary")
                res["alerts_top10"] = (a.get("alerts") or [])[:10]
            if mode in ("reconcile", "both"):
                r = reconcile.get_reconciliation(days=60, refresh=False, trigger_type="agent_tool")
                mismatches = [
                    {
                        "rule_id": x.get("id"),
                        "rule_name": x.get("name"),
                        "domain": x.get("domain"),
                        "status": x.get("status_label") or x.get("status"),
                        "unit": x.get("unit") or "",
                        "account": x.get("fin_expr_label"),
                        "metric_val": x.get("metric_adj") if x.get("metric_adj") is not None else x.get("metric_val"),
                        "fin_val": x.get("fin_val"),
                        "diff": x.get("diff"),
                        "diff_pct": x.get("diff_pct"),
                        "severity": x.get("severity"),
                    }
                    for x in (r.get("items") or [])
                    if str(x.get("status") or "").lower() not in ("match", "matched", "pass", "ok", "no_data", "nodata", "skipped")
                ]
                res["reconcile_ref_date"] = r.get("target_date") or r.get("ref_date")
                res["reconcile_incomplete"] = bool(r.get("errors"))
                res["reconcile_summary"] = r.get("summary")
                res["reconcile_mismatches"] = mismatches[:10]

        elif name == "sched_monitor":
            d = ops_engine.get_dashboard()
            res = d["snapshot"].get("dsmp") or {}

        elif name == "dev_ontology_assets":
            action = str(params.get("action") or "search").lower()
            kw = str(params.get("keyword") or "").strip()
            if action == "trace":
                node = str(params.get("node_id") or "").strip()
                up, down = (governance.trace_lineage(node, direction=direction, depth=1, max_nodes=260)
                            for direction in ("up", "down"))
                fid = up["focus_id"]
                res = {"focus_id": fid, "name": up["focus"].get("cn") or fid,
                       "upstream": sorted({e["src"] for e in up["edges"] if e["tgt"] == fid}),
                       "downstream": sorted({e["tgt"] for e in down["edges"] if e["src"] == fid}),
                       "truncated": up["truncated"] or down["truncated"]}
            elif action == "list_objects":
                model = governance.get_ontology_model()
                objs = model.get("objects") or []
                res = {
                    "object_count": len(objs),
                    "objects": [{"id": o.get("id"), "name": o.get("name"), "domain": o.get("domain"), "table": o.get("table")} for o in objs[:40]],
                }
            else:
                ont = governance.search_ontology(kw or "存款")
                tbls = governance.search_tables(kw=kw, page=1, page_size=10)
                res = {"keyword": kw, "ontology_hits": ont, "table_hits": tbls.get("items") or []}

        elif name == "dev_sql_assist":
            raw_sql = str(params.get("sql") or "").strip()
            if not raw_sql:
                raise ValueError("请提供 sql 参数")
            formatted = sql_formatter.fix_gbase_line_comments(raw_sql)
            try:
                formatted = sql_formatter.format_sql_script(raw_sql) if hasattr(sql_formatter, "format_sql_script") else formatted
            except Exception:
                pass
            ok_ro, ro_msg = validate_readonly_sql(raw_sql)
            res = {
                "readonly_check": {"ok": ok_ro, "message": ro_msg},
                "lint_findings": lint_sql_rules(raw_sql),
                "formatted_sql": formatted,
            }

        elif name == "metric_catalog":
            kw = str(params.get("keyword") or "").strip().lower()
            matches = [m for m in query.catalog() if kw and (kw in str(m.get("metric_name") or "").lower()
                       or kw in str(m["metric_code"]).lower())]
            res = {"count": len(matches), "metrics": [
                {k: m.get(k) for k in ("metric_code", "metric_name", "metric_unit", "max_dt")}
                for m in matches[:20]]}

        elif name == "submission_status":
            fields = ("title", "period", "status", "total_cnt", "draft_cnt", "submitted_cnt", "approved_cnt", "rejected_cnt")
            res = {"tasks": [{k: t.get(k) for k in fields} for t in bulu.list_tasks()[:20]]}

        elif name == "data_metric_query":
            kw = str(params.get("keyword") or "").strip()
            code_explicit = str(params.get("metric_code") or "").strip()
            grp = str(params.get("group") or "data_dt").strip()
            days = max(7, min(365, int(params.get("days") or 30)))
            filters = dict(params.get("filters") or {})
            cat = query.catalog()
            if code_explicit:
                matched = [m for m in cat if str(m.get("metric_code") or "").upper() == code_explicit.upper()]
            else:
                matched = [
                    m for m in cat
                    if (not kw) or kw.lower() in str(m.get("metric_name") or "").lower() or kw.lower() in str(m.get("metric_code") or "").lower()
                ]
            pick = matched[0] if matched else None
            if not pick:
                res = {"matched_metrics": [], "note": "当前目录暂无可用指标"}
            else:
                code = pick["metric_code"]
                max_dt = str(pick.get("max_dt") or "")[:10]
                end_d = dt.date.fromisoformat(max_dt)
                start_d = (end_d - dt.timedelta(days=days-1)).isoformat()
                grp_norm = grp.lower()
                currency_applied = filters.get("CURR_CD") or filters.get("curr_cd") or ""
                dims = {d.strip().upper() for d in str(pick.get("valid_dim") or "").split(",")}
                if grp_norm != "curr_cd" and not currency_applied and "CURR_CD" in dims:
                    filters["CURR_CD"] = currency_applied = "CNY"
                qres = query.run_query(query.QueryParams(
                    metric_codes=(code,), start_dt=start_d,end_dt=end_d.isoformat(),
                    group=grp_norm,agg="SUM",filters=filters,limit=max(days, 60),
                ))
                res = {
                    "metric": {"code": code, "name": pick.get("metric_name"), "unit": pick.get("metric_unit") or "元", "max_dt": max_dt},
                    "matched_count": len(matched),
                    "group": grp,
                    "currency_applied": currency_applied,
                    "start_dt": start_d,
                    "end_dt": end_d.isoformat(),
                    "keys": qres.get("keys") or [],
                    "series": qres.get("series") or {},
                    "row_count": len(qres.get("keys") or []),
                }

        elif name == "kb_search":
            from . import kb
            kw = str(params.get("keyword") or "").strip()
            items = kb.search_documents(kw, limit=12, space=params.get("space"))
            res = {"keyword": kw, "count": len(items), "documents": items}

        elif name == "cockpit_inspect":
            from . import cockpit
            res = cockpit.get_hub_summary()

        elif name == "db_list_sources":
            cfg = app_config.effective_source()
            hc = db.test_connection()
            res = {
                "sources": [
                    {
                        "id": "dw_main",
                        "name": "企业数仓主库（只读护栏）",
                        "engine": cfg["backend"],
                        "host": cfg["gbase"]["host"] or "127.0.0.1",
                        "port": cfg["gbase"]["port"],
                        "database": cfg["gbase"]["database"],
                        "status": "online" if hc.get("ok") else "offline",
                    },
                    {"id": "gov_meta", "name": "资产治理与血缘元数据库", "engine": "sqlite-wal", "status": "online"},
                    {"id": "ops_ledger", "name": "自动运维智能体台账库", "engine": "sqlite-wal", "status": "online"},
                    {"id": "bulu_store", "name": "Schema 数据补录库", "engine": "sqlite-wal", "status": "online"},
                    {"id": "kbase_store", "name": "企业共享知识库", "engine": "sqlite-wal", "status": "online"},
                ]
            }

        elif name == "db_search_tables":
            kw = str(params.get("keyword") or "").strip()
            sc = str(params.get("schema") or "").strip().lower()
            items = []
            try:
                sql = (
                    "SELECT table_schema, table_name, table_type, COALESCE(table_rows,0) AS table_rows, table_comment "
                    "FROM information_schema.tables "
                    "WHERE table_schema IN ('ods','dim','dwd','dws','ads','rec','tmp','bf') "
                )
                qparams: list[Any] = []
                if sc:
                    sql += "AND table_schema = ? "
                    qparams.append(sc)
                if kw:
                    sql += "AND (LOWER(table_name) LIKE ? OR LOWER(table_comment) LIKE ?) "
                    like = f"%{kw.lower()}%"
                    qparams.extend([like, like])
                sql += "ORDER BY table_schema, table_name LIMIT 30"
                items = db.fetchall(sql, qparams)
            except Exception:
                tbls = governance.search_tables(layer=sc or "all", kw=kw, page=1, page_size=25)
                items = [
                    {"table_schema": x.get("schema"), "table_name": x.get("table"), "table_comment": x.get("cn")}
                    for x in (tbls.get("items") or [])
                ]
            res = {"keyword": kw, "schema": sc, "count": len(items), "tables": items}

        elif name == "db_describe_table":
            sc = str(params.get("schema") or "dwd").strip().lower()
            tb = str(params.get("table") or "").strip()
            if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", sc) or not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", tb):
                raise ValueError("非法 schema 或 table 名称")
            cols = db.fetchall(
                "SELECT column_name, column_type, is_nullable, column_comment "
                "FROM information_schema.columns WHERE table_schema=? AND table_name=? ORDER BY ordinal_position",
                [sc, tb],
            )
            sample = db.fetchall(f"SELECT * FROM `{sc}`.`{tb}` LIMIT 5")
            res = {
                "table": f"{sc}.{tb}",
                "column_count": len(cols),
                "columns": cols,
                "sample_rows": sample,
            }

        elif name == "db_query":
            sql = str(params.get("sql") or "").strip()
            limit = max(1, min(200, int(params.get("limit") or 50)))
            export_csv = bool(params.get("export_csv", False))
            ok_ro, ro_msg = validate_readonly_sql(sql)
            if not ok_ro:
                raise PermissionError(ro_msg)
            rows = db.fetchall(sql)
            truncated = len(rows) > limit
            shown = rows[:limit]
            exported_file = ""
            if export_csv and rows:
                fname = f"query_{dt.datetime.now(TZ_CN).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}.csv"
                fpath = _workspace_data_dir() / fname
                cols = list(rows[0].keys())
                with fpath.open("w", encoding="utf-8-sig", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=cols)
                    w.writeheader()
                    for r in rows[:20000]:
                        w.writerow({k: redact_text(v) if isinstance(v, str) else v for k, v in r.items()})
                exported_file = fname
            res = {
                "guardrail": "READ_ONLY_VERIFIED",
                "total_fetched": len(rows),
                "returned": len(shown),
                "truncated": truncated,
                "columns": list(shown[0].keys()) if shown else [],
                "rows": shown,
                "exported_csv": exported_file,
            }

        else:
            raise ValueError(f"未注册的 MCP 工具: {name}")

        elapsed = int((time.perf_counter() - t0) * 1000)
        return {"ok": True, "tool": name, "elapsed_ms": elapsed, "result": res}
    except Exception as exc:
        elapsed = int((time.perf_counter() - t0) * 1000)
        return {"ok": False, "tool": name, "elapsed_ms": elapsed, "error": redact_text(str(exc))}


def _route_persona(q: str, requested: str = "auto", page_context: dict[str, Any] | None = None) -> dict[str, str]:
    req = (requested or "auto").strip().lower()
    if req in AGENT_PERSONAS:
        return AGENT_PERSONAS[req]
    low = q.lower()
    pg = str((page_context or {}).get("page") or "").lower()
    if any(k in low for k in ("运维", "体检", "健康", "调度", "僵尸", "门禁", "自愈", "bf", "临时表", "报错", "日志", "das")) or pg == "ops":
        return AGENT_PERSONAS["ops"]
    if any(k in low for k in ("对账", "业财", "质量", "预警", "差额", "差异", "检核", "规则", "月报", "补录", "授信")) or pg in ("reconcile", "rules", "alerts", "quality-report", "bulu"):
        return AGENT_PERSONAS["auditor"]
    if any(k in low for k in ("本体", "血缘", "表结构", "字段", "资产目录", "dwd_", "ods_", "主数据", "知识库", "文档", "手册", "规范", "白皮书", "sop", "格式化", "红线")) or pg in ("lineage", "ontology", "catalog", "devstudio", "kb", "standards", "mdm"):
        return AGENT_PERSONAS["architect"]
    return AGENT_PERSONAS["analyst"]


def _fmt_wan(val: Any) -> str:
    try:
        v = float(val or 0)
    except Exception:
        return "0"
    av = abs(v)
    if av >= 1e8:
        return f"{v / 1e8:.2f} 亿元"
    if av >= 1e4:
        return f"{v / 1e4:,.2f} 万元"
    return f"{v:,.2f}"


def _build_kb_save_action(title: str, answer_md: str, folder: str = "自动运维与应急预案") -> dict[str, Any]:
    safe_title = re.sub(r"[\\/:*?\"<>|\s]+", "_", title).strip("_")[:36] or "智能体分析纪要"
    stamp = dt.datetime.now(TZ_CN).strftime("%Y%m%d_%H%M")
    return {
        "kind": "execute",
        "action": "save_to_kb",
        "label": "一键沉淀至知识库",
        "style": "secondary",
        "payload": {
            "folder_name": folder,
            "name": f"{safe_title}_{stamp}.md",
            "content": f"# {title}\n\n> 由企业数据智能体自动生成并沉淀 · {dt.datetime.now(TZ_CN).strftime('%Y-%m-%d %H:%M:%S')}\n\n{answer_md}\n",
        },
    }


def _workspace_actions(space, links, actions):
    allowed = {page.href: page.space for _, _, page in navigation.pages() if page.space in (space, "shared")}
    technical = space == "warehouse"
    operations = {"save_to_kb", "run_dq_rules", "run_ops_patrol", "generate_quality_report"} if technical else {
        "save_to_kb", "refresh_reconcile"}
    prompts = (["查看未通过的检核规则", "查看存款明细表结构与血缘", "检查调度和任务日志"] if technical else
               ["对比近 30 天存贷款走势", "核对业财差异", "查看同业授信补录进度"])

    def project(items):
        result = []
        for item in items:
            if item.get("kind") == "execute":
                if item.get("action") in operations:
                    result.append(item)
                continue
            url = urllib.parse.urlsplit(item.get("href", ""))
            if url.path not in allowed:
                continue
            if technical and allowed[url.path] == "shared":
                query_args = dict(urllib.parse.parse_qsl(url.query), space=space)
                item = dict(item, href=url._replace(query=urllib.parse.urlencode(query_args)).geturl())
            result.append(item)
        return result
    return project(links), project(actions), prompts


def chat(
    message: str,
    session_id: str = "",
    persona: str = "auto",
    page_context: dict[str, Any] | None = None,
    *, pipeline: tuple[str, str] | None = None,
) -> dict[str, Any]:
    """智能体多轮对话：多角色路由 + 规划思考链 + 13 大只读 MCP 工具 + 内嵌图表/血缘 + 真实可执行闭环动作。"""
    q = redact_text(str(message or "").strip())
    if not q:
        raise ValueError("消息不能为空")
    ctx = dict(page_context or {})
    space = ctx.get("space")
    low = q.lower()
    active_persona = _route_persona(q, requested=persona, page_context=ctx)
    if ctx.get("space") == "warehouse" and active_persona["id"] not in ("ops", "architect"):
        active_persona = AGENT_PERSONAS["ops"]
    elif ctx.get("space") == "business" and active_persona["id"] not in ("analyst", "auditor"):
        active_persona = AGENT_PERSONAS["analyst"]
    traces: list[dict[str, Any]] = []
    links: list[dict[str, str]] = []
    suggestions: list[str] = []
    sections: list[str] = []
    visuals: list[dict[str, Any]] = []
    actions: list[dict[str, Any]] = []
    plan: list[dict[str, str]] = [
        {
            "step": "01",
            "title": f"意图理解与角色路由 → {active_persona['name']}",
            "status": "done",
            "detail": (f"已感知当前页面上下文：{ctx.get('page_label') or ctx.get('page')}" + (f"（焦点：{ctx.get('focus_label')}）" if ctx.get("focus_label") else ""))
            if ctx.get("page")
            else f"匹配专员：{active_persona['title']}",
        }
    ]
    kb_folder = "指标体系与业财对账"
    kb_title = q[:24]

    selected = ctx.get("selection") or []
    if not isinstance(selected, list) or len(selected) > 6 or any(
            not isinstance(k, str) or not k or len(k) > 256 for k in selected):
        raise ValueError("请从当前空间选择 1 至 6 项")
    selected = list(dict.fromkeys(selected))
    if space not in (None, "business", "warehouse"):
        raise ValueError("未知工作空间")
    if ctx.get("days") is not None and not 7 <= int(ctx["days"]) <= 365:
        raise ValueError("日期范围为 7 至 365 天")
    cfg = app_config.ai_llm_config(agent=True)
    scoped = space or ("warehouse" if active_persona["id"] in ("ops", "architect") else "business")
    history = []
    if session_id and (space or cfg.get("api_key")):
        clause, params = _session_scope(scoped)
        with _agent_conn() as conn:
            row = conn.execute("SELECT 1 FROM agent_sessions" + clause + " AND id=?", (*params, session_id)).fetchone()
            if not row and conn.execute("SELECT 1 FROM agent_sessions WHERE id=?", (session_id,)).fetchone():
                raise ValueError("当前空间没有这段对话")
            if row:
                history = [dict(r) for r in conn.execute(
                    "SELECT role, substr(content,1,1200) AS content FROM agent_messages "
                    "WHERE session_id=? ORDER BY rowid DESC LIMIT 6", (session_id,))][::-1]
    if pipeline and (scoped != "warehouse" or not cfg.get("api_key")):
        raise RuntimeError("当前治理工作区未连接 DeepSeek Harness")
    if cfg.get("api_key"):
        space = scoped
        ctx.update(space=space, selection=selected)

        steps = ["inspect", "extract", pipeline[1], "submit", "verify"] if pipeline else []
        failed = False

        def execute(name, args):
            nonlocal failed
            if pipeline and (failed or args != {"dataset": pipeline[0]} or
                             name not in ("yuanqi_inspect", "yuanqi_" + steps[0] if steps else "yuanqi_inspect")):
                return {"ok": False, "error": "只允许按本次授权顺序执行，禁止重复写入"}
            if name == "lending_analysis" and space=="business" and not pipeline:
                try:
                    data=yuanqi.invoke("pg_metrics","lending",group=args["group"])
                    data={key:value for key,value in data.items() if key not in ("action","dataset")}
                    traces.append({"tool":name,"ok":True,"result":data})
                    return data
                except (ValueError,RuntimeError) as exc:
                    traces.append({"tool":name,"ok":False,"error":str(exc)})
                    return {"ok":False,"error":str(exc)}
            if name == "watch_report" and not pipeline:
                from . import agent_watch
                report = agent_watch.read(space)
                traces.append({"tool":name, "ok":True, "result":report})
                return report
            if name.startswith("yuanqi_") and space == "warehouse":
                if args.get("dataset")=="lending" and name in ("yuanqi_pg_sync","yuanqi_pg_model","yuanqi_build_api"):
                    if any(t["tool"]==name or (t["tool"].startswith("yuanqi_") and not t["ok"]) for t in traces):
                        return {"ok": False, "error": "本轮已调用该变更或上一步未成功，禁止重复写入。"}
                event = yuanqi.trace(name, args)
                if pipeline:
                    if not event["ok"] or event["result"].get("issues"):
                        failed = True
                    elif steps and name == "yuanqi_" + steps[0]:
                        steps.pop(0)
                traces.append(event)
                return event.get("result") if event["ok"] else {"ok": False, "error": event["error"]}
            trace = invoke_tool(name, args)
            traces.append(trace)
            if not trace["ok"]:
                return {"ok": False, "error": "平台查询失败，请核对对象或稍后重试。"}
            return trace["result"]

        answer = harness_runtime.run(cfg, q, active_persona, ctx, history, execute, redact_text)
        if pipeline and (steps or failed):
            answer = next((t["error"] for t in traces if not t["ok"]), "智能体未完成全部步骤，请查看执行回执。")
        plan.append({"step": "02", "title": "DeepSeek Harness", "status": "done",
                     "detail": f"调用 {len(traces)} 次工具，成功 {sum(1 for t in traces if t['ok'])} 次"})
        for trace in traces:
            if not trace["ok"]:
                continue
            result = trace["result"]
            key = result.get("focus_id") or (result.get("metric") or {}).get("code")
            if key:
                prefix = "portal.html?space=warehouse" if space == "warehouse" else "portal.html"
                links.append({"label": result.get("name") or result["metric"]["name"],
                              "href": prefix + "#explore?asset=" + urllib.parse.quote(key)})
        return _save_turn(q, session_id, ctx, active_persona, plan, traces, links, suggestions, visuals,
                          actions, kb_folder, kb_title, answer, "deepseek_harness")

    # 1. Explicit SQL execution / guardrail test / formatting
    sql_match = re.search(r"```sql\s*([\s\S]+?)```", q, re.I) or re.search(
        r"\b((?:SELECT|WITH|SHOW|DESC|DESCRIBE|EXPLAIN|DELETE|DROP|UPDATE|INSERT|TRUNCATE|ALTER)\b[\s\S]+)$",
        q,
        re.I,
    )
    if not sql_match and ctx.get("sql") and any(k in low for k in ("当前", "这段", "sql", "体检", "格式化", "规范", "红线")):
        raw_sql_ctx = str(ctx.get("sql") or "").strip()
    else:
        raw_sql_ctx = ""

    if not selected and space == "warehouse" and not sql_match:
        selected = list(dict.fromkeys(re.findall(r"(?<![A-Za-z0-9_])[a-zA-Z][a-zA-Z0-9_]*\.[a-zA-Z][a-zA-Z0-9_]*", q)))[:6]
    if not selected and space == "business" and active_persona["id"] == "analyst" and not sql_match and ctx.get("page") == "portal":
        matches = [m for m in query.catalog() if (m.get("metric_name") and m["metric_name"] in q) or m["metric_code"].lower() in low]
        selected = [m["metric_code"] for m in matches if not any(
            m["metric_name"] != other["metric_name"] and m["metric_name"] in other["metric_name"] and
            other["metric_name"] in q and m["metric_name"] not in q.replace(other["metric_name"], "")
            for other in matches)]
        if len(selected) > 6:
            raise ValueError("一次最多分析 6 项指标")
    if selected and space in ("business", "warehouse"):
        technical = space == "warehouse"
        term = re.search(r"近\s*(\d{1,3})\s*[日天]", q)
        days = int(ctx.get("days") or (term[1] if term else 30))
        if not 7 <= days <= 365:
            raise ValueError("请选择 7 至 365 天的分析窗口")
        heading = "依赖分析" if technical else "指标分析"
        kb_title = heading
        group = "ORG_ID" if "机构" in q else ("CURR_CD" if "币种" in q else "data_dt")
        for key in selected:
            trace = (invoke_tool("dev_ontology_assets", {"action": "trace", "node_id": key}) if technical
                     else invoke_tool("data_metric_query", {"metric_code": key, "group": group, "days": days}))
            traces.append(trace)
            if not trace["ok"]:
                sections.append(f"{key} 读取失败，{trace['error']}")
                continue
            r = trace["result"]
            if technical:
                upstream, downstream = r["upstream"], r["downstream"]
                qualifier = "已返回部分关系，" if r["truncated"] else ""
                sections.append(f"### {r['name']}\n{qualifier}直接上游 {len(upstream)} 个，直接下游 {len(downstream)} 个。"
                                f"\n- 上游来源　{'、'.join(upstream[:4]) or '未查到记录'}"
                                f"\n- 下游引用　{'、'.join(downstream[:4]) or '未查到记录'}")
                links.append({"label": "追踪 " + r["name"], "href": "portal.html?space=warehouse#explore?asset="+urllib.parse.quote(key)})
                continue
            metric = r.get("metric")
            if not metric or not r.get("keys"):
                sections.append(f"{key} 在指定期间没有可用结果。")
                continue
            values = [None if v is None else float(v) for v in r["series"][metric["code"]]]
            if len(values) != len(r["keys"]):
                raise ValueError(f"{key} 返回的维度与数值长度不一致")
            name = metric["name"]
            label = name + "（" + metric["unit"] + "）"
            note = "人民币" if r["currency_applied"] == "CNY" else r["currency_applied"]
            sections.append(f"### {name}　{note}\n{r['start_dt']} 至 {r['end_dt']}，共 {len(values)} 组。")
            if group == "data_dt" and values[-1] is not None:
                change = f"，较首期变化 {(values[-1]-values[0])/abs(values[0]):+.2%}" if values[0] and len(values)>1 else ""
                sections.append(f"截至 {r['keys'][-1]}，{name}为 **{values[-1]:,.2f} {metric['unit']}**{change}。")
            visuals.append({"type": "chart", "title": label, "option": {
                "tooltip": {"trigger": "axis"}, "grid": {"left": 12, "right": 20, "top": 24, "bottom": 20, "containLabel": True},
                "xAxis": {"type": "category", "data": r["keys"]}, "yAxis": {"type": "value", "scale": True},
                "series": [{"name": name, "type": "line" if group == "data_dt" else "bar", "data": values, "showSymbol": False}]}})
            links.append({"label": name + " · 继续分析", "href": "portal.html#explore?asset="+urllib.parse.quote(key)+"&days="+str(days)})
        plan.append({"step": "02", "title": heading, "status": "done" if all(t["ok"] for t in traces) else "failed",
                     "detail": f"按选择读取 {len(selected)} 项，成功 {sum(t['ok'] for t in traces)} 项"})
    elif space == "business" and (sql_match or raw_sql_ctx or any(k in low for k in (
            "运维", "调度", "检核", "血缘", "表结构", "字段", "资产目录", "数仓", "主数据", "dwd_", "ods_"))):
        raise ValueError("当前空间支持业务指标分析与业财核验，请选择指标或描述分析需求。")
    elif space == "warehouse" and any(k in low for k in ("业财", "补录", "驾驶舱", "对账", "经营报告")):
        raise ValueError("当前空间支持资产依赖、质量检核与运维排查，请选择资产或描述治理需求。")
    elif (sql_match and any(k in low for k in ("执行", "查一下", "查询", "sql", "select ", "delete ", "drop ", "update ", "测试护栏", "格式化", "检查"))) or raw_sql_ctx:
        raw_sql = (sql_match.group(1).strip().rstrip(";") if sql_match else raw_sql_ctx)
        kb_folder = "数仓建模与SQL规范"
        if any(k in low for k in ("格式化", "红线", "规范", "检查", "体检")):
            plan.append({"step": "02", "title": "调用数仓 SQL 红线引擎与词法只读护栏", "status": "done", "detail": "执行 dev_sql_assist 规范化与 5 大红线扫描"})
            t = invoke_tool("dev_sql_assist", {"sql": raw_sql})
            traces.append(t)
            if t["ok"]:
                r = t["result"]
                ro = r["readonly_check"]
                findings_list = r.get("lint_findings") or []
                findings = "\n".join(f"- **[{x['level']}] {x['rule']}**：{x['msg']}" for x in findings_list) or "- 未检出语法冲突或红线违规项。"
                visuals.append({
                    "type": "kpi_strip",
                    "items": [
                        {"label": "只读护栏判定", "value": "放行" if ro["ok"] else "拦截", "tone": "ok" if ro["ok"] else "warn"},
                        {"label": "红线体检项", "value": f"{len(findings_list)} 项", "tone": "ok" if not findings_list else "warn"},
                        {"label": "执行耗时", "value": f"{t['elapsed_ms']} ms", "tone": "info"},
                    ],
                })
                sections.append(
                    f"### SQL 规范化与红线体检结果\n"
                    f"- **只读护栏判定**：{'通过' if ro['ok'] else '拦截'}（{ro['message']}）\n"
                    f"{findings}\n\n```sql\n{r['formatted_sql']}\n```"
                )
            links.append({"label": "打开数仓研发工作台", "href": "devstudio.html"})
            actions.append({"kind": "navigate", "label": "进入数仓研发工作台解析字段血缘 ↗", "href": "devstudio.html", "style": "primary"})
            kb_title = "SQL规范化与红线体检报告"
        else:
            plan.append({"step": "02", "title": "执行跨库只读词法护栏校验与安全查询", "status": "done", "detail": "调用 db_query 拦截写/DDL/多语句注入"})
            t = invoke_tool("db_query", {"sql": raw_sql, "limit": 20, "export_csv": ("导出" in q or "csv" in low)})
            traces.append(t)
            if t["ok"]:
                r = t["result"]
                cols = r.get("columns") or []
                rows = r.get("rows") or []
                visuals.append({
                    "type": "kpi_strip",
                    "items": [
                        {"label": "只读安全护栏", "value": "已放行", "tone": "ok"},
                        {"label": "返回行数", "value": f"{r['returned']} / {r['total_fetched']}", "tone": "info"},
                        {"label": "执行耗时", "value": f"{t['elapsed_ms']} ms", "tone": "info"},
                    ],
                })
                if cols and rows:
                    visuals.append({"type": "table", "title": "只读 SQL 实库返回结果（前 10 行）", "columns": cols[:8], "rows": rows[:10]})
                extra = f"\n- 已同步安全落盘至沙箱文件：`{r['exported_csv']}`" if r.get("exported_csv") else ""
                sections.append(
                    f"### 跨库只读查询执行结果（已通过只读词法护栏）\n"
                    f"- 返回 **{r['returned']}** 行（共拉取 {r['total_fetched']} 行，耗时 {t['elapsed_ms']}ms）{extra}"
                )
                kb_title = "跨库只读SQL查询记录"
            else:
                visuals.append({
                    "type": "kpi_strip",
                    "items": [
                        {"label": "安全护栏状态", "value": "实时拦截", "tone": "err"},
                        {"label": "风险动作", "value": "写/DDL 阻断", "tone": "warn"},
                        {"label": "审计记录", "value": "已留痕", "tone": "info"},
                    ],
                })
                sections.append(f"### 只读安全护栏已触发拦截\n- **拦截原因**：{t['error']}\n- 说明：数据智能体跨库查询强制执行只读词法检查与防多语句注入护栏，任何写操作或 DDL 均会被实时阻断。")
            links.append({"label": "打开明细自助分析", "href": "explore.html"})
            actions.append({"kind": "navigate", "label": "打开明细自助分析 ↗", "href": "explore.html", "style": "primary"})
            suggestions.extend(["帮我做一次全栈自动运维体检", "对比存款余额和贷款余额近 30 天趋势", "检查当前业财对账差异并给出根因"])

    # 2. Auto-Ops / Scheduler / Health check
    elif any(k in low for k in ("运维", "体检", "健康", "调度", "僵尸", "门禁", "自愈", "bf", "临时表", "报错", "日志", "das")):
        kb_folder = "自动运维与应急预案"
        kb_title = "全栈自动运维体检报告"
        plan.append({"step": "02", "title": "并行拉取全栈探针、调度状态与日志聚类", "status": "done", "detail": "依次调用 ops_health_overview · sched_monitor · ops_inspect_logs"})
        t1 = invoke_tool("ops_health_overview")
        t2 = invoke_tool("sched_monitor", {"action": "overview"})
        t3 = invoke_tool("ops_inspect_logs")
        traces.extend([t1, t2, t3])
        if t1["ok"]:
            v = t1["result"]["value"]
            svc = t1["result"]["services"] or {}
            dsmp = t2["result"] if t2["ok"] else {}
            ov = dsmp.get("overview_24h") or {}
            gate = dsmp.get("gate") or {}
            clusters = (t3["result"].get("clusters") or []) if t3["ok"] else []
            trend = v.get("daily_trend") or []
            visuals.append({
                "type": "kpi_strip",
                "items": [
                    {"label": "累计自治闭环", "value": f"{v.get('total_healed', 0)} 项", "sub": f"今日 {v.get('today_healed', 0)} 项", "tone": "ok"},
                    {"label": "节省人工工时", "value": f"{round(v.get('total_saved_minutes', 0)/60, 1)} h", "sub": f"今日 {v.get('today_saved_minutes', 0)} 分", "tone": "info"},
                    {"label": "24h 调度成功率", "value": f"{ov.get('success_rate', 100)}%", "sub": f"服务 {svc.get('healthy_services', 0)}/{svc.get('total_services', 0)}", "tone": "ok"},
                    {"label": "待处置工单", "value": f"P0:{v['open_issues'].get('P0', 0)} / P1:{v['open_issues'].get('P1', 0)}", "sub": f"报错聚类 {len(clusters)} 类", "tone": "warn" if v['open_issues'].get('P0', 0) else "ok"},
                ],
            })
            if trend:
                visuals.append({
                    "type": "chart",
                    "title": "近 14 日自动运维自治闭环与节省工时趋势",
                    "option": {
                        "tooltip": {"trigger": "axis"},
                        "legend": {"data": ["闭环项数", "节省工时(分)"], "top": 0, "textStyle": {"fontSize": 11}},
                        "grid": {"left": 36, "right": 36, "top": 30, "bottom": 24},
                        "xAxis": {"type": "category", "data": [str(x.get("date", ""))[5:] for x in trend[-14:]]},
                        "yAxis": [
                            {"type": "value", "minInterval": 1},
                            {"type": "value", "splitLine": {"show": False}},
                        ],
                        "series": [
                            {"name": "闭环项数", "type": "bar", "barMaxWidth": 14, "data": [x.get("total", 0) for x in trend[-14:]], "itemStyle": {"borderRadius": [4, 4, 0, 0]}},
                            {"name": "节省工时(分)", "type": "line", "yAxisIndex": 1, "smooth": True, "data": [x.get("saved_minutes", 0) for x in trend[-14:]]},
                        ],
                    },
                })
            sections.append(
                f"### 全栈自动运维实时体检报告\n"
                f"- **自动化价值成效**：今日巡检 **{v['today_runs']}** 轮、自愈处置 **{v['today_healed']}** 项，累计闭环 **{v['total_healed']}** 项、节省人工工时约 **{round(v['total_saved_minutes']/60, 1)} 小时**。\n"
                f"- **服务健康探针**：在线 **{svc.get('healthy_services', 0)}/{svc.get('total_services', 0)}** 个核心服务模块，主机 1m 负载 `{(t1['result'].get('host') or {}).get('load_1m', 0)}`。\n"
                f"- **调度与门禁**：24h 成功率 **{ov.get('success_rate', 100)}%**（成功 {ov.get('process_success', 0)}/{ov.get('process_total', 0)}），待修复元数据门禁 `task_group_id={gate.get('null_task_group_count', 0)}` / `worker_group_id={gate.get('bad_shell_worker_group_count', 0)}`。\n"
                f"- **脱敏报错聚类**：当前聚合 **{len(clusters)}** 类高频日志异常，建议直接点击下方「立即执行全栈自愈巡检」触发新一轮闭环处置。"
            )
        links.extend([
            {"label": "进入自动运维实战中心", "href": "ops.html"},
            {"label": "查看月度质量报告", "href": "quality-report.html"},
        ])
        actions.extend([
            {"kind": "execute", "action": "run_ops_patrol", "label": "立即执行全栈自愈巡检", "style": "primary", "payload": {}},
            {"kind": "navigate", "label": "打开自动运维中心 ↗", "href": "ops.html", "style": "secondary"},
        ])
        suggestions.extend(["检查当前业财对账差异并给出根因", "对比存款余额和贷款余额近 30 天趋势", "尝试执行 DELETE FROM dwd.dwd_sts_dep 测试只读护栏"])

    # 3. Quality, Reconciliation & Data Supplement (Bulu)
    elif any(k in low for k in ("对账", "业财", "质量", "预警", "差额", "差异", "检核", "规则", "月报", "补录", "授信")):
        kb_folder = "指标体系与业财对账"
        if "补录" in low or "授信" in low or ctx.get("page") == "bulu":
            kb_title = "同业客户授信补录进度核查"
            plan.append({"step": "02", "title": "实时读取数据补录台账与审核状态", "status": "done", "detail": "扫描 bulu_task 与 bulu_entry 核验审批闭环"})
            tasks = bulu.list_tasks()
            t0 = time.perf_counter()
            summary_rows = []
            tot_entries = tot_approved = tot_sub = tot_draft = 0
            tot_amt = 0.0
            for tk in tasks[:5]:
                ent_data = bulu.list_entries(tk["id"]) or {}
                ents = ent_data.get("entries") or []
                for e in ents:
                    tot_entries += 1
                    st = e.get("status")
                    if st == "approved":
                        tot_approved += 1
                        tot_amt += float((e.get("data") or {}).get("total_credit_limit") or 0)
                    elif st == "submitted":
                        tot_sub += 1
                    else:
                        tot_draft += 1
                    summary_rows.append({
                        "客户名称": (e.get("data") or {}).get("cust_name", ""),
                        "机构类型": (e.get("data") or {}).get("org_type", ""),
                        "总授信(万)": (e.get("data") or {}).get("total_credit_limit", 0),
                        "状态": {"approved": "已通过", "submitted": "待审核", "draft": "草稿"}.get(st, st),
                    })
            traces.append({"ok": True, "tool": "bulu_ledger_inspect", "elapsed_ms": int((time.perf_counter() - t0) * 1000), "result": {"task_count": len(tasks), "entries": tot_entries, "approved": tot_approved, "submitted": tot_sub, "draft": tot_draft}})
            visuals.append({
                "type": "kpi_strip",
                "items": [
                    {"label": "在用补录任务", "value": f"{len(tasks)} 个", "tone": "info"},
                    {"label": "已通过 / 总条数", "value": f"{tot_approved} / {tot_entries}", "tone": "ok"},
                    {"label": "待审核 / 草稿", "value": f"{tot_sub} / {tot_draft}", "tone": "warn" if tot_sub else "ok"},
                    {"label": "已核准授信总额", "value": f"{tot_amt:,.0f} 万", "tone": "info"},
                ],
            })
            if summary_rows:
                visuals.append({"type": "table", "title": "当前同业客户授信补录明细", "columns": ["客户名称", "机构类型", "总授信(万)", "状态"], "rows": summary_rows[:8]})
            sections.append(
                f"### 数据补录台账智能核查\n"
                f"- 当前在用补录任务 **{len(tasks)}** 个，共录入 **{tot_entries}** 条授信明细（已通过 **{tot_approved}** 条，待审核 **{tot_sub}** 条，草稿 **{tot_draft}** 条）。\n"
                f"- 已核准同业授信总额 **{tot_amt:,.0f} 万元**，建议尽快审核待审项并同步归档至 ODS 补录层，联动更新风控驾驶舱敞口视图。"
            )
            links.extend([
                {"label": "打开数据补录工作台", "href": "bulu.html"},
                {"label": "查看信贷与风控驾驶舱", "href": "cockpit.html"},
            ])
            actions.append({"kind": "navigate", "label": "进入补录审核工作台 ↗", "href": "bulu.html", "style": "primary"})
            suggestions.extend(["检查当前业财对账差异并给出根因", "查看全息驾驶舱总览指标", "帮我做一次全栈自动运维体检"])
        else:
            mode = {"business": "reconcile", "warehouse": "alerts"}.get(space, "both")
            kb_title = {"business": "核对业财差异", "warehouse": "检查未通过规则与预警"}.get(space, "核对业财与质量结果")
            t = invoke_tool("ops_quality_reconcile", {"mode": mode})
            traces.append(t)
            plan.append({"step": "02", "title": kb_title, "status": "done" if t["ok"] else "failed",
                         "detail": "读取最近的检核结果" if mode == "alerts" else "按对账规则核对指标与科目"})
            if not t["ok"]:
                sections.append("本次读取失败，无法判断差异。请检查执行记录后再试。")
            else:
                r = t["result"]
                items = []
                visuals.append({"type": "kpi_strip", "items": items})
                if mode != "alerts":
                    stats = r["reconcile_summary"]
                    matched, count = stats["matched"], stats["mismatch_total"]
                    comparable = stats.get("comparable", matched + count)
                    rate = f"{matched / comparable:.1%}" if comparable else "无可比项"
                    items.extend([
                        {"label": "有效对账一致率", "value": rate, "sub": f"{matched}/{comparable} 项一致",
                         "tone": "ok" if comparable and not count else "warn"},
                        {"label": "待核验差异", "value": f"{count} 项",
                         "sub": f"P0 {stats['p0']} · P1 {stats['p1']}", "tone": "err" if count else "ok"},
                    ])
                    day = r.get("reconcile_ref_date") or ""
                    sections.append(f"### {day} 业财对账\n{comparable} 项有结果，{matched} 项一致，{count} 项有差异。")
                    if r.get("reconcile_incomplete"):
                        sections.append("部分数据采集失败，请先核实对账范围。")
                    mismatches = r["reconcile_mismatches"]
                    if mismatches:
                        top = mismatches[0]
                        values = [top["metric_val"], top["fin_val"]]
                        if None not in values:
                            visuals.append({
                                "type": "chart", "title": f"{top['rule_name']} · {top['unit']}",
                                "option": {
                                    "tooltip": {"trigger": "axis"},
                                    "grid": {"left": 12, "right": 24, "top": 36, "bottom": 16, "containLabel": True},
                                    "xAxis": {"type": "category", "data": ["指标余额", "总账余额"]},
                                    "yAxis": {"type": "value"},
                                    "series": [{"type": "bar", "barWidth": 46, "colorBy": "data", "data": values,
                                                "label": {"show": True, "position": "top"}}],
                                },
                            })
                    for row in mismatches[:5]:
                        amounts = ["缺数" if row[k] is None else f"{row[k]:,.2f} {row['unit']}"
                                   for k in ("metric_val", "fin_val", "diff")]
                        sections.append(f"- **{row['rule_name']}**　指标 {amounts[0]}，总账 {amounts[1]}，差额 {amounts[2]}。")
                        args = urllib.parse.urlencode({"rule": row["rule_id"], "date": day})
                        links.append({"label": f"核验{row['rule_name']}", "href": "reconcile.html?" + args})
                    if count:
                        sections.append("请核对指标取数范围、总账科目和记账日。当前差额不足以确定原因。")
                if mode != "reconcile":
                    summary = quality_rules.summary()
                    statuses = summary["by_status"]
                    total, passed = summary["active_rules"], statuses.get("pass", 0)
                    fail, errors = statuses.get("fail", 0), statuses.get("error", 0)
                    alerts = r["alerts_summary"]["total"]
                    items.extend([
                        {"label": "质量预警", "value": f"{alerts} 项", "sub": "最近记录", "tone": "warn" if alerts else "ok"},
                        {"label": "检核通过", "value": f"{passed}/{total}", "sub": f"{fail} 条未通过",
                         "tone": "warn" if fail or errors else "ok"},
                    ])
                    sections.append(f"### 数据质量\n启用 {total} 条规则，{passed} 条通过，{fail} 条未通过，"
                                    f"{errors} 条执行异常，{statuses.get('never', 0)} 条未运行。另有 {alerts} 项趋势预警。")
                    if fail:
                        links.append({"label": "排查未通过规则", "href": "rules.html?status=fail"})
                    if errors:
                        links.append({"label": "检查执行异常", "href": "rules.html?status=error"})
            links.extend([
                {"label": "打开业财对账核验", "href": "reconcile.html"},
                {"label": "查看检核规则", "href": "rules.html"},
                {"label": "查看月度质量报告", "href": "quality-report.html"},
            ])
            actions.extend([
                {"kind": "execute", "action": "refresh_reconcile", "label": "立即重新核验业财对账", "style": "primary", "payload": {}},
                {"kind": "execute", "action": "run_dq_rules", "label": "重新执行质量检核", "style": "secondary", "payload": {}},
                {"kind": "execute", "action": "generate_quality_report", "label": "一键刷新本月质量报告", "style": "secondary", "payload": {}},
                {"kind": "navigate", "label": "穿透血缘溯源 ↗", "href": "lineage.html", "style": "secondary"},
            ])
            suggestions.extend(["帮我做一次全栈自动运维体检", "查看 dwd.dwd_sts_dep 表结构与 7 层血缘", "在知识库中搜索业财对账白皮书"])

    # 4. Knowledge base search
    elif any(k in low for k in ("知识库", "文档", "手册", "规范", "白皮书", "sop", "制度")):
        kb_folder = "智能体与平台接入手册"
        kw = re.sub(r".*(?:搜索|查一下|查找|关于|知识库|文档|里的|中的)", "", q).strip(" ？?。.，,")
        if len(kw) > 12 or not kw:
            kw = "对账" if "对账" in q else ("血缘" if "血缘" in q else ("运维" if "运维" in q else ""))
        plan.append({"step": "02", "title": f"全文检索团队共享知识库（关键词：{kw or '全部'}）", "status": "done", "detail": "调用 kb_search 匹配文档标题与正文片段"})
        t = invoke_tool("kb_search", {"keyword": kw, "space": space})
        traces.append(t)
        if t["ok"]:
            docs = t["result"].get("documents") or []
            if docs:
                visuals.append({
                    "type": "table",
                    "title": f"知识库命中文档（共 {len(docs)} 篇）",
                    "columns": ["文档名称", "所属目录", "大小(B)"],
                    "rows": [{"文档名称": d["name"], "所属目录": d["folder_path"], "大小(B)": d["size_bytes"]} for d in docs[:6]],
                })
            lines = "\n".join(
                f"- **{d['name']}**（目录：`{d['folder_path']}`，大小 `{d['size_bytes']} B`）— {d.get('snippet') or '点击进入知识库预览全文'}"
                for d in docs[:6]
            ) or "- 未命中匹配文档，可在知识库中直接上传或浏览目录树。"
            sections.append(f"### 企业知识库检索结果（关键词：`{kw or '全部'}`，命中 {len(docs)} 篇）\n{lines}")
        links.append({"label": "打开企业知识库", "href": "kb.html"})
        actions.append({"kind": "navigate", "label": "进入共享知识库阅读全文 ↗", "href": "kb.html", "style": "primary"})
        suggestions.extend(["帮我检查并格式化一段数仓 SQL", "对比存款余额和贷款余额近 30 天趋势", "查看全息驾驶舱总览指标"])

    # 5. Ontology / Lineage / Table schema
    elif any(k in low for k in ("本体", "血缘", "表结构", "字段", "资产目录", "dwd_", "ods_", "主数据")):
        kb_folder = "数仓建模与SQL规范"
        tbl_m = re.search(r"\b(ods|dwd|dws|dim|ads|rec)\.([a-zA-Z0-9_]+)\b", q, re.I)
        if not tbl_m and ctx.get("table"):
            tbl_m = re.search(r"\b(ods|dwd|dws|dim|ads|rec)\.([a-zA-Z0-9_]+)\b", str(ctx.get("table")), re.I)
        if tbl_m:
            sc_nm, tb_nm = tbl_m.group(1).lower(), tbl_m.group(2).lower()
            kb_title = f"表结构与血缘探查_{sc_nm}_{tb_nm}"
            plan.append({"step": "02", "title": f"探查物理表 {sc_nm}.{tb_nm} 结构、脱敏样本与本体血缘", "status": "done", "detail": "并行调用 db_describe_table 与 dev_ontology_assets"})
            t1 = invoke_tool("db_describe_table", {"schema": sc_nm, "table": tb_nm})
            t2 = invoke_tool("dev_ontology_assets", {"keyword": tb_nm, "action": "search"})
            traces.extend([t1, t2])
            if t1["ok"]:
                cols = t1["result"].get("columns") or []
                visuals.append({
                    "type": "lineage_chain",
                    "title": f"{sc_nm}.{tb_nm} 全链路位置",
                    "nodes": [
                        {"layer": "ODS", "label": "贴源明细层"},
                        {"layer": sc_nm.upper(), "label": tb_nm, "tone": "info"},
                        {"layer": "DWS", "label": "dws_metric_val"},
                        {"layer": "BI/舱", "label": "指标查询 & 全息驾驶舱", "tone": "ok"},
                    ],
                })
                if cols:
                    visuals.append({
                        "type": "table",
                        "title": f"{sc_nm}.{tb_nm} 核心字段定义（共 {len(cols)} 列，展示前 8 列）",
                        "columns": ["字段名", "类型", "中文注释"],
                        "rows": [{"字段名": c["column_name"], "类型": c["column_type"], "中文注释": c.get("column_comment") or "—"} for c in cols[:8]],
                    })
                col_str = "、".join(f"`{c['column_name']}`({c.get('column_comment') or c['column_type']})" for c in cols[:10])
                sections.append(
                    f"### 物理表 `{sc_nm}.{tb_nm}` 结构与本体探查\n"
                    f"- 共 **{len(cols)}** 个物理字段，核心列：{col_str}{'…' if len(cols) > 10 else ''}\n"
                    f"- 已同步完成只读样本探查（前 5 行已脱敏）与本体语义关联，可直接穿透 7 层血缘图谱或进入明细分析。"
                )
            actions.extend([
                {"kind": "navigate", "label": "打开 7 层血缘定位此表 ↗", "href": f"lineage.html#node={sc_nm}.{tb_nm}", "style": "primary"},
                {"kind": "navigate", "label": "进入明细自助分析 ↗", "href": f"explore.html#schema={sc_nm}&table={tb_nm}", "style": "secondary"},
            ])
        else:
            kw = "存款" if "存款" in q else ("贷款" if "贷款" in q else ("科目" if "科目" in q else "CUST_ID"))
            kb_title = f"资产目录与本体检索_{kw}"
            plan.append({"step": "02", "title": f"检索资产目录、7 层血缘与企业本体（关键词：{kw}）", "status": "done", "detail": "调用 dev_ontology_assets 与 db_search_tables"})
            t1 = invoke_tool("dev_ontology_assets", {"keyword": kw, "action": "search"})
            t2 = invoke_tool("db_search_tables", {"keyword": kw})
            traces.extend([t1, t2])
            if t1["ok"]:
                thits = t1["result"].get("table_hits") or []
                if thits:
                    visuals.append({
                        "type": "table",
                        "title": f"资产目录匹配数据表（关键词：{kw}）",
                        "columns": ["层级/库", "表名", "业务中文名", "字段数"],
                        "rows": [{"层级/库": x.get("schema") or "-", "表名": x.get("table") or "-", "业务中文名": x.get("cn") or "业务表", "字段数": x.get("col_count") or "-"} for x in thits[:6]],
                    })
                lines = "\n".join(f"- `{x.get('schema')}.{x.get('table')}` — {x.get('cn') or '业务表'}（{x.get('col_count') or '-'} 列）" for x in thits[:6])
                sections.append(f"### 资产目录与本体语义检索（关键词：`{kw}`）\n{lines or '- 已返回本体匹配结果，详见下方工具卡片。'}")
            actions.extend([
                {"kind": "navigate", "label": "打开 7 层元数据血缘 ↗", "href": "lineage.html", "style": "primary"},
                {"kind": "navigate", "label": "打开企业本体图谱 ↗", "href": "ontology.html", "style": "secondary"},
            ])
        links.extend([
            {"label": "查看企业本体图谱", "href": "ontology.html"},
            {"label": "查看 7 层元数据血缘", "href": "lineage.html"},
            {"label": "打开资产目录", "href": "catalog.html"},
        ])
        suggestions.extend(["查询 dwd.dwd_sts_dep 表结构与样本", "对比存款余额和贷款余额近 30 天趋势", "查看全息驾驶舱总览"])

    # 6. Cockpit / Executive overview
    elif space != "warehouse" and any(k in low for k in ("驾驶舱", "大屏", "总控", "总览", "讲解", "汇报", "源启")):
        kb_title = "全息驾驶舱经营态势简报"
        plan.append({"step": "02", "title": "聚合全域驾驶舱 4 大主题实时指标", "status": "done", "detail": "调用 cockpit_inspect 同步经营、资产、对账与运维态势"})
        t = invoke_tool("cockpit_inspect")
        traces.append(t)
        if t["ok"]:
            r = t["result"]
            kpis = r.get("kpis") or []
            visuals.append({
                "type": "kpi_strip",
                "items": [{"label": k["label"], "value": k["display"], "sub": k.get("delta") or "", "tone": k.get("tone") or "info"} for k in kpis[:4]],
            })
            klines = "\n".join(f"- **{k['label']}**：`{k['display']}`（{k.get('delta') or '平稳'}）" for k in kpis[:6])
            sections.append(
                f"### 全息驾驶舱实时经营态势\n"
                f"- 当前在营主题舱 **{len(r.get('boards') or [])}** 个，均已接入实库指标与「源启」智能分章讲解。\n{klines}"
            )
        links.append({"label": "进入全息驾驶舱与数字人讲解", "href": "cockpit.html"})
        actions.append({"kind": "navigate", "label": "进入全息驾驶舱与数字人讲解 ↗", "href": "cockpit.html", "style": "primary"})
        suggestions.extend(["对比存款余额和贷款余额近 30 天趋势", "帮我做一次全栈自动运维体检", "检查当前业财对账差异"])

    elif space == "warehouse":
        raise ValueError("请提供数据表名，或选择血缘追踪、质量检核、调度排查等治理任务。")

    # 7. Default: Metric query (single or dual comparison!) + inline live chart
    else:
        dual_compare = ("存款" in q and "贷款" in q) or "存贷款走势" in q
        grp = "CURR_CD" if "币种" in q else ("ORG_ID" if ("机构" in q or "单位" in q) else "data_dt")
        days = 60 if "60" in q else (90 if "90" in q else 30)
        if dual_compare and grp == "data_dt":
            kb_title = "存贷款余额趋势对比分析"
            plan.append({"step": "02", "title": "并行查询「存款余额」与「贷款余额」多期走势", "status": "done", "detail": f"锁定基准币种 CNY，拉取近 {days} 日实库时序数据"})
            t1 = invoke_tool("data_metric_query", {"metric_code": "FC-DEP-02-0001-B", "group": "data_dt", "days": days})
            t2 = invoke_tool("data_metric_query", {"metric_code": "FC-CRD-02-0001-B", "group": "data_dt", "days": days})
            traces.extend([t1, t2])
            if t1["ok"] and t2["ok"]:
                r1, r2 = t1["result"], t2["result"]
                keys = r1.get("keys") or []
                s_dep = (r1.get("series") or {}).get("FC-DEP-02-0001-B") or []
                s_loan = (r2.get("series") or {}).get("FC-CRD-02-0001-B") or []
                dep_last = float(s_dep[-1] or 0) if s_dep else 0.0
                loan_last = float(s_loan[-1] or 0) if s_loan else 0.0
                dep_first = float(s_dep[0] or 0) if s_dep else dep_last
                dep_pct = round((dep_last - dep_first) / dep_first * 100, 1) if dep_first else 0.0
                ldr = round(loan_last / dep_last * 100, 1) if dep_last else 0.0
                visuals.append({
                    "type": "kpi_strip",
                    "items": [
                        {"label": "人民币存款余额", "value": _fmt_wan(dep_last), "sub": f"区间 {'+' if dep_pct >= 0 else ''}{dep_pct}%", "tone": "ok"},
                        {"label": "人民币贷款余额", "value": _fmt_wan(loan_last), "sub": f"近 {len(keys)} 期", "tone": "info"},
                        {"label": "期末存贷比", "value": f"{ldr}%", "sub": "同币种余额之比", "tone": "ok"},
                    ],
                })
                visuals.append({
                    "type": "chart",
                    "title": f"存款余额 vs 贷款余额趋势（CNY · 万元 · {r1['start_dt']} ~ {r1['end_dt']}）",
                    "option": {
                        "tooltip": {"trigger": "axis"},
                        "legend": {"data": ["存款余额(万元)", "贷款余额(万元)"], "top": 0, "textStyle": {"fontSize": 11}},
                        "grid": {"left": 56, "right": 18, "top": 30, "bottom": 24},
                        "xAxis": {"type": "category", "data": [str(k)[5:] for k in keys]},
                        "yAxis": {"type": "value"},
                        "series": [
                            {"name": "存款余额(万元)", "type": "line", "smooth": True, "symbol": "none", "data": [round(float(v or 0) / 1e4, 2) for v in s_dep]},
                            {"name": "贷款余额(万元)", "type": "line", "smooth": True, "symbol": "none", "data": [round(float(v or 0) / 1e4, 2) for v in s_loan]},
                        ],
                    },
                })
                sections.append(
                    f"### 存贷款规模对比洞察（人民币 CNY · `{r1['start_dt']} ~ {r1['end_dt']}`）\n"
                    f"- **最新存款余额**：**{_fmt_wan(dep_last)}**（区间变动 `{'+' if dep_pct >= 0 else ''}{dep_pct}%`）；**最新贷款余额**：**{_fmt_wan(loan_last)}**。\n"
                    f"- **流动性结构**：当前人民币存贷比 **{ldr}%**。"
                )
            actions.extend([
                {"kind": "navigate", "label": "带条件打开双指标查询 ↗", "href": "index.html#metric_code=FC-DEP-02-0001-B,FC-CRD-02-0001-B&CURR_CD=CNY", "style": "primary"},
                {"kind": "navigate", "label": "进入司库全息驾驶舱 ↗", "href": "cockpit.html", "style": "secondary"},
            ])
        else:
            kw = "贷款余额" if "贷款" in q else ("存款余额" if "存款" in q else ("准备金" if "准备金" in q else ("贴现" if "贴现" in q else ("存贷款比例" if "存贷比" in q else ""))))
            explicit_code = str(ctx.get("metric_code") or "").strip() if not kw else ""
            if space == "business" and not kw and not explicit_code:
                raise ValueError("未识别到业务指标，请用「添加指标」指定分析对象。")
            plan.append({"step": "02", "title": f"实时查询指标库并按 `{grp}` 维度聚合", "status": "done", "detail": f"调用 data_metric_query（窗口近 {days} 日）"})
            t1 = invoke_tool("data_metric_query", {"keyword": kw, "metric_code": explicit_code, "group": grp, "days": days})
            traces.append(t1)
            if t1["ok"] and t1["result"].get("metric"):
                r = t1["result"]
                m = r["metric"]
                kb_title = f"指标洞察_{m['name']}"
                series = (r.get("series") or {}).get(m["code"]) or []
                keys = r.get("keys") or []
                pairs = list(zip(keys, series))
                latest_k, latest_v = (pairs[-1] if pairs else ("-", 0))
                first_v = float(pairs[0][1] or 0) if pairs else float(latest_v or 0)
                chg = round((float(latest_v or 0) - first_v) / first_v * 100, 1) if first_v and grp == "data_dt" else None
                is_pct = (m.get("unit") == "%")
                fmt_val = (lambda v: f"{float(v or 0):.2f}%") if is_pct else _fmt_wan
                visuals.append({
                    "type": "kpi_strip",
                    "items": [
                        {"label": m["name"], "value": fmt_val(latest_v), "sub": f"最新 {latest_k}", "tone": "info"},
                        {"label": "统计维度", "value": grp, "sub": f"{r['currency_applied'] or '全币种'} · {len(pairs)} 组", "tone": "ok"},
                        {"label": "区间变化" if chg is not None else "数据窗口", "value": (f"{'+' if chg >= 0 else ''}{chg}%" if chg is not None else f"{r['start_dt'][5:]}~{r['end_dt'][5:]}"), "tone": "ok"},
                    ],
                })
                if pairs:
                    if grp == "CURR_CD":
                        visuals.append({
                            "type": "chart",
                            "title": f"{m['name']} · 按币种结构分布（万元）",
                            "option": {
                                "tooltip": {"trigger": "item", "formatter": "{b}: {c} 万 ({d}%)"},
                                "legend": {"bottom": 0, "textStyle": {"fontSize": 11}},
                                "series": [{"type": "pie", "radius": ["44%", "68%"], "center": ["50%", "44%"], "data": [{"name": str(k), "value": round(float(v or 0) / 1e4, 2)} for k, v in pairs]}],
                            },
                        })
                    elif grp == "ORG_ID":
                        visuals.append({
                            "type": "chart",
                            "title": f"{m['name']} · 按机构分布（万元）",
                            "option": {
                                "tooltip": {"trigger": "axis"},
                                "grid": {"left": 86, "right": 28, "top": 18, "bottom": 24},
                                "xAxis": {"type": "value"},
                                "yAxis": {"type": "category", "data": [str(k) for k, _ in pairs]},
                                "series": [{"type": "bar", "barMaxWidth": 18, "data": [round(float(v or 0) / 1e4, 2) for _, v in pairs], "itemStyle": {"borderRadius": [0, 5, 5, 0]}}],
                            },
                        })
                    else:
                        visuals.append({
                            "type": "chart",
                            "title": f"{m['name']} 走势（{m.get('unit') or '元'}{'/折万元' if not is_pct else ''}）",
                            "option": {
                                "tooltip": {"trigger": "axis"},
                                "grid": {"left": 56, "right": 18, "top": 20, "bottom": 24},
                                "xAxis": {"type": "category", "data": [str(k)[5:] for k, _ in pairs]},
                                "yAxis": {"type": "value"},
                                "series": [{"name": m["name"], "type": "line", "smooth": True, "symbol": "none", "areaStyle": {"opacity": 0.14}, "data": [round(float(v or 0), 2) if is_pct else round(float(v or 0) / 1e4, 2) for _, v in pairs]}],
                            },
                        })
                top_preview = "\n".join(f"- `{k}`：`{fmt_val(v)}`" for k, v in pairs[-6:])
                curr_tip = f"（已自动锁定基准币种 `{r['currency_applied']}`）" if r.get("currency_applied") else ""
                sections.append(
                    f"### 实时指标问数：`{m['name']}`（`{m['code']}`）\n"
                    f"- **查询窗口**：`{r['start_dt']} ~ {r['end_dt']}`，分组维度：`{grp}`{curr_tip}，最新一期（{latest_k}）数值为 **{fmt_val(latest_v)}**。\n"
                    f"- **近 6 组明细**：\n{top_preview}"
                )
                href_q = f"index.html#metric_code={m['code']}" + (f"&CURR_CD={r['currency_applied']}" if r.get("currency_applied") else "") + (f"&group={grp}" if grp != "data_dt" else "")
                actions.extend([
                    {"kind": "navigate", "label": f"在指标查询中深度下钻 {m['name']} ↗", "href": href_q, "style": "primary"},
                    {"kind": "navigate", "label": "查看此指标 7 层血缘 ↗", "href": f"lineage.html#node=metric.{m['code']}", "style": "secondary"},
                ])
            else:
                sections.append("没有匹配到指标，请补充指标名称、统计日期或币种。")
        links.extend([
            {"label": "打开指标自助拖拽查询", "href": "index.html"},
            {"label": "打开指标逻辑工作台", "href": "metrics.html"},
        ])
        suggestions.extend(["帮我做一次全栈自动运维体检", "检查当前业财对账差异并给出根因", "查看 dwd.dwd_sts_dep 表结构与本体关系"])

    return _save_turn(q, session_id, ctx, active_persona, plan, traces, links, suggestions, visuals,
                      actions, kb_folder, kb_title, "\n\n".join(sections), "deterministic_mcp_engine")


def _save_turn(q, session_id, ctx, active_persona, plan, traces, links, suggestions, visuals,
               actions, kb_folder, kb_title, answer, mode):
    space = ctx.get("space")
    if space in kb.SPACE_ROOTS and kb_folder not in kb.SPACE_ROOTS[space]:
        kb_folder = kb.SPACE_ROOTS[space][0]
    actions.append(_build_kb_save_action(kb_title, answer, folder=kb_folder))

    if space in ("business", "warehouse"):
        links, actions, suggestions = _workspace_actions(space, links, actions)

    total_ms = sum(int(t.get("elapsed_ms") or 0) for t in traces)
    plan.append({"step": "03", "title": "工具执行记录", "status": "done", "detail": f"共调用 {len(traces)} 次，总耗时 {total_ms} ms"})
    plan.append({"step": "04", "title": "整理下一步操作", "status": "done", "detail": f"已就绪 {len(actions)} 项一键可执行动作"})

    meta_obj = {
        "mode": mode,
        "persona": active_persona,
        "plan": plan,
        "visuals": visuals,
        "actions": actions,
        "page_context": ctx,
    }

    sid = session_id or f"sess-{uuid.uuid4().hex[:10]}"
    now = _now_iso()
    with _agent_conn() as conn:
        if not conn.execute("SELECT 1 FROM agent_sessions WHERE id=?", (sid,)).fetchone():
            conn.execute(
                "INSERT INTO agent_sessions(id, title, created_at, updated_at) VALUES (?, ?, ?, ?)",
                (sid, q[:28], now, now),
            )
        else:
            conn.execute("UPDATE agent_sessions SET updated_at=? WHERE id=?", (now, sid))
        conn.execute(
            "INSERT INTO agent_messages(id, session_id, role, content, created_at) VALUES (?, ?, 'user', ?, ?)",
            (f"m-{uuid.uuid4().hex[:10]}", sid, q, now),
        )
        conn.execute(
            "INSERT INTO agent_messages(id, session_id, role, content, tools_json, suggestions_json, links_json, meta_json, created_at) "
            "VALUES (?, ?, 'assistant', ?, ?, ?, ?, ?, ?)",
            (
                f"m-{uuid.uuid4().hex[:10]}",
                sid,
                answer,
                json.dumps(traces, ensure_ascii=False, default=str),
                json.dumps(suggestions[:4], ensure_ascii=False),
                json.dumps(links[:4], ensure_ascii=False),
                json.dumps(meta_obj, ensure_ascii=False, default=str),
                now,
            ),
        )

    return {
        "session_id": sid,
        "page_context": {"selection": ctx.get("selection", [])},
        "mode": mode,
        "persona": active_persona,
        "plan": plan,
        "answer": answer,
        "tools": traces,
        "visuals": visuals,
        "actions": actions,
        "suggestions": suggestions[:4],
        "links": links[:4],
        "created_at": now,
    }


def execute_action(action: str, payload: dict[str, Any] | None = None, actor: str = "智能体副驾驶") -> dict[str, Any]:
    """智能体真实动作执行器：让对话结论直接驱动平台落地（自愈巡检 / 沉淀知识库 / 重跑核验 / 生成月报）。"""
    act = str(action or "").strip().lower()
    p = dict(payload or {})
    t0 = time.perf_counter()

    if act == "run_ops_patrol":
        res = ops_engine.run_patrol(trigger_mode="agent_copilot", actor=actor)
        return {
            "ok": True,
            "action": act,
            "elapsed_ms": int((time.perf_counter() - t0) * 1000),
            "summary": f"已执行新一轮全栈巡检与自愈：自动闭环 {res.get('actions_auto', 0)} 项，累计省时 {res.get('saved_minutes', 0)} 分钟。",
            "link": {"label": "查看自动运维台账 ↗", "href": "ops.html"},
            "detail": {"run_id": res.get("run_id"), "actions_auto": res.get("actions_auto", 0)},
        }

    if act == "save_to_kb":
        name = str(p.get("name") or f"智能体诊断纪要_{dt.datetime.now(TZ_CN).strftime('%Y%m%d_%H%M')}.md").strip()
        if not name.endswith((".md", ".txt", ".sql")):
            name += ".md"
        content = str(p.get("content") or "# 智能体分析纪要\n").strip()
        folder_name = str(p.get("folder_name") or "").strip()
        folder_id = p.get("folder_id")
        if folder_id is None and folder_name:
            tree = kb.get_tree()
            for f in (tree.get("folders") or []):
                if f.get("name") == folder_name:
                    folder_id = f.get("id")
                    break
        saved = kb.save_uploaded_file(folder_id, name, content.encode("utf-8"), actor=actor)
        return {
            "ok": True,
            "action": act,
            "elapsed_ms": int((time.perf_counter() - t0) * 1000),
            "summary": f"已成功沉淀至企业共享知识库：《{saved.get('name', name)}》（{saved.get('size_bytes', 0)} B），已同步纳入全站检索。",
            "link": {"label": "在共享知识库中查看 ↗", "href": "kb.html"},
            "detail": {"file_id": saved.get("id"), "name": saved.get("name")},
        }

    if act == "refresh_reconcile":
        rec = reconcile.get_reconciliation(days=60, refresh=True, trigger_type="agent_copilot")
        s = rec.get("summary") or {}
        active_cnt = int(s.get("matched") or 0) + int(s.get("mismatch_total") or 0)
        rate = round(int(s.get("matched") or 0) / active_cnt * 100, 1) if active_cnt else 100.0
        return {
            "ok": True,
            "action": act,
            "elapsed_ms": int((time.perf_counter() - t0) * 1000),
            "summary": f"业财对账复核完成（基准日 {rec.get('ref_date')}）：有效一致率 {rate}%（一致 {s.get('matched', 0)} / 差异 {s.get('mismatch_total', 0)} 项）。",
            "link": {"label": "打开业财对账明细 ↗", "href": "reconcile.html"},
            "detail": s,
        }

    if act == "run_dq_rules":
        res = quality_rules.run_all(trigger="agent_copilot")
        return {
            "ok": True,
            "action": act,
            "elapsed_ms": int((time.perf_counter() - t0) * 1000),
            "summary": f"检核规则重跑完成：共检核 {res.get('rule_count', 0)} 条，通过 {res.get('pass_cnt', 0)} 条，未通过 {res.get('fail_cnt', 0)} 条。",
            "link": {"label": "打开检核规则中心 ↗", "href": "rules.html"},
            "detail": res,
        }

    if act == "generate_quality_report":
        cur_m = dt.date.today().strftime("%Y-%m")
        rep = quality_report.generate_report(month=cur_m, force=True, use_ai=False)
        return {
            "ok": True,
            "action": act,
            "elapsed_ms": int((time.perf_counter() - t0) * 1000),
            "summary": f"已重新汇总生成《{rep.get('title') or cur_m + '数据质量月度报告'}》，支持在线预览及 Word/Excel/Markdown 一键导出。",
            "link": {"label": "打开质量月度报告 ↗", "href": "quality-report.html"},
            "detail": {"month": cur_m},
        }

    raise ValueError(f"不支持的智能体动作：{act}")


def global_search(q: str = "", limit: int = 24, space: str | None = None) -> dict[str, Any]:
    """全域 ⌘K 统一智能检索：模块导航 + 端到端闭环场景 + 活跃指标 + 资产表 + 知识库文档 + 企业技能。"""
    kw = str(q or "").strip().lower()
    groups: list[dict[str, Any]] = []

    warnings = []
    # 空搜索展示完整功能目录，不依赖业务库。精确命中页名优先于描述。
    matches = []
    warehouse = space == "warehouse"
    for group, name, page in navigation.pages():
        if space and page.space not in (space, "shared"):
            continue
        title, description, href = page.title, page.description, page.href
        if warehouse and page.space == "shared":
            href += "?space=warehouse"
            group = "资产治理与管理"
            if page.key == "reports":
                title = name = "治理报告"
                description = "生成和导出检核与运维报告"
            if page.key == "portal":
                title = name = "资产治理与管理"
                description = "查看规则检核、问题表和下游指标"
        elif page.key == "portal":
            title = name = "资产分析与应用"
            description = "查询指标、比较趋势和创建分析应用"
            href += "#desk"
        fields = (title, page.key, name, group, description)
        rank = next((i for i, value in enumerate(fields) if kw in value.lower()), None)
        if rank is not None:
            matches.append((rank, {"title": title, "sub": description, "href": href, "badge": group}))
    if not warehouse and kw and any(kw in text for text in ("智能空间", "自动巡检", "业财核验")):
        matches.append((0, {"title": "分析智能体", "sub": "委托问数分析师或业财审计官执行任务",
                            "href": "portal.html", "badge": "决策与协作"}))
    if matches:
        matches.sort(key=lambda match: match[0])
        groups.append({"category": "平台功能", "items": [item for _, item in matches]})
    if not kw:
        return {"query": q, "groups": groups}

    journeys = [
        {"title": "核验业财对账差异", "sub": "按科目核对差额和错期情况", "href": "reconcile.html", "badge": "对账"},
        {"title": "对比存贷款趋势", "sub": "对比近 30 天存款和贷款余额", "href": "agent.html?prompt=" + urllib.request.quote("对比存款余额和贷款余额近 30 天趋势"), "badge": "问数"},
        {"title": "检查运维情况", "sub": "查看调度、质量和应用服务状态", "href": "agent.html?prompt=" + urllib.request.quote("帮我做一次全栈自动运维体检"), "badge": "巡检"},
    ]
    if space:
        journeys = journeys[2:] if warehouse else journeys[:2]
        if warehouse:
            for task in journeys:
                task["href"] += "&space=warehouse"
    j_hits = [x for x in journeys if kw in x["title"] or kw in x["sub"]]
    if j_hits:
        groups.append({"category": "常用任务", "items": j_hits})

    # 3. Live metrics
    try:
        cat = query.catalog()
        met_hits = [
            {
                "title": f"{m.get('metric_name') or m['metric_code']}",
                "sub": f"{m['metric_code']} · {m.get('lvl1_type') or ''} / {m.get('lvl2_type') or ''} · 最新 {m.get('max_dt') or ''}",
                "href": (f"metrics.html?space=warehouse#status=all&code={m['metric_code']}" if warehouse
                         else f"index.html#metric_code={m['metric_code']}&CURR_CD=CNY"),
                "badge": "活跃指标",
            }
            for m in cat
            if (not kw) or kw in str(m.get("metric_name") or "").lower() or kw in str(m.get("metric_code") or "").lower()
        ]
        if met_hits:
            groups.append({"category": "指标口径" if warehouse else "活跃指标（点击直达查数）", "items": met_hits[:6]})
    except Exception:
        warnings.append("指标查询暂不可用")

    # 4. Catalog tables (when searching)
    if kw and space != "business":
        try:
            tbls = governance.search_tables(kw=kw, page=1, page_size=6)
            t_hits = [
                {
                    "title": f"{x.get('schema')}.{x.get('table')}",
                    "sub": f"{x.get('cn') or '物理数据表'} · {x.get('col_count') or 0} 列 · 上游 {x.get('up_count') or 0} / 下游 {x.get('down_count') or 0}",
                    "href": f"lineage.html#node={x.get('schema')}.{x.get('table')}",
                    "badge": str(x.get("layer") or "表").upper(),
                }
                for x in (tbls.get("items") or [])[:5]
            ]
            if t_hits:
                groups.append({"category": "数据资产表（点击直达血缘）", "items": t_hits})
        except Exception:
            warnings.append("资产目录暂不可用")

    # 5. Knowledge Base documents
    try:
        docs = kb.search_documents(kw, limit=5, space=space)
        if docs:
            groups.append({
                "category": "企业共享知识库",
                "items": [
                    {"title": d["name"], "sub": f"{d.get('folder_path') or '根目录'} · {d.get('snippet') or ''}"[:72], "href": f"kb.html?file={d['id']}" + ("&space=warehouse" if warehouse else ""), "badge": "知识文档"}
                    for d in docs[:5]
                ],
            })
    except Exception:
        warnings.append("知识库暂不可用")

    # 6. Enterprise Skills (when searching)
    if kw and space != "business":
        sk = list_skills(keyword=kw)
        s_hits = [
            {"title": s.get("name") or s.get("id"), "sub": (s.get("description") or "")[:72], "href": "agent.html?space=warehouse&tab=skills&kw=" + urllib.request.quote(s.get("name") or s["id"]), "badge": s.get("category") or "技能"}
            for s in (sk.get("skills") or [])[:4]
        ]
        if s_hits:
            groups.append({"category": "智能体企业技能（SKILL.md）", "items": s_hits})

    return {"query": q, "groups": groups, "warnings": warnings}


def get_value_chain() -> dict[str, Any]:
    """5 阶段企业数据资产价值闭环实况：串联开发、治理、消费、质控自愈与知识智能。"""
    cat_ov = {}
    try:
        cat_ov = governance.catalog_overview()
    except Exception:
        pass
    meta = cat_ov.get("meta") or {}
    lmeta = cat_ov.get("lineage_meta") or {}
    smeta = cat_ov.get("standards_meta") or {}
    ops_d = ops_engine.get_dashboard()
    ops_v = ops_d.get("value") or {}
    rec_s = ((ops_d.get("snapshot") or {}).get("reconcile") or {}).get("summary") or {}
    active_rc = int(rec_s.get("matched") or 0) + int(rec_s.get("mismatch_total") or 0)
    rc_rate = round(int(rec_s.get("matched") or 0) / active_rc * 100, 1) if active_rc else 100.0
    cat_metrics = []
    try:
        cat_metrics = query.catalog()
    except Exception:
        pass
    kb_docs = kb.search_documents("", limit=50)
    bulu_tasks = bulu.list_tasks()
    qr_sum = quality_rules.summary()

    stages = [
        {
            "step": "01",
            "id": "build",
            "name": "数仓研发与血缘",
            "metric": f"{lmeta.get('col_lineage_count', 28329):,} 条字段血缘",
            "sub": "SQL 红线体检 · AST 血缘 · 标准化 ETL",
            "links": [
                {"label": "数仓研发", "href": "devstudio.html"},
                {"label": "7 层血缘", "href": "lineage.html"},
            ],
        },
        {
            "step": "02",
            "id": "govern",
            "name": "资产目录与标准",
            "metric": f"{meta.get('total_tables', 1605):,} 表 · {smeta.get('element_count', 3349):,} 标准",
            "sub": "资产目录 · 主数据 · 本体 · 111 统一维度",
            "links": [
                {"label": "资产目录", "href": "catalog.html"},
                {"label": "本体图谱", "href": "ontology.html"},
                {"label": "维度管理", "href": "dimensions.html"},
            ],
        },
        {
            "step": "03",
            "id": "consume",
            "name": "指标消费与洞察",
            "metric": f"{len(cat_metrics)} 活跃指标 · 3 业务舱",
            "sub": "多维自助分析 · 明细下钻 · 全息大屏",
            "links": [
                {"label": "指标体系树", "href": "mindmap.html"},
                {"label": "指标查询", "href": "index.html"},
                {"label": "明细分析", "href": "explore.html"},
            ],
        },
        {
            "step": "04",
            "id": "guard",
            "name": "对账质控与自愈",
            "metric": f"对账 {rc_rate}% · 闭环 {ops_v.get('total_healed', 0)} 项",
            "sub": f"{qr_sum.get('total_rules', 22)} 检核规则 · {len(bulu_tasks)} 补录任务 · 5 引擎自愈",
            "links": [
                {"label": "业财对账", "href": "reconcile.html"},
                {"label": "自动运维", "href": "ops.html"},
                {"label": "数据补录", "href": "bulu.html"},
            ],
        },
        {
            "step": "05",
            "id": "knowledge",
            "name": "知识沉淀与智能体",
            "metric": f"13 MCP · 46 技能 · {len(kb_docs)} 知识文档",
            "sub": "随行副驾驶 · 数据转知识 · 月度质量闭环",
            "links": [
                {"label": "动态活报告", "href": "reports.html"},
                {"label": "数据智能体", "href": "agent.html"},
                {"label": "共享知识库", "href": "kb.html"},
            ],
        },
    ]

    journeys = [
        {
            "id": "anomaly_loop",
            "badge": "推荐路线 1",
            "title": "经营异动 → 业财核验 → 血缘溯源 → 自动自愈 → 知识沉淀",
            "desc": "实时发现「存放央行准备金余额 -17.35万」单日偏离，一键唤起审计智能体溯源调账凭证并沉淀复盘文档。",
            "primary_href": "reconcile.html",
            "primary_label": "进入业财对账追踪",
            "copilot_prompt": "检查当前业财对账差异并给出根因与处置建议",
        },
        {
            "id": "ask_to_dev",
            "badge": "推荐路线 2",
            "title": "自然语言问数 → 双指标出图 → 7 层血缘 → 数仓 SQL 规范化",
            "desc": "一句话生成存贷款双线趋势图，一键穿透至底层物理表与字段级 AST 血缘并执行红线体检。",
            "primary_href": "agent.html",
            "primary_label": "打开智能体工作台",
            "copilot_prompt": "对比存款余额和贷款余额近 30 天趋势",
        },
        {
            "id": "ops_to_report",
            "badge": "推荐路线 3",
            "title": "全栈自动运维体检 → 一键自治巡检 → 自动生成月度质量报告",
            "desc": "智能体联动调度、质量、对账、服务与 bf 归档五大引擎自动闭环，实时产出可下载 Word/Excel 月报。",
            "primary_href": "ops.html",
            "primary_label": "进入自动运维中心",
            "copilot_prompt": "帮我做一次全栈自动运维体检",
        },
    ]

    return {"stages": stages, "journeys": journeys}


def _session_scope(space):
    # 旧会话按首个应答的专员归类，保留已有历史。新会话显式记录发起空间。
    if space is None:
        return "", ()
    return """ WHERE COALESCE((
        SELECT COALESCE(json_extract(meta_json,'$.page_context.space'),
          CASE WHEN json_extract(meta_json,'$.persona.id') IN ('ops','architect')
               THEN 'warehouse' ELSE 'business' END)
        FROM agent_messages WHERE session_id=agent_sessions.id AND role='assistant'
        ORDER BY created_at, rowid LIMIT 1), 'business')=?""", (space,)


def list_sessions(limit: int = 20, space: str | None = None) -> list[dict[str, Any]]:
    clause, params = _session_scope(space)
    with _agent_conn() as conn:
        rows = conn.execute(
            "SELECT id, title, created_at, updated_at FROM agent_sessions" + clause + " ORDER BY updated_at DESC LIMIT ?",
            (*params, max(1, min(100, int(limit)))),
        ).fetchall()
        return [dict(r) for r in rows]


def get_session_messages(session_id: str) -> list[dict[str, Any]]:
    with _agent_conn() as conn:
        rows = conn.execute(
            "SELECT id, role, content, tools_json, suggestions_json, links_json, meta_json, created_at "
            "FROM agent_messages WHERE session_id=? ORDER BY created_at ASC",
            (session_id,),
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["tools"] = json.loads(d.pop("tools_json", "[]") or "[]")
            d["suggestions"] = json.loads(d.pop("suggestions_json", "[]") or "[]")
            d["links"] = json.loads(d.pop("links_json", "[]") or "[]")
            meta = json.loads(d.pop("meta_json", "{}") or "{}")
            d["mode"] = meta.get("mode")
            d["page_context"] = {"selection": (meta.get("page_context") or {}).get("selection", [])}
            d["persona"] = meta.get("persona")
            d["plan"] = meta.get("plan") or []
            d["visuals"] = meta.get("visuals") or []
            d["actions"] = meta.get("actions") or []
            out.append(d)
        return out


def delete_session(session_id: str) -> bool:
    with _agent_conn() as conn:
        conn.execute("DELETE FROM agent_messages WHERE session_id=?", (session_id,))
        cur = conn.execute("DELETE FROM agent_sessions WHERE id=?", (session_id,))
        return cur.rowcount > 0


def clear_sessions(space: str | None = None) -> int:
    clause, params = _session_scope(space)
    with _agent_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        ids = conn.execute("SELECT id FROM agent_sessions" + clause, params).fetchall()
        conn.executemany("DELETE FROM agent_messages WHERE session_id=?", ids)
        conn.executemany("DELETE FROM agent_sessions WHERE id=?", ids)
        return len(ids)


def get_overview() -> dict[str, Any]:
    cfg = app_config.ai_llm_config(agent=True)
    sk = list_skills()
    return {
        "engine_mode": ("deepseek_harness" if harness_runtime.worker.ready() else "harness_unavailable")
                        if cfg.get("api_key") else "deterministic_mcp_engine",
        "model": cfg.get("model") if cfg.get("api_key") else "",
        "harness_version": harness_runtime.worker.DSH_TAG if cfg.get("api_key") else "",
        "personas": list(AGENT_PERSONAS.values()),
        "tool_count": len(MCP_TOOLS),
        "platform_tool_count": sum(1 for t in MCP_TOOLS if t["server"] == "platform_mcp"),
        "db_tool_count": sum(1 for t in MCP_TOOLS if t["server"] == "cross_db_mcp"),
        "skill_count": sk.get("total", 0),
        "skill_categories": sk.get("categories") or [],
        "workspace_files": list_workspace_files(),
        "tools": MCP_TOOLS,
        "sessions": list_sessions(limit=20),
    }
