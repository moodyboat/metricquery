# -*- coding: utf-8 -*-
"""自动运维智能体 — 持久化台账与每日价值统计存储（SQLite WAL）。

无外部依赖，线程/进程安全，全程记录巡检轮次、真实执行动作、可回滚 SQL、问题工单、
数据接口自动审批流水与每日 ROI 节省工时统计。
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from . import app_config

TZ_CN = dt.timezone(dt.timedelta(hours=8))

DEFAULT_POLICY: dict[str, Any] = {
    "auto_dsmp_gate_fix": True,          # 调度元数据门禁缺陷自动备份修复
    "auto_dsmp_zombie_recover": True,    # 0 子任务僵尸实例自动唤醒
    "auto_dsmp_failure_rerun": True,     # 非风控可自愈失败实例自动原生重跑（上限 2 次）
    "auto_quality_refresh": True,        # 跑批自愈后自动触发质量/对账复扫消警
    "auto_reconcile_proof": True,        # 业财对账差异自动源表 proof 验算 + AI 归因
    "auto_tech_service_heal": True,      # 应用服务假死自动拉起（单服务 60 分钟熔断）
    "auto_tmp_migrate_bf": True,         # tmp 库超 7 天无引用临时表自动无损异动至 bf 库
    "auto_biz_bak_migrate_bf": False,    # 业务库违规备份表默认人工确认后无损迁入 bf（可开启）
    "tmp_min_age_days": 7,               # tmp 异动最短静默天数
    "tmp_auto_max_tables_per_run": 8,    # 单轮自动异动上限，防 I/O 抖动
    "tmp_auto_max_rows": 5_000_000,      # 自动异动单表行数上限，超大表交前台一键确认
    "dsmp_max_auto_reruns_per_inst": 2,  # 同实例自动重跑上限
    "service_heal_cooldown_minutes": 60, # 自研应用自动重启熔断冷却时间（分钟）
    "ai_brief_enabled": True,            # 自动生成根因诊断与每日价值简报
}

SAVED_MINUTES_BY_ACTION: dict[str, int] = {
    "das_approve_publish": 10,
    "das_approve_offline": 8,
    "dsmp_gate_fix": 25,
    "dsmp_zombie_recover": 20,
    "dsmp_rerun_failure": 15,
    "quality_refresh": 8,
    "quality_upstream_rerun": 20,
    "reconcile_refresh": 10,
    "reconcile_proof_diag": 15,
    "tech_service_restart": 20,
    "tech_log_diag": 12,
    "bf_migrate_table": 12,
    "bf_restore_table": 10,
}

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA busy_timeout=10000;

CREATE TABLE IF NOT EXISTS ops_config (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    updated_by TEXT NOT NULL DEFAULT 'system'
);

CREATE TABLE IF NOT EXISTS ops_runs (
    id TEXT PRIMARY KEY,
    run_date TEXT NOT NULL,
    trigger_mode TEXT NOT NULL,
    scope TEXT NOT NULL,
    actor TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    actions_auto INTEGER NOT NULL DEFAULT 0,
    actions_manual INTEGER NOT NULL DEFAULT 0,
    issues_open INTEGER NOT NULL DEFAULT 0,
    saved_minutes INTEGER NOT NULL DEFAULT 0,
    summary_text TEXT NOT NULL DEFAULT '',
    ai_brief TEXT NOT NULL DEFAULT '',
    snapshot_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_ops_runs_date ON ops_runs(run_date DESC, started_at DESC);

CREATE TABLE IF NOT EXISTS ops_actions (
    id TEXT PRIMARY KEY,
    run_id TEXT,
    action_date TEXT NOT NULL,
    category TEXT NOT NULL,
    action_type TEXT NOT NULL,
    target TEXT NOT NULL,
    mode TEXT NOT NULL,
    actor TEXT NOT NULL,
    status TEXT NOT NULL,
    summary TEXT NOT NULL,
    before_json TEXT NOT NULL DEFAULT '{}',
    after_json TEXT NOT NULL DEFAULT '{}',
    rollback_sql TEXT NOT NULL DEFAULT '',
    saved_minutes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ops_actions_date ON ops_actions(action_date DESC, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_actions_cat ON ops_actions(category, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ops_actions_target ON ops_actions(action_type, target, created_at DESC);

CREATE TABLE IF NOT EXISTS ops_issues (
    issue_key TEXT PRIMARY KEY,
    category TEXT NOT NULL,
    severity TEXT NOT NULL,
    title TEXT NOT NULL,
    target TEXT NOT NULL,
    status TEXT NOT NULL,
    detail_json TEXT NOT NULL DEFAULT '{}',
    ai_diagnosis TEXT NOT NULL DEFAULT '',
    suggested_action TEXT NOT NULL DEFAULT '',
    last_action_id TEXT NOT NULL DEFAULT '',
    occurrences INTEGER NOT NULL DEFAULT 1,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    resolved_at TEXT,
    resolved_by TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_ops_issues_status ON ops_issues(status, severity, last_seen_at DESC);

CREATE TABLE IF NOT EXISTS ops_das_events (
    event_key TEXT PRIMARY KEY,
    audit_id TEXT NOT NULL,
    interface_id TEXT NOT NULL,
    api_name TEXT NOT NULL DEFAULT '',
    version TEXT NOT NULL DEFAULT '',
    audit_type TEXT NOT NULL DEFAULT '0',
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    completed_at TEXT NOT NULL,
    event_date TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ops_das_date ON ops_das_events(completed_at DESC);

CREATE TABLE IF NOT EXISTS ops_daily_briefs (
    stat_date TEXT PRIMARY KEY,
    brief_text TEXT NOT NULL,
    generated_at TEXT NOT NULL
);
"""


def now_cn() -> dt.datetime:
    return dt.datetime.now(TZ_CN)


def now_iso() -> str:
    return now_cn().isoformat(timespec="seconds")


def today_str() -> str:
    return now_cn().strftime("%Y-%m-%d")


def new_id(prefix: str) -> str:
    return f"{prefix}-{now_cn().strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"


class OpsStore:
    def __init__(self, db_path: str | Path | None = None):
        self.db_path = Path(db_path) if db_path else app_config.ops_db_path()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(str(self.db_path), timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)

    # ---------- Policy ----------
    def get_policy(self) -> dict[str, Any]:
        policy = dict(DEFAULT_POLICY)
        with self.connect() as conn:
            row = conn.execute(
                "SELECT value_json FROM ops_config WHERE key='policy'"
            ).fetchone()
            if row:
                try:
                    saved = json.loads(row["value_json"])
                    if isinstance(saved, dict):
                        for k, v in saved.items():
                            if k in policy:
                                policy[k] = v
                except ValueError:
                    pass
        return policy

    def save_policy(self, patch: dict[str, Any], actor: str = "admin") -> dict[str, Any]:
        cur = self.get_policy()
        for k, v in (patch or {}).items():
            if k not in DEFAULT_POLICY:
                continue
            default_val = DEFAULT_POLICY[k]
            if isinstance(default_val, bool):
                cur[k] = bool(v)
            elif isinstance(default_val, int):
                try:
                    iv = int(v)
                except (TypeError, ValueError):
                    continue
                bounds = {
                    "tmp_min_age_days": (1, 90),
                    "tmp_auto_max_tables_per_run": (1, 50),
                    "tmp_auto_max_rows": (10_000, 50_000_000),
                    "dsmp_max_auto_reruns_per_inst": (1, 5),
                    "service_heal_cooldown_minutes": (10, 1440),
                }
                lo, hi = bounds.get(k, (0, 10**9))
                cur[k] = max(lo, min(hi, iv))
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO ops_config(key, value_json, updated_at, updated_by)
                VALUES ('policy', ?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value_json=excluded.value_json,
                    updated_at=excluded.updated_at,
                    updated_by=excluded.updated_by
                """,
                (json.dumps(cur, ensure_ascii=False), now_iso(), actor),
            )
        return cur

    # ---------- Runs ----------
    def start_run(self, trigger_mode: str, scope: str, actor: str) -> str:
        run_id = new_id("run")
        ts = now_iso()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO ops_runs(id, run_date, trigger_mode, scope, actor, started_at, status)
                VALUES (?, ?, ?, ?, ?, ?, 'running')
                """,
                (run_id, ts[:10], trigger_mode, scope, actor, ts),
            )
        return run_id

    def finish_run(
        self,
        run_id: str,
        status: str,
        summary_text: str,
        snapshot: dict[str, Any],
        ai_brief: str = "",
        actions_auto: int = 0,
        actions_manual: int = 0,
        issues_open: int = 0,
        saved_minutes: int = 0,
    ) -> None:
        ts = now_iso()
        with self.connect() as conn:
            conn.execute(
                """
                UPDATE ops_runs
                SET finished_at=?, status=?, actions_auto=?, actions_manual=?,
                    issues_open=?, saved_minutes=?, summary_text=?, ai_brief=?, snapshot_json=?
                WHERE id=?
                """,
                (
                    ts,
                    status,
                    int(actions_auto),
                    int(actions_manual),
                    int(issues_open),
                    int(saved_minutes),
                    summary_text,
                    ai_brief,
                    json.dumps(snapshot, ensure_ascii=False, default=str),
                    run_id,
                ),
            )
            if ai_brief:
                conn.execute(
                    """
                    INSERT INTO ops_daily_briefs(stat_date, brief_text, generated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(stat_date) DO UPDATE SET
                        brief_text=excluded.brief_text,
                        generated_at=excluded.generated_at
                    """,
                    (ts[:10], ai_brief, ts),
                )

    def get_latest_run(self) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM ops_runs ORDER BY started_at DESC LIMIT 1"
            ).fetchone()
            if not row:
                return None
            d = dict(row)
            try:
                d["snapshot"] = json.loads(d.pop("snapshot_json", "{}"))
            except ValueError:
                d["snapshot"] = {}
            return d

    def list_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT id, run_date, trigger_mode, scope, actor, started_at, finished_at,
                       status, actions_auto, actions_manual, issues_open, saved_minutes,
                       summary_text, ai_brief
                FROM ops_runs
                ORDER BY started_at DESC
                LIMIT ?
                """,
                (max(1, min(100, int(limit))),),
            ).fetchall()
            return [dict(r) for r in rows]

    # ---------- Actions ----------
    def record_action(
        self,
        *,
        category: str,
        action_type: str,
        target: str,
        mode: str,
        actor: str,
        status: str,
        summary: str,
        before: dict[str, Any] | None = None,
        after: dict[str, Any] | None = None,
        rollback_sql: str = "",
        run_id: str = "",
        saved_minutes: int | None = None,
        created_at: str | None = None,
    ) -> str:
        aid = new_id("act")
        ts = created_at or now_iso()
        if saved_minutes is None:
            saved_minutes = SAVED_MINUTES_BY_ACTION.get(action_type, 10) if status == "success" else 0
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO ops_actions(
                    id, run_id, action_date, category, action_type, target, mode, actor,
                    status, summary, before_json, after_json, rollback_sql, saved_minutes, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    aid,
                    run_id,
                    ts[:10],
                    category,
                    action_type,
                    target,
                    mode,
                    actor,
                    status,
                    summary,
                    json.dumps(before or {}, ensure_ascii=False, default=str),
                    json.dumps(after or {}, ensure_ascii=False, default=str),
                    rollback_sql,
                    int(saved_minutes),
                    ts,
                ),
            )
        return aid

    def count_recent_actions(
        self, action_type: str, target: str, minutes: int = 60, status: str | None = None
    ) -> int:
        cutoff = (now_cn() - dt.timedelta(minutes=minutes)).isoformat(timespec="seconds")
        sql = "SELECT COUNT(*) FROM ops_actions WHERE action_type=? AND target=? AND created_at>=?"
        params: list[Any] = [action_type, target, cutoff]
        if status:
            sql += " AND status=?"
            params.append(status)
        with self.connect() as conn:
            return int(conn.execute(sql, params).fetchone()[0])

    def list_actions(
        self, category: str = "", status: str = "", limit: int = 80
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM ops_actions WHERE 1=1"
        params: list[Any] = []
        if category:
            sql += " AND category=?"
            params.append(category)
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY created_at DESC LIMIT ?"
        params.append(max(1, min(300, int(limit))))
        with self.connect() as conn:
            rows = conn.execute(sql, params).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                for jf, key in (("before_json", "before"), ("after_json", "after")):
                    try:
                        d[key] = json.loads(d.pop(jf, "{}"))
                    except ValueError:
                        d[key] = {}
                out.append(d)
            return out

    def get_action(self, action_id: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            r = conn.execute("SELECT * FROM ops_actions WHERE id=?", (action_id,)).fetchone()
            if not r:
                return None
            d = dict(r)
            for jf, key in (("before_json", "before"), ("after_json", "after")):
                try:
                    d[key] = json.loads(d.pop(jf, "{}"))
                except ValueError:
                    d[key] = {}
            return d

    # ---------- Issues ----------
    def upsert_issue(
        self,
        *,
        issue_key: str,
        category: str,
        severity: str,
        title: str,
        target: str,
        detail: dict[str, Any],
        ai_diagnosis: str = "",
        suggested_action: str = "",
        status: str = "open",
        last_action_id: str = "",
    ) -> None:
        ts = now_iso()
        with self.connect() as conn:
            existing = conn.execute(
                "SELECT status, occurrences, ai_diagnosis FROM ops_issues WHERE issue_key=?",
                (issue_key,),
            ).fetchone()
            if existing:
                next_status = existing["status"]
                if existing["status"] == "ignored" and status == "open":
                    next_status = "ignored"
                elif status in ("auto_resolved", "resolved", "open"):
                    next_status = status
                diag = ai_diagnosis or existing["ai_diagnosis"] or ""
                resolved_at = ts if next_status in ("auto_resolved", "resolved") else None
                conn.execute(
                    """
                    UPDATE ops_issues
                    SET category=?, severity=?, title=?, target=?, status=?, detail_json=?,
                        ai_diagnosis=?, suggested_action=?,
                        last_action_id=CASE WHEN ?!='' THEN ? ELSE last_action_id END,
                        occurrences=occurrences+1, last_seen_at=?,
                        resolved_at=COALESCE(?, resolved_at)
                    WHERE issue_key=?
                    """,
                    (
                        category, severity, title, target, next_status,
                        json.dumps(detail, ensure_ascii=False, default=str),
                        diag, suggested_action, last_action_id, last_action_id,
                        ts, resolved_at, issue_key,
                    ),
                )
            else:
                resolved_at = ts if status in ("auto_resolved", "resolved") else None
                conn.execute(
                    """
                    INSERT INTO ops_issues(
                        issue_key, category, severity, title, target, status, detail_json,
                        ai_diagnosis, suggested_action, last_action_id, occurrences,
                        first_seen_at, last_seen_at, resolved_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
                    """,
                    (
                        issue_key, category, severity, title, target, status,
                        json.dumps(detail, ensure_ascii=False, default=str),
                        ai_diagnosis, suggested_action, last_action_id, ts, ts, resolved_at,
                    ),
                )

    def resolve_missing_issues(
        self, category: str, active_keys: set[str], resolved_by: str = "auto-verify"
    ) -> int:
        ts = now_iso()
        closed = 0
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT issue_key FROM ops_issues WHERE category=? AND status='open'",
                (category,),
            ).fetchall()
            for r in rows:
                if r["issue_key"] not in active_keys:
                    conn.execute(
                        "UPDATE ops_issues SET status='auto_resolved', resolved_at=?, resolved_by=? WHERE issue_key=?",
                        (ts, resolved_by, r["issue_key"]),
                    )
                    closed += 1
        return closed

    def update_issue_status(self, issue_key: str, status: str, actor: str, note: str = "") -> bool:
        if status not in ("open", "resolved", "ignored", "auto_resolved"):
            raise ValueError("无效的工单状态")
        ts = now_iso()
        with self.connect() as conn:
            row = conn.execute(
                "SELECT detail_json FROM ops_issues WHERE issue_key=?", (issue_key,)
            ).fetchone()
            if not row:
                return False
            try:
                detail = json.loads(row["detail_json"] or "{}")
            except ValueError:
                detail = {}
            if note:
                detail["operator_note"] = note
            resolved_at = ts if status in ("resolved", "auto_resolved", "ignored") else None
            conn.execute(
                "UPDATE ops_issues SET status=?, resolved_at=?, resolved_by=?, detail_json=? WHERE issue_key=?",
                (status, resolved_at, actor, json.dumps(detail, ensure_ascii=False), issue_key),
            )
            return True

    def list_issues(self, category: str = "", status: str = "", limit: int = 120) -> list[dict[str, Any]]:
        sql = "SELECT * FROM ops_issues WHERE 1=1"
        params: list[Any] = []
        if category:
            sql += " AND category=?"
            params.append(category)
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += """
            ORDER BY
                CASE status WHEN 'open' THEN 0 WHEN 'auto_resolved' THEN 1 WHEN 'resolved' THEN 2 ELSE 3 END,
                CASE severity WHEN 'P0' THEN 0 WHEN 'P1' THEN 1 ELSE 2 END,
                last_seen_at DESC
            LIMIT ?
        """
        params.append(max(1, min(300, int(limit))))
        with self.connect() as conn:
            rows = conn.execute(sql, params).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                try:
                    d["detail"] = json.loads(d.pop("detail_json", "{}"))
                except ValueError:
                    d["detail"] = {}
                out.append(d)
            return out

    # ---------- DAS Events ----------
    def ingest_das_events(self, events: list[dict[str, Any]]) -> int:
        inserted = 0
        with self.connect() as conn:
            for ev in events:
                audit_id = str(ev.get("id") or ev.get("audit_id") or "").strip()
                iface = str(ev.get("interface") or ev.get("interface_id") or "").strip()
                completed = str(ev.get("completedAt") or ev.get("completed_at") or now_iso()).strip()
                if not audit_id or not iface:
                    continue
                ekey = f"{audit_id}:{ev.get('version','')}:{ev.get('status','')}"
                if conn.execute("SELECT 1 FROM ops_das_events WHERE event_key=?", (ekey,)).fetchone():
                    continue
                audit_type = str(ev.get("auditType") or ev.get("audit_type") or "0")
                status = str(ev.get("status") or "")
                reason = str(ev.get("reason") or "")
                api_name = str(ev.get("api_name") or "")
                ev_date = completed[:10]
                conn.execute(
                    """
                    INSERT INTO ops_das_events(
                        event_key, audit_id, interface_id, api_name, version,
                        audit_type, status, reason, completed_at, event_date
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (ekey, audit_id, iface, api_name, str(ev.get("version") or ""), audit_type, status, reason, completed, ev_date),
                )
                if "已通过" in status:
                    atype = "das_approve_offline" if audit_type == "2" else "das_approve_publish"
                    saved = SAVED_MINUTES_BY_ACTION.get(atype, 10)
                    label = "下线" if audit_type == "2" else "发布"
                    conn.execute(
                        """
                        INSERT INTO ops_actions(
                            id, run_id, action_date, category, action_type, target, mode, actor,
                            status, summary, before_json, after_json, rollback_sql, saved_minutes, created_at
                        )
                        VALUES (?, '', ?, 'das', ?, ?, 'auto', 'das-auto-approval', 'success', ?, ?, ?, '', ?, ?)
                        """,
                        (
                            f"das-{audit_id}", ev_date, atype, f"{iface} ({ev.get('version','')})",
                            f"自动审批通过数据服务接口{label}：{api_name or iface} {ev.get('version','')}（单号 {audit_id}）",
                            json.dumps({"audit_id": audit_id, "audit_type": audit_type}, ensure_ascii=False),
                            json.dumps(ev, ensure_ascii=False), saved, completed,
                        ),
                    )
                inserted += 1
        return inserted

    def list_das_events(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM ops_das_events ORDER BY completed_at DESC LIMIT ?",
                (max(1, min(200, int(limit))),),
            ).fetchall()
            return [dict(r) for r in rows]

    # ---------- Value & Trend Metrics ----------
    def get_value_summary(self, days: int = 14) -> dict[str, Any]:
        today = today_str()
        start_day = (now_cn().date() - dt.timedelta(days=days - 1)).isoformat()
        with self.connect() as conn:
            today_acts = conn.execute(
                "SELECT category, status, COUNT(*) AS cnt, COALESCE(SUM(saved_minutes), 0) AS saved "
                "FROM ops_actions WHERE action_date=? GROUP BY category, status",
                (today,),
            ).fetchall()
            total_acts = conn.execute(
                "SELECT category, COUNT(*) AS cnt, COALESCE(SUM(saved_minutes), 0) AS saved "
                "FROM ops_actions WHERE status='success' GROUP BY category"
            ).fetchall()
            today_runs = conn.execute(
                "SELECT COUNT(*) FROM ops_runs WHERE run_date=?", (today,)
            ).fetchone()[0]
            open_issues = conn.execute(
                "SELECT severity, COUNT(*) AS cnt FROM ops_issues WHERE status='open' GROUP BY severity"
            ).fetchall()
            resolved_today = conn.execute(
                "SELECT COUNT(*) FROM ops_issues WHERE status IN ('auto_resolved','resolved') AND substr(resolved_at, 1, 10)=?",
                (today,),
            ).fetchone()[0]
            trend_rows = conn.execute(
                """
                SELECT action_date,
                       SUM(CASE WHEN status='success' THEN 1 ELSE 0 END) AS healed,
                       SUM(CASE WHEN status='success' AND category='das' THEN 1 ELSE 0 END) AS das_cnt,
                       SUM(CASE WHEN status='success' AND category='dsmp' THEN 1 ELSE 0 END) AS dsmp_cnt,
                       SUM(CASE WHEN status='success' AND category IN ('quality','reconcile') THEN 1 ELSE 0 END) AS qr_cnt,
                       SUM(CASE WHEN status='success' AND category='tech' THEN 1 ELSE 0 END) AS tech_cnt,
                       SUM(CASE WHEN status='success' AND category='bf_migrate' THEN 1 ELSE 0 END) AS bf_cnt,
                       COALESCE(SUM(CASE WHEN status='success' THEN saved_minutes ELSE 0 END), 0) AS saved_minutes
                FROM ops_actions WHERE action_date >= ? GROUP BY action_date ORDER BY action_date ASC
                """,
                (start_day,),
            ).fetchall()
            run_trend_rows = conn.execute(
                "SELECT run_date, COUNT(*) AS runs_cnt FROM ops_runs WHERE run_date >= ? GROUP BY run_date",
                (start_day,),
            ).fetchall()
            brief_row = conn.execute(
                "SELECT stat_date, brief_text, generated_at FROM ops_daily_briefs ORDER BY stat_date DESC LIMIT 1"
            ).fetchone()

        by_cat_today: dict[str, int] = {}
        today_success = 0
        today_saved = 0
        for r in today_acts:
            if r["status"] == "success":
                by_cat_today[r["category"]] = by_cat_today.get(r["category"], 0) + int(r["cnt"])
                today_success += int(r["cnt"])
                today_saved += int(r["saved"])

        by_cat_total: dict[str, int] = {}
        total_success = 0
        total_saved = 0
        for r in total_acts:
            by_cat_total[r["category"]] = int(r["cnt"])
            total_success += int(r["cnt"])
            total_saved += int(r["saved"])

        sev_counts = {"P0": 0, "P1": 0, "P2": 0}
        for r in open_issues:
            sev_counts[r["severity"]] = int(r["cnt"])

        trend_map = {r["action_date"]: dict(r) for r in trend_rows}
        run_map = {r["run_date"]: int(r["runs_cnt"]) for r in run_trend_rows}
        daily_trend = []
        base_date = now_cn().date() - dt.timedelta(days=days - 1)
        for i in range(days):
            dstr = (base_date + dt.timedelta(days=i)).isoformat()
            item = trend_map.get(dstr, {})
            daily_trend.append({
                "date": dstr,
                "runs": run_map.get(dstr, 0),
                "healed": int(item.get("healed", 0)),
                "das": int(item.get("das_cnt", 0)),
                "dsmp": int(item.get("dsmp_cnt", 0)),
                "quality_reconcile": int(item.get("qr_cnt", 0)),
                "tech": int(item.get("tech_cnt", 0)),
                "bf_migrate": int(item.get("bf_cnt", 0)),
                "saved_minutes": int(item.get("saved_minutes", 0)),
            })

        return {
            "today": today,
            "today_runs": int(today_runs),
            "today_healed": today_success,
            "today_resolved_issues": int(resolved_today),
            "today_saved_minutes": today_saved,
            "today_by_category": by_cat_today,
            "total_healed": total_success,
            "total_saved_minutes": total_saved,
            "total_by_category": by_cat_total,
            "open_issues": sev_counts,
            "open_issues_total": sum(sev_counts.values()),
            "daily_trend": daily_trend,
            "latest_brief": dict(brief_row) if brief_row else None,
        }
