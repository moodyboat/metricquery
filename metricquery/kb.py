# -*- coding: utf-8 -*-
"""企业团队共享知识库（提炼自 kbase v1.2.0）— 目录树、大文件上传、全文检索、智能体 kb_search 底座。"""
from __future__ import annotations

import datetime as dt
import hashlib
import mimetypes
import re
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from . import app_config

TZ_CN = dt.timezone(dt.timedelta(hours=8))
INVALID_NAME_RE = re.compile(r"[/\\\x00-\x1f\x7f]")
TEXT_EXTS = {"md", "txt", "sql", "json", "yml", "yaml", "csv", "py", "js", "html", "css", "xml", "log"}
_SEED_LOCK = threading.Lock()


def _now_iso() -> str:
    return dt.datetime.now(TZ_CN).isoformat(timespec="seconds")


def _base_dir() -> Path:
    d = app_config.kbase_dir()
    d.mkdir(parents=True, exist_ok=True)
    return d


def _files_dir() -> Path:
    d = _base_dir() / "files"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _db_path() -> Path:
    return _base_dir() / "kbase.db"


@contextmanager
def _conn():
    conn = sqlite3.connect(str(_db_path()), timeout=15)
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS folders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                parent_id INTEGER,
                name TEXT NOT NULL,
                created_by TEXT NOT NULL DEFAULT 'admin',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                folder_id INTEGER,
                name TEXT NOT NULL,
                ext TEXT NOT NULL DEFAULT '',
                mime_type TEXT NOT NULL DEFAULT 'application/octet-stream',
                size_bytes INTEGER NOT NULL DEFAULT 0,
                sha256 TEXT NOT NULL DEFAULT '',
                relpath TEXT NOT NULL,
                text_index TEXT NOT NULL DEFAULT '',
                uploaded_by TEXT NOT NULL DEFAULT 'admin',
                download_count INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_kb_files_folder ON files(folder_id);
            """
        )
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _sanitize_name(raw: str, kind: str = "名称") -> str:
    s = str(raw or "").strip()
    if not s or s in (".", "..") or len(s) > 180 or INVALID_NAME_RE.search(s):
        raise ValueError(f"非法{kind}: {raw}")
    return s


def _folder_path_map(conn: sqlite3.Connection) -> dict[int, str]:
    rows = conn.execute("SELECT id, parent_id, name FROM folders").fetchall()
    by_id = {int(r["id"]): dict(r) for r in rows}
    paths: dict[int, str] = {}
    for fid in by_id:
        parts = []
        cur = fid
        seen = set()
        while cur is not None and cur in by_id and cur not in seen:
            seen.add(cur)
            parts.append(by_id[cur]["name"])
            cur = by_id[cur]["parent_id"]
        paths[fid] = "/".join(reversed(parts))
    return paths


def ensure_seeded() -> None:
    """首次启动时写入产品化企业数据治理、SQL 规范、业财对账与自动运维知识库文档。"""
    with _SEED_LOCK:
        with _conn() as conn:
            if conn.execute("SELECT COUNT(*) FROM folders").fetchone()[0] > 0:
                return
            now = _now_iso()
            folders_spec = [
                "数仓建模与SQL规范",
                "指标体系与业财对账",
                "自动运维与应急预案",
                "智能体与平台接入手册",
            ]
            fids: dict[str, int] = {}
            for fname in folders_spec:
                cur = conn.execute(
                    "INSERT INTO folders(parent_id, name, created_by, created_at, updated_at) VALUES (NULL, ?, 'admin', ?, ?)",
                    (fname, now, now),
                )
                fids[fname] = int(cur.lastrowid)

            docs = [
                (
                    "数仓建模与SQL规范",
                    "企业数仓分层与SQL编写红线手册.md",
                    "# 企业数仓分层与 SQL 编写红线手册\n\n"
                    "## 1. 六层数据架构约定\n"
                    "- **ODS**：源系统贴源明细层，按业务主键去重，禁止跨层直连 STG。\n"
                    "- **DIM**：标准码值、维度注册（`dim_dws_standard_map`）与字段级枚举释义层。\n"
                    "- **DWD**：标准化业务明细事实层，全部表与字段须具备完整中文 COMMENT。\n"
                    "- **DWS**：统一指标结果表（`dws_metric_val` / `dws_metric_val_st`）与指标元数据目录（`dws_metric_info`）。\n"
                    "- **ADS / BI**：面向经营驾驶舱、监管报送与自助分析的应用数据集。\n"
                    "- **BF 备份库**：所有临时备份表统一归集至 `bf` 库，严禁在业务库遗留 `_bak` 副本。\n\n"
                    "## 2. MPP 列存引擎 SQL 红线\n"
                    "1. 严禁在 `SELECT` 列表中编写标量子查询，一律改写为 `LEFT JOIN` 派生表。\n"
                    "2. BI 数据集查询避免顶层 `WITH` CTE，防止分页包裹语法冲突。\n"
                    "3. 调度脚本建立临时表前显式执行 `USE tmp;`。\n"
                    "4. 常量探活查询显式补齐 `FROM DUAL`。\n",
                ),
                (
                    "指标体系与业财对账",
                    "业财对账7大域核验白皮书.md",
                    "# 业财对账 7 大业务域核验白皮书\n\n"
                    "## 核心目标\n"
                    "每日自动核验业务指标结果表（`dws.dws_metric_val`）与总账财务科目余额表（`dwd.dwd_fin_subj_bal`），确保每一笔业务金额均可穿透回原始明细与分户账。\n\n"
                    "## 覆盖业务域\n"
                    "1. 存款业务（活期/定期/通知/协定存款）\n"
                    "2. 贷款业务（自营贷款/委托贷款/银团贷款）\n"
                    "3. 同业投资与资金拆借\n"
                    "4. 票据贴现与转贴现\n"
                    "5. 中间业务与手续费收入（支持价税分离）\n"
                    "6. 表外授信与担保业务\n"
                    "7. 风控与监管合规指标\n\n"
                    "## 差异自动归因流程\n"
                    "- 系统触发 `reconcile_proof` 自动抽样底层 `dwd` 与 `dwd_fin_genr_ldgr_acont_asb` 分户账，自动识别错期入账、外币折算汇率偏差、补录未归档与科目映射缺口。\n",
                ),
                (
                    "指标体系与业财对账",
                    "指标维度统一注册与衍生引擎说明.md",
                    "# 指标维度统一注册与 7 大通用衍生批处理引擎\n\n"
                    "- 所有 DWS 维度键必须先在「维度管理」注册落表 `dim.dim_dws_standard_map`，编码型维度需绑定标准码表。\n"
                    "- 支持 7 大通用衍生批处理引擎一键挂接：`AVG_DAY`（日均）、`TPNT_YOY`（时点同比）、`TPNT_MOM`（时点环比）、`YTD_TOT_YOY`（年累计同比）等。\n"
                    "- 指标口径变更后，可通过「指标工作台」执行「口径↔逻辑」双向同步与只读对数试跑。\n",
                ),
                (
                    "自动运维与应急预案",
                    "自动运维智能体五大自治引擎SOP.md",
                    "# 自动运维智能体五大高自治引擎操作规范（SOP）\n\n"
                    "## 五大闭环引擎\n"
                    "1. **调度自愈**：自动核查元数据门禁（`task_group_id` 与 `worker_group_id`）、唤醒 0 子任务僵尸流、识别可自愈失败并原生重跑（语法错误自动熔断防死循环）。\n"
                    "2. **质量预警消警**：上游恢复后自动触发实库复扫，验证通过自动关闭工单。\n"
                    "3. **业财对账验算与归因**：针对差异规则自动执行底层源表 proof 验算并输出财务归因结论。\n"
                    "4. **应用探针与技术自愈**：针对白名单应用假死自动执行探针恢复，严格执行 60 分钟限频熔断；报错日志自动脱敏聚类。\n"
                    "5. **临时表四步无损归档入 bf 库**：全链路血缘引用安全锁校验 → `CREATE LIKE` → `INSERT` → `COUNT(*)` 100% 核验 → `DROP 原表`，全程留存可逆恢复 SQL。\n",
                ),
                (
                    "自动运维与应急预案",
                    "数据质量月度闭环报告生成规程.md",
                    "# 数据质量月度检核与修复闭环报告规程\n\n"
                    "- 每月自动汇总：质量检核规则首末轮通过率对比、质量趋势预警、业财对账差异闭环、自动运维真实处置措施与节省工时。\n"
                    "- 支持导出 HTML / XLSX / DOCX / Markdown 四种交付格式，便于管理层汇报与审计留痕。\n",
                ),
                (
                    "智能体与平台接入手册",
                    "企业数据智能体MCP工具与只读安全护栏规范.md",
                    "# 企业数据智能体 MCP 工具与只读安全护栏规范\n\n"
                    "## 13 大只读企业工具\n"
                    "- **平台能力 MCP（9 项）**：运维体检、脱敏日志聚类、质量与对账、调度监控、本体与资产检索、SQL 规范辅助、实时指标问数、知识库检索、驾驶舱探查。\n"
                    "- **跨库只读 MCP（4 项）**：数据源清单、跨库表检索、表结构与脱敏样本、受护栏保护的只读 SQL 查询与沙箱 CSV 落盘。\n\n"
                    "## 多层只读安全护栏\n"
                    "- 词法剥离注释与字符串字面量后，仅放行单条 `SELECT / WITH / SHOW / DESC / EXPLAIN`。\n"
                    "- 强制拦截所有写/DDL/DCL/存储过程/多语句注入关键词，所有返回内容自动脱敏口令与令牌。\n",
                ),
            ]

            for folder_name, filename, content in docs:
                _write_file_record(conn, fids[folder_name], filename, content.encode("utf-8"), "admin", now)


def _write_file_record(
    conn: sqlite3.Connection,
    folder_id: int | None,
    filename: str,
    raw: bytes,
    actor: str,
    ts: str | None = None,
) -> dict[str, Any]:
    now = ts or _now_iso()
    clean_name = _sanitize_name(filename, "文件名")
    ext = Path(clean_name).suffix.lower().lstrip(".")[:20]
    mime = mimetypes.guess_type(clean_name)[0] or "application/octet-stream"
    sha = hashlib.sha256(raw).hexdigest()
    subdir = dt.datetime.now(TZ_CN).strftime("%Y%m")
    relpath = f"{subdir}/{uuid.uuid4().hex[:12]}_{clean_name}"
    dest = _files_dir() / relpath
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(raw)
    text_idx = ""
    if ext in TEXT_EXTS or mime.startswith("text/"):
        text_idx = raw.decode("utf-8", errors="ignore")[:30000]
    cur = conn.execute(
        """
        INSERT INTO files(folder_id, name, ext, mime_type, size_bytes, sha256, relpath, text_index, uploaded_by, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (folder_id, clean_name, ext, mime, len(raw), sha, relpath, text_idx, actor, now, now),
    )
    fid = int(cur.lastrowid)
    return {
        "id": fid, "folder_id": folder_id, "name": clean_name, "ext": ext,
        "mime_type": mime, "size_bytes": len(raw), "sha256": sha,
        "uploaded_by": actor, "created_at": now, "updated_at": now,
    }


# Product views follow the existing folder hierarchy. Unclassified legacy files
# remain available through the unscoped library, without guessing from their text.
SPACE_ROOTS = {
    "business": ("指标体系与业财对账",),
    "warehouse": ("数仓建模与SQL规范", "自动运维与应急预案", "智能体与平台接入手册"),
}


def _scope_paths(conn, space):
    paths = _folder_path_map(conn)
    if space is None:
        return paths
    if space not in SPACE_ROOTS:
        raise ValueError("未知工作空间")
    return {key: path for key, path in paths.items() if path.split("/", 1)[0] in SPACE_ROOTS[space]}


def target_folder(space, folder_id):
    if space is None:
        return folder_id
    ensure_seeded()
    with _conn() as conn:
        paths = _scope_paths(conn, space)
        if folder_id is not None and int(folder_id) in paths:
            return int(folder_id)
        if folder_id is None:
            for fid, path in paths.items():
                if path == SPACE_ROOTS[space][0]:
                    return fid
    raise ValueError("当前空间没有可用的目标目录")


def _files_in(paths, space):
    if space is None:
        return "1", ()
    return "folder_id IN (" + (",".join("?" for _ in paths) or "NULL") + ")", tuple(paths)


def get_tree(space: str | None = None) -> dict[str, Any]:
    ensure_seeded()
    with _conn() as conn:
        paths = _scope_paths(conn, space)
        folders = [dict(r) for r in conn.execute("SELECT * FROM folders ORDER BY name COLLATE NOCASE")
                   if r["id"] in paths]
        where, args = _files_in(paths, space)
        counts = {r["folder_id"]: (r["c"], r["bytes"]) for r in conn.execute(
            f"SELECT folder_id,COUNT(*) AS c,SUM(size_bytes) AS bytes FROM files WHERE {where} GROUP BY folder_id", args)}
    for f in folders:
        f["file_count"] = counts.get(f["id"], (0, 0))[0]
    return {"folders": folders, "total_files": sum(c for c, _ in counts.values()),
            "total_bytes": sum(size for _, size in counts.values())}


def _list_files(conn, paths, space, kw, folder_id, limit, columns):
    where, args = _files_in(paths, space)
    if kw:
        where += " AND (name LIKE ? OR text_index LIKE ?)"
        args += (f"%{kw}%", f"%{kw}%")
    elif folder_id is not None:
        where += " AND folder_id=?"
        args += (folder_id,)
    return conn.execute(f"SELECT {columns} FROM files WHERE {where} ORDER BY updated_at DESC LIMIT ?",
                        args + (limit,)).fetchall()


def list_items(folder_id: int | None = None, search: str = "", space: str | None = None) -> dict[str, Any]:
    ensure_seeded()
    kw = str(search or "").strip()
    with _conn() as conn:
        paths = _scope_paths(conn, space)
        folders = [] if kw else [dict(r) for r in conn.execute(
            "SELECT * FROM folders WHERE parent_id IS ? ORDER BY name", (folder_id,)) if r["id"] in paths]
        rows = _list_files(conn, paths, space, kw, folder_id, 100,
            "id, folder_id, name, ext, mime_type, size_bytes, sha256, uploaded_by, download_count, "
            "created_at, updated_at, substr(text_index, 1, 240) AS snippet")
        files = [dict(r, folder_path=paths.get(r["folder_id"], "根目录")) for r in rows]
    return {"folder_id": folder_id, "search": kw, "folders": folders, "files": files}


def search_documents(keyword: str = "", limit: int = 12, space: str | None = None) -> list[dict[str, Any]]:
    ensure_seeded()
    kw = str(keyword or "").strip()
    with _conn() as conn:
        path_map = _scope_paths(conn, space)
        rows = _list_files(conn, path_map, space, kw, None, max(1, min(50, int(limit))),
                           "id, folder_id, name, ext, size_bytes, uploaded_by, updated_at, text_index")
        out = []
        for r in rows:
            txt = str(r["text_index"] or "")
            snippet = txt[:220].replace("\n", " ")
            if kw and kw.lower() in txt.lower():
                pos = txt.lower().find(kw.lower())
                lo = max(0, pos - 60)
                snippet = txt[lo:lo + 220].replace("\n", " ")
            out.append({
                "id": r["id"],
                "name": r["name"],
                "ext": r["ext"],
                "size_bytes": r["size_bytes"],
                "folder_path": path_map.get(r["folder_id"], "根目录") if r["folder_id"] else "根目录",
                "uploaded_by": r["uploaded_by"],
                "updated_at": r["updated_at"],
                "snippet": snippet,
            })
        return out


def create_folder(name: str, parent_id: int | None = None, actor: str = "admin") -> dict[str, Any]:
    ensure_seeded()
    clean = _sanitize_name(name, "文件夹名")
    now = _now_iso()
    with _conn() as conn:
        cur = conn.execute(
            "INSERT INTO folders(parent_id, name, created_by, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (parent_id, clean, actor, now, now),
        )
        return {"id": int(cur.lastrowid), "parent_id": parent_id, "name": clean, "created_by": actor, "created_at": now}


def delete_folder(folder_id: int) -> bool:
    ensure_seeded()
    with _conn() as conn:
        if conn.execute("SELECT COUNT(*) FROM files WHERE folder_id=?", (folder_id,)).fetchone()[0] > 0:
            raise ValueError("文件夹内仍有文件，请先清理或移动后再删除")
        if conn.execute("SELECT COUNT(*) FROM folders WHERE parent_id=?", (folder_id,)).fetchone()[0] > 0:
            raise ValueError("文件夹内仍有子目录，请先清理后再删除")
        cur = conn.execute("DELETE FROM folders WHERE id=?", (folder_id,))
        return cur.rowcount > 0


def save_uploaded_file(folder_id: int | None, filename: str, raw: bytes, actor: str = "admin") -> dict[str, Any]:
    ensure_seeded()
    with _conn() as conn:
        return _write_file_record(conn, folder_id, filename, raw, actor)


def get_file_preview(file_id: int) -> dict[str, Any]:
    ensure_seeded()
    with _conn() as conn:
        path_map = _folder_path_map(conn)
        r = conn.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
        if not r:
            raise FileNotFoundError("文件不存在")
        d = dict(r)
        d["folder_path"] = path_map.get(d["folder_id"], "根目录") if d["folder_id"] else "根目录"
        d["content"] = d.pop("text_index", "")
        return d


def get_file_for_download(file_id: int) -> tuple[Path, str, str]:
    ensure_seeded()
    with _conn() as conn:
        r = conn.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
        if not r:
            raise FileNotFoundError("文件不存在")
        conn.execute("UPDATE files SET download_count = download_count + 1 WHERE id=?", (file_id,))
        fpath = (_files_dir() / r["relpath"]).resolve()
        if not fpath.is_file():
            raise FileNotFoundError("物理文件已缺失")
        return fpath, r["name"], r["mime_type"]


def update_file_content(file_id: int, content: str, name: str = "", actor: str = "admin") -> dict[str, Any]:
    """在线编辑保存文本/Markdown 知识文档并即时更新全文检索索引。"""
    ensure_seeded()
    raw = str(content or "").encode("utf-8")
    now = _now_iso()
    digest = hashlib.sha256(raw).hexdigest()
    with _conn() as conn:
        r = conn.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
        if not r:
            raise FileNotFoundError("文件不存在")
        fpath = (_files_dir() / r["relpath"]).resolve()
        fpath.parent.mkdir(parents=True, exist_ok=True)
        fpath.write_bytes(raw)
        new_name = _sanitize_name(name, "文件名") if name.strip() else r["name"]
        conn.execute(
            "UPDATE files SET name=?, size_bytes=?, sha256=?, text_index=?, updated_at=? WHERE id=?",
            (new_name, len(raw), digest, content, now, file_id),
        )
    return get_file_preview(file_id)


def delete_file(file_id: int) -> bool:
    ensure_seeded()
    with _conn() as conn:
        r = conn.execute("SELECT relpath FROM files WHERE id=?", (file_id,)).fetchone()
        if not r:
            return False
        fpath = (_files_dir() / r["relpath"]).resolve()
        if fpath.is_file():
            fpath.unlink(missing_ok=True)
        conn.execute("DELETE FROM files WHERE id=?", (file_id,))
        return True
