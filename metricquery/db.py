# -*- coding: utf-8 -*-
"""数据访问层:对齐 riskradar 的 GBase 8a JDBC 连接方式,兼容 pymysql 本地调试。

连接参数仅来自服务端配置文件(config/datasource.env, 0600)或进程环境变量,不经前端配置。
SQL 编写约定:
  - 占位符一律写 `?`(JDBC 原生直通,pymysql 自动转 `%s`)
  - 常量查询显式加 FROM DUAL
  - DATE / Decimal 结果统一经 norm_cell 归一化
"""
from __future__ import annotations

import logging
import os
import re
import threading
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional

from . import app_config

logger = logging.getLogger(__name__)

_GBASE_DRIVER = "com.gbase.jdbc.Driver"
_jvm_start_lock = threading.Lock()

_tls = threading.local()
_conn_epoch = 0
_epoch_lock = threading.Lock()


def current_backend() -> str:
    b = str(app_config.effective_source().get("backend") or "gbase").lower()
    return "gbase" if b in ("gbase", "jdbc") else b


def close_thread_connection() -> None:
    """关闭当前线程缓存的复用连接(供并发扫描短生命周期工作线程退出前调用)。"""
    conn = getattr(_tls, "conn", None)
    if conn is not None:
        _tls.conn = None
        try:
            conn.close()
        except Exception:
            pass


def reset_connections() -> None:
    """重置线程级复用连接。"""
    global _conn_epoch
    with _epoch_lock:
        _conn_epoch += 1
    close_thread_connection()


def jdbc_parameters(cfg: dict[str, Any] | None = None) -> dict[str, str]:
    """构造 GBase 8a JDBC 连接参数(与 riskradar.db.jdbc_parameters 一致)。"""
    g = cfg if cfg is not None else (app_config.effective_source().get("gbase") or {})
    if not all(g.get(k) for k in ("host", "port", "database", "user")):
        raise ValueError(
            "服务端未配置完整的 GBase 8a 连接信息，请检查服务器 config/datasource.env。"
        )
    jar = str(g.get("jdbc_jar") or app_config.DEFAULT_SOURCE["gbase"]["jdbc_jar"])
    if jar and not os.path.isabs(jar):
        jar = str(Path(__file__).resolve().parents[1] / jar)
    if jar and not Path(jar).is_file():
        raise FileNotFoundError(f"未找到 GBase JDBC 驱动 JAR: {jar}")
    return {
        "JDBC_DRIVER": _GBASE_DRIVER,
        "JDBC_URL": (
            f"jdbc:gbase://{g['host']}:{int(g['port'])}/{g['database']}"
            "?useUnicode=true&characterEncoding=utf8"
        ),
        "JDBC_USER": str(g["user"]),
        "JDBC_PASSWORD": str(g.get("password") or ""),
        "JDBC_JAR": jar,
    }


def _is_java11_plus(java_home: str) -> bool:
    """Java 9+ 具备 lib/modules 且 libjvm.so 存在; JDK 8 无 lib/modules。"""
    if not java_home:
        return False
    p = Path(java_home)
    if not p.is_dir():
        return False
    return (p / "lib" / "modules").is_file() and bool(list(p.glob("**/libjvm.so")))


def _find_java11_home(search_roots: tuple[Path, ...] = (Path("/usr/lib/jvm"), Path("/usr/share/dbeaver-ce"))) -> str:
    """探测本机 Java 11+ 运行环境(支持麒麟/CentOS OpenJDK 11/17/21 与 DBeaver JRE)。"""
    candidates: list[Path] = []
    for root in search_roots:
        if not root.is_dir():
            continue
        if _is_java11_plus(str(root)):
            candidates.append(root)
        for child in sorted(root.iterdir()):
            if child.is_dir() and _is_java11_plus(str(child)):
                candidates.append(child)
    # 优先 java-11 / java-17 / java-21 等明确版本目录
    def _rank(p: Path) -> tuple[int, str]:
        name = p.name.lower()
        if "java-11" in name or "jdk-11" in name:
            return (0, name)
        if "java-17" in name or "jdk-17" in name:
            return (1, name)
        if "java-21" in name or "jdk-21" in name:
            return (2, name)
        if "jre" in name:
            return (4, name)
        return (3, name)

    if candidates:
        candidates.sort(key=_rank)
        return str(candidates[0])
    return ""


def _ensure_java_home() -> None:
    """JPype 1.6+ 的 org.jpype.jar 需要 Java 11+;若未设或指向 JDK 8 则自动切至本机 Java 11+。"""
    cur = os.environ.get("JAVA_HOME", "").strip()
    if _is_java11_plus(cur):
        return
    found = _find_java11_home()
    if found:
        if cur and cur != found:
            logger.info("检测到 JAVA_HOME=%s 非 Java 11+,自动切换为 %s 以兼容 JPype 1.6+", cur, found)
        os.environ["JAVA_HOME"] = found
        return
    if not cur:
        for fallback in ("/usr/lib/jvm/default-java", "/usr/lib/jvm/java-8-openjdk-arm64"):
            if Path(fallback).is_dir() and list(Path(fallback).glob("**/libjvm.so")):
                os.environ["JAVA_HOME"] = fallback
                return


def connect_jdbc(jdbc: dict[str, str]):
    """使用 JDBC 参数连接 GBase 8a(串行化首次 JVM 启动,线程安全)。"""
    _ensure_java_home()
    try:
        import jaydebeapi
        import jpype
    except ImportError as exc:  # pragma: no cover - 生产依赖提示
        raise RuntimeError(
            "未安装 jaydebeapi/jpype1:请使用离线 wheels 安装或 pip install JayDeBeApi jpype1"
        ) from exc
    args = (
        jdbc["JDBC_DRIVER"],
        jdbc["JDBC_URL"],
        [jdbc["JDBC_USER"], jdbc["JDBC_PASSWORD"]],
        jdbc["JDBC_JAR"],
    )
    if not jpype.isJVMStarted():
        with _jvm_start_lock:
            if not jpype.isJVMStarted():
                return jaydebeapi.connect(*args)
    return jaydebeapi.connect(*args)


def _connect_pymysql(g: dict[str, Any]):
    import pymysql

    return pymysql.connect(
        host=g.get("host") or "127.0.0.1",
        port=int(g.get("port") or 5258),
        user=g.get("user") or "root",
        passwd=g.get("password") or "",
        database=g.get("database") or "dws",
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=5,
        read_timeout=120,
    )


def connect():
    src = app_config.effective_source()
    backend = str(src.get("backend") or "gbase").lower()
    g = src.get("gbase") or {}
    if backend in ("gbase", "jdbc"):
        return connect_jdbc(jdbc_parameters(g))
    return _connect_pymysql(g)


def _is_conn_alive(conn: Any, backend: str) -> bool:
    try:
        if backend in ("gbase", "jdbc"):
            jconn = getattr(conn, "jconn", None)
            return jconn is not None and not bool(jconn.isClosed())
        conn.ping(reconnect=True)
        return True
    except Exception:
        return False


def _pooled() -> Any:
    backend = current_backend()
    epoch = _conn_epoch
    conn = getattr(_tls, "conn", None)
    if (
        conn is not None
        and getattr(_tls, "epoch", -1) == epoch
        and getattr(_tls, "backend", None) == backend
        and _is_conn_alive(conn, backend)
    ):
        return conn
    if conn is not None:
        _discard(conn)
    conn = connect()
    _tls.conn = conn
    _tls.epoch = epoch
    _tls.backend = backend
    return conn


def _discard(conn: Any) -> None:
    if getattr(_tls, "conn", None) is conn:
        _tls.conn = None
    try:
        conn.close()
    except Exception:
        pass


def to_ph(sql: str) -> str:
    if current_backend() in ("gbase", "jdbc"):
        return sql
    return sql.replace("?", "%s")


_CAST_VARCHAR_RE = re.compile(r"\bAS\s+VARCHAR(\s*\(\s*\d+\s*\))?\b", re.IGNORECASE)


def _adapt_mysql_sql(sql: str) -> str:
    """将 GBase 8a 方言的 CAST(... AS VARCHAR) 适配为 MySQL 8 合法的 AS CHAR。"""
    return _CAST_VARCHAR_RE.sub(lambda m: "AS CHAR" + (m.group(1) or ""), sql)


def execute(cur, sql: str, params: Iterable[Any] = (), backend: str | None = None) -> None:
    b = backend or current_backend()
    plist = list(params)
    if b in ("gbase", "jdbc"):
        cur.execute(sql, plist)
        return
    adapted = _adapt_mysql_sql(sql)
    if not plist:
        cur.execute(adapted)
        return
    esc = adapted.replace("%", "%%")
    cur.execute(esc.replace("?", "%s"), tuple(plist))


class _RowDict(dict):
    """兼容 MySQL 8 / GBase 8a 大小写差异的结果行字典（原生 dict 子类，完全 JSON 可序列化）。"""

    def __getitem__(self, key: Any) -> Any:
        if super().__contains__(key):
            return super().__getitem__(key)
        if isinstance(key, str):
            lo = key.lower()
            for k, v in self.items():
                if isinstance(k, str) and k.lower() == lo:
                    return v
        raise KeyError(key)

    def get(self, key: Any, default: Any = None) -> Any:
        try:
            return self[key]
        except KeyError:
            return default


def fetchall(sql: str, params: Iterable[Any] = ()) -> list[dict[str, Any]]:
    """执行只读查询并返回大小写容错字典行列表。"""
    backend = current_backend()
    for attempt in range(2):
        conn = _pooled()
        cur = None
        try:
            cur = conn.cursor()
            execute(cur, sql, params, backend=backend)
            cols = [d[0] for d in (cur.description or [])]
            rows = cur.fetchall() or []
            return [_RowDict((cols[i], norm_cell(r[i])) for i in range(len(cols))) for r in rows]
        except Exception:
            _discard(conn)
            if attempt == 0:
                continue
            raise
        finally:
            if cur is not None:
                try:
                    cur.close()
                except Exception:
                    pass
    return []


def fetchone(sql: str, params: Iterable[Any] = ()) -> dict[str, Any] | None:
    rows = fetchall(sql, params)
    return rows[0] if rows else None


def exec_dml(sql: str, params: Iterable[Any] = ()) -> int:
    """执行受控 DDL/DML（用于自动运维 bf 无损归档与一键恢复等授权操作）并提交。"""
    backend = current_backend()
    conn = connect()
    cur = None
    try:
        cur = conn.cursor()
        execute(cur, sql, params, backend=backend)
        rc = int(getattr(cur, "rowcount", 0) or 0)
        try:
            conn.commit()
        except Exception:
            pass
        return rc
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass


def fetch_all(sql: str, params: Iterable[Any] = ()) -> list[tuple]:
    """执行只读查询并返回全部行(连接失效时自动重连重试一次)。"""
    backend = current_backend()
    for attempt in range(2):
        conn = _pooled()
        cur = None
        try:
            cur = conn.cursor()
            execute(cur, sql, params, backend=backend)
            return list(cur.fetchall())
        except Exception:
            _discard(conn)
            if attempt == 0:
                continue
            raise
        finally:
            if cur is not None:
                try:
                    cur.close()
                except Exception:
                    pass
    return []


def stream_rows(sql: str, params: Iterable[Any] = ()) -> Iterator[tuple]:
    backend = current_backend()
    conn = connect()
    cur = None
    try:
        if backend == "pymysql":
            import pymysql.cursors
            cur = conn.cursor(pymysql.cursors.SSCursor)
        else:
            cur = conn.cursor()
        execute(cur, sql, params, backend=backend)
        batch_size = 5000 if backend in ("gbase", "jdbc") else 20000
        while True:
            rows = cur.fetchmany(batch_size)
            if not rows:
                break
            yield from rows
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass


def norm_cell(v: Any) -> Any:
    from decimal import Decimal

    if v is None:
        return None
    if hasattr(v, "isoformat"):
        return v.isoformat()
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, (int, float, str, bool)):
        return v
    return str(v)


def test_connection(fast: bool = False) -> dict[str, Any]:
    """连通性自检(CLI `test-db` 与 `/api/health` 共用)。"""
    src = app_config.effective_source()
    backend = str(src.get("backend") or "gbase").lower()
    g = src.get("gbase") or {}
    conn = connect()
    cur = None
    try:
        cur = conn.cursor()
        execute(cur, "SELECT version() FROM DUAL", (), backend=backend)
        vrow = cur.fetchone()
        version = str(vrow[0]) if vrow else ""
        if fast:
            execute(cur, "SELECT metric_code FROM dws.dws_metric_val LIMIT 1", (), backend=backend)
            sample = cur.fetchone()
            return {
                "ok": True,
                "backend": backend,
                "host": g.get("host", ""),
                "port": int(g.get("port") or 5258),
                "database": g.get("database", "dws"),
                "version": version,
                "has_data": sample is not None,
            }
        execute(
            cur,
            "SELECT COUNT(*) AS cnt, COUNT(DISTINCT metric_code) AS metrics "
            "FROM dws.dws_metric_val",
            (),
            backend=backend,
        )
        srow = cur.fetchone()
        return {
            "ok": True,
            "backend": backend,
            "host": g.get("host", ""),
            "port": int(g.get("port") or 5258),
            "database": g.get("database", "dws"),
            "version": version,
            "flat_rows": int(srow[0] or 0) if srow else 0,
            "metric_count": int(srow[1] or 0) if srow else 0,
        }
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass


def optional_str(v: Optional[str]) -> Optional[str]:
    return v if v else None
