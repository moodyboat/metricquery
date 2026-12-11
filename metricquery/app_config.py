# -*- coding: utf-8 -*-
"""应用配置:服务端配置文件(config/datasource.env, 0600) + 环境变量覆盖。

前端不暴露任何数据源配置入口;所有连接参数仅保存在服务器本地。
优先级(高 -> 低):
  1. 进程环境变量(GB_HOST / GB_PORT / GB_USER / GB_PASSWORD / GB_DATABASE / GB_BACKEND / GB_JDBC_JAR)
  2. 服务器配置文件(MQ_CONFIG_FILE 或 <项目根目录>/config/datasource.env)
  3. 生产默认值(GBase 8a JDBC, lib/gbase-connector-java-8.3.81.53-build55.2.1-bin.jar)
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
CONFIG_PATH = ROOT_DIR / "config" / "datasource.env"


def _int_val(val: Any, default: int) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


# 服务监听(兼容环境变量与 CLI --host / --port)
APP_HOST = os.environ.get("APP_HOST", "127.0.0.1")
APP_PORT = _int_val(os.environ.get("APP_PORT"), 8686)
DEFAULT_ALERT_SCHEDULE = "10:00"

DEFAULT_SOURCE: dict[str, Any] = {
    "backend": "gbase",
    "gbase": {
        "host": "",
        "port": 5258,
        "database": "dws",
        "user": "gbase",
        "password": "",
        "jdbc_jar": "lib/gbase-connector-java-8.3.81.53-build55.2.1-bin.jar",
    },
}


def config_file_path() -> Path:
    custom = os.environ.get("MQ_CONFIG_FILE", "").strip()
    if custom:
        return Path(custom)
    return CONFIG_PATH


def load_env_file(path: Path | None = None) -> dict[str, str]:
    """读取服务端 KEY=VALUE 配置文件(忽略注释与空行,剥离成对引号)。"""
    p = path or config_file_path()
    if not p.is_file():
        return {}
    out: dict[str, str] = {}
    for raw in p.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
            v = v[1:-1]
        if k:
            out[k] = v
    return out


def effective_source() -> dict[str, Any]:
    """返回当前生效的只读数据源配置(config/datasource.env + 环境变量覆盖)。"""
    file_cfg = load_env_file()

    def _get(name: str, default: str = "") -> str:
        if name in os.environ and os.environ[name] != "":
            return os.environ[name]
        if name in file_cfg:
            return file_cfg[name]
        return default

    raw_backend = _get("GB_BACKEND", DEFAULT_SOURCE["backend"]).strip().lower()
    backend = "gbase" if raw_backend in ("", "gbase", "jdbc") else raw_backend
    dflt = DEFAULT_SOURCE["gbase"]
    return {
        "backend": backend,
        "gbase": {
            "host": _get("GB_HOST", dflt["host"]).strip(),
            "port": _int_val(_get("GB_PORT", str(dflt["port"])), dflt["port"]),
            "database": _get("GB_DATABASE", dflt["database"]).strip() or "dws",
            "user": _get("GB_USER", dflt["user"]).strip(),
            "password": os.environ["GB_PASSWORD"] if "GB_PASSWORD" in os.environ else file_cfg.get("GB_PASSWORD", dflt["password"]),
            "jdbc_jar": _get("GB_JDBC_JAR", dflt["jdbc_jar"]).strip() or dflt["jdbc_jar"],
        },
    }


def alert_schedule() -> str:
    """质量预警每日自动检核时间点(默认 '10:00',支持逗号分隔多个 HH:MM 或 'off' 关闭)。"""
    if "MQ_ALERT_SCHEDULE" in os.environ:
        val = os.environ["MQ_ALERT_SCHEDULE"].strip()
        if val:
            return val
    file_cfg = load_env_file()
    val = str(file_cfg.get("MQ_ALERT_SCHEDULE", "")).strip()
    return val or DEFAULT_ALERT_SCHEDULE
