# -*- coding: utf-8 -*-
"""CLI 入口(架构同 riskradar):
  python3 -m metricquery serve [--host H] [--port P]
  python3 -m metricquery test-db
"""
from __future__ import annotations

import argparse
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="metricquery", description="轻量指标自助拖拽查询")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_serve = sub.add_parser("serve", help="启动查询服务")
    p_serve.add_argument("--host", default=None)
    p_serve.add_argument("--port", type=int, default=None)

    sub.add_parser("test-db", help="测试 GBase 8a 数据源连通性")

    args = parser.parse_args(argv)

    if args.cmd == "serve":
        from .api import serve
        serve(args.host, args.port)
        return 0

    if args.cmd == "test-db":
        from . import db
        try:
            info = db.test_connection(fast=False)
        except Exception as e:  # noqa: BLE001 — CLI 要给人看完整错误
            print(f"连接失败: {e}")
            return 1
        for k, v in info.items():
            print(f"  {k:14s} {v}")
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
