"""Initialize the synthetic public demo after MySQL's first-boot SQL completes."""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import pymysql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import bootstrap_local_demo as bootstrap


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--compose", action="store_true")
    args = parser.parse_args()
    if not args.compose:
        parser.error("宿主机初始化请运行 python scripts/bootstrap_local_demo.py")
    with pymysql.connect(host=os.environ["GB_HOST"], port=int(os.environ["GB_PORT"]),
                         user=os.environ["GB_USER"], password=os.environ["GB_PASSWORD"],
                         database="metricquery_demo") as db:
        with db.cursor() as cur:
            cur.execute("SELECT name FROM installation WHERE name='yuanqi-demo-v2'")
            if not cur.fetchone():
                raise RuntimeError("缺少合成演示库安装记录")
            cur.execute("SELECT COUNT(DISTINCT metric_code) FROM dws.dws_metric_val")
            if cur.fetchone()[0] != 8:
                raise RuntimeError("合成演示库导入尚未完成")
    bootstrap.seed_platform_stores()


if __name__ == "__main__":
    main()
