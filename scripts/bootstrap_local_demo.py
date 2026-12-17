#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""初始化并填充独立、100% 合成脱敏的本地演示数据库与全模块持久化底座（MySQL 8 @ 127.0.0.1:18686 + SQLite WAL）。"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pymysql  # noqa: E402

MYSQLD_CANDIDATES = [
    "/usr/local/mysql/bin/mysqld",
    "/opt/homebrew/bin/mysqld",
    shutil.which("mysqld") or "",
]
DEMO_MYSQL_DIR = ROOT / "data" / "demo-mysql"
DEMO_MYSQL_DATA = DEMO_MYSQL_DIR / "data"
DEMO_MYSQL_SOCK = DEMO_MYSQL_DIR / "mysql.sock"
DEMO_MYSQL_PID = DEMO_MYSQL_DIR / "mysql.pid"
DEMO_MYSQL_LOG = DEMO_MYSQL_DIR / "mysql.log"
DEMO_PORT = int(os.environ.get("MQ_DEMO_MYSQL_PORT", "18686"))

ASSETS = ROOT / "metricquery" / "data"
SEED_STAMP = "v3_demo_seeded_r2"


def _find_mysqld() -> str:
    for cand in MYSQLD_CANDIDATES:
        if cand and Path(cand).is_file():
            return cand
    raise RuntimeError("未找到本机 mysqld（检查 /usr/local/mysql/bin/mysqld 或 Homebrew mysql）")


def _port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


def ensure_private_mysqld() -> None:
    if _port_open("127.0.0.1", DEMO_PORT):
        print(f"[demo-mysql] 已在 127.0.0.1:{DEMO_PORT} 运行")
        return
    mysqld = _find_mysqld()
    DEMO_MYSQL_DIR.mkdir(parents=True, exist_ok=True)
    if not (DEMO_MYSQL_DATA / "mysql").is_dir():
        print(f"[demo-mysql] 首次初始化独立演示库目录 {DEMO_MYSQL_DATA} ...")
        DEMO_MYSQL_DATA.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [mysqld, "--initialize-insecure", f"--datadir={DEMO_MYSQL_DATA}"],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    print(f"[demo-mysql] 启动独立 MySQL 演示实例 127.0.0.1:{DEMO_PORT} ...")
    subprocess.Popen(
        [
            mysqld,
            f"--datadir={DEMO_MYSQL_DATA}",
            "--bind-address=127.0.0.1",
            f"--port={DEMO_PORT}",
            f"--socket={DEMO_MYSQL_SOCK}",
            f"--pid-file={DEMO_MYSQL_PID}",
            f"--log-error={DEMO_MYSQL_LOG}",
            "--mysqlx=0",
            "--sql_mode=NO_ENGINE_SUBSTITUTION",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    for _ in range(40):
        if _port_open("127.0.0.1", DEMO_PORT):
            time.sleep(0.5)
            print(f"[demo-mysql] 启动成功（127.0.0.1:{DEMO_PORT}）")
            return
        time.sleep(0.5)
    raise RuntimeError(f"独立 MySQL 启动超时，请检查日志 {DEMO_MYSQL_LOG}")


def write_datasource_env() -> None:
    cfg_path = ROOT / "config" / "datasource.env"
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    content = (
        "# 自动生成的本地独立演示数据源配置（100% 合成脱敏数据）\n"
        "GB_BACKEND=pymysql\n"
        "GB_HOST=127.0.0.1\n"
        f"GB_PORT={DEMO_PORT}\n"
        "GB_DATABASE=dws\n"
        "GB_USER=root\n"
        "GB_PASSWORD=\n"
        "MQ_ALERT_SCHEDULE=10:00\n"
        "MQ_ENABLE_PORTAL_SSO=0\n"
    )
    if cfg_path.exists() and not cfg_path.read_text(encoding="utf-8").startswith("# 自动生成的本地独立演示数据源配置"):
        raise RuntimeError("已有自定义 datasource.env，请使用独立项目目录初始化演示库")
    cfg_path.write_text(content, encoding="utf-8")
    os.chmod(cfg_path, 0o600)


def _ident(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(name)
    return f"`{name}`"


def _read_seed(filename: str):
    return json.loads((ASSETS / filename).read_text(encoding="utf-8"))


def _ddl(cur, table: str, columns: list[tuple[str, str, str]], label: str) -> None:
    sc, tb = table.split(".")
    decls = []
    for name, typ, comment in columns:
        t = typ.lower()
        if not re.fullmatch(r"(?:varchar|char|decimal|int|bigint|date|datetime|text|timestamp)(?:\(\d+(?:,\d+)?\))?", t, re.I):
            t = "varchar(120)"
        w = re.fullmatch(r"varchar\((\d+)\)", t, re.I)
        if w and int(w[1]) > 512:
            t = "text"
        decls.append(f"{_ident(name)} {t} COMMENT {cur.connection.escape(comment or name)}")
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {_ident(sc)}.{_ident(tb)} ({', '.join(decls)}) "
        f"COMMENT={cur.connection.escape(label + '（合成演示）')}"
    )


def _insert(cur, table: str, rows: list[dict]) -> None:
    if not rows:
        return
    cols = list(rows[0].keys())
    sc, tb = table.split(".")
    sql = (
        f"INSERT INTO {_ident(sc)}.{_ident(tb)} ({', '.join(_ident(c) for c in cols)}) "
        f"VALUES ({', '.join(['%s'] * len(cols))})"
    )
    cur.executemany(sql, [tuple(r[c] for c in cols) for r in rows])


def seed_mysql(reset: bool = False) -> None:
    conn = pymysql.connect(host="127.0.0.1", port=DEMO_PORT, user="root", password="", charset="utf8mb4")
    try:
        with conn.cursor() as cur:
            # A listening port alone is not proof that this is our private demo instance.
            cur.execute("SELECT @@datadir")
            if Path(cur.fetchone()[0]).resolve() != DEMO_MYSQL_DATA.resolve():
                raise RuntimeError("端口被其他 MySQL 实例占用，已停止，未修改该实例")
            cur.execute("CREATE DATABASE IF NOT EXISTS `demo_meta` CHARACTER SET utf8mb4")
            cur.execute("CREATE TABLE IF NOT EXISTS `demo_meta`.`stamps` (name VARCHAR(64) PRIMARY KEY)")
            cur.execute("SELECT name FROM `demo_meta`.`stamps`")
            installed = {r[0] for r in cur.fetchall()}
            if SEED_STAMP in installed and not reset:
                print("[demo-mysql] 合成演示数据已存在，跳过重复导入")
                return

            if reset or (installed and SEED_STAMP not in installed):
                for sc in ("dws", "dwd", "dim", "ods", "ads", "tmp", "bf", "rec"):
                    cur.execute(f"DROP DATABASE IF EXISTS {_ident(sc)}")
                cur.execute("DELETE FROM `demo_meta`.`stamps`")

            _populate(cur, dt.date.today() - dt.timedelta(days=1))
            conn.commit()
    finally:
        conn.close()


def _populate(cur, end: dt.date) -> None:
    """MySQL bootstrap and offline SQL export share this single seed definition."""
    from metricquery import dim_codes

    for sc in ("dws", "dwd", "dim", "ods", "ads", "tmp", "bf", "rec"):
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {_ident(sc)} CHARACTER SET utf8mb4")

    catalog = _read_seed("catalog.json")["table_columns"]
    core_tables = {
        "dwd.dwd_sts_dep": "存款状态明细",
        "dwd.dwd_sts_crd_loan_prom_note": "贷款借据明细",
        "dwd.dwd_fin_subj_bal": "总账科目余额",
        "dwd.dwd_fin_subj_info": "总账科目目录",
        "dwd.dwd_fin_genr_ldgr_acont_asb": "核心分户账余额",
        "dws.dws_metric_val": "指标结果主表",
        "dws.dws_metric_info": "指标元数据目录",
    }
    for tbl, lbl in core_tables.items():
        cols = [(c["name"], c["type"], c["cn"]) for c in catalog[tbl]]
        _ddl(cur, tbl, cols, lbl)

    for suffix in ("st", "cx", "zpx"):
        cur.execute(f"CREATE TABLE IF NOT EXISTS dws.dws_metric_val_{suffix} LIKE dws.dws_metric_val")

    for tbl, cols in dim_codes.TABLES.values():
        _ddl(cur, f"dim.{tbl}", [(c, "varchar(180)", c) for c in cols], "标准码表")
    _ddl(cur, "dim.dw_code_dict", [(c, "varchar(80)", c) for c in ("dw_column", "dw_code", "dw_comment")], "维度码值字典")
    cur.execute(
        "CREATE OR REPLACE VIEW dim.v_dw_code_dict AS "
        "SELECT dw_column, dw_code, dw_comment FROM dim.dw_code_dict"
    )

    # Voucher & manual adjust tables aligned with quality_report.collect_adjustment_stats (zero SQL warnings)
    cur.execute(
        "CREATE TABLE IF NOT EXISTS dwd.dwd_trad_oth_vchr_entry ("
        "VCHR_ENTRY_VCHR_NO VARCHAR(32), VCHR_ENTRY_ENTRY_NO INT, VCHR_DT DATE, ETL_DATE DATE, "
        "VCHR_ENTRY_SUMR VARCHAR(240), VCHR_ENTRY_AMT DECIMAL(18,2), SUBJ_ID VARCHAR(32), BOOK_DR_CR_FLAG VARCHAR(8))"
    )
    cur.execute(
        "CREATE TABLE IF NOT EXISTS ads.ads_manual_adjust ("
        "ID INT PRIMARY KEY, DATA_DT DATE, ETL_DATE VARCHAR(16), KM_XL VARCHAR(120), QM_YE DECIMAL(18,2))"
    )
    cur.execute(
        "CREATE TABLE IF NOT EXISTS rec.rec_jds_qt_qxmx_off ("
        "ID INT PRIMARY KEY, JXRQ VARCHAR(16), ETL_DATE VARCHAR(16), CUST_NAME VARCHAR(120), BWJXJE VARCHAR(32))"
    )

    # MDM 13 tables
    mdm_entities = _read_seed("mdm_services.json")["entities"]
    for e in mdm_entities:
        cols = {c["name"]: c["cn"] for c in e["columns"]}
        cols.setdefault("etl_date", "采集日期")
        _ddl(cur, e["table"], [(n, "varchar(120)", cn) for n, cn in cols.items()], e["entity_cn"])

    cur.execute(
        "CREATE TABLE IF NOT EXISTS tmp.tmp_legacy_calc_20261101 ("
        "id INT PRIMARY KEY, biz_dt VARCHAR(16), note VARCHAR(120), amt DECIMAL(18,2))"
    )
    cur.execute(
        "CREATE TABLE IF NOT EXISTS tmp.tmp_reconcile_scratch_20261115 ("
        "id INT PRIMARY KEY, rule_id VARCHAR(32), diff_amt DECIMAL(18,2))"
    )
    cur.execute(
        "CREATE TABLE IF NOT EXISTS bf.tmp_loan_calc_202611_bak20261209 ("
        "id INT PRIMARY KEY, note VARCHAR(120), amt DECIMAL(18,2))"
    )

    # All DDL has completed. Insert the unique stamp in the same transaction as the rows.
    cur.execute("INSERT INTO `demo_meta`.`stamps` VALUES (%s)", (SEED_STAMP,))
    # Seed DIM codes & field enums
    for col, label, pairs in [
        ("CURR_CD", "币种代码", [("CNY", "人民币"), ("USD", "美元"), ("EUR", "欧元"), ("HKD", "港币")]),
        ("ACCT_STS", "账户状态", [("01", "正常"), ("02", "冻结"), ("03", "销户")]),
        ("FIVE_LVL", "五级分类", [("1", "正常"), ("2", "关注"), ("3", "次级"), ("4", "可疑"), ("5", "损失")]),
        ("LOAN_BIZ_CLASS", "贷款业务大类", [("LN_ZY", "自营贷款"), ("LN_SDL", "银团贷款"), ("LN_WT", "委托贷款")]),
        ("ORG_ID", "分支机构", [("DEMO-ORG-1", "总部资金中心"), ("DEMO-ORG-2", "华东区域分公司"), ("DEMO-ORG-3", "华北区域分公司"), ("DEMO-ORG-4", "华南区域分公司")]),
    ]:
        std_no = "STD_" + col
        for code, cn in pairs:
            _insert(cur, "dim.dim_dw_standard_code", [dict(standard_no=std_no, standard_name=label, dw_code=code, dw_comment=cn, data_src="标准字典")])
            _insert(cur, "dim.dw_code_dict", [dict(dw_column=col, dw_code=code, dw_comment=cn)])
            _insert(cur, "dim.dim_dwd_field_enum", [dict(dwd_table="DWD_STS_DEP", dwd_column=col, field_code=code, field_label=cn, ref_standard=std_no, ref_code=code, evidence="标准核定")])
        _insert(cur, "dim.dim_dwd_standard_map", [dict(dwd_table="DWD_STS_DEP", dwd_table_name="存款状态明细", dwd_column=col, dwd_column_name=label, standard_no=std_no)])
        _insert(cur, "dim.dim_dws_standard_map", [dict(dim=col, dim_name=label, standard_no=std_no)])


    # Seed 13 MDM entities
    org_names = ["示例金融控股总部", "华东区域分公司", "华北区域分公司", "华南区域分公司", "西南区域分公司", "资金运营部"]
    for e in mdm_entities:
        p = e["profile"]
        names = {c["name"] for c in e["columns"]} | {"etl_date"}
        rows = []
        for i in range(1, 7):
            row = {n: None for n in sorted(names)}
            for n in names:
                if n.endswith(("_status", "_enable")):
                    row[n] = "1"
                elif n == "isdelete" or n.endswith("_dr"):
                    row[n] = "0"
                elif n.endswith(("_unitid", "_departmentid")):
                    row[n] = "DEMO-ORG-1"
            code = ("DEMO-ORG-" if e["entity_code"] == "HTORGANIZATION" else f"DEMO-{e['entity_code'][:6]}-") + str(i)
            nm = org_names[i - 1] if e["entity_code"] == "HTORGANIZATION" else f"演示{e['entity_cn']}{i:02d}"
            row.update({p["id_col"]: code, p["code_col"]: code, p["name_col"]: nm, "etl_date": end.strftime("%Y%m%d")})
            if p["parent_col"]:
                row[p["parent_col"]] = None if i == 1 else rows[0][p["id_col"]]
            rows.append(row)
        _insert(cur, e["table"], rows)

    # Metrics aligned with reconcile rules so 95%+ active rules match cleanly + 1 explainable variance
    defs = {m["metric_code"]: m for m in _read_seed("lineage.json")["metrics_catalog"]}
    metric_infos = [
        ("FC-DEP-02-0001-B", "存款余额", "存款业务", "存款规模", "活期与定期", "dwd.dwd_sts_dep", "元", "CURR_CD,ORG_ID,SUBJ_ID"),
        ("FC-DEP-02-0010-C", "存款余额年日均", "存款业务", "存款规模", "日均统计", "dwd.dwd_sts_dep", "元", "CURR_CD,ORG_ID,SUBJ_ID"),
        ("FC-CRD-02-0001-B", "贷款余额", "信贷业务", "贷款规模", "自营贷款", "dwd.dwd_sts_crd_loan_prom_note", "元", "CURR_CD,ORG_ID,SUBJ_ID,LOAN_BIZ_CLASS"),
        ("FC-CRD-02-0097-C", "贷款年日均", "信贷业务", "贷款规模", "日均统计", "dwd.dwd_sts_crd_loan_prom_note", "元", "CURR_CD,ORG_ID,SUBJ_ID,LOAN_BIZ_CLASS"),
        ("FC-CRD-04-0010-B", "票据贴现面值余额", "票据业务", "贴现规模", "电子票据", "dwd.dwd_sts_crd_loan_prom_note", "元", "CURR_CD,ORG_ID,SUBJ_ID"),
        ("FC-CRD-04-0029-C", "票据贴现面值余额年日均", "票据业务", "贴现规模", "日均统计", "dwd.dwd_sts_crd_loan_prom_note", "元", "CURR_CD,ORG_ID,SUBJ_ID"),
        ("FC-OPR-04-0002-B", "存放央行准备金余额", "同业投资", "准备金", "法定存款准备金", "dwd.dwd_fin_subj_bal", "元", "CURR_CD,BIZ_MODULE,BIZ_TYPE,DETAIL_CAT,PERIOD_FLAG"),
        ("FC-RSK-06-0002-C", "存贷款比例", "风险合规", "监管指标", "流动性", "dws.dws_metric_val", "%", "CURR_CD"),
    ]
    for code, nm, l1, l2, l3, src_tbl, unit, vdim in metric_infos:
        m = defs.get(code) or {}
        _insert(cur, "dws.dws_metric_info", [{
            "metric_code": code,
            "metric_name": m.get("metric_name") or nm,
            "lvl1_type": l1,
            "lvl2_type": l2,
            "lvl3_type": l3,
            "source_table": src_tbl,
            "metric_unit": unit,
            "metric_freq": "日",
            "valid_dim": vdim,
            "metric_type": "衍生" if code.endswith("-C") else "基础",
            "metric_desc": f"企业级标准合成演示指标（{nm}）",
            "is_del": "0",
            "is_achieve": "1",
        }])

    subjects = [
        ("20110101", "活期存款"),
        ("130301", "自营客户贷款"),
        ("130101", "贴现资产"),
        ("100301", "存放中央银行款项"),
    ]
    subj_cols = {c["name"] for c in catalog["dwd.dwd_fin_subj_info"]}
    for sid, sname in subjects:
        row = dict(SUBJ_ID=sid, SUBJ_NAME=sname, SUBJ_LVL="1", SUBJ_TYPE="1", ETL_DATE=end)
        if "ORG_ID" in subj_cols:
            row["ORG_ID"] = "DEMO-ORG-1"
        _insert(cur, "dwd.dwd_fin_subj_info", [row])

    m_rows, dep_rows, loan_rows, bal_rows = [], [], [], []
    currencies = ["CNY", "CNY", "CNY", "USD", "EUR", "HKD"]
    orgs = ["DEMO-ORG-1", "DEMO-ORG-2", "DEMO-ORG-3", "DEMO-ORG-4"]
    dep_cols = {c["name"] for c in catalog["dwd.dwd_sts_dep"]}
    loan_cols = {c["name"] for c in catalog["dwd.dwd_sts_crd_loan_prom_note"]}

    for day_idx in range(90):
        day = end - dt.timedelta(days=89 - day_idx)
        cny_dep = cny_loan = cny_bill = cny_resv = 0.0
        for i in range(6):
            curr = currencies[i]
            org = orgs[i % len(orgs)]
            cust = f"DEMO-CUST-{i + 1:03d}"
            base = 18_500_000 + 2_400_000 * i + 125_000 * day_idx + 48_000 * ((day_idx + 2 * i) % 7)
            dep_v = round(base * 1.0, 2)
            loan_v = round(base * 0.62, 2)
            bill_v = round(base * 0.18, 2)
            resv_v = round(base * 0.15, 2)

            # Deposit balance & daily avg
            dim_dep = json.dumps({"CURR_CD": curr, "ORG_ID": org, "SUBJ_ID": "20110101"}, separators=(",", ":"))
            m_rows.append(dict(metric_code="FC-DEP-02-0001-B", metric_name="存款余额", data_dt=day, dim=dim_dep, val=dep_v, etl_date=day.isoformat()))
            m_rows.append(dict(metric_code="FC-DEP-02-0010-C", metric_name="存款余额年日均", data_dt=day, dim=dim_dep, val=round(dep_v * 0.985, 2), etl_date=day.isoformat()))

            # Loan balance & daily avg (tagged LN_ZY for self-operated loan reconcile rules!)
            dim_loan = json.dumps({"CURR_CD": curr, "ORG_ID": org, "SUBJ_ID": "130301", "LOAN_BIZ_CLASS": "LN_ZY"}, separators=(",", ":"))
            m_rows.append(dict(metric_code="FC-CRD-02-0001-B", metric_name="贷款余额", data_dt=day, dim=dim_loan, val=loan_v, etl_date=day.isoformat()))
            m_rows.append(dict(metric_code="FC-CRD-02-0097-C", metric_name="贷款年日均", data_dt=day, dim=dim_loan, val=round(loan_v * 0.985, 2), etl_date=day.isoformat()))

            # Bill discount balance & daily avg
            dim_bill = json.dumps({"CURR_CD": curr, "ORG_ID": org, "SUBJ_ID": "130101"}, separators=(",", ":"))
            m_rows.append(dict(metric_code="FC-CRD-04-0010-B", metric_name="票据贴现面值余额", data_dt=day, dim=dim_bill, val=bill_v, etl_date=day.isoformat()))
            m_rows.append(dict(metric_code="FC-CRD-04-0029-C", metric_name="票据贴现面值余额年日均", data_dt=day, dim=dim_bill, val=round(bill_v * 0.985, 2), etl_date=day.isoformat()))

            # DWD deposit row with ETL_DATE populated!
            drow = dict(
                DPST_AGMT_ID=f"DEP-{day.strftime('%m%d')}-{i}",
                ORG_ID=org, CUST_ID=cust, CURR_CD=curr, DATA_DT=day,
                DPST_BAL=dep_v, SUBJ_ID="20110101",
                ACCT_STS=("01", "01", "01", "01", "01", "02")[i],
            )
            if "ETL_DATE" in dep_cols:
                drow["ETL_DATE"] = day
            dep_rows.append(drow)

            lrow = dict(
                PROM_NOTE_ID=f"LN-{day.strftime('%m%d')}-{i}",
                ORG_ID=org, CUST_ID=cust, CURR_CD=curr, BIZ_DT=day,
                LOAN_BAL=loan_v, LOAN_STS="01",
            )
            if "ETL_DATE" in loan_cols:
                lrow["ETL_DATE"] = day
            loan_rows.append(lrow)

            if curr == "CNY":
                cny_dep += dep_v
                cny_loan += loan_v
                cny_bill += bill_v
                cny_resv += resv_v

        # Reserve metric (unit in reconcile.py is 万元 -> store in 万元; intentional -1.2% discrepancy ONLY on latest day for live reconcile & ops proof demo)
        dim_resv = json.dumps(
            {"CURR_CD": "CNY", "BIZ_MODULE": "存款准备金", "BIZ_TYPE": "明细", "DETAIL_CAT": "存款准备金", "PERIOD_FLAG": "CY"},
            ensure_ascii=False, separators=(",", ":"),
        )
        resv_metric_v = round((cny_resv / 10000.0) * (0.988 if day_idx == 89 else 1.0), 4)
        m_rows.append(dict(metric_code="FC-OPR-04-0002-B", metric_name="存放央行准备金余额", data_dt=day, dim=dim_resv, val=resv_metric_v, etl_date=day.isoformat()))

        # LDR ratio (%)
        ldr_v = round((cny_loan / cny_dep) * 100.0, 4) if cny_dep else 62.0
        m_rows.append(dict(metric_code="FC-RSK-06-0002-C", metric_name="存贷款比例", data_dt=day, dim=json.dumps({"CURR_CD": "CNY"}, separators=(",", ":")), val=ldr_v, etl_date=day.isoformat()))

        for sid, sname, tot in [
            ("20110101", "活期存款", cny_dep),
            ("130301", "自营客户贷款", cny_loan),
            ("130101", "贴现资产", cny_bill),
            ("100301", "存放中央银行款项", cny_resv),
        ]:
            bal_rows.append(dict(
                DATA_DT=day, ETL_DATE=day, SUBJ_ID=sid, SUBJ_TYPE="1", SUBJ_NAME=sname,
                BAL_END=round(tot, 2), DAILY_AVG=round(tot * 0.985, 2),
            ))

    _insert(cur, "dws.dws_metric_val", m_rows)
    _insert(cur, "dwd.dwd_sts_dep", dep_rows)
    _insert(cur, "dwd.dwd_sts_crd_loan_prom_note", loan_rows)
    _insert(cur, "dwd.dwd_fin_subj_bal", bal_rows)

    asb_cols = {c["name"] for c in catalog["dwd.dwd_fin_genr_ldgr_acont_asb"]}
    if "ETL_DATE" in asb_cols and "ACCT_NO" in asb_cols:
        cur.execute(
            "INSERT INTO dwd.dwd_fin_genr_ldgr_acont_asb "
            "(ACONT_DT, ETL_DATE, ACCT_NO, SUBJ_ID, SUBJ_NAME, END_BAL, CUR_PRD_DEBIT_AMT, CUR_PRD_CRDT_AMT, DATA_SRC, CURR_CD) "
            "SELECT DATA_DT, ETL_DATE, CONCAT('ACCT-', SUBJ_ID), SUBJ_ID, SUBJ_NAME, BAL_END, 0, 0, '核心', 'CNY' FROM dwd.dwd_fin_subj_bal"
        )
    else:
        cur.execute(
            "INSERT INTO dwd.dwd_fin_genr_ldgr_acont_asb "
            "(ACONT_DT, SUBJ_ID, SUBJ_NAME, END_BAL, CUR_PRD_DEBIT_AMT, CUR_PRD_CRDT_AMT, DATA_SRC, CURR_CD) "
            "SELECT DATA_DT, SUBJ_ID, SUBJ_NAME, BAL_END, 0, 0, '核心', 'CNY' FROM dwd.dwd_fin_subj_bal"
        )

    # Seed realistic adjustment vouchers & manual adjustments for quality report section 5
    cur.executemany(
        "INSERT INTO dwd.dwd_trad_oth_vchr_entry VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        [
            ("PZ-202612-001", 1, end, end, "月末准备金跨日利息调账凭证", 128500.00, "100301", "D"),
            ("PZ-202612-001", 2, end, end, "月末准备金跨日利息调账凭证", -128500.00, "20110101", "C"),
            ("PZ-202612-002", 1, end - dt.timedelta(days=3), end - dt.timedelta(days=3), "成员单位存款科目归类手工调账", 356000.00, "20110101", "D"),
        ],
    )
    etl_str = end.strftime("%Y%m%d")
    cur.executemany(
        "INSERT INTO ads.ads_manual_adjust VALUES (%s, %s, %s, %s, %s)",
        [
            (1, end, etl_str, "预算执行-资金利息收入调整", 420000.00),
            (2, end, etl_str, "预算执行-同业往来收益调整", 185000.00),
        ],
    )
    cur.executemany(
        "INSERT INTO rec.rec_jds_qt_qxmx_off VALUES (%s, %s, %s, %s, %s)",
        [
            (1, end.isoformat(), etl_str, "示例同业往来客户A", "64200.00"),
        ],
    )

    # Seed live tmp & bf tables for Auto-Ops lossless migration + 1-click restore demo
    cur.executemany(
        "INSERT IGNORE INTO tmp.tmp_legacy_calc_20261101 VALUES (%s,%s,%s,%s)",
        [(i, "2026-11-01", f"历史临时试算样本 {i}", 12000.5 * i) for i in range(1, 26)],
    )
    cur.executemany(
        "INSERT IGNORE INTO tmp.tmp_reconcile_scratch_20261115 VALUES (%s,%s,%s)",
        [(i, f"REC-DEMO-{i:03d}", 0.0) for i in range(1, 16)],
    )
    cur.executemany(
        "INSERT IGNORE INTO bf.tmp_loan_calc_202611_bak20261209 VALUES (%s,%s,%s)",
        [(i, f"已归档可一键恢复样本 {i}", 50000.0 * i) for i in range(1, 11)],
    )

    print(f"[demo-mysql] 合成数据共 {len(m_rows)} 条指标值，{len(dep_rows)} 条存款明细，{len(loan_rows)} 条贷款明细，{len(mdm_entities)} 类主数据")


def export_sql(folder: Path, end: dt.date) -> None:
    """Render only project-owned demo definitions. Never connect to a live database."""
    connection = pymysql.connect(defer_connect=True, charset="utf8mb4")
    connection.server_status = 0
    ddl = ["-- MySQL 8 · 独立演示环境", "SET NAMES utf8mb4;",
           "CREATE DATABASE IF NOT EXISTS `demo_meta` CHARACTER SET utf8mb4;",
           "CREATE TABLE IF NOT EXISTS `demo_meta`.`stamps` (name VARCHAR(64) PRIMARY KEY);"]
    seed = [f"-- 全部为合成数据，截止 {end}。在空演示库执行一次，出现错误时停止导入。",
            "SET NAMES utf8mb4;", "START TRANSACTION;"]

    class Writer(pymysql.cursors.Cursor):
        def execute(self, query, args=None):
            statement = self.mogrify(query, args)
            target = ddl if query.startswith("CREATE ") else seed
            target.append(statement + ";")

        def executemany(self, query, args):
            for row in args:
                self.execute(query, row)

    _populate(Writer(connection), end)
    seed.append("COMMIT;")
    folder.mkdir(parents=True, exist_ok=True)
    for name, lines in [("01_mysql_ddl.sql", ddl), ("02_mysql_seed.sql", seed)]:
        (folder / name).write_text("\n".join(lines) + "\n", encoding="utf-8")


def seed_platform_stores(reset: bool = False) -> None:
    if reset:
        for fn in ("ops-agent.db", "ops-agent.db-wal", "ops-agent.db-shm", "agent.db", "agent.db-wal", "agent.db-shm", "bulu.db"):
            p = ROOT / "data" / fn
            if p.exists():
                p.unlink(missing_ok=True)

    from metricquery import bulu, dim_registry, gov_store, kb, metric_logic, monitor, ops_engine, quality_report, quality_rules, reconcile

    from metricquery import agent_hub, studio_hub

    gov_store.ensure_initialized()
    studio_hub.ensure_seeded()
    with agent_hub._agent_conn():
        pass
    dim_registry.ensure_seeded()
    metric_logic.ensure_scripts_loaded()
    kb.ensure_seeded()
    bulu.init()

    # Pre-seed a realistic active bulu task + 4 entries (2 approved, 1 submitted, 1 draft)
    tasks = bulu.list_tasks()
    if not tasks:
        tpls = bulu.list_templates()
        if tpls:
            t_new = bulu.save_task({
                "template_id": tpls[0]["id"],
                "title": f"{dt.date.today().year}年同业客户授信额度补录（{dt.date.today().strftime('%Y-%m')}）",
                "period": dt.date.today().strftime("%Y-%m"),
                "org_scope": "资金运营部 / 风险管理部 / 各分支机构",
                "assignee": "王敏（风控专员）",
                "due_date": f"{dt.date.today().year}-12-31",
                "status": "open",
                "note": "演示补录任务：支持在线公式合计、18位信用代码强校验、逐行审核与 Excel 导入导出。",
            }, actor="admin")
            tasks = [t_new]

    if tasks:
        tid = tasks[0]["id"]
        cur_entries = (bulu.list_entries(tid) or {}).get("entries") or []
        if not cur_entries:
            res_sub = bulu.save_entries(
                tid,
                [
                    {
                        "org_type": "银行", "cust_name": "示例工商银行股份有限公司",
                        "credit_code": "91100000100003962T", "serial_no": "SX-2026-001",
                        "limit_deposit": 80000, "limit_cd": 50000, "limit_funding": 30000,
                        "limit_fixed_income": 40000, "limit_other": 0,
                        "currency": "人民币", "unit": "万元",
                        "start_date": "2026-01-01", "end_date": "2026-12-31", "revolving": "是", "temporary": "否",
                    },
                    {
                        "org_type": "银行", "cust_name": "示例招商银行股份有限公司",
                        "credit_code": "9144030010001686XA", "serial_no": "SX-2026-002",
                        "limit_deposit": 60000, "limit_cd": 40000, "limit_funding": 25000,
                        "limit_fixed_income": 35000, "limit_other": 10000,
                        "currency": "人民币", "unit": "万元",
                        "start_date": "2026-01-01", "end_date": "2026-12-31", "revolving": "是", "temporary": "否",
                    },
                    {
                        "org_type": "银行", "cust_name": "示例国家开发银行",
                        "credit_code": "911100000000184548", "serial_no": "SX-2026-003",
                        "limit_deposit": 50000, "limit_cd": 30000, "limit_funding": 20000,
                        "limit_fixed_income": 20000, "limit_other": 0,
                        "currency": "人民币", "unit": "万元",
                        "start_date": "2026-01-01", "end_date": "2026-12-31", "revolving": "是", "temporary": "否",
                    },
                ],
                actor="王敏",
                submit=True,
            )
            saved_rows = (bulu.list_entries(tid) or {}).get("entries") or []
            for ent in saved_rows[:2]:
                bulu.review_entry(ent["id"], action="approve", note="授信额度核验通过", actor="风控总监")
            # Add 1 draft row
            bulu.save_entries(
                tid,
                [
                    {
                        "org_type": "证券公司", "cust_name": "示例华泰证券股份有限公司",
                        "credit_code": "91320000704041011J", "serial_no": "SX-2026-004",
                        "limit_deposit": 30000, "limit_cd": 20000, "limit_funding": 15000,
                        "limit_fixed_income": 25000, "limit_other": 0,
                        "currency": "人民币", "unit": "万元",
                        "start_date": "2026-01-01", "end_date": "2026-12-31", "revolving": "是", "temporary": "否",
                    },
                ],
                actor="王敏",
                submit=False,
            )
            if res_sub.get("errors"):
                print(f"[demo-stores] 补录校验告警: {res_sub['errors']}")

    # Refresh quality alerts, reconcile, rules, ops-agent baseline & monthly quality report in right order!
    try:
        monitor.get_alerts(days=60, refresh=True)
        reconcile.get_reconciliation(days=60, refresh=True, trigger_type="bootstrap")
        quality_rules.bootstrap()
        quality_rules.run_all(trigger="bootstrap")
        ops_engine.ensure_seeded()
        cur_m = dt.date.today().strftime("%Y-%m")
        quality_report.generate_report(month=cur_m, force=True, use_ai=False)
        print(f"[demo-stores] 全模块 SQLite 底座 + 补录任务(4条) + {cur_m} 月度质量报告刷新完成")
    except Exception as exc:
        print(f"[demo-stores] 预热提示（不影响启动）: {exc}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--reset", action="store_true", help="重建合成演示库与本地演示台账")
    parser.add_argument("--export-sql", type=Path, help="仅离线生成 MySQL 建表和合成数据脚本")
    parser.add_argument("--end-date", type=dt.date.fromisoformat, help="导出的合成数据截止日 YYYY-MM-DD")
    args = parser.parse_args()
    if args.export_sql:
        export_sql(args.export_sql, args.end_date or dt.date.today() - dt.timedelta(days=1))
        return
    if args.end_date:
        parser.error("--end-date 仅用于 --export-sql")
    ensure_private_mysqld()
    seed_mysql(reset=args.reset)
    write_datasource_env()
    seed_platform_stores(reset=args.reset)
    print("[bootstrap] 全部完成！可启动服务：python3 -m metricquery serve --host 127.0.0.1 --port 8686")


if __name__ == "__main__":
    main()
