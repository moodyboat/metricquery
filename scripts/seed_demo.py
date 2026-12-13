"""Populate an explicitly marked, private MySQL demo instance with synthetic business rows."""
import argparse
import json
import os
import re
from configparser import ConfigParser
from datetime import date, timedelta
from pathlib import Path

import pymysql

from metricquery import dim_codes

ASSETS = Path(__file__).resolve().parents[1] / "metricquery" / "data"
DEPOSIT = "DEMO-DEP-BAL"
LOAN = "DEMO-LOAN-BAL"
TABLES = {
    "dwd.dwd_sts_dep": "存款状态",
    "dwd.dwd_sts_crd_loan_prom_note": "贷款借据",
    "dwd.dwd_fin_subj_bal": "总账科目余额",
    "dwd.dwd_fin_subj_info": "总账科目目录",
    "dws.dws_metric_val": "指标结果",
    "dws.dws_metric_info": "指标登记",
}


def read_seed(filename):
    return json.loads((ASSETS / filename).read_text(encoding="utf-8"))


def ident(name):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(name)
    return "`" + name + "`"


def ddl(cur, table, columns, label):
    schema, short = table.split(".")
    declarations = []
    for name, typ, comment in columns:
        if not re.fullmatch(r"(?:varchar|char|decimal|int|bigint|date|datetime|text|timestamp)(?:\(\d+(?:,\d+)?\))?", typ, re.I):
            raise ValueError(f"Unsupported demo column type: {typ}")
        width = re.fullmatch(r"varchar\((\d+)\)", typ, re.I)
        if width and int(width[1]) > 512:
            typ = "text"
        declarations.append(f"{ident(name)} {typ} COMMENT {cur.connection.escape(comment or name)}")
    cur.execute(f"CREATE TABLE IF NOT EXISTS {ident(schema)}.{ident(short)} ({', '.join(declarations)}) "
                f"COMMENT={cur.connection.escape(label + '（演示）')}")


def prepare(cur, mdm):
    for schema in ("dws", "dwd", "dim", "ods"):
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {ident(schema)} CHARACTER SET utf8mb4")
    catalog = read_seed("catalog.json")["table_columns"]
    for table, label in TABLES.items():
        columns = [(c["name"], c["type"].lower(), c["cn"]) for c in catalog[table]]
        ddl(cur, table, columns, label)
    for suffix in ("st", "cx", "zpx"):
        cur.execute(f"CREATE TABLE IF NOT EXISTS dws.dws_metric_val_{suffix} LIKE dws.dws_metric_val")
    for table, columns in dim_codes.TABLES.values():
        ddl(cur, "dim." + table, [(c, "varchar(160)", c) for c in columns], "演示码表")
    ddl(cur, "dim.dw_code_dict", [(c, "varchar(80)", c) for c in ("dw_column", "dw_code", "dw_comment")], "维度码值")
    for entity in mdm:
        cols = {c["name"]: c["cn"] for c in entity["columns"]}
        cols.setdefault("etl_date", "采集日期")
        ddl(cur, entity["table"], [(name, "varchar(120)", cn) for name, cn in cols.items()], entity["entity_cn"])


def insert(cur, table, rows):
    if not rows:
        return
    columns = list(rows[0])
    sql = ("INSERT INTO " + ".".join(ident(s) for s in table.split(".")) + " (" +
           ", ".join(ident(c) for c in columns) + ") VALUES (" + ", ".join(["%s"] * len(columns)) + ")")
    cur.executemany(sql, [tuple(r[c] for c in columns) for r in rows])


def add_codes(cur):
    for col, label, pairs in [
        ("CURR_CD", "币种", [("CNY", "人民币"), ("USD", "美元")]),
        ("ACCT_STS", "账户状态", [("01", "正常"), ("02", "冻结"), ("03", "销户")]),
    ]:
        no = "DEMO_" + col
        for code, cn in pairs:
            insert(cur, "dim.dim_dw_standard_code", [dict(standard_no=no, standard_name=label, dw_code=code, dw_comment=cn, data_src="演示字典")])
            insert(cur, "dim.dw_code_dict", [dict(dw_column=col, dw_code=code, dw_comment=cn)])
        insert(cur, "dim.dim_dwd_standard_map", [dict(dwd_table="DWD_STS_DEP", dwd_table_name="存款状态", dwd_column=col, dwd_column_name=label, standard_no=no)])
        insert(cur, "dim.dim_dws_standard_map", [dict(dim=col, dim_name=label, standard_no=no)])


def add_master_data(cur, entities, end):
    for e in entities:
        p = e["profile"]
        names = {c["name"] for c in e["columns"]} | {"etl_date"}
        rows = []
        for i in range(1, 5):
            row = {name: None for name in sorted(names)}
            for name in names:
                if name.endswith(("_status", "_enable")):
                    row[name] = "1"
                elif name == "isdelete" or name.endswith("_dr"):
                    row[name] = "0"
                elif name.endswith(("_unitid", "_departmentid")):
                    row[name] = "DEMO-ORG-1"
            code = ("DEMO-ORG-" if e["entity_code"] == "HTORGANIZATION" else "DEMO-") + str(i)
            row.update({p["id_col"]: code, p["code_col"]: code,
                        p["name_col"]: "演示" + e["entity_cn"] + str(i), "etl_date": end.strftime("%Y%m%d")})
            if p["parent_col"]:
                row[p["parent_col"]] = rows[0][p["id_col"]] if rows else None
            rows.append(row)
        insert(cur, e["table"], rows)


def add_finance(cur, end):
    definitions = {m["metric_code"]: m for m in read_seed("lineage.json")["metrics_catalog"]}
    for code, source in [(DEPOSIT, "dwd.dwd_sts_dep"), (LOAN, "dwd.dwd_sts_crd_loan_prom_note")]:
        m = definitions[code]
        insert(cur, "dws.dws_metric_info", [{**{k: m[k] for k in ("metric_code", "metric_name", "lvl1_type", "lvl2_type", "lvl3_type")},
               "source_table": source, "metric_unit": "元", "metric_freq": "日", "valid_dim": "CURR_CD,ORG_ID,SUBJ_ID",
               "metric_type": "基础", "metric_desc": "演示用合成余额", "is_del": "0", "is_achieve": "1"}])
    results, deposits, loans, balances = [], [], [], []
    subjects = [("20110101", "活期存款"), ("130301", "客户贷款")]
    for sid, title in subjects:
        insert(cur, "dwd.dwd_fin_subj_info", [dict(SUBJ_ID=sid, SUBJ_NAME=title, SUBJ_LVL="1", SUBJ_TYPE="1", ETL_DATE=end)])
    for day_index in range(90):
        day = end - timedelta(days=89 - day_index)
        totals = {sid: 0 for sid, _ in subjects}
        for i in range(6):
            currency = "CNY" if i % 3 != 2 else "USD"
            org = "DEMO-ORG-" + str(i % 3 + 1)
            customer = "DEMO-CUSTOMER-" + str(i + 1)
            for code, (sid, _) in zip((DEPOSIT, LOAN), subjects):
                value = 1150000 + 130000 * i + 7600 * day_index + 3700 * ((day_index + 2*i) % 7)
                if code == LOAN:
                    value = value * 3 // 5
                    loans.append(dict(PROM_NOTE_ID=f"DEMO-L{i}", ORG_ID=org, CUST_ID=customer, CURR_CD=currency, BIZ_DT=day, LOAN_BAL=value, LOAN_STS="01"))
                else:
                    deposits.append(dict(DPST_AGMT_ID=f"DEMO-D{i}", ORG_ID=org, CUST_ID=customer, CURR_CD=currency, DATA_DT=day, DPST_BAL=value, SUBJ_ID=sid, ACCT_STS=("01","01","01","01","02","03")[i]))
                dims = json.dumps(dict(CURR_CD=currency, ORG_ID=org, SUBJ_ID=sid), separators=(",", ":"))
                results.append(dict(metric_code=code, metric_name=definitions[code]["metric_name"], data_dt=day, dim=dims, val=value, etl_date=day.isoformat()))
                if currency == "CNY":
                    totals[sid] += value
        for sid, title in subjects:
            balances.append(dict(DATA_DT=day, ETL_DATE=day, SUBJ_ID=sid, SUBJ_TYPE="1", SUBJ_NAME=title,
                                 BAL_END=totals[sid], DAILY_AVG=totals[sid]))
    insert(cur, "dws.dws_metric_val", results)
    insert(cur, "dwd.dwd_sts_dep", deposits)
    insert(cur, "dwd.dwd_sts_crd_loan_prom_note", loans)
    insert(cur, "dwd.dwd_fin_subj_bal", balances)


def add_subledger(cur):
    table = "dwd.dwd_fin_genr_ldgr_acont_asb"
    columns = read_seed("catalog.json")["table_columns"][table]
    ddl(cur, table, [(c["name"], c["type"].lower(), c["cn"]) for c in columns], "核心分户账")
    cur.execute("""
        INSERT INTO dwd.dwd_fin_genr_ldgr_acont_asb
            (ACONT_DT, SUBJ_ID, SUBJ_NAME, END_BAL, CUR_PRD_DEBIT_AMT, CUR_PRD_CRDT_AMT, DATA_SRC, CURR_CD)
        SELECT DATA_DT, SUBJ_ID, SUBJ_NAME, BAL_END, 0, 0, '核心', 'CNY'
        FROM dwd.dwd_fin_subj_bal
    """)


def add_monthly_stock(cur):
    cur.execute("SELECT MAX(data_dt) FROM dws.dws_metric_val WHERE metric_code=%s", (DEPOSIT,))
    end = date.fromisoformat(str(cur.fetchone()[0]))
    last_closed = (end + timedelta(days=1)).replace(day=1) - timedelta(days=1)
    # 留出最近两个完整报告月，方便在质量页与导出中核对缺期。
    previous = last_closed.replace(day=1) - timedelta(days=1)
    observed = previous.replace(day=1) - timedelta(days=1)
    code, name = "DEMO-STOCK-EOM", "主仓月末库存"
    insert(cur, "dws.dws_metric_info", [dict(
        metric_code=code, metric_name=name, lvl1_type="运营", lvl2_type="库存",
        metric_unit="件", metric_freq="月", valid_dim="WAREHOUSE", metric_type="基础",
        metric_desc="用于按报告月核对缺期的合成快照", is_del="0", is_achieve="1",
    )])
    insert(cur, "dws.dws_metric_val", [dict(
        metric_code=code, metric_name=name, data_dt=observed, dim=json.dumps({"WAREHOUSE": "main"}),
        val=120, etl_date=observed.isoformat(),
    )])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--client-config", type=Path, help="MySQL client config with a private demo socket")
    mode.add_argument("--compose", action="store_true", help="Use the dedicated demo service")
    args = parser.parse_args()
    if args.compose:
        conn = pymysql.connect(host=os.environ["GB_HOST"], port=int(os.environ.get("GB_PORT", 3306)),
                               user=os.environ["GB_USER"], password=os.environ["GB_PASSWORD"], charset="utf8mb4")
    else:
        cfg = ConfigParser(interpolation=None)
        with args.client_config.open() as source:
            cfg.read_file(source)
        conn = pymysql.connect(user=cfg["client"]["user"], password=cfg["client"]["password"],
                               unix_socket=cfg["client"]["socket"], charset="utf8mb4")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT name FROM metricquery_demo.installation WHERE name='metricquery-synthetic-demo'")
            if not cur.fetchone():
                raise RuntimeError("Target is not the dedicated demo database")
            cur.execute("SELECT GET_LOCK('metricquery-demo-seed', 10)")
            if cur.fetchone()[0] != 1:
                raise RuntimeError("Another demo import is active")
            cur.execute("SELECT name FROM metricquery_demo.installation")
            installed = {row[0] for row in cur.fetchall()}
            if "seed-v1" not in installed:
                mdm = read_seed("mdm_services.json")["entities"]
                prepare(cur, mdm)
                end = date.today() - timedelta(days=1)
                add_codes(cur)
                add_master_data(cur, mdm, end)
                add_finance(cur, end)
                cur.execute("INSERT INTO metricquery_demo.installation VALUES ('seed-v1')")
                conn.commit()
                print("Installed 90 days of synthetic data through", end)
            if "subledger-v1" not in installed:
                add_subledger(cur)
                cur.execute("INSERT INTO metricquery_demo.installation VALUES ('subledger-v1')")
                conn.commit()
                print("Installed synthetic subledger balances")
            if "stock-monthly-v1" not in installed:
                add_monthly_stock(cur)
                cur.execute("INSERT INTO metricquery_demo.installation VALUES ('stock-monthly-v1')")
                conn.commit()
                print("Installed synthetic month-end stock")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
