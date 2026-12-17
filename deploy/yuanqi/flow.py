import pymysql, json, sys
from pathlib import Path

DATASETS = {"deposit": 3101, "loan": 3102}


def connect(role):
    return pymysql.connect(
        **json.loads((Path("/opt/lab") / (role + ".json")).read_text()),
        charset="utf8mb4",
        ssl={"ca": "/opt/lab/ca.pem", "check_hostname": False},
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=3,
        read_timeout=8,
        write_timeout=8
    )


def sql(k):
    assert k in DATASETS
    return (
        "INSERT INTO mq_lab.daily (dataset,biz_date,n,amount) "
        "SELECT dataset,biz_date,COUNT(1),SUM(amount) FROM mq_lab.landing "
        "WHERE dataset='" + k + "' GROUP BY dataset,biz_date "
        "ON DUPLICATE KEY UPDATE n=VALUES(n),amount=VALUES(amount)"
    )


def service_sql(k):
    assert k in DATASETS
    return "SELECT biz_date,n,amount FROM mq_lab.daily WHERE dataset='" + k + "' AND biz_date=${biz_date}"


def org_sql(k):
    if k not in DATASETS:
        raise ValueError("invalid_dataset")
    return (
        "INSERT INTO mq_lab.daily (dataset,biz_date,n,amount) "
        "SELECT dataset,biz_date,SUM(org_rows),SUM(org_total) FROM ("
        "SELECT dataset,biz_date,org,COUNT(*) AS org_rows,SUM(amount) AS org_total "
        "FROM mq_lab.landing WHERE dataset='" + k + "' GROUP BY dataset,biz_date,org"
        ") org_daily GROUP BY dataset,biz_date "
        "ON DUPLICATE KEY UPDATE n=VALUES(n),amount=VALUES(amount)"
    )


def pipeline(c, k):
    if k not in DATASETS:
        raise ValueError("invalid_dataset")
    c.execute("select * from pipeline where task_name=%s", ("mq_" + k + "_daily",))
    rows = c.fetchall()
    if len(rows) != 1:
        raise ValueError("mapping_changed")
    p = rows[0]
    if json.loads(p["plugins"]) != {
        "source": "source",
        "target": "landing",
        "dataset": k,
        "columns": ["dataset", "seq", "biz_date", "org", "amount"],
    }:
        raise ValueError("mapping_changed")
    if p["sql_text"] not in (sql(k), org_sql(k)) or p["sql_text"] != p["saved_sql"]:
        raise ValueError("sql_changed")
    return p


def check_landing(c, k):
    c.execute(
        """select count(*) read_rows,count(l.seq) matched,
  (select count(*) from landing where dataset=%s) landed_rows
  from source s left join landing l on s.dataset=l.dataset and s.seq=l.seq
  and s.org=l.org and s.amount=l.amount and s.biz_date=l.biz_date where s.dataset=%s""",
        (k, k),
    )
    r = c.fetchone()
    if not r["read_rows"] or r["matched"] != r["read_rows"] or r["matched"] != r["landed_rows"]:
        raise ValueError("extract_required")
    return r


def extract(c, k):
    p = pipeline(c, k)
    changed = c.execute(
        "insert into landing(dataset,seq,biz_date,org,amount) select dataset,seq,biz_date,org,amount from source where dataset=%s on duplicate key update biz_date=values(biz_date),org=values(org),amount=values(amount)",
        (k,),
    )
    return dict(**check_landing(c, k), affected=changed, task_id=p["task_id"], verified=True)


def develop(c, k, engine, instance=None):
    p = pipeline(c, k)
    a = check_landing(c, k)
    c.execute(p["sql_text"])
    c.execute(
        """select count(*) days,count(d.biz_date) matched,
  (select count(*) from daily where dataset=%s) actual_days
  from (select dataset,biz_date,count(*) n,sum(amount) amount from source
  where dataset=%s group by dataset,biz_date) s
  left join daily d on d.dataset=s.dataset and d.biz_date=s.biz_date
  and d.n=s.n and d.amount=s.amount""",
        (k, k),
    )
    b = c.fetchone()
    if b["days"] != b["matched"] or b["days"] != b["actual_days"]:
        raise ValueError("reconcile_failed")
    i = instance or {}
    c.execute(
        "insert into runs(dataset,source_rows,days,engine,instance_id,flow_version,batch_ref) values(%s,%s,%s,%s,%s,%s,%s)",
        (k, a["read_rows"], b["days"], engine, i.get("id"), p["version"], i.get("batch_ref")),
    )
    return dict(
        run_id=c.lastrowid,
        rows=a["read_rows"],
        days=b["days"],
        verified=True,
        executor=engine,
        flow_version=p["version"],
        instance_id=i.get("id"),
    )


def transform(c, k, engine):
    instance = None
    if engine == "DSMP":
        c.execute(
            "select id,batch_ref from executing where process_definition_code=%s", (4300000000 + DATASETS[k],)
        )
        matches = c.fetchall()
        if len(matches) != 1:
            raise ValueError("ambiguous_instance")
        instance = matches[0]
    extract(c, k)
    return develop(c, k, engine, instance)


if __name__ == "__main__":
    k = sys.argv[1]
    if k not in DATASETS:
        raise ValueError("invalid_dataset")
    with connect("runner") as db:
        with db.cursor() as c:
            result = transform(c, k, "DSMP")
        db.commit()
        print(json.dumps(result))
