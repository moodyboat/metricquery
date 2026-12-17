"""A bounded, transactional PostgreSQL job executed by the DSMP worker."""

import json
import uuid
from contextlib import closing
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

from flow import connect

TABLES = {
    "loan_contract": ["contract_id", "org_code", "signed_on", "currency", "principal", "updated_at"],
    "repayment": ["payment_id", "contract_id", "paid_on", "amount", "status", "updated_at"],
}
MAPPING = [
    {
        "source": "lending." + name,
        "target": "stg.stg_lending_" + name,
        "ods": "ods.ods_lending_" + name,
        "key": cols[0],
        "columns": cols,
    }
    for name, cols in TABLES.items()
]


def pg(db):
    return psycopg2.connect(
        dbname=db,
        host="/var/run/postgresql",
        connect_timeout=3,
        application_name="yuanqi_lending",
        options="-c statement_timeout=15000 -c lock_timeout=3000",
    )


def merge_sql():
    parts = []
    for m in MAPPING:
        key = m["key"]
        columns = ",".join(m["columns"])
        changes = ",".join(f"{col}=EXCLUDED.{col}" for col in m["columns"][1:])
        diff = " OR ".join(f"d.{col} IS DISTINCT FROM EXCLUDED.{col}" for col in m["columns"][1:])
        parts.append(f"""INSERT INTO {m['ods']} AS d ({columns},batch_id)
SELECT {columns},batch_id FROM {m['target']} WHERE batch_id=current_setting('mq.batch_id')::uuid
ON CONFLICT ({key}) DO UPDATE SET {changes},batch_id=EXCLUDED.batch_id,loaded_at=now()
WHERE EXCLUDED.updated_at > d.updated_at AND ({diff});""")
    return "\n".join(parts)


def source_counts():
    with closing(pg("hu_business")) as conn, conn.cursor() as cur:
        cur.execute("SELECT * FROM lending.source_counts")
        return dict(zip(TABLES, cur.fetchone()))


def last_batch():
    with closing(pg("hu_dw")) as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('etl.batch')")
        if not cur.fetchone()[0]:
            return {}
        cur.execute(
            "SELECT replace(batch_id::text,'-',''),instance_id,flow_version,loaded_at,evidence FROM etl.batch ORDER BY loaded_at DESC LIMIT 1"
        )
        row = cur.fetchone()
        if not row:
            return {}
        return dict(
            batch_ref=row[0], instance_id=row[1], flow_version=row[2], loaded_at=row[3].isoformat(), **row[4]
        )


def check_job():
    with connect("runner") as conn, conn.cursor() as c:
        c.execute("SELECT * FROM pg_execution")
        jobs = c.fetchall()
        if len(jobs) != 1:
            raise ValueError("ambiguous_instance")
        job = jobs[0]
        if any(json.loads(job[k]) != MAPPING for k in ("plugins", "saved_mapping")):
            raise ValueError("mapping_changed")
        if job["version"] != 1 or any(job[k] != merge_sql() for k in ("sql_text", "saved_sql")):
            raise ValueError("sql_changed")
        return job


def load(job):
    ref = str(uuid.UUID(job["batch_ref"])) if job["batch_ref"] else str(uuid.uuid4())
    with closing(pg("hu_business")) as src, closing(pg("hu_dw")) as dest:
        src.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with src, src.cursor() as reader, dest, dest.cursor() as c:
            c.execute("SELECT pg_try_advisory_xact_lock(4300003103)")
            if not c.fetchone()[0]:
                raise ValueError("busy")
            c.execute(Path(__file__).with_name("pg_warehouse.sql").read_text())
            c.execute("SELECT set_config('mq.batch_id',%s,true)", (ref,))
            c.execute(
                "INSERT INTO etl.batch (batch_id,instance_id,flow_version,evidence) VALUES (%s,%s,%s,'{}')",
                (ref, job["id"], job["version"]),
            )
            snapshots = {}
            for m in MAPPING:
                cols = ",".join(m["columns"])
                reader.execute(f"SELECT {cols} FROM {m['source']} ORDER BY {m['key']} LIMIT 50001")
                rows = reader.fetchall()
                if not 0 < len(rows) <= 50000:
                    raise ValueError("source_out_of_bounds")
                snapshots[m["source"]] = rows
                execute_values(
                    c,
                    f"INSERT INTO {m['target']} (batch_id,{cols}) VALUES %s",
                    [(ref, *row) for row in rows],
                    page_size=500,
                )
            c.execute(merge_sql())
            report = []
            for m in MAPPING:
                cols = ",".join(m["columns"])
                rows = snapshots[m["source"]]
                c.execute(f"SELECT {cols} FROM {m['target']} WHERE batch_id=%s ORDER BY {m['key']}", (ref,))
                if c.fetchall() != rows:
                    raise ValueError("stg_mismatch")
                c.execute(f"SELECT {cols} FROM {m['ods']} ORDER BY {m['key']} LIMIT 50001")
                if c.fetchall() != rows:
                    raise ValueError("ods_mismatch")
                c.execute(f"SELECT count(*) FROM {m['ods']} WHERE batch_id=%s", (ref,))
                report.append(
                    {
                        **{k: v for k, v in m.items() if k != "columns"},
                        "source_rows": len(rows),
                        "stg_rows": len(rows),
                        "ods_rows": len(rows),
                        "changed_rows": c.fetchone()[0],
                    }
                )
            c.execute("""SELECT count(*) FROM (
                SELECT l.contract_id FROM ods.ods_lending_loan_contract l
                LEFT JOIN ods.ods_lending_repayment r USING(contract_id)
                GROUP BY l.contract_id,l.principal,l.signed_on
                HAVING min(r.paid_on)<l.signed_on OR sum(r.amount) FILTER(WHERE r.status='BOOKED')>l.principal
            ) violations""")
            if c.fetchone()[0]:
                raise ValueError("invalid_repayment")
            c.execute("""SELECT (SELECT sum(principal) FROM ods.ods_lending_loan_contract),
                sum(amount) FILTER(WHERE status='BOOKED'), count(*) FILTER(WHERE status='REVERSED')
                FROM ods.ods_lending_repayment""")
            principal, paid, reversed_count = c.fetchone()
            evidence = dict(
                tables=report,
                principal_cny=str(principal),
                paid_cny=str(paid or "0.00"),
                reversed_rows=reversed_count,
                verified=True,
                engine="DSMP",
            )
            c.execute("UPDATE etl.batch SET evidence=%s WHERE batch_id=%s", (json.dumps(evidence), ref))
            return evidence


def latest_day():
    with closing(pg("hu_dw")) as db, db.cursor() as c:
        c.execute("SELECT max(biz_date) FROM etl.repayment_check")
        return c.fetchone()[0]


def repayment_day(query, day=None):
    """Read only a registered aggregate and verify it against the most recent STG snapshot."""
    with closing(pg("hu_dw")) as db, db.cursor() as c:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        if day is None:
            c.execute("SELECT max(biz_date) FROM etl.repayment_check")
            day = c.fetchone()[0]
        if not day:
            raise ValueError("no_result")
        c.execute(query.replace("${biz_date}", "%s"), (day,))
        data = c.fetchone()
        if not data:
            raise ValueError("no_result")
        record = dict(zip([col.name for col in c.description], data))
        c.execute("SELECT biz_date,n,amount,instance_id FROM etl.repayment_check WHERE biz_date=%s", (day,))
        expected = c.fetchone()
        if not expected or any(record.get(k, v) != v for k, v in zip(["biz_date", "n", "amount"], expected)):
            raise ValueError("reconcile_failed")
        return record, expected[-1]


if __name__ == "__main__":
    print(json.dumps(load(check_job())))
