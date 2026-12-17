"""Derive a versioned lending model from live keys, column descriptions and checked facts."""

import hashlib
import json
from contextlib import closing
from psycopg2.extras import RealDictCursor
from pg_flow import pg, MAPPING

# Each semantic measure must bind to real fields in a declared mapping.
MEASURES = (
    ("contracts", "合同数", "份", "loan_contract", "count(contract_id)", "contract_id", "合同"),
    ("principal", "签约本金", "元", "loan_contract", "sum(principal)", "principal", "合同"),
    (
        "booked_count",
        "入账还款笔数",
        "笔",
        "repayment",
        "count(payment_id) FILTER (WHERE status='BOOKED')",
        "payment_id",
        "还款",
    ),
    (
        "paid_amount",
        "已还本金",
        "元",
        "repayment",
        "sum(amount) FILTER (WHERE status='BOOKED')",
        "amount",
        "还款",
    ),
    (
        "reversed_count",
        "冲正笔数",
        "笔",
        "repayment",
        "count(payment_id) FILTER (WHERE status='REVERSED')",
        "payment_id",
        "质量",
    ),
)
VIEWS = {"org": "lending_by_org", "day": "lending_by_day"}


def definition():
    objects = []
    with closing(pg("hu_business")) as db, db.cursor(cursor_factory=RealDictCursor) as c:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        for m in MAPPING:
            c.execute(
                """SELECT a.attname AS field,format_type(a.atttypid,a.atttypmod) AS type,
                col_description(a.attrelid,a.attnum) AS label, a.attnotnull AS required,
                exists(SELECT FROM pg_constraint p WHERE p.conrelid=a.attrelid AND p.contype='p'
                AND p.conkey=ARRAY[a.attnum]) AS pk
                FROM pg_attribute a WHERE a.attrelid=%s::regclass AND a.attnum>0 AND NOT a.attisdropped
                ORDER BY a.attnum""",
                (m["source"],),
            )
            fields = c.fetchall()
            if [x["field"] for x in fields] != m["columns"] or [x["field"] for x in fields if x["pk"]] != [
                m["key"]
            ]:
                raise ValueError("mapping_changed")
            c.execute("SELECT obj_description(%s::regclass,'pg_class') AS name", (m["source"],))
            label = c.fetchone()["name"]
            if not label or not all(f["label"] for f in fields):
                raise ValueError("missing_dictionary")
            objects.append(
                dict(
                    name=label, table=m["source"], stg=m["target"], ods=m["ods"], key=m["key"], fields=fields
                )
            )
        c.execute("""SELECT src.attname AS child_key,dst.attname AS parent_key
            FROM pg_constraint k JOIN pg_attribute src ON src.attrelid=k.conrelid AND src.attnum=k.conkey[1]
            JOIN pg_attribute dst ON dst.attrelid=k.confrelid AND dst.attnum=k.confkey[1]
            WHERE k.conrelid='lending.repayment'::regclass AND k.confrelid='lending.loan_contract'::regclass
            AND k.contype='f' AND k.convalidated AND cardinality(k.conkey)=1""")
        links = c.fetchall()
        if (
            len(links) != 1
            or links[0]["parent_key"] != objects[0]["key"]
            or links[0]["child_key"] != "contract_id"
        ):
            raise ValueError("mapping_changed")
    metrics = []
    for key, name, unit, table, expr, column, domain in MEASURES:
        obj = next(o for o in objects if o["table"] == "lending." + table)
        if column not in [f["field"] for f in obj["fields"]]:
            raise ValueError("mapping_changed")
        metrics.append(
            dict(
                code=key,
                name=name,
                unit=unit,
                domain=domain,
                formula=expr,
                source=obj["ods"],
                dimensions=["org"] + (["day"] if table == "repayment" else []),
            )
        )
    return dict(
        objects=objects,
        relation=dict(parent=objects[0]["table"], child=objects[1]["table"], cardinality="1:N", **links[0]),
        metrics=metrics,
    )


def read_evidence(c):
    c.execute("SELECT * FROM etl.lending_evidence")
    row = c.fetchone()
    if not row or row["contract_diff"] or row["payment_diff"] or row["matched"] != row["payments"]:
        raise ValueError("reconcile_failed")
    for view, measures in (("lending_by_org", MEASURES), ("lending_by_day", MEASURES[2:])):
        columns = ",".join("sum(" + m[0] + ") as " + m[0] for m in measures)
        c.execute("SELECT " + columns + " FROM etl." + view)
        if any(row[key] != value for key, value in c.fetchone().items()):
            raise ValueError("reconcile_failed")
    return row


def inspect():
    with closing(pg("hu_dw")) as db, db.cursor(cursor_factory=RealDictCursor) as c:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        c.execute("SELECT to_regclass('etl.semantic_version') AS table_name")
        if not c.fetchone()["table_name"]:
            return {}
        c.execute(
            "SELECT version,instance_id,definition,fingerprint FROM etl.semantic_version ORDER BY version DESC LIMIT 1"
        )
        model = c.fetchone() or {}
        try:
            live = read_evidence(c)
        except ValueError:
            return {"valid": False, "version": model.get("version")}
        return dict(**model, valid=True, evidence=live)


def digest(d):
    return hashlib.sha256(json.dumps(d, sort_keys=True, default=str).encode()).hexdigest()


def build(actor, instance_id):
    model = definition()
    fp = digest(model)
    with closing(pg("hu_dw")) as db, db, db.cursor(cursor_factory=RealDictCursor) as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        evidence = read_evidence(c)
        if evidence["instance_id"] != instance_id:
            raise ValueError("busy")
        c.execute("SELECT version,fingerprint FROM etl.semantic_version ORDER BY version DESC LIMIT 1")
        current = c.fetchone() or {}
        changed = current.get("fingerprint") != fp
        if changed:
            c.execute(
                """INSERT INTO etl.semantic_version(fingerprint,definition,evidence,instance_id,actor)
                         VALUES(%s,%s,%s,%s,%s) RETURNING version""",
                (fp, json.dumps(model), json.dumps(evidence, default=str), instance_id, str(actor)),
            )
            current = c.fetchone()
        return dict(
            version=current["version"],
            fingerprint=fp,
            definition=model,
            evidence=evidence,
            created=changed,
            valid=True,
        )


def analysis(group):
    if group not in ("total", "day", "org"):
        raise ValueError("invalid_action")
    with closing(pg("hu_dw")) as db, db.cursor(cursor_factory=RealDictCursor) as c:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        c.execute(
            "SELECT version,definition,fingerprint FROM etl.semantic_version ORDER BY version DESC LIMIT 1"
        )
        model = c.fetchone()
        if not model or model["fingerprint"] != digest(definition()):
            raise ValueError("model_required")
        live = read_evidence(c)
        metrics = [
            {k: m[k] for k in ("name", "code", "unit")}
            for m in model["definition"]["metrics"]
            if group == "total" or group in m["dimensions"]
        ]
        if group == "total":
            rows = [{m["code"]: live[m["code"]] for m in metrics}]
        else:
            c.execute("SELECT * FROM etl." + VIEWS[group] + " ORDER BY dimension")
            rows = c.fetchall()
        return dict(
            group=group,
            version=model["version"],
            start=live["start_day"],
            end=live["end_day"],
            currency="人民币元",
            basis="HU 合成信贷，已入账还款本金排除冲正，按日仅返回有还款流水的日期。签约本金为合同全量，不代表余额。",
            metrics=metrics,
            rows=rows,
            verified=True,
        )
