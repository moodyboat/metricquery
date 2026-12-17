"""Migrate only our recognized, unpublished SQL adapters. Keep the original diagram in audit."""

import control as ctl
import json


def upgrade():
    with ctl.connect("ctl") as db, db.cursor() as c:
        if not ctl.get(c, "select get_lock('mq_lab_ops',3) ok")["ok"]:
            raise ValueError("busy")
        for k in ("lending", "deposit", "loan"):
            for api in ctl.list_api(c, k):
                code = api["api_id"]
                row = ctl.get(
                    c,
                    "select id,workflow from "
                    + ctl.das
                    + "workflow where api_id=%s and api_version='V1' and tenant_id='bdap' for update",
                    code,
                )
                kind = {"biz_date,n,amount": "summary", "biz_date,n": "count", "biz_date,amount": "balance"}[
                    api["fields"]
                ]
                query = ctl.service_config(k, dict(api_id=code, fields=kind))[2]
                target = "hu_dw" if k == "lending" else "mq_lab_target"
                before = json.loads(row["workflow"])
                after = ctl.api_graph(k, code, api["api_name"], query)
                if before == after:
                    continue
                if before != {
                    "nodes": [dict(id=ctl.cuid(code + "-sql"), type="sql", sql=query, datasource=target)]
                }:
                    raise ValueError("manual_review")
                c.execute(
                    "update " + ctl.das + "workflow set workflow=%s where id=%s and api_id=%s",
                    (ctl.dump(after), row["id"], code),
                )
                check = ctl.read_api(c, k, dict(api_id=code))
                audit = ctl.add(
                    c,
                    "audit",
                    dict(
                        dataset=k,
                        action="api_graph",
                        before_state=ctl.dump(dict(api_id=code, workflow=before)),
                        after_state=ctl.dump(dict(api_id=code, workflow=after)),
                    ),
                )
                print(code, audit, check["verified"])
        db.commit()


if __name__ == "__main__":
    upgrade()
