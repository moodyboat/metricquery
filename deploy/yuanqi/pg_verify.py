"""Run with python3 as the PostgreSQL maintenance account in the HU guest.
Creates private, disposable databases and never connects to the live HU databases.
"""

from pathlib import Path
import uuid
from contextlib import closing
import pg_semantics
import pg_flow

root = Path(__file__).parent
suffix = uuid.uuid4().hex[:12]
names = {name: "verify_" + name + "_" + suffix for name in ("hu_business", "hu_dw")}
original = pg_flow.pg


def test_pg(name):
    return original(names[name])


def run():
    with closing(test_pg("hu_business")) as source, closing(test_pg("hu_dw")) as target:
        source.autocommit = target.autocommit = True
        with source.cursor() as s, target.cursor() as t:
            ddl = (root / "pg_source.sql").read_text()
            s.execute(
                ddl[
                    ddl.index("CREATE SCHEMA IF NOT EXISTS lending;") : ddl.index(
                        "GRANT USAGE ON SCHEMA lending TO bdap;"
                    )
                ]
            )
            seed = (root / "pg_seed.sql").read_text()
            s.execute(seed[seed.index("BEGIN;") : seed.index("TABLE lending.source_counts;")])
            t.execute("CREATE SCHEMA etl;CREATE SCHEMA stg;CREATE SCHEMA ods")

            def execute(i, expected):
                result = pg_flow.load(dict(id=i, version=1, batch_ref=uuid.uuid4().hex))
                assert result["verified"]
                assert [x["changed_rows"] for x in result["tables"]] == expected
                print("Verified batch", i, expected)

            def rollback(i, reason):
                try:
                    execute(i, [])
                except ValueError as exc:
                    assert str(exc) == reason, str(exc)
                else:
                    raise AssertionError("Expected a validation failure")
                t.execute("SELECT count(*) FROM etl.batch WHERE instance_id=%s", (i,))
                assert t.fetchone()[0] == 0
                t.execute("SELECT count(*) FROM stg.stg_lending_repayment")
                assert t.fetchone()[0] == 901
                t.execute("SELECT amount FROM ods.ods_lending_repayment WHERE payment_id=999999")
                assert t.fetchone()[0] == 75
                print("Rollback verified", reason)

            execute(1, [120, 300])
            s.execute((root / "pg_dictionary.sql").read_text())
            t.execute((root / "pg_model.sql").read_text())
            first = pg_semantics.build("verify", 1)
            assert first["created"] and first["version"] == 1 and len(first["definition"]["objects"]) == 2
            assert len(first["definition"]["metrics"]) == 5 and first["evidence"]["matched"] == 300
            assert not pg_semantics.build("verify", 1)["created"]
            print("Verified version reuse, live foreign key, 5 measures")
            totals = pg_semantics.analysis("total")["rows"][0]
            assert (
                totals["contracts"] == 120 and totals["booked_count"] == 292 and totals["reversed_count"] == 8
            )
            assert str(totals["paid_amount"]) == "203604.25" and str(totals["principal"]) == "14713815.00"
            assert len(pg_semantics.analysis("org")["rows"]) == 8
            assert (
                sum(v["paid_amount"] for v in pg_semantics.analysis("day")["rows"]) == totals["paid_amount"]
            )
            print("Verified daily, organization and grand totals")
            s.execute("COMMENT ON COLUMN lending.repayment.status IS 'status changed'")
            try:
                pg_semantics.analysis("org")
            except ValueError as exc:
                assert str(exc) == "model_required"
            else:
                raise AssertionError("Unreviewed dictionary change")
            s.execute((root / "pg_dictionary.sql").read_text())
            print("Verified dictionary drift detection")
            t.execute("UPDATE ods.ods_lending_repayment SET amount=amount+1 WHERE paid_on='2026-12-13'")
            assert not pg_semantics.inspect()["valid"]
            query = "SELECT biz_date,n,amount FROM etl.repayment_daily WHERE biz_date=%s"
            try:
                pg_flow.repayment_day(query)
            except ValueError as exc:
                assert str(exc) == "reconcile_failed"
            else:
                raise AssertionError("API accepted an invalid aggregate")
            t.execute("UPDATE ods.ods_lending_repayment SET amount=amount-1 WHERE paid_on='2026-12-13'")
            assert pg_flow.repayment_day(query)[0]["n"] == 4
            print("Verified live ODS drift blocks the service")
            execute(2, [0, 0])
            s.execute("INSERT INTO lending.repayment VALUES(999999,800001,'2026-12-16',75,'BOOKED',now())")
            s.execute(
                "UPDATE lending.loan_contract SET org_code='BR099',updated_at=now() WHERE contract_id=800001"
            )
            execute(3, [1, 1])
            s.execute("UPDATE lending.repayment SET amount=85 WHERE payment_id=999999")
            rollback(4, "ods_mismatch")
            s.execute("UPDATE lending.repayment SET amount=999999,updated_at=now() WHERE payment_id=999999")
            rollback(5, "invalid_repayment")
            s.execute("DELETE FROM lending.repayment WHERE payment_id=999999")
            rollback(6, "ods_mismatch")
            s.execute("DELETE FROM lending.repayment")
            rollback(7, "source_out_of_bounds")
            t.execute("SELECT pg_advisory_lock(4300003103)")
            rollback(8, "busy")
            print("PASS: 12 isolated database scenarios")


if __name__ == "__main__":
    created = []
    with closing(original("postgres")) as admin, admin.cursor() as c:
        admin.autocommit = True
        try:
            for name in names.values():
                c.execute("CREATE DATABASE " + name + " TEMPLATE template0")
                created.append(name)
            pg_flow.pg = pg_semantics.pg = test_pg
            run()
        finally:
            for name in created:
                c.execute("DROP DATABASE " + name)
