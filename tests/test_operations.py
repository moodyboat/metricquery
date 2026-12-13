"""巡检必须区分零异常、未就绪、部分取证和失败。"""

import csv
import io
import json
import unittest
from datetime import date
from unittest.mock import patch

from fastapi import HTTPException

from metricquery import api, monitor, reconcile


def quality_cache(checked, errors):
    return (0, {
        "ref_date": "2026-12-12", "generated_at": "2026-12-13 11:00:00", "errors": errors,
        "summary": {"total": 0, "p0": 0, "p1": 0, "dws_checked": checked, "dwd_checked": 0, "ods_checked": 0},
    })


def reconciliation_cache(errors):
    return (0, {
        "generated_at": "2026-12-13 11:30:00", "errors": errors,
        "default_result": {"ref_date": "2026-12-12", "target_date": "2026-12-11", "summary": {
            "p0": 0, "p1": 0, "mismatch_total": 0, "missing_cnt": 0,
            "matched": 2, "total_rules": 2, "pass_rate": 100,
        }},
    })


def summary(rmb_only=True):
    response = api.api_operations_summary(days=60, rmb_only=rmb_only)
    return json.loads(response.body)["data"]["checks"]


class InspectionTests(unittest.TestCase):
    def test_cold_cache_and_scanned_zero_are_distinct(self):
        with patch.dict(monitor._cache, {}, clear=True), patch.dict(reconcile._cache, {}, clear=True):
            self.assertEqual(summary()["quality"]["state"], "not_ready")
            self.assertNotIn("counts", summary()["reconciliation"])
            monitor._cache[60] = quality_cache(3, [])
            reconcile._cache[(60, False)] = reconciliation_cache([])
            checks = summary(rmb_only=False)
            self.assertEqual(checks["quality"]["state"], "ready")
            self.assertEqual(checks["quality"]["counts"]["checked_objects"], 3)
            self.assertEqual(checks["quality"]["counts"]["total"], 0)
            self.assertEqual(checks["reconciliation"]["target_date"], "2026-12-11")
            self.assertFalse(checks["reconciliation"]["rmb_only"])
            self.assertEqual(summary()["reconciliation"]["state"], "not_ready")
        with self.assertRaises(HTTPException) as ctx:
            api.api_operations_summary(days=31, rmb_only=True)
        self.assertEqual(ctx.exception.status_code, 422)

    def test_failed_sources_preserve_only_supported_counts(self):
        with patch.dict(monitor._cache, {60: quality_cache(2, ["source unavailable"])}, clear=True), \
             patch.dict(reconcile._cache, {(60, True): reconciliation_cache(["source unavailable"])}, clear=True):
            checks = summary()
            self.assertEqual((checks["quality"]["state"], checks["quality"]["source_errors"]), ("partial", 1))
            self.assertEqual(checks["quality"]["counts"]["checked_objects"], 2)
            self.assertEqual(checks["reconciliation"]["state"], "error")
            self.assertNotIn("counts", checks["reconciliation"])
            monitor._cache[60] = quality_cache(0, ["source unavailable"])
            self.assertEqual(summary()["quality"]["state"], "error")
            self.assertNotIn("counts", summary()["quality"])

    def test_table_read_failure_does_not_emit_empty_table_alert(self):
        failed = {"table": "sample_events", "scan_error": "ods.sample_events 数据读取失败"}
        with patch.object(monitor, "_detect_ref_date", return_value=date(2026, 12, 12)), \
             patch.object(monitor, "_collect_dws_panels", return_value=({}, 0)), \
             patch.object(monitor, "_collect_dwd_panels", return_value=([], 0)), \
             patch.object(monitor, "_collect_ods_panels", return_value=([failed], 1)):
            result = monitor._run_scan(60)
        self.assertEqual(result["summary"]["ods_checked"], 0)
        self.assertEqual(result["errors"], [failed["scan_error"]])
        self.assertEqual(result["alerts"], [])


class FrequencyTests(unittest.TestCase):
    @staticmethod
    def check(last, ref, today, frequency):
        panel = {"name": "示例快照", "metric_freq": frequency,
                 "records": [{"dt": last, "cnt": 1, "sum": 0, "nulls": 0, "etls": 1}]}
        rows = monitor.detect_dws_alerts({"sample.stock": panel}, ref, today=today)
        return [row for row in rows if row["category"] == "stale"]

    def test_only_completed_months_count_across_year_and_leap_day(self):
        # 2 月 29 日当天尚未结束。到了 3 月 1 日，同一个基准日已有完整的 2 月。
        ref = date(2024, 2, 29)
        rows = self.check("2023-12-31", ref, ref, "monthly")
        self.assertEqual(rows[0]["anomaly_dates"], ["2024-01-31"])
        row = self.check("2023-12-31", ref, date(2024, 3, 1), "月度")[0]
        self.assertEqual((row["anomaly_count"], row["anomaly_unit"]), (2, "月"))
        self.assertEqual(set(row["anomaly_dates"]), {"2024-01-31", "2024-02-29"})
        self.assertEqual(self.check("2024-02-29", ref, date(2024, 3, 1), "月"), [])
        daily = self.check("2023-12-31", date(2024, 3, 12), date(2024, 3, 13), "")[0]
        self.assertEqual((daily["anomaly_count"], daily["anomaly_unit"]), (daily["anomaly_days"], "天"))

    def test_filtered_export_keeps_the_business_unit(self):
        row = self.check("2026-09-30", date(2026, 12, 12), date(2026, 12, 13), "月")[0]
        reports = {"alerts": [row, {**row, "object_code": "unrelated"}]}
        with patch.object(monitor, "get_alerts", return_value=reports):
            exported = api.api_alerts_csv(days=60, layer="all", category="stale", kw="SAMPLE.STOCK")
        rows = list(csv.DictReader(io.StringIO(exported.body.decode("utf-8-sig"))))
        self.assertEqual([r["对象编码"] for r in rows], ["sample.stock"])
        self.assertEqual((rows[0]["异常数量"], rows[0]["计数单位"]), ("2", "月"))
        self.assertEqual(int(rows[0]["异常天数"]), (date(2026, 12, 12) - date(2026, 9, 30)).days)
