"""验证产品示例的期间语义、巡检边界及真实 MCP stdio 调用。"""

import io
import json
import sys
import tempfile
import unittest
from datetime import date
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from asset_service import Reading, SAMPLE, load_catalog
from platform_inspection import inspect_platform, platform_address


AS_OF = date(2026, 12, 13)


class AssetTests(unittest.TestCase):
    def setUp(self):
        self.assets = load_catalog(SAMPLE)
        self.stock = self.assets["inventory.on_hand"]

    def test_zero_missing_and_partial(self):
        zero = self.stock.snapshot("2026-10", AS_OF)
        self.assertEqual((zero["state"], zero["value"], zero["evidence_id"]), ("available", "0", "sample-stock-10"))
        missing = self.stock.snapshot("2026-11", AS_OF)
        self.assertEqual((missing["observation_date"], missing["state"], missing["value"]), ("2026-11-30", "missing", None))
        partial = self.stock.snapshot("2026-12", AS_OF)
        self.assertEqual((partial["period_state"], partial["observation_date"], partial["value"]), ("partial", "2026-12-13", "18"))

    def test_due_date_and_late_arrival_preserve_check_id(self):
        def status(on):
            return self.stock.delivery_check("2026-11", date.fromisoformat(on))["checks"][0]

        self.assertEqual(status("2026-12-04")["state"], "awaiting")
        overdue = status("2026-12-05")
        self.assertEqual(overdue["state"], "overdue")
        self.stock.readings[date(2026, 11, 30)] = Reading(date(2026, 12, 14), "8", "sample-late")
        self.assertEqual(status("2026-12-13"), overdue)
        received = status("2026-12-14")
        self.assertEqual((received["state"], received["check_id"], received["evidence_id"]),
                         ("received_late", overdue["check_id"], "sample-late"))

    def test_due_periods_and_no_agreement(self):
        report = self.stock.delivery_check("2026-09", AS_OF)
        self.assertEqual(report["overdue_periods"], ["2026-11"])
        self.assertEqual([row["state"] for row in report["checks"]], ["received", "received", "overdue", "open"])
        other = self.assets["subscriptions.active"].delivery_check("2026-10", AS_OF)
        self.assertEqual(other["overdue_periods"], [])
        self.assertEqual(other["checks"][1]["state"], "unconfirmed")

    def test_scope_and_calendar(self):
        for period in ("2026-08", "2027-01", "2026-13"):
            with self.assertRaises(ValueError):
                self.stock.snapshot(period, AS_OF)
        self.assertEqual(self.stock.snapshot("2028-02", date(2028, 3, 1))["observation_date"], "2028-02-29")
        with self.assertRaises(ValueError):
            self.stock.delivery_check("2026-09", date(2050, 1, 1))

    def test_invalid_or_duplicate_evidence_fails_loading(self):
        for change in ("duplicate", "number"):
            data = json.loads(SAMPLE.read_text(encoding="utf-8"))
            points = data["assets"][0]["readings"]
            if change == "duplicate":
                points.append(points[0])
            else:
                points[0]["value"] = "NaN"
            with tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / "catalog.json"
                path.write_text(json.dumps(data), encoding="utf-8")
                with self.assertRaises(ValueError):
                    load_catalog(path)


class InspectionTests(unittest.TestCase):
    def test_summary_readiness_is_independent(self):
        checks = {
            "quality": {"state": "not_ready", "source": "/api/alerts/summary"},
            "reconciliation": {"state": "ready", "ref_date": "2026-12-12",
                               "counts": {"matched": 2, "mismatch_total": 0}},
        }
        payload = {"success": True, "data": {"window_days": 60, "checks": checks}}
        with patch("platform_inspection.urlopen", return_value=io.BytesIO(json.dumps(payload).encode())) as read:
            result = inspect_platform("http://localhost/example")
        read.assert_called_once_with("http://localhost/example/api/operations/summary", timeout=10)
        self.assertEqual(result, checks)
        self.assertNotIn("counts", result["quality"])

    def test_unavailable_is_not_a_clean_check(self):
        error = HTTPError("http://localhost/example", 403, "Forbidden", {}, None)
        with patch("platform_inspection.urlopen", side_effect=error), self.assertRaisesRegex(ValueError, "HTTP 403"):
            inspect_platform("http://localhost/example")
        for checks in ({}, {"quality": {"state": "other"}, "reconciliation": {"state": "ready"}}):
            payload = {"success": True, "data": {"checks": checks}}
            with patch("platform_inspection.urlopen", return_value=io.BytesIO(json.dumps(payload).encode())):
                with self.assertRaises(ValueError):
                    inspect_platform("http://localhost/example")
        with self.assertRaises(ValueError):
            platform_address("file:///local")


@unittest.skipUnless(find_spec("mcp"), "安装示例依赖后可运行 MCP 协议测试")
class McpTests(unittest.IsolatedAsyncioTestCase):
    async def test_platform_mode_preserves_rows_and_reports_unavailable_registry(self):
        from dsh_server import build_server
        from mcp.server.fastmcp.exceptions import ToolError

        base = "http://localhost/example"
        server = build_server(SAMPLE, platform_url=base)
        self.assertEqual({t.name for t in await server.list_tools()},
                         {"platform_metric_catalog", "platform_metric_day", "platform_inspection"})
        args = {"metric_code": "sample.stock", "business_date": "2026-11-30"}
        result = {"mode": "detail", "columns": ["data_dt", "metric_name", "dim", "val"],
                  "rows": [], "truncated": False}
        with patch("dsh_server.read_api", return_value=result) as read:
            response = await server.call_tool("platform_metric_day", args)
        read.assert_called_once_with(base, "/api/query", metric_code="sample.stock", start_dt="2026-11-30",
                                     end_dt="2026-11-30", group="", limit=20)
        self.assertEqual(response.structuredContent["rows"], [])
        self.assertEqual(response.structuredContent["columns"], result["columns"])
        with patch("dsh_server.read_api", return_value={"live_info": False}):
            with self.assertRaisesRegex(ToolError, "未读到指标登记源"):
                await server.call_tool("platform_metric_catalog", {"keyword": "sample.stock"})

    async def test_discovery_and_tool_results_match_core(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client

        server = str(Path(__file__).with_name("dsh_server.py").resolve())
        params = StdioServerParameters(command=sys.executable, args=[server])
        assets = load_catalog(SAMPLE)
        stock = assets["inventory.on_hand"]
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as client:
                await client.initialize()
                tools = (await client.list_tools()).tools
                self.assertEqual({t.name for t in tools}, {"asset_catalog", "metric_snapshot", "delivery_check"})
                self.assertTrue(all(t.annotations.readOnlyHint for t in tools))
                args = {"asset_id": "inventory.on_hand", "as_of": AS_OF.isoformat()}
                snapshot = await client.call_tool("metric_snapshot", {**args, "period": "2026-11"})
                self.assertFalse(snapshot.isError)
                self.assertEqual(snapshot.structuredContent, stock.snapshot("2026-11", AS_OF))
                report = await client.call_tool("delivery_check", {**args, "first_period": "2026-09"})
                self.assertEqual(report.structuredContent, stock.delivery_check("2026-09", AS_OF))
                unknown = await client.call_tool("metric_snapshot", {**args, "period": "2026-10", "asset_id": "absent"})
                self.assertTrue(unknown.isError)


if __name__ == "__main__":
    unittest.main()
