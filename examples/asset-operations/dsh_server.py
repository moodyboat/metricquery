"""面向 DSH 的只读 MCP 服务。资产目录由运行环境在启动时指定。"""

import argparse
import json
import sys
from datetime import date
from pathlib import Path

from mcp.server.fastmcp import FastMCP
from mcp.types import CallToolResult, TextContent, ToolAnnotations

from asset_service import SAMPLE, load_catalog
from platform_inspection import inspect_platform, platform_address, read_api


def tool_result(data: dict) -> CallToolResult:
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(data, ensure_ascii=False))],
        structuredContent=data,
    )


def build_server(catalog: Path, platform_url: str | None = None) -> FastMCP:
    server = FastMCP("asset-review")
    read_only = ToolAnnotations(readOnlyHint=True, idempotentHint=True, openWorldHint=False)

    if platform_url:
        @server.tool(annotations=read_only)
        def platform_inspection() -> CallToolResult:
            """读取配置平台最近一次质量检查及对账的状态、覆盖面与业务日期。"""
            return tool_result(inspect_platform(platform_url))

        @server.tool(annotations=read_only)
        def platform_metric_catalog(keyword: str) -> CallToolResult:
            """在平台当前指标目录中检索名称或编码，最多返回二十项供选择。"""
            data = read_api(platform_url, "/api/metric-info", kw=keyword, page_size=20)
            if not data["live_info"]:
                raise ValueError("当前平台未读到指标登记源，请检查连接后复查")
            fields = ("metric_code", "metric_name", "metric_unit", "metric_freq", "valid_dim")
            items = [{key: row.get(key) for key in fields} for row in data["items"]]
            return tool_result({"total": data["total"], "items": items, "source": "/api/metric-info",
                                "loaded_at": data["loaded_at"]})

        @server.tool(annotations=read_only)
        def platform_metric_day(metric_code: str, business_date: date) -> CallToolResult:
            """用目录中的一个指标编码查指定业务日的已存明细，保留维度。最多返回二十行。"""
            code = metric_code.strip()
            if not code or len(code) > 128 or any(c in code for c in (",", "，")):
                raise ValueError("请从指标目录选择一个编码")
            day = business_date.isoformat()
            data = read_api(platform_url, "/api/query", metric_code=code, start_dt=day,
                            end_dt=day, group="", limit=20)
            if data.get("mode") != "detail":
                raise ValueError("平台返回的查询粒度与请求不一致")
            return tool_result({"metric_code": code, "business_date": day, "source": "/api/query",
                                "columns": data["columns"],
                                "rows": data["rows"], "truncated": data["truncated"]})

        return server

    assets = load_catalog(catalog)

    @server.tool(annotations=read_only)
    def asset_catalog() -> CallToolResult:
        """列出该示例工作区已配置的资产、适用范围、版本、单位和交付约定。"""
        return tool_result({"assets": [asset.definition for asset in assets.values()]})

    @server.tool(annotations=read_only)
    def metric_snapshot(asset_id: str, period: str, as_of: date) -> CallToolResult:
        """查询报告期 YYYY-MM 的快照。as_of 为取证截至日期，缺数时保留空值。"""
        if asset_id not in assets:
            raise ValueError("当前目录中没有此资产")
        return tool_result(assets[asset_id].snapshot(period, as_of))

    @server.tool(annotations=read_only)
    def delivery_check(asset_id: str, first_period: str, as_of: date) -> CallToolResult:
        """按 YYYY-MM 起始期间核查截至 as_of 已到期的交付，返回逐期依据。"""
        if asset_id not in assets:
            raise ValueError("当前目录中没有此资产")
        return tool_result(assets[asset_id].delivery_check(first_period, as_of))

    return server


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--catalog", type=Path, default=SAMPLE)
    source.add_argument("--platform-url", type=platform_address, help="启用固定平台的查询与巡检工具")
    parser.add_argument("--print-overlay", action="store_true", help="生成使用当前解释器的 DSH 配置")
    args = parser.parse_args()
    if args.print_overlay:
        server_args = [str(Path(__file__).resolve())]
        if args.platform_url:
            server_args.extend(["--platform-url", args.platform_url])
        else:
            server_args.extend(["--catalog", str(args.catalog.resolve())])
        row = {
            "id": "asset-review-tools",
            "name": "@deepseek-ai/dsh-mcp-manager/server",
            "config": {"serverName": "asset_review", "transport": "stdio",
                       "command": sys.executable, "args": server_args, "toolLoading": "eager"},
        }
        print(json.dumps([{"insert": [row]}], ensure_ascii=False, indent=2))
    else:
        build_server(args.catalog, args.platform_url).run(transport="stdio")
