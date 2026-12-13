"""读取运行中的 MetricQuery 已缓存摘要，供人工查询和定时巡检复用。"""

import argparse
import json
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen


def platform_address(base_url: str) -> str:
    base = urlsplit(base_url)
    has_credentials = base.username is not None or base.password is not None
    if base.scheme not in ("http", "https") or not base.hostname or has_credentials or base.query or base.fragment:
        raise ValueError("配置须为不含凭据、查询参数或片段的 HTTP(S) 平台地址")
    return base_url.rstrip("/")


def read_api(base_url: str, path: str, **params) -> dict:
    url = platform_address(base_url) + path
    if params:
        url += "?" + urlencode(params)
    try:
        with urlopen(url, timeout=10) as response:
            payload = json.load(response)
    except HTTPError as exc:
        raise ValueError(f"{path} 返回 HTTP {exc.code}") from exc
    except (URLError, OSError, ValueError) as exc:
        raise ValueError(f"{path} 读取失败 ({type(exc).__name__})") from exc
    if not isinstance(payload, dict) or payload.get("success") is not True or not isinstance(payload.get("data"), dict):
        raise ValueError(f"{path} 未返回有效结果")
    return payload["data"]


def inspect_platform(base_url: str) -> dict:
    checks = read_api(base_url, "/api/operations/summary").get("checks")
    if not isinstance(checks, dict) or not {"quality", "reconciliation"} <= checks.keys():
        raise ValueError("巡检响应缺少质量或对账检查")
    if any(not isinstance(item, dict) or item.get("state") not in ("ready", "partial", "not_ready", "error")
           for item in checks.values()):
        raise ValueError("无法识别巡检状态")
    return checks


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("platform_url", type=platform_address, help="有权读取的服务地址，可带门户路径前缀")
    try:
        checks = inspect_platform(parser.parse_args().platform_url)
    except ValueError as exc:
        parser.exit(1, f"{exc}\n")
    print(json.dumps(checks, ensure_ascii=False, indent=2))
    if any(check["state"] in ("partial", "error") for check in checks.values()):
        raise SystemExit(1)
    if any(check["state"] == "not_ready" for check in checks.values()):
        raise SystemExit(2)
