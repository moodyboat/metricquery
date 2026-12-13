"""按资产契约读月末快照和交付状态。命令行、MCP 和定时作业共用本模块。"""

import argparse
import calendar
import json
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path


SAMPLE = Path(__file__).with_name("sample_catalog.json")


def month_start(period: str) -> date:
    first = date.fromisoformat(period + "-01")
    if first.isoformat()[:7] != period:
        raise ValueError("报告期格式应为 YYYY-MM")
    return first


def month_end(first: date) -> date:
    return first.replace(day=calendar.monthrange(first.year, first.month)[1])


@dataclass(frozen=True)
class Reading:
    available_on: date
    value: str
    evidence_id: str


@dataclass
class Asset:
    definition: dict
    readings: dict[date, Reading]

    def snapshot(self, period: str, as_of: date) -> dict:
        first = month_start(period)
        if period < self.definition["valid_from"] or first > as_of:
            raise ValueError("报告期超出定义生效期或晚于查询日期")
        closing = month_end(first)
        observed = min(closing, as_of)
        reading = self.readings.get(observed)
        if reading and reading.available_on > as_of:
            reading = None
        return {
            "asset_id": self.definition["asset_id"],
            "definition_version": self.definition["version"],
            "scope": self.definition["scope"],
            "unit": self.definition["unit"],
            "source": self.definition["source"],
            "period": period,
            "as_of": as_of.isoformat(),
            "observation_date": observed.isoformat(),
            "period_state": "closed" if observed == closing else "partial",
            "state": "available" if reading else "missing",
            "value": reading.value if reading else None,
            "available_on": reading.available_on.isoformat() if reading else None,
            "evidence_id": reading.evidence_id if reading else None,
        }

    def delivery_check(self, first_period: str, as_of: date) -> dict:
        first = month_start(first_period)
        if first > as_of or first_period < self.definition["valid_from"]:
            raise ValueError("起始报告期超出定义生效期或晚于核查日期")
        periods = (as_of.year - first.year) * 12 + as_of.month - first.month + 1
        if periods > 240:
            raise ValueError("单次核查最多支持 240 个报告期")
        grace = self.definition["grace_days"]
        checks = []
        for _ in range(periods):
            closing = month_end(first)
            period = first.isoformat()[:7]
            result = self.snapshot(period, as_of)
            due = closing + timedelta(days=grace) if grace is not None else None
            if closing > as_of:
                state = "open"
            elif result["state"] == "available":
                late = due is not None and date.fromisoformat(result["available_on"]) > due
                state = "received_late" if late else "received"
            elif due is None:
                state = "unconfirmed"
            elif as_of < due:
                state = "awaiting"
            else:
                state = "overdue"
            checks.append({
                "period": period,
                "state": state,
                "observation_date": result["observation_date"],
                "due_on": due.isoformat() if due else None,
                "available_on": result["available_on"],
                "evidence_id": result["evidence_id"],
                "check_id": f"{result['asset_id']}/{result['definition_version']}/{period}/delivery",
            })
            if closing >= as_of:
                break
            first = closing + timedelta(days=1)
        return {
            "asset_id": self.definition["asset_id"],
            "definition_version": self.definition["version"],
            "owner": self.definition["owner"],
            "source": self.definition["source"],
            "as_of": as_of.isoformat(),
            "overdue_periods": [item["period"] for item in checks if item["state"] == "overdue"],
            "checks": checks,
        }


def load_catalog(path: Path) -> dict[str, Asset]:
    with path.open(encoding="utf-8") as stream:
        document = json.load(stream)
    if document["schema_version"] != 1 or not document["assets"]:
        raise ValueError("需要有资产记录的 v1 目录")
    assets = {}
    for row in document["assets"]:
        fields = ("asset_id", "name", "version", "scope", "unit", "owner", "source", "valid_from")
        definition = {field: row[field] for field in fields}
        if any(not isinstance(v, str) or not v.strip() for v in definition.values()):
            raise ValueError("资产定义缺少必填文字字段")
        start = month_start(definition["valid_from"])
        grace = row["grace_days"]
        if grace is not None and (type(grace) is not int or not 0 <= grace <= 366):
            raise ValueError("交付宽限天数须为 0 至 366 的整数，未约定时填 null")
        definition["grace_days"] = grace
        asset_id = definition["asset_id"]
        if asset_id in assets:
            raise ValueError(f"资产编号重复 {asset_id}")
        readings = {}
        for point in row["readings"]:
            observed = date.fromisoformat(point["business_date"])
            available = date.fromisoformat(point["available_on"])
            if observed < start or observed > available or observed in readings:
                raise ValueError(f"{asset_id} 观察日重复或日期顺序无效")
            value = point["value"]
            try:
                valid_value = isinstance(value, str) and Decimal(value).is_finite()
            except InvalidOperation:
                valid_value = False
            evidence = point["evidence_id"]
            if not valid_value or not isinstance(evidence, str) or not evidence.strip():
                raise ValueError(f"{asset_id} 缺少有效的数值或凭据编号")
            readings[observed] = Reading(available, value, evidence)
        assets[asset_id] = Asset(definition, readings)
    return assets


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, default=SAMPLE)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("catalog")
    for name in ("snapshot", "inspect"):
        cmd = commands.add_parser(name)
        cmd.add_argument("asset_id")
        cmd.add_argument("period", help="查询月份或巡检起始月份 YYYY-MM")
        cmd.add_argument("as_of", type=date.fromisoformat, help="截至日期 YYYY-MM-DD")
    args = parser.parse_args()
    try:
        assets = load_catalog(args.catalog)
        if args.command == "catalog":
            result = [asset.definition for asset in assets.values()]
        elif args.command == "snapshot":
            result = assets[args.asset_id].snapshot(args.period, args.as_of)
        else:
            result = assets[args.asset_id].delivery_check(args.period, args.as_of)
    except (KeyError, TypeError, ValueError, OSError) as exc:
        parser.exit(1, f"读取或校验失败 {exc}\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
