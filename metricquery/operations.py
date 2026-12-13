"""面向巡检的只读结果。复用已完成的质量检查与对账缓存。"""

import logging

from . import monitor, reconcile


logger = logging.getLogger(__name__)


def inspection_summary(days: int, rmb_only: bool = True) -> dict:
    sources = (
        ("quality", "/api/alerts/summary", lambda: monitor.cached_summary(days),
         ("total", "p0", "p1", "checked_objects")),
        ("reconciliation", "/api/reconcile/summary", lambda: reconcile.cached_summary(days, rmb_only),
         ("total_rules", "matched", "missing_count", "mismatch_total", "p0", "p1")),
    )
    checks = {}
    for name, source, read, fields in sources:
        check = {"source": source}
        checks[name] = check
        try:
            summary = read()
            if not summary["ready"]:
                check["state"] = "not_ready"
                continue
            check.update(ref_date=summary["ref_date"], generated_at=summary["generated_at"])
            if name == "reconciliation":
                check.update(target_date=summary["target_date"], rmb_only=summary["rmb_only"])
            errors = summary["source_errors"]
            check["source_errors"] = errors
            if errors:
                # 只在确有已扫描对象时展示部分质量统计。对账输入不全时差额不可解释。
                if name != "quality" or not summary["checked_objects"]:
                    check["state"] = "error"
                    continue
                check["state"] = "partial"
            else:
                check["state"] = "ready"
            check["counts"] = {field: summary[field] for field in fields}
        except Exception:
            logger.exception("巡检摘要读取失败 %s", name)
            check.update(state="error", reason="summary_unavailable")
    return {"window_days": days, "checks": checks}
