# -*- coding: utf-8 -*-
"""HTTP 服务(FastAPI,纯只读查询,数据源仅在服务端 config/datasource.env 配置)。

页面(经 /web 静态挂载,根路径重定向至 web/index.html,兼容网关子路径反代):
  /                 -> web/index.html (指标自助拖拽查询)
  /web/index.html   -> 指标自助拖拽查询

API(全部只读):
  /api/health              数据源连通状态(快速探测)
  /api/catalog             以 dws.dws_metric_val 为主表的指标目录(?refresh=1 强刷)
  /api/profile/{code}      轻量采样发现指标可用维度与基数
  /api/dimdict             SQL 下推提取维度实际值 + 码值释义
  /api/query               多指标×动态多维聚合或明细查询(动态透传全部维度筛选)
  /api/query.csv           CSV 宽表/明细导出
"""
from __future__ import annotations

import csv
import io
import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Optional

from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles

from . import __version__, db, dim_codes, explore, gov_store, governance, mdm, metric_info, monitor, operations, query, reconcile
from .app_config import APP_HOST, APP_PORT

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("metricquery.api")

WEB_DIR = Path(__file__).resolve().parent / "web"

app = FastAPI(title="数据资产管理与应用平台", version=__version__)

_RESERVED_QUERY_PARAMS = frozenset({
    "metric_code", "start_dt", "end_dt", "group", "agg", "limit", "gran", "filters",
})


@app.on_event("startup")
def warm_catalog_only() -> None:
    """轻量预热指标目录(单条 GROUP BY SQL,~1.5s,绝不流读千万行)。"""
    def _warm() -> None:
        try:
            gov_store.ensure_initialized()
        except Exception as e:  # noqa: BLE001
            logger.warning("治理配置库初始化跳过: %s", e)
        try:
            items = query.catalog()
            logger.info("指标目录预热完成:%d 个指标(主表 dws.dws_metric_val)", len(items))
        except Exception as e:  # noqa: BLE001 — 数据源暂不可达不阻断启动
            logger.warning("启动目录预热跳过: %s", e)
        try:
            res = monitor.get_alerts(days=60, refresh=False)
            s = res["summary"]
            logger.info(
                "质量预警预热完成:DWS %d 指标 / DWD %d 表 / ODS %d 表,共 %d 条预警(P0=%d, P1=%d),耗时 %dms",
                s["dws_checked"], s["dwd_checked"], s.get("ods_checked", 0), s["total"], s["p0"], s["p1"], res["scan_ms"],
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("启动质量预警预热跳过: %s", e)
        try:
            rres = reconcile.get_reconciliation(days=60, refresh=False, trigger_type="startup")
            rs = rres["summary"]
            logger.info(
                "业财对账预热完成:基准日 %s, %d 项核心规则(一致=%d, P0=%d, P1=%d),耗时 %dms",
                rres["ref_date"], rs["total_rules"], rs["matched"], rs["p0"], rs["p1"], rres["scan_ms"],
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("启动业财对账预热跳过: %s", e)

    def _daily_refresh() -> None:
        query.catalog(refresh=True)
        metric_info.clear_caches()
        mdm.clear_caches()
        try:
            governance.trigger_sync(scope="all", include_ods_cols=False)
            logger.info("定时任务：元数据/标准/血缘动态采集与统计重算完成")
        except Exception as e:  # noqa: BLE001
            logger.warning("定时治理重算跳过: %s", e)

    def _daily_reconcile() -> None:
        rres = reconcile.get_reconciliation(days=60, refresh=True, trigger_type="schedule")
        rs = rres["summary"]
        logger.info(
            "每日定时业财对账完成: 基准日 %s, %d 项核心规则(一致=%d, P0=%d, P1=%d), 耗时 %dms",
            rres["ref_date"], rs["total_rules"], rs["matched"], rs["p0"], rs["p1"], rres["scan_ms"],
        )

    threading.Thread(target=_warm, daemon=True, name="catalog-warmer").start()
    monitor.start_scheduler(on_daily_before=_daily_refresh, on_daily_after=_daily_reconcile)


@app.get("/")
def index() -> RedirectResponse:
    """重定向到 web/index.html:页面内统一使用相对路径 ../api/... 与 echarts.min.js,
    同时兼容根路径部署与 bdap-gateway 子路径(如 /metricquery/)反代部署。"""
    return RedirectResponse(url="web/index.html")


app.mount("/web", StaticFiles(directory=str(WEB_DIR)), name="web")


# ---------------- 健康检查与只读元数据 ----------------
@app.get("/api/health")
def health() -> JSONResponse:
    try:
        data = db.test_connection(fast=True)
        data["version_app"] = __version__
        with query._cache_lock:
            data["catalog_cached"] = len(query._catalog_cache[1]) if query._catalog_cache else 0
        return JSONResponse({"success": True, "data": data})
    except Exception as e:  # noqa: BLE001 — 连接类错误统一 503
        logger.exception("数据源连通失败")
        return JSONResponse({"success": False, "error": f"数据源连接失败: {e}"}, 503)


@app.get("/api/catalog")
def api_catalog(refresh: int = Query(0)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": query.catalog(refresh=bool(refresh))})
    except Exception as e:  # noqa: BLE001
        logger.exception("catalog 失败")
        return JSONResponse({"success": False, "error": f"指标目录加载失败: {e}"})


@app.get("/api/profile/{metric_code}")
def api_profile(metric_code: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": query.profile(metric_code)})
    except Exception as e:  # noqa: BLE001
        logger.exception("profile 失败")
        return JSONResponse({"success": False, "error": f"指标画像加载失败: {e}"})


@app.get("/api/dimdict")
def api_dimdict(
    col: str = Query(..., max_length=64),
    metric_code: str = Query("", max_length=512),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": query.dimdict(col, query.norm_codes(metric_code)),
        })
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("dimdict 失败")
        return JSONResponse({"success": False, "error": f"码值字典加载失败: {e}"})


def _extract_filters(request: Request, filters_json: Optional[str] = None) -> dict[str, str]:
    """从 URL 查询参数与可选 filters JSON 中提取全部合法动态维度筛选条件。"""
    out: dict[str, str] = {}
    if filters_json:
        try:
            parsed = json.loads(filters_json)
            if isinstance(parsed, dict):
                for k, v in parsed.items():
                    kl = str(k).strip().lower()
                    if v and query.is_valid_dim_key(kl):
                        out[kl] = str(v).strip()
        except ValueError:
            pass
    for k, v in request.query_params.items():
        kl = k.strip().lower()
        if kl in _RESERVED_QUERY_PARAMS or not v:
            continue
        if kl == "tlm_type":  # 兼容旧前端拼写
            kl = "tlmt_type"
        if query.is_valid_dim_key(kl):
            out[kl] = v.strip()
    return out


def _params_from_request(
    request: Request,
    metric_code: str,
    start_dt: Optional[str] = None,
    end_dt: Optional[str] = None,
    group: str = "data_dt",
    agg: str = "SUM",
    limit: int = 0,
    gran: str = "d",
    filters: Optional[str] = None,
) -> query.QueryParams:
    return query.QueryParams(
        metric_codes=query.norm_codes(metric_code),
        start_dt=start_dt,
        end_dt=end_dt,
        group=group,
        agg=agg,
        limit=limit or query.DEFAULT_LIMIT,
        filters=_extract_filters(request, filters),
        gran=gran,
    )


@app.get("/api/query")
def api_query(
    request: Request,
    metric_code: str = Query(..., max_length=512),
    start_dt: Optional[str] = None,
    end_dt: Optional[str] = None,
    group: str = "data_dt",
    agg: str = "SUM",
    limit: int = 0,
    gran: str = "d",
    filters: Optional[str] = None,
) -> JSONResponse:
    try:
        p = _params_from_request(
            request, metric_code=metric_code, start_dt=start_dt, end_dt=end_dt,
            group=group, agg=agg, limit=limit, gran=gran, filters=filters,
        )
        return JSONResponse({"success": True, "data": query.run_query(p)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("query 失败")
        return JSONResponse({"success": False, "error": f"查询失败: {e}"})


@app.get("/api/query.csv")
def api_query_csv(
    request: Request,
    metric_code: str = Query(..., max_length=512),
    start_dt: Optional[str] = None,
    end_dt: Optional[str] = None,
    group: str = "",
    agg: str = "SUM",
    limit: int = 0,
    gran: str = "d",
    filters: Optional[str] = None,
) -> Response:
    try:
        p = _params_from_request(
            request, metric_code=metric_code, start_dt=start_dt, end_dt=end_dt,
            group=group, agg=agg, limit=limit, gran=gran, filters=filters,
        ).sanitized()
        out = query.run_query(p)
    except ValueError as e:
        return Response(f"导出失败: {e}", status_code=400, media_type="text/plain")
    except Exception as e:  # noqa: BLE001
        logger.exception("query.csv 失败")
        return Response(f"导出失败: {e}", status_code=500, media_type="text/plain")

    buf = io.StringIO()
    w = csv.writer(buf)
    codes = [m["code"] for m in out["metrics"]]
    if p.group_keys():
        gname = query.group_label(p.group_keys())
        mnames = [
            f"{m['name']}({p.agg})" + (f"[{m['unit']}]" if m["unit"] else "")
            for m in out["metrics"]
        ]
        w.writerow([gname] + mnames + [f"{m['name']}·明细行数" for m in out["metrics"]])
        for i, k in enumerate(out["keys"]):
            w.writerow(
                [k]
                + [out["series"][c][i] for c in codes]
                + [out["counts"][c][i] for c in codes]
            )
    else:
        w.writerow(query.DETAIL_HEADS_CN)
        w.writerows(out["rows"])

    fname = ("_".join(codes[:3]) if p.group else p.codes()[0]) + time.strftime("_%Y%m%d_%H%M%S.csv")
    return Response(
        content="\ufeff" + buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


# ---------------- 指标基本信息在线查询、真实维度探测与治理联动 ----------------
@app.get("/api/metric-info")
def api_metric_info_list(
    kw: str = Query(""),
    lvl1: str = Query("all"),
    lvl2: str = Query("all"),
    lvl3: str = Query("all"),
    status: str = Query("active"),
    achieve: str = Query("all"),
    data_state: str = Query("all"),
    val_table: str = Query("all"),
    gov_status: str = Query("all"),
    page: int = Query(1),
    page_size: int = Query(40),
    refresh: int = Query(0),
) -> JSONResponse:
    try:
        data = metric_info.search_metric_info(
            kw=kw, lvl1=lvl1, lvl2=lvl2, lvl3=lvl3,
            status=status, achieve=achieve, data_state=data_state,
            val_table=val_table, gov_status=gov_status,
            page=page, page_size=page_size, refresh=bool(refresh),
        )
        return JSONResponse({"success": True, "data": data})
    except Exception as e:  # noqa: BLE001
        logger.exception("metric-info 列表查询失败")
        return JSONResponse({"success": False, "error": f"指标基本信息查询失败: {e}"}, 500)


@app.get("/api/metric-info.csv")
def api_metric_info_csv(
    kw: str = Query(""),
    lvl1: str = Query("all"),
    lvl2: str = Query("all"),
    lvl3: str = Query("all"),
    status: str = Query("active"),
    achieve: str = Query("all"),
    data_state: str = Query("all"),
    val_table: str = Query("all"),
    gov_status: str = Query("all"),
) -> Response:
    try:
        data = metric_info.search_metric_info(
            kw=kw, lvl1=lvl1, lvl2=lvl2, lvl3=lvl3,
            status=status, achieve=achieve, data_state=data_state,
            val_table=val_table, gov_status=gov_status,
            page=1, page_size=5000, refresh=False,
        )
    except Exception as e:  # noqa: BLE001
        return Response(f"导出失败: {e}", status_code=500, media_type="text/plain")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow([
        "指标编码", "指标名称", "一级分类", "二级分类", "三级分类",
        "单位", "频度", "类型", "注册状态", "实现状态", "存储结果表",
        "实库行数", "最早日期", "最新日期", "BI引用数",
        "声明维度(valid_dim)", "整合替代指标", "来源表", "指标定义", "计算公式",
        "责任部门", "责任人", "治理状态", "业务备注", "标签",
    ])
    for x in data["items"]:
        reg_lbl = "未注册(实库发现)" if not x["in_registry"] else ("已整合下线" if x["is_del_bool"] else "现行有效")
        ach_lbl = "已实现" if x["is_achieve_bool"] else "未实现"
        w.writerow([
            x["metric_code"], x["metric_name"], x["lvl1_type"], x["lvl2_type"], x["lvl3_type"],
            x["metric_unit"], x["metric_freq"], x["metric_type"], reg_lbl, ach_lbl, x["val_table"],
            x["row_cnt"], x["min_dt"], x["max_dt"], x["bi_view_cnt"],
            x["valid_dim"], ",".join(x["consolidated_to"]), x["source_table"],
            x["metric_desc"], x["metric_exp"],
            x["owner_dept"], x["owner_person"], x["gov_status"], x["biz_note"],
            ",".join(x["tags"]),
        ])
    fname = time.strftime("dws_metric_info_%Y%m%d_%H%M%S.csv")
    return Response(
        content="\ufeff" + buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


@app.post("/api/metric-info/refresh")
def api_metric_info_refresh() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": metric_info.refresh_all()})
    except Exception as e:  # noqa: BLE001
        logger.exception("metric-info 强刷失败")
        return JSONResponse({"success": False, "error": f"指标元信息刷新失败: {e}"}, 500)


@app.get("/api/metric-info/{metric_code}/dim-values")
def api_metric_info_dim_values(
    metric_code: str,
    dim_key: str = Query(..., max_length=64),
    limit: int = Query(100),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": metric_info.get_real_dim_values(metric_code=metric_code, dim_key=dim_key, limit=limit),
        })
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("metric-info dim-values 失败")
        return JSONResponse({"success": False, "error": f"真实维度取值查询失败: {e}"}, 500)


@app.get("/api/metric-info/{metric_code}")
def api_metric_info_detail(metric_code: str, refresh: int = Query(0)) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": metric_info.get_metric_detail(metric_code=metric_code, refresh_dims=bool(refresh)),
        })
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("metric-info 详情加载失败")
        return JSONResponse({"success": False, "error": f"指标详情加载失败: {e}"}, 500)


@app.put("/api/metric-info/{metric_code}/manage")
async def api_metric_info_manage(metric_code: str, request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({
            "success": True,
            "data": metric_info.update_metric_management(metric_code=metric_code, payload=body),
        })
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("metric-info 管理标注保存失败")
        return JSONResponse({"success": False, "error": f"保存指标治理标注失败: {e}"}, 500)


# ---------------- DWD / DWS 数据质量趋势预警 ----------------
@app.get("/api/alerts/summary")
def api_alerts_summary(days: int = Query(60)) -> JSONResponse:
    return JSONResponse({"success": True, "data": monitor.cached_summary(days=days)})


@app.get("/api/operations/summary")
def api_operations_summary(days: int = Query(60), rmb_only: bool = Query(True)) -> JSONResponse:
    """返回两项最近缓存的业务日、取证状态和检查计数。"""
    if days not in (30, 60, 90, 365):
        raise HTTPException(422, "巡检窗口支持 30、60、90、365 天")
    return JSONResponse({"success": True, "data": operations.inspection_summary(days, rmb_only)})


@app.get("/api/alerts")
def api_alerts(
    days: int = Query(60),
    layer: str = Query("all"),
    refresh: int = Query(0),
) -> JSONResponse:
    try:
        data = monitor.get_alerts(days=days, layer=layer.lower(), refresh=bool(refresh))
        return JSONResponse({"success": True, "data": data})
    except Exception as e:  # noqa: BLE001
        logger.exception("alerts 扫描失败")
        return JSONResponse({"success": False, "error": f"质量预警扫描失败: {e}"}, 500)


@app.get("/api/alerts.csv")
def api_alerts_csv(
    days: int = Query(60), layer: str = Query("all"), domain: str = "all",
    category: str = "all", severity: str = "all", kw: str = "",
) -> Response:
    try:
        data = monitor.get_alerts(days=days, layer=layer.lower(), refresh=False)
    except Exception as e:  # noqa: BLE001
        return Response(f"导出失败: {e}", status_code=500, media_type="text/plain")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["级别", "层级", "异常类型", "对象编码", "对象名称", "板块", "异常天数", "最新日期", "异常日期", "异常说明", "异常数量", "计数单位"])
    layer_labels = {"dws": "DWS指标层", "dwd": "DWD明细层", "ods": "ODS贴源层"}
    keyword = kw.strip().lower()
    search_fields = ("object_code", "object_name", "domain", "category_label", "date_summary", "detail")
    for a in data["alerts"]:
        if layer.lower() == "ods" and domain != "all" and a["domain"] != domain:
            continue
        if category != "all" and a["category"] != category:
            continue
        if severity != "all" and a["severity"] != severity:
            continue
        if keyword and keyword not in " ".join(str(a.get(field) or "") for field in search_fields).lower():
            continue
        w.writerow([
            a["severity"],
            layer_labels.get(a["layer"], str(a["layer"]).upper()),
            a["category_label"],
            a["object_code"],
            a["object_name"],
            a["domain"],
            a["anomaly_days"],
            a["latest_dt"],
            a["date_summary"],
            a["detail"],
            a.get("anomaly_count", a["anomaly_days"]),
            a.get("anomaly_unit", "天"),
        ])
    fname = time.strftime("quality_alerts_%Y%m%d_%H%M%S.csv")
    return Response(
        content="\ufeff" + buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


# ---------------- 业财对账自动核验与预警 ----------------
@app.get("/api/reconcile/summary")
def api_reconcile_summary(days: int = Query(60), rmb_only: int = Query(1)) -> JSONResponse:
    return JSONResponse({"success": True, "data": reconcile.cached_summary(days=days, rmb_only=bool(rmb_only))})


@app.get("/api/reconcile")
def api_reconcile(
    days: int = Query(60),
    date: Optional[str] = Query(None),
    domain: str = Query("all"),
    status: str = Query("all"),
    refresh: int = Query(0),
    rmb_only: int = Query(1),
) -> JSONResponse:
    try:
        data = reconcile.get_reconciliation(
            days=days,
            target_date=date or None,
            domain=domain,
            status=status,
            refresh=bool(refresh),
            trigger_type="manual" if refresh else "auto",
            rmb_only=bool(rmb_only),
        )
        return JSONResponse({"success": True, "data": data})
    except Exception as e:  # noqa: BLE001
        logger.exception("reconcile 执行失败")
        return JSONResponse({"success": False, "error": f"业财对账计算失败: {e}"}, 500)


@app.get("/api/reconcile/rule/{rule_id}")
def api_reconcile_rule_detail(
    rule_id: str,
    days: int = Query(60),
    date: Optional[str] = Query(None),
    rmb_only: int = Query(1),
) -> JSONResponse:
    try:
        data = reconcile.get_rule_detail(rule_id=rule_id, days=days, target_date=date or None, rmb_only=bool(rmb_only))
        return JSONResponse({"success": True, "data": data})
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("reconcile/rule 失败")
        return JSONResponse({"success": False, "error": f"对账明细加载失败: {e}"}, 500)


@app.get("/api/reconcile/rules")
def api_reconcile_rules() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": reconcile.list_rules(include_disabled=True)})
    except Exception as e:  # noqa: BLE001
        logger.exception("reconcile/rules 失败")
        return JSONResponse({"success": False, "error": f"对账规则加载失败: {e}"}, 500)


@app.post("/api/reconcile/rules")
async def api_upsert_reconcile_rule(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": reconcile.upsert_rule(body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("reconcile/rules 保存失败")
        return JSONResponse({"success": False, "error": f"保存对账规则失败: {e}"}, 500)


@app.delete("/api/reconcile/rules/{rule_id}")
def api_delete_reconcile_rule(rule_id: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": reconcile.delete_rule(rule_id)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("reconcile/rules 删除失败")
        return JSONResponse({"success": False, "error": f"删除对账规则失败: {e}"}, 500)


@app.get("/api/reconcile/subjects")
def api_reconcile_subjects(kw: str = Query(""), limit: int = Query(80)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": reconcile.search_fin_subjects(kw=kw, limit=limit)})
    except Exception as e:  # noqa: BLE001
        logger.exception("reconcile/subjects 失败")
        return JSONResponse({"success": False, "error": f"财务科目查询失败: {e}"}, 500)


@app.get("/api/reconcile/runs")
def api_reconcile_runs(limit: int = Query(30)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": reconcile.list_runs(limit=limit)})
    except Exception as e:  # noqa: BLE001
        logger.exception("reconcile/runs 失败")
        return JSONResponse({"success": False, "error": f"对账流水查询失败: {e}"}, 500)


@app.get("/api/reconcile.csv")
def api_reconcile_csv(
    days: int = Query(60),
    date: Optional[str] = Query(None),
    domain: str = Query("all"),
    status: str = Query("all"),
    rmb_only: int = Query(1),
) -> Response:
    try:
        data = reconcile.get_reconciliation(
            days=days, target_date=date or None, domain=domain, status=status, refresh=False, rmb_only=bool(rmb_only),
        )
    except Exception as e:  # noqa: BLE001
        return Response(f"导出失败: {e}", status_code=500, media_type="text/plain")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow([
        "对账日期", "币种口径", "预警级别", "对账状态", "业务域", "规则ID", "对账项名称",
        "指标编码", "指标名称", "计算方式", "折算除数", "指标原值", "指标口径值",
        "财务科目口径", "科目字段", "财务科目值", "差额", "差异率(%)", "单位",
        "窗口异常天数", "最近一致日期", "智能归因", "归因详情", "口径说明",
    ])
    for x in data["items"]:
        dp = "" if x["diff_pct"] is None else f"{x['diff_pct'] * 100:.4f}"
        w.writerow([
            x["target_date"], "人民币(CNY)" if data.get("rmb_only", True) else "全币种", x["severity"], x["status_label"], x["domain"], x["id"], x["name"],
            x["metric_code"], x["metric_name"], x["metric_mode_label"], x["metric_divisor"],
            "" if x["metric_raw"] is None else x["metric_raw"],
            "" if x["metric_adj"] is None else x["metric_adj"],
            x["fin_expr_label"], x["fin_field"],
            "" if x["fin_val"] is None else x["fin_val"],
            "" if x["diff"] is None else x["diff"],
            dp, x["unit"], x["mismatch_days"], x["latest_matched_dt"],
            x["diagnostic"]["label"], x["diagnostic"]["detail"], x["caliber_note"],
        ])
    dt_tag = (data.get("target_date") or "").replace("-", "") or time.strftime("%Y%m%d")
    ccy_tag = "rmb" if data.get("rmb_only", True) else "allccy"
    fname = f"biz_fin_reconcile_{dt_tag}_{ccy_tag}.csv"
    return Response(
        content="\ufeff" + buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


# ---------------- 明细拖拽自助分析 ----------------
@app.get("/api/explore/tables")
def api_explore_tables(
    layer: str = Query("all"),
    kw: str = Query(""),
    include_temp: int = Query(0),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": explore.list_explorable_tables(layer=layer, kw=kw, include_temp=bool(include_temp)),
        })
    except Exception as e:  # noqa: BLE001
        logger.exception("explore/tables 失败")
        return JSONResponse({"success": False, "error": f"明细表目录加载失败: {e}"}, 500)


@app.get("/api/explore/schema/{schema}/{table}")
def api_explore_schema(schema: str, table: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": explore.get_table_schema(schema, table)})
    except (ValueError, KeyError) as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("explore/schema 失败")
        return JSONResponse({"success": False, "error": f"表结构加载失败: {e}"}, 500)


@app.get("/api/explore/values/{schema}/{table}/{col}")
def api_explore_values(schema: str, table: str, col: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": explore.get_column_values(schema, table, col)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("explore/values 失败")
        return JSONResponse({"success": False, "error": f"字段枚举加载失败: {e}"}, 500)


@app.post("/api/explore/query")
async def api_explore_query(request: Request) -> JSONResponse:
    try:
        payload = await request.json()
        if not isinstance(payload, dict):
            return JSONResponse({"success": False, "error": "请求体须为 JSON 对象"}, 400)
        return JSONResponse({"success": True, "data": explore.run_explore(payload)})
    except (ValueError, KeyError) as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("explore/query 失败")
        return JSONResponse({"success": False, "error": f"明细查询失败: {e}"}, 500)


@app.post("/api/explore/query.csv")
async def api_explore_query_csv(request: Request) -> Response:
    try:
        payload = await request.json()
        if not isinstance(payload, dict):
            return Response("导出失败: 非法请求参数", status_code=400, media_type="text/plain")
        out = explore.run_explore(payload)
    except (ValueError, KeyError) as e:
        return Response(f"导出失败: {e}", status_code=400, media_type="text/plain")
    except Exception as e:  # noqa: BLE001
        logger.exception("explore/query.csv 失败")
        return Response(f"导出失败: {e}", status_code=500, media_type="text/plain")

    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow([c.get("cn") or c.get("key") for c in out["columns"]])
    w.writerows(out["rows"])
    fname = f"{out['schema']}_{out['table']}_" + time.strftime("%Y%m%d_%H%M%S.csv")
    return Response(
        content="\ufeff" + buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


# ---------------- 数据资产目录与本体 ----------------
@app.get("/api/assets/overview")
def api_assets_overview() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.catalog_overview()})
    except Exception as e:  # noqa: BLE001
        logger.exception("assets/overview 失败")
        return JSONResponse({"success": False, "error": f"资产全景加载失败: {e}"}, 500)


@app.get("/api/assets/tables")
def api_assets_tables(
    layer: str = Query("all"),
    domain: str = Query("all"),
    source_sys: str = Query("all"),
    kw: str = Query(""),
    include_temp: int = Query(0),
    only_live: int = Query(0),
    page: int = Query(1),
    page_size: int = Query(50),
) -> JSONResponse:
    try:
        data = governance.search_tables(
            layer=layer, domain=domain, source_sys=source_sys, kw=kw,
            include_temp=bool(include_temp), only_live=bool(only_live),
            page=page, page_size=page_size,
        )
        return JSONResponse({"success": True, "data": data})
    except Exception as e:  # noqa: BLE001
        logger.exception("assets/tables 失败")
        return JSONResponse({"success": False, "error": f"资产表查询失败: {e}"}, 500)


def catalog_schema(schema: str) -> None:
    if schema.strip().lower() == "stg":
        raise HTTPException(status_code=404, detail="STG 不在资产目录中")


@app.get("/api/assets/dim/{kind}")
def api_dim_rows(kind: str, q: str = "", page: int = Query(1, ge=1), refresh: bool = False, issues: bool = False,
                 binding: str = Query("all", pattern="^(all|live|bound|pending)$")):
    try:
        return {"success": True, "data": dim_codes.list_records(kind, q, page, refresh=refresh, issues=issues, binding=binding)}
    except KeyError:
        return JSONResponse({"success": False, "error": "未知 DIM 表"}, 404)
    except Exception:
        logger.exception("DIM 码表读取失败")
        return JSONResponse({"success": False, "error": "未能读取生产 DIM 码表，请刷新重试"}, 503)


@app.post("/api/assets/dim/{kind}")
def api_dim_save(kind: str, request: Request, data: dict = Body(...)):
    if request.headers.get("content-type","").split(";")[0].strip().lower() != "application/json":
        return JSONResponse({"success": False, "error": "仅接受 JSON 表单"}, 415)
    try:
        return {"success": True, "data": dim_codes.save_record(kind, data["before"], data["after"])}
    except dim_codes.RecordConflict as exc:
        return JSONResponse({"success": False, "error": str(exc)}, 409)
    except (KeyError,ValueError) as exc:
        return JSONResponse({"success": False, "error": str(exc)}, 400)
    except Exception:
        logger.exception("DIM 码表保存或回读失败")
        return JSONResponse({"success": False, "error": "数据库写入或回读失败，请刷新核对实际记录"}, 503)


@app.get("/api/assets/table/{schema}/{table}", dependencies=[Depends(catalog_schema)])
def api_assets_table_detail(schema: str, table: str, refresh: bool = Query(False)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.catalog_table_detail(schema, table, refresh=refresh)})
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("assets/table 失败")
        return JSONResponse({"success": False, "error": f"资产表详情加载失败: {e}"}, 500)


@app.get("/api/assets/table/{schema}/{table}/column/{column}/distribution", dependencies=[Depends(catalog_schema)])
def api_asset_field_distribution(schema: str, table: str, column: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.catalog_field_distribution(schema, table, column)})
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception:
        logger.exception("字段枚举分布查询失败")
        return JSONResponse({"success": False, "error": "无法读取码表或统计实际分布，请检查数据源后重试"}, 503)


@app.get("/api/assets/table/{schema}/{table}/preview", dependencies=[Depends(catalog_schema)])
def api_assets_table_preview(schema: str, table: str, limit: int = Query(20)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.preview_table(schema, table, limit=limit)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("assets/table preview 失败")
        return JSONResponse({"success": False, "error": f"数据预览失败: {e}"}, 500)


@app.get("/api/assets/table/{schema}/{table}/columns.csv", dependencies=[Depends(catalog_schema)])
def api_assets_table_columns_csv(schema: str, table: str) -> Response:
    try:
        detail = governance.catalog_table_detail(schema, table)
    except KeyError as e:
        return Response(str(e), status_code=404, media_type="text/plain")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["序号", "字段名", "中文名", "数据类型", "可空", "主键", "数据元编号", "值域标准", "值域名称", "说明"])
    for c in detail["columns"]:
        w.writerow([
            c.get("pos", ""), c.get("name", ""), c.get("cn", ""), c.get("type", ""),
            c.get("nullable", ""), "PK" if c.get("pk") else "",
            c.get("de_code", ""), c.get("code_set", ""), c.get("code_set_name", ""),
            c.get("desc", "") or c.get("issue", ""),
        ])
    fname = f"{schema}_{table}_columns.csv"
    return Response(
        content="\ufeff" + buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


@app.get("/api/assets/ontology")
def api_assets_ontology() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.get_ontology()})
    except Exception as e:  # noqa: BLE001
        logger.exception("assets/ontology 失败")
        return JSONResponse({"success": False, "error": f"本体模型加载失败: {e}"}, 500)


@app.get("/api/ontology/graph")
def api_ontology_graph() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.get_ontology_graph()})
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/graph 失败")
        return JSONResponse({"success": False, "error": f"本体拓扑图谱加载失败: {e}"}, 500)


@app.get("/api/ontology/entity/{schema}/{table}")
def api_ontology_entity_detail(schema: str, table: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.get_ontology_entity_detail(schema, table)})
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/entity 失败")
        return JSONResponse({"success": False, "error": f"本体实体详情加载失败: {e}"}, 500)


@app.get("/api/ontology/search")
def api_ontology_search(kw: str = Query(""), limit: int = Query(20)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.search_ontology(kw=kw, limit=limit)})
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/search 失败")
        return JSONResponse({"success": False, "error": f"本体全局检索失败: {e}"}, 500)


@app.get("/api/ontology/export.json")
def api_ontology_export() -> Response:
    try:
        bundle = governance.export_ontology_bundle()
        payload = json.dumps(bundle, ensure_ascii=False, indent=2)
        fname = time.strftime("hangcai_ontology_%Y%m%d.json")
        return Response(
            content=payload,
            media_type="application/json; charset=utf-8",
            headers={"Content-Disposition": f"attachment; filename={fname}"},
        )
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/export 失败")
        return Response(f"导出失败: {e}", status_code=500, media_type="text/plain")


@app.get("/api/ontology/model")
def api_ontology_model() -> JSONResponse:
    """三层金融本体模型(L1 FIBO 概念层 / L2 权威物理映射层 / L3 MCP 与 JSON-LD 服务层)。"""
    try:
        return JSONResponse({"success": True, "data": governance.get_ontology_model()})
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/model 失败")
        return JSONResponse({"success": False, "error": f"本体模型加载失败: {e}"}, 500)


@app.get("/api/ontology/object/{object_id}")
def api_ontology_object_detail(object_id: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.get_ontology_object_detail(object_id)})
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/object 失败")
        return JSONResponse({"success": False, "error": f"本体对象详情失败: {e}"}, 500)


@app.get("/api/ontology/join-path")
def api_ontology_join_path(source: str = Query(...), target: str = Query(...)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.find_ontology_join_path(source, target)})
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/join-path 失败")
        return JSONResponse({"success": False, "error": f"路径推导失败: {e}"}, 500)


@app.get("/api/ontology/jsonld")
def api_ontology_jsonld(download: int = Query(0)) -> Response:
    try:
        doc = governance.build_ontology_jsonld()
        payload = json.dumps(doc, ensure_ascii=False, indent=2)
        headers = {}
        if download:
            headers["Content-Disposition"] = time.strftime("attachment; filename=metricquery_ontology_%Y%m%d.jsonld")
        return Response(content=payload, media_type="application/ld+json; charset=utf-8", headers=headers)
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/jsonld 失败")
        return Response(f"JSON-LD 生成失败: {e}", status_code=500, media_type="text/plain")


@app.post("/api/ontology/mcp")
def api_ontology_mcp(body: dict[str, Any] = Body(...)) -> JSONResponse:
    """标准 MCP (Model Context Protocol) JSON-RPC 2.0 Streamable HTTP 服务端点。"""
    try:
        return JSONResponse(governance.handle_ontology_mcp_rpc(body))
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/mcp 失败")
        return JSONResponse({"jsonrpc": "2.0", "id": body.get("id") if isinstance(body, dict) else None, "error": {"code": -32603, "message": str(e)}}, 500)


@app.get("/api/ontology/field-enums")
def api_ontology_field_enums(
    table: str = Query(""),
    column: str = Query(""),
    kw: str = Query(""),
    only_issues: int = Query(0),
    limit: int = Query(50),
) -> JSONResponse:
    """查询 DWD 资产目录字段实测码值分析与生产枚举分布。"""
    try:
        return JSONResponse({
            "success": True,
            "data": governance.get_ontology_field_enums(
                table=table,
                column=column,
                kw=kw,
                only_issues=bool(only_issues),
                limit=limit,
            ),
        })
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/field-enums 失败")
        return JSONResponse({"success": False, "error": f"码值分析查询失败: {e}"}, 500)


@app.get("/api/ontology/metrics")
def api_ontology_metrics(
    kw: str = Query(""),
    domain: str = Query(""),
    object_id: str = Query(""),
    active_only: int = Query(1),
    limit: int = Query(50),
) -> JSONResponse:
    """查询指标体系完整定义（口径、计算表达式、允许维度与 BI 引用）。"""
    try:
        return JSONResponse({
            "success": True,
            "data": governance.get_ontology_metrics(
                kw=kw,
                domain=domain,
                object_id=object_id,
                active_only=bool(active_only),
                limit=limit,
            ),
        })
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("ontology/metrics 失败")
        return JSONResponse({"success": False, "error": f"指标定义查询失败: {e}"}, 500)


@app.get("/api/assets/bi-views")
def api_assets_bi_views(
    category: str = Query("all"),
    kw: str = Query(""),
    has_metrics: str = Query("all"),
    page: int = Query(1),
    page_size: int = Query(40),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": governance.search_bi_views(
                category=category, kw=kw, has_metrics=has_metrics, page=page, page_size=page_size
            ),
        })
    except Exception as e:  # noqa: BLE001
        logger.exception("assets/bi-views 失败")
        return JSONResponse({"success": False, "error": f"BI 数据集目录加载失败: {e}"}, 500)


# ---------------- 数据标准管理 ----------------
@app.get("/api/standards/overview")
def api_standards_overview() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.standards_overview()})
    except Exception as e:  # noqa: BLE001
        logger.exception("standards/overview 失败")
        return JSONResponse({"success": False, "error": f"数据标准概览加载失败: {e}"}, 500)


@app.get("/api/standards/elements")
def api_standards_elements(
    domain: str = Query("all"),
    scope: str = Query("all"),
    status: str = Query("all"),
    has_issue: str = Query("all"),
    kw: str = Query(""),
    page: int = Query(1),
    page_size: int = Query(50),
) -> JSONResponse:
    try:
        data = governance.search_elements(
            domain=domain, scope=scope, status=status, has_issue=has_issue,
            kw=kw, page=page, page_size=page_size,
        )
        return JSONResponse({"success": True, "data": data})
    except Exception as e:  # noqa: BLE001
        logger.exception("standards/elements 失败")
        return JSONResponse({"success": False, "error": f"数据元查询失败: {e}"}, 500)


@app.get("/api/standards/element/{code}")
def api_standards_element_detail(code: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.get_element_detail(code)})
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("standards/element 失败")
        return JSONResponse({"success": False, "error": f"数据元详情失败: {e}"}, 500)


@app.get("/api/standards/codesets")
def api_standards_codesets(
    prefix: str = Query("all"),
    registered_only: int = Query(0),
    kw: str = Query(""),
    page: int = Query(1),
    page_size: int = Query(50),
) -> JSONResponse:
    try:
        data = governance.search_code_sets(
            prefix=prefix, registered_only=bool(registered_only), kw=kw, page=page, page_size=page_size,
        )
        return JSONResponse({"success": True, "data": data})
    except Exception as e:  # noqa: BLE001
        logger.exception("standards/codesets 失败")
        return JSONResponse({"success": False, "error": f"值域标准查询失败: {e}"}, 500)


@app.get("/api/standards/codeset/{code_set_no}")
def api_standards_codeset_detail(
    code_set_no: str,
    val_kw: str = Query(""),
    limit: int = Query(300),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": governance.get_code_set_detail(code_set_no, val_kw=val_kw, limit=limit),
        })
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("standards/codeset 失败")
        return JSONResponse({"success": False, "error": f"值域明细失败: {e}"}, 500)


@app.get("/api/standards/mappings")
def api_standards_mappings(
    side: str = Query("all"),
    schema: str = Query("all"),
    kw: str = Query(""),
    page: int = Query(1),
    page_size: int = Query(50),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": governance.search_field_mappings(side=side, schema=schema, kw=kw, page=page, page_size=page_size),
        })
    except Exception as e:  # noqa: BLE001
        logger.exception("standards/mappings 失败")
        return JSONResponse({"success": False, "error": f"落标映射查询失败: {e}"}, 500)


@app.get("/api/standards/extras")
def api_standards_extras(kw: str = Query("")) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.get_standards_extras(kw=kw)})
    except Exception as e:  # noqa: BLE001
        logger.exception("standards/extras 失败")
        return JSONResponse({"success": False, "error": f"标准口径规则加载失败: {e}"}, 500)


@app.get("/api/standards/elements.csv")
def api_standards_elements_csv(domain: str = Query("all"), scope: str = Query("all"), kw: str = Query("")) -> Response:
    data = governance.search_elements(domain=domain, scope=scope, kw=kw, page=1, page_size=5000)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["标准编号", "标准中文名", "业务主题", "业务对象", "业务定义", "逻辑类型", "建议技术规格", "值域编号", "覆盖范围", "中台字段数", "监管字段数", "编制状态", "待核事项"])
    for e in data["items"]:
        w.writerow([
            e["code"], e["name"], e["domain"], e["obj"], e["definition"], e["logic_type"],
            e["tech_spec"], e["code_set"], e["scope"], e["dw_cnt"], e["jg_cnt"], e["status"], e["issue"],
        ])
    fname = time.strftime("data_standards_%Y%m%d.csv")
    return Response(
        content="\ufeff" + buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


# ---------------- 元数据与血缘分析 ----------------
@app.get("/api/lineage/overview")
def api_lineage_overview() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.lineage_overview()})
    except Exception as e:  # noqa: BLE001
        logger.exception("lineage/overview 失败")
        return JSONResponse({"success": False, "error": f"血缘概览加载失败: {e}"}, 500)


@app.get("/api/lineage/nodes")
def api_lineage_nodes(
    node_type: str = Query("all"),
    layer: str = Query("all"),
    kw: str = Query(""),
    limit: int = Query(80),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": governance.search_lineage_nodes(node_type=node_type, layer=layer, kw=kw, limit=limit),
        })
    except Exception as e:  # noqa: BLE001
        logger.exception("lineage/nodes 失败")
        return JSONResponse({"success": False, "error": f"血缘节点查询失败: {e}"}, 500)


@app.get("/api/lineage/trace")
def api_lineage_trace(
    node_id: str = Query(..., max_length=256),
    direction: str = Query("both"),
    depth: int = Query(3),
    max_nodes: int = Query(90),
    level: str = Query("all"),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": governance.trace_lineage(
                node_id=node_id, direction=direction, depth=depth, max_nodes=max_nodes, level=level
            ),
        })
    except KeyError as e:
        return JSONResponse({"success": False, "error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        logger.exception("lineage/trace 失败")
        return JSONResponse({"success": False, "error": f"血缘追踪失败: {e}"}, 500)


@app.get("/api/lineage/bi-metrics")
def api_lineage_bi_metrics(
    mode: str = Query("by_view"),
    bi_view: str = Query(""),
    metric: str = Query(""),
    category: str = Query("all"),
    domain: str = Query("all"),
    via_table: str = Query("all"),
    metric_mode: str = Query("explicit"),
    kw: str = Query(""),
    page: int = Query(1),
    page_size: int = Query(40),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": governance.search_bi_metric_lineage(
                mode=mode, bi_view=bi_view, metric=metric, category=category,
                domain=domain, via_table=via_table, metric_mode=metric_mode,
                kw=kw, page=page, page_size=page_size,
            ),
        })
    except Exception as e:  # noqa: BLE001
        logger.exception("lineage/bi-metrics 失败")
        return JSONResponse({"success": False, "error": f"BI 指标级血缘查询失败: {e}"}, 500)


@app.get("/api/lineage/bi-metrics.csv")
def api_lineage_bi_metrics_csv(
    bi_view: str = Query(""),
    metric: str = Query(""),
    category: str = Query("all"),
    domain: str = Query("all"),
    via_table: str = Query("all"),
    kw: str = Query(""),
) -> Response:
    try:
        data = governance.search_bi_metric_lineage(
            mode="detail", bi_view=bi_view, metric=metric, category=category,
            domain=domain, via_table=via_table, kw=kw, page=1, page_size=2000,
        )
    except Exception as e:  # noqa: BLE001
        return Response(f"导出失败: {e}", status_code=500, media_type="text/plain")
    usage_labels = {
        "case_expr": "CASE条件计算",
        "in_filter": "IN过滤",
        "eq_filter": "等值过滤",
        "name_filter": "按名称匹配",
        "manual": "人工登记",
        "sql_ref": "SQL引用",
    }
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["BI数据集", "业务分类", "目录路径", "指标编码", "指标名称", "指标分类", "上游来源表", "指标存储表", "引用方式", "SQL别名", "血缘来源"])
    for r in data["items"]:
        w.writerow([
            r.get("bi_view_name", ""), r.get("bi_category", ""), r.get("bi_folder", ""),
            r.get("metric_code", ""), r.get("metric_name", ""), r.get("metric_domain", ""),
            r.get("source_table", ""), r.get("via_table", ""),
            usage_labels.get(r.get("usage_type", ""), r.get("usage_type", "")),
            r.get("usage_alias", ""), r.get("origin", ""),
        ])
    fname = time.strftime("bi_metric_lineage_%Y%m%d_%H%M%S.csv")
    return Response(
        content="\ufeff" + buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


@app.get("/api/lineage/columns")
def api_lineage_columns(
    table: str = Query(""),
    col: str = Query(""),
    origin: str = Query("all"),
    kw: str = Query(""),
    page: int = Query(1),
    page_size: int = Query(60),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": governance.search_column_lineage(table=table, col=col, origin=origin, kw=kw, page=page, page_size=page_size),
        })
    except Exception as e:  # noqa: BLE001
        logger.exception("lineage/columns 失败")
        return JSONResponse({"success": False, "error": f"字段血缘查询失败: {e}"}, 500)


@app.get("/api/metadata/health")
def api_metadata_health() -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.metadata_health()})
    except Exception as e:  # noqa: BLE001
        logger.exception("metadata/health 失败")
        return JSONResponse({"success": False, "error": f"元数据健康度加载失败: {e}"}, 500)


# ---------------- 治理动态采集重算与在线配置维护(仅写本地 governance.db, 绝不写生产库) ----------------
@app.post("/api/governance/sync")
async def api_governance_sync(request: Request) -> JSONResponse:
    try:
        body = await request.json() if (await request.body()) else {}
        if not isinstance(body, dict):
            body = {}
        scope = str(body.get("scope") or "all").strip().lower()
        if scope not in ("all", "metadata", "standards", "lineage"):
            return JSONResponse({"success": False, "error": f"不支持的同步范围: {scope}"}, 400)
        include_ods = bool(body.get("include_ods_cols", False))
        data = governance.trigger_sync(scope=scope, include_ods_cols=include_ods)
        return JSONResponse({"success": True, "data": data})
    except RuntimeError as e:
        return JSONResponse({"success": False, "error": str(e)}, 409)
    except Exception as e:  # noqa: BLE001
        logger.exception("governance/sync 失败")
        return JSONResponse({"success": False, "error": f"数据库采集重算失败: {e}"}, 500)


@app.get("/api/governance/runs")
def api_governance_runs(limit: int = Query(20)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.get_sync_history(limit=limit)})
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.put("/api/assets/table/{schema}/{table}", dependencies=[Depends(catalog_schema)])
async def api_update_table(schema: str, table: str, request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": governance.update_table_annotation(schema, table, body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("update table 失败")
        return JSONResponse({"success": False, "error": f"更新表业务属性失败: {e}"}, 500)


@app.put("/api/assets/table/{schema}/{table}/column/{col}", dependencies=[Depends(catalog_schema)])
async def api_update_column(schema: str, table: str, col: str, request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": governance.update_column_annotation(schema, table, col, body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("update column 失败")
        return JSONResponse({"success": False, "error": f"更新字段落标失败: {e}"}, 500)


@app.post("/api/assets/bi-views")
async def api_upsert_bi_view(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": governance.upsert_bi_view(body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": f"保存 BI 视图失败: {e}"}, 500)


@app.delete("/api/assets/bi-views/{view_id}")
def api_delete_bi_view(view_id: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.delete_bi_view(view_id)})
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.post("/api/assets/ontology/{kind}")
async def api_upsert_ontology(kind: str, request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": governance.upsert_ontology_item(kind, body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.delete("/api/assets/ontology/{kind}/{item_id}")
def api_delete_ontology(kind: str, item_id: int) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.delete_ontology_item(kind, item_id)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.post("/api/standards/elements")
async def api_upsert_element(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": governance.upsert_element(body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": f"保存数据元失败: {e}"}, 500)


@app.delete("/api/standards/element/{code}")
def api_delete_element(code: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.delete_element(code)})
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.post("/api/standards/codesets")
async def api_upsert_codeset(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": governance.upsert_codeset(body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": f"保存值域标准失败: {e}"}, 500)


@app.post("/api/standards/codeset/{code_set_no}/values")
async def api_upsert_code_value(code_set_no: str, request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": governance.upsert_code_value(code_set_no, body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": f"保存码值失败: {e}"}, 500)


@app.delete("/api/standards/codeset/{code_set_no}/values")
def api_delete_code_value(code_set_no: str, code: str = Query(...), source: str = Query("中台")) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.delete_code_value(code_set_no, code, source)})
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.post("/api/standards/caliber")
async def api_upsert_caliber(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({"success": True, "data": governance.upsert_caliber(body)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.delete("/api/standards/caliber/{cid}")
def api_delete_caliber(cid: int) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.delete_caliber(cid)})
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.post("/api/lineage/edges")
async def api_add_lineage_edge(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({
            "success": True,
            "data": governance.add_lineage_edge(
                src=str(body.get("src") or ""),
                tgt=str(body.get("tgt") or ""),
                job=str(body.get("job") or ""),
                verify=str(body.get("verify") or "人工登记"),
            ),
        })
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": f"登记血缘失败: {e}"}, 500)


@app.delete("/api/lineage/edges")
def api_delete_lineage_edge(src: str = Query(...), tgt: str = Query(...)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": governance.delete_lineage_edge(src, tgt)})
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": str(e)}, 500)


@app.post("/api/lineage/parse-sql")
async def api_parse_sql_lineage(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        return JSONResponse({
            "success": True,
            "data": governance.parse_sql_to_lineage(
                sql_text=str(body.get("sql") or ""),
                target_node=str(body.get("target") or ""),
                job_name=str(body.get("job") or "SQL自动解析"),
                save=bool(body.get("save", False)),
            ),
        })
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"success": False, "error": f"SQL血缘解析失败: {e}"}, 500)


# ---------------- 集团主数据在线浏览与转发接口联动 ----------------
@app.get("/api/mdm/overview")
def api_mdm_overview(refresh: int = Query(0)) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": mdm.get_overview(refresh=bool(refresh))})
    except Exception as e:  # noqa: BLE001
        logger.exception("mdm overview 失败")
        return JSONResponse({"success": False, "error": f"主数据全景加载失败: {e}"}, 500)


@app.get("/api/mdm/entities/{entity_code}/meta")
def api_mdm_entity_meta(entity_code: str) -> JSONResponse:
    try:
        return JSONResponse({"success": True, "data": mdm.get_entity_meta(entity_code)})
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("mdm meta 失败")
        return JSONResponse({"success": False, "error": f"主数据元数据加载失败: {e}"}, 500)


@app.get("/api/mdm/entities/{entity_code}/rows")
def api_mdm_entity_rows(
    entity_code: str,
    q: str = Query("", max_length=120),
    etl_date: str = Query("", max_length=16),
    status_mode: str = Query("all", max_length=16),
    facet_col: str = Query("", max_length=64),
    facet_val: str = Query("", max_length=128),
    sort_col: str = Query("", max_length=64),
    sort_dir: str = Query("ASC", max_length=8),
    page: int = Query(1, ge=1, le=50000),
    page_size: int = Query(50, ge=1, le=200),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": mdm.query_entity_rows(
                entity_code,
                q=q,
                etl_date=etl_date,
                status_mode=status_mode,
                facet_col=facet_col,
                facet_val=facet_val,
                sort_col=sort_col,
                sort_dir=sort_dir,
                page=page,
                page_size=page_size,
            ),
        })
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("mdm rows 查询失败")
        return JSONResponse({"success": False, "error": f"主数据查询失败: {e}"}, 500)


@app.get("/api/mdm/entities/{entity_code}/tree")
def api_mdm_entity_tree(
    entity_code: str,
    etl_date: str = Query("", max_length=16),
    status_mode: str = Query("all", max_length=16),
    system_id: str = Query("", max_length=64),
    codeset: str = Query("", max_length=64),
) -> JSONResponse:
    try:
        return JSONResponse({
            "success": True,
            "data": mdm.get_entity_tree(
                entity_code,
                etl_date=etl_date,
                status_mode=status_mode,
                system_id=system_id,
                codeset=codeset,
            ),
        })
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("mdm tree 查询失败")
        return JSONResponse({"success": False, "error": f"主数据层级树加载失败: {e}"}, 500)


@app.get("/api/mdm/entities/{entity_code}/export.csv")
def api_mdm_export_csv(
    entity_code: str,
    q: str = Query("", max_length=120),
    etl_date: str = Query("", max_length=16),
    status_mode: str = Query("all", max_length=16),
    facet_col: str = Query("", max_length=64),
    facet_val: str = Query("", max_length=128),
) -> Response:
    try:
        cols, rows, truncated = mdm.export_entity_rows(
            entity_code,
            q=q,
            etl_date=etl_date,
            status_mode=status_mode,
            facet_col=facet_col,
            facet_val=facet_val,
        )
    except ValueError as e:
        return JSONResponse({"success": False, "error": str(e)}, 400)
    except Exception as e:  # noqa: BLE001
        logger.exception("mdm csv 导出失败")
        return JSONResponse({"success": False, "error": f"主数据 CSV 导出失败: {e}"}, 500)

    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow([f"{c['cn']}({c['name']})" if c["cn"] != c["name"] else c["name"] for c in cols])
    for r in rows:
        w.writerow(["" if r.get(c["name"]) is None else str(r.get(c["name"])) for c in cols])
    raw = ("\ufeff" + buf.getvalue()).encode("utf-8")
    fname = f"mdm_{entity_code.lower()}.csv"
    headers = {
        "Content-Disposition": f'attachment; filename="{fname}"',
        "X-Truncated": "1" if truncated else "0",
    }
    return Response(content=raw, media_type="text/csv; charset=utf-8", headers=headers)


def serve(host: Optional[str] = None, port: Optional[int] = None) -> None:
    import uvicorn
    uvicorn.run(app, host=host or APP_HOST, port=port or APP_PORT)
