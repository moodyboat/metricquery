"""资产目录字段级码表。ODS 保留源系统码，DWD 使用中台码。"""
from __future__ import annotations

import logging
import re
from threading import Lock
from time import monotonic
from collections import defaultdict
from decimal import Decimal

from . import db, dim_codes, gov_store

_CJK = re.compile(r"[\u3400-\u9fff]")
_KIND = re.compile(r"(类型|类别|种类|分类|币种|币别|状态|标志|标识|标记|性别|渠道|方式|等级|频率|是否|性质|方向|级别|行业|国别|国籍)")
_ENTITY_KEY = re.compile(r"唯一标识|身份证号|证件号码|账号|手机号码|电话号码|邮箱|流水号|序列号")
_FIELD = re.compile(r"(^IS_|(^|_)(TYPE|KIND|CLASS|STATUS|STATE|STS|FLAG|SIGN|MODE|LEVEL|LVL|YN|IND|CURRENCY|CCY|CHANNEL|GENDER|SEX)$)", re.I)
_SPACED_PAIR = re.compile(r"(?<![A-Za-z0-9_.])([0-9]+)\s*(?=[\u3400-\u9fff])")
_PAIR = re.compile(r"(?<![A-Za-z0-9_.])([A-Za-z0-9_]+)\s*[:：=、–—\-]\s*(?=[\u3400-\u9fff])")


def inline_labels(comment):
    """读取字段说明中的显式码值对，包括连续的『0：否1：是』。"""
    hits = list(_PAIR.finditer(comment or ""))
    if not hits:
        hits = list(_SPACED_PAIR.finditer(comment or ""))
        if len(hits) < 2 or not re.search(r"(?:^|[（(])\s*[0-9]|[：:]\s*[0-9]", comment or ""):
            return {}
    interpretations = defaultdict(set)
    for i, hit in enumerate(hits):
        end = hits[i + 1].start() if i + 1 < len(hits) else len(comment)
        label = re.split(r"[/；;，,、。()（）【\n]", comment[hit.end():end], maxsplit=1)[0].strip().strip('"')
        if label:
            interpretations[hit.group(1)].add(label)
    return {code: next(iter(names)) for code, names in interpretations.items() if len(names) == 1}


_ref_lock = Lock()
_ref_cache = {}


def _reference_keys(system):
    with _ref_lock:
        hit = _ref_cache.get(system)
        if hit and monotonic()-hit[0] < 300:
            return hit[1]
        if system == "ykbl":
            data = defaultdict(set)
            for table, col in db.fetch_all("SELECT DISTINCT TABLE_NAME,COLUMN_NAME FROM ods.ods_ykbl_base_enum_desc"):
                if table and col:
                    data[str(table).upper()].add(str(col).upper())
        else:
            data = {str(code).upper():str(code) for (code,) in db.fetch_all(
                "SELECT DISTINCT DICT_CODE FROM ods.ods_ftms_pub_dict") if code}
        _ref_cache[system] = (monotonic(),data)
        return data


def refresh_dictionaries():
    dim_codes.invalidate()
    with _ref_lock:
        _ref_cache.clear()


def describe_fields(schema, table, columns, live):
    """以表+字段定位映射，同名 ODS 字段不跨表套用。"""
    governed = schema in ("ods", "dwd")
    index = dim_codes.snapshot() if governed and live else None
    mapped = defaultdict(set)
    if not governed:
        for row in gov_store.query_all(
            "SELECT m.column_name,COALESCE(NULLIF(TRIM(m.code_set),''),e.code_set) AS code_set "
            "FROM std_field_mappings m LEFT JOIN std_elements e ON e.code=m.de_code "
            "WHERE LOWER(m.schema_name)=? AND LOWER(m.table_name)=?", (schema, table.lower())
        ):
            if row["code_set"]:
                mapped[row["column_name"].upper()].update(row["code_set"].split("/"))
    ykbl = set()
    ftms = {}
    reference_warning = ""
    try:
        if live and schema=="ods" and table.lower().startswith("ods_ykbl_"):
            ykbl = _reference_keys("ykbl").get(table[9:].upper(), set())
        if live and schema=="ods" and table.lower().startswith("ods_ftms_"):
            short = table[9:].upper()
            keys = _reference_keys("ftms")
            for c in columns:
                name = c["name"].upper()
                for prefix in (short + "_", "DM_PL_" + short + "_"):
                    if prefix + name in keys:
                        ftms[name] = keys[prefix + name]
                        break
    except Exception:
        logging.getLogger(__name__).warning("源系统参考码表读取失败 %s.%s",schema,table,exc_info=True)
        reference_warning = "源系统参考字典暂不可用，DIM 登记仍可查询。"
    audit_map = {}
    if governed:
        try:
            for row in gov_store.query_all(
                "SELECT column_name, labeled_cnt, missing_cnt, scanned_at FROM enum_audit_fields "
                "WHERE LOWER(schema_name)=? AND LOWER(table_name)=?",
                (schema.lower(), table.lower()),
            ):
                audit_map[row["column_name"].upper()] = {
                    "labeled_cnt": int(row["labeled_cnt"] or 0),
                    "missing_cnt": int(row["missing_cnt"] or 0),
                    "scanned_at": row["scanned_at"] or "",
                }
        except Exception:
            audit_map = {}
    for col in columns:
        name = col["name"].upper()
        explicit = col.get("code_set")
        comment = col.get("cn") or ""
        literal = inline_labels(col.get("db_comment") or comment)
        key = (table.upper(), name)
        ods_rows = index["ods"].get(key, []) if index and schema == "ods" else []
        ods_val_rows = index.get("ods_field_values", {}).get(key, []) if index and schema == "ods" else []
        nos = set()
        if ods_rows:
            nos = {r["standard_no"] for r in ods_rows if r["standard_no"]}
        elif index and schema == "dwd":
            nos = index["dwd"].get(key, set())
        elif not governed:
            nos = set(explicit.split("/")) if explicit else mapped[name]
        registered = bool(ods_rows or ods_val_rows or (index and schema == "dwd" and key in index["dwd"]))
        source = (
            "DIM 源码转码表" if ods_rows
            else ("DIM ODS 字段释义" if ods_val_rows
                  else ("DIM 字段绑定" if registered else "字段值域标准"))
        )
        if registered and schema == "dwd" and not nos:
            source = "DIM 已标记码值，待引用标准"
        if schema == "dwd" and len(nos) > 1:
            source = "DIM 绑定多个标准，释义待核对"
        suggested = sorted(index["by_name"].get(name, ())) if index and schema == "dwd" and not registered else []
        ftms_code = ftms.get(name)
        ykbl_field = name in ykbl
        if not registered and ftms_code:
            source = "FTMS 源系统字典"
        elif not registered and ykbl_field:
            source = "银企票据源枚举表"
        elif not registered and not nos and not ods_rows:
            if schema == "dwd" and (re.search(r"(^|_)(DT|DATE|MONTH|TIME|AMT|BAL)$",name) or col.get("type","").lower().startswith(("date","time"))):
                continue
            if literal:
                source = "字段注释"
            elif col.get("type", "").lower().startswith("enum("):
                source = "数据库枚举"
            elif col.get("pk") or _ENTITY_KEY.search(comment) or not (
                _FIELD.search(name) or _KIND.search(re.split(r"[（(,，;；]", comment)[0])
            ):
                continue
            else:
                source = "字段实际取值"
        audit_info = audit_map.get(name)
        col["enum_info"] = {
            "sets": sorted(nos), "source": source, "ods": bool(ods_rows), "ods_values": bool(ods_val_rows),
            "ftms_code": ftms_code, "ykbl": ykbl_field, "registered": registered, "suggested_sets": suggested,
            "missing_cnt": audit_info["missing_cnt"] if audit_info else None,
            "labeled_cnt": audit_info["labeled_cnt"] if audit_info else None,
            "scanned_at": audit_info["scanned_at"] if audit_info else "",
        }
    return reference_warning


def _dictionary(schema, table, col, live):
    info = col["enum_info"]
    labels = defaultdict(set)
    def add(code, label):
        if code is not None:
            values = labels[str(code)]
            if label is not None and str(label).strip():
                values.add(str(label).strip())
    targets = defaultdict(set)
    if live and schema in ("dwd", "ods"):
        idx = dim_codes.snapshot()
        if info["ods"]:
            for r in idx["ods"].get((table.upper(), col["name"].upper()), []):
                code, target = r["ods_code"], r["dwd_code"]
                add(code, r["ods_comment"])
                if code is not None and target is not None:
                    no = (r["standard_no"] or "").strip().upper()
                    meanings = idx["standard"].get(no, {}).get(target, set())
                    targets[code].add((no, target, r["dwd_comment"] or "", " / ".join(sorted(meanings))))
        elif len(info["sets"]) == 1:
            for no in info["sets"]:
                for val, names in idx["standard"].get(no, {}).items():
                    for label in names:
                        add(val, label)
        if schema == "dwd":
            for r in idx.get("field_values", {}).get((table.upper(), col["name"].upper()), []):
                code, ref = r["field_code"], r["ref_standard"]
                if len(labels[code]) > 1 and r["field_label"] in labels[code]:
                    labels[code] = {r["field_label"]}
                else:
                    add(code, r["field_label"])
                if ref and r["ref_code"]:
                    mapped = idx["standard"].get(ref, {}).get(r["ref_code"], ())
                    targets[code].add((ref, r["ref_code"], "", " / ".join(sorted(mapped))))
        elif schema == "ods":
            for r in idx.get("ods_field_values", {}).get((table.upper(), col["name"].upper()), []):
                code, ref = r["field_code"], r["ref_standard"]
                if len(labels[code]) > 1 and r["field_label"] in labels[code]:
                    labels[code] = {r["field_label"]}
                else:
                    add(code, r["field_label"])
                if ref and r["ref_code"]:
                    mapped = idx["standard"].get(ref, {}).get(r["ref_code"], ())
                    targets[code].add((ref, r["ref_code"], "", " / ".join(sorted(mapped))))
    elif schema not in ("ods", "dwd"):
        for no in info["sets"]:
            standard = []
            if live and no.startswith("DM"):
                standard = db.fetch_all("SELECT dw_code,dw_comment FROM dim.dim_dw_standard_code WHERE UPPER(standard_no)=?", (no,))
            for value, label in standard:
                add(value, label)
            for row in gov_store.query_all("SELECT code,label,origin FROM std_code_values WHERE code_set=?", (no,)):
                if not standard or row["origin"] == "manual":
                    add(row["code"], row["label"])
    authoritative = {v for v, names in labels.items() if names}
    def supplement(code, label):
        if code not in authoritative:
            add(code, label)
    if info.get("ykbl") and live:
        for val,label in db.fetch_all(
            "SELECT DISTINCT ENUM_CODE,ENUM_NAME FROM ods.ods_ykbl_base_enum_desc "
            "WHERE UPPER(TABLE_NAME)=? AND UPPER(COLUMN_NAME)=?", (table[9:].upper(),col["name"].upper())):
            supplement(val, label)
    if info.get("ftms_code") and live:
        for val,label in db.fetch_all("SELECT DISTINCT ITEM_CODE,ITEM_VALUE FROM ods.ods_ftms_pub_dict_item WHERE DICT_CODE=?",
                                      (info["ftms_code"],)):
            supplement(val,label)
    if col.get("type","").lower().startswith("enum("):
        for value in re.findall(r"'((?:''|[^'])*)'", col["type"]):
            add(value.replace("''", "'"), None)
    for val, label in inline_labels(col.get("db_comment") or col.get("cn") or "").items():
        supplement(val, label)
    return labels, targets


def distribution(schema, table, col, live):
    """分母是所选物理表全部记录；字典未出现值、NULL、空串单列。"""
    labels, targets = _dictionary(schema, table, col, live)
    evidence = defaultdict(list)
    if live and schema in ("dwd", "ods"):
        bucket = "field_values" if schema == "dwd" else "ods_field_values"
        for r in dim_codes.snapshot().get(bucket, {}).get((table.upper(), col["name"].upper()), []):
            evidence[r["field_code"]].append(r["evidence"])
    counts = {}
    if live:
        ident = col["name"]
        # 调用方已按库白名单、在线表及字段元数据逐项校验。
        rows = db.fetch_all(f"SELECT `{ident}`,COUNT(*) FROM `{schema}`.`{table}` GROUP BY `{ident}`")
        for raw, n in rows:
            code = None if raw is None else str(raw)
            if isinstance(raw, Decimal) and raw == raw.to_integral_value():
                code = str(int(raw))
            counts[code] = counts.get(code, 0) + int(n)
    total = sum(counts.values()) if live else None
    items = []
    for code in labels.keys() | counts.keys():
        names = sorted(labels.get(code, ()))
        if not names and code and _CJK.search(code):
            names = [code]
        hits = counts.get(code, 0) if live else None
        has_cn = any(_CJK.search(s) for s in names)
        missing_cn = bool(code is not None and code != "" and (hits is None or hits > 0) and not has_cn)
        items.append({"code": code, "labels": names, "count": hits, "targets": sorted(targets.get(code, ())),
                      "pct": 100 * hits / total if total else (0 if live else None)})
        if missing_cn:
            items[-1]["missing_cn"] = True
        if evidence.get(code):
            items[-1]["evidence"] = evidence[code]
    items.sort(key=lambda x: (-(x["count"] or 0), x["code"] is None, x["code"] or ""))
    if live and schema in ("dwd", "ods"):
        try:
            from . import enum_workflow
            enum_workflow.record_field_distribution(schema, table, col, total or 0, items)
        except Exception:
            pass
    return {"column": col["name"], "cn": col.get("cn"), **col["enum_info"],
            "live": live, "total": total, "items": items}
