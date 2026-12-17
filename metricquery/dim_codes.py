"""资产目录直接使用的生产 DIM 字典、字段绑定和转码关系。"""
import fcntl
import json
import os
import re
from contextlib import contextmanager
from datetime import datetime
from collections import defaultdict
from threading import RLock
from time import monotonic

from . import app_config, db

# 表名和列名全部来自这份物理契约，不接受客户端提供的 SQL 标识符。
SCHEMA = "dim"
TABLES = {
    "standard": ("dim_dw_standard_code", ("standard_no","standard_name","dw_code","dw_comment","rmak","data_src")),
    "dwd": ("dim_dwd_standard_map", ("dwd_table","dwd_table_name","dwd_column","dwd_column_name","standard_no")),
    "ods": ("dim_code_ods2dw", ("standard_no","standard_name","ods_sys","ods_table","ods_table_name","ods_column","ods_code","ods_comment","dwd_code","dwd_comment","etl_date")),
    "values": ("dim_dwd_field_enum", ("dwd_table","dwd_column","field_code","field_label","ref_standard","ref_code","evidence")),
    "ods_values": ("dim_ods_field_enum", ("ods_table","ods_column","field_code","field_label","ref_standard","ref_code","evidence")),
    "dws": ("dim_dws_standard_map", ("dim","dim_name","standard_no")),
}
KEYS = {"standard": ("standard_no","dw_code"), "dwd": ("dwd_table","dwd_column"),
        "ods": ("ods_sys","ods_table","ods_column","ods_code"), "dws": ("dim",),
        "values": ("dwd_table","dwd_column","field_code"),
        "ods_values": ("ods_table","ods_column","field_code")}
LIMITS = {"standard": (50,50,50,50,50,50), "dwd": (60,60,60,60,60),
          "ods": (60,500,10,60,60,60,60,100,60,100,10), "dws": (60,60,60),
          "values": (60,60,120,240,60,120,500),
          "ods_values": (80,60,120,240,60,120,500)}
_lock = RLock()
_cached = None
_loaded = 0.0
_physical = {}


def ods_table(sys, table):
    name = (table or "").upper().strip()
    return name if name.startswith("ODS_") else f"ODS_{(sys or '').upper().strip()}_{name}"


def invalidate():
    global _cached
    with _lock:
        _cached = None


def snapshot(refresh=False):
    global _cached, _loaded
    with _lock:
        if not refresh and _cached is not None and monotonic() - _loaded < 120:
            return _cached
        records = {}
        for kind, (table, columns) in TABLES.items():
            try:
                rows = db.fetch_all("SELECT " + ",".join(columns) + " FROM " + SCHEMA + "." + table)
            except Exception:
                if kind == "ods_values":
                    rows = []
                else:
                    raise
            records[kind] = [dict(zip(columns,(None if v is None else str(v) for v in row))) for row in rows]
        standard = defaultdict(lambda: defaultdict(set))
        dwd = defaultdict(set)
        ods = defaultdict(list)
        by_name = defaultdict(set)
        for r in records["standard"]:
            if r["dw_code"] is not None:
                standard[(r["standard_no"] or "").upper().strip()][r["dw_code"]].add(r["dw_comment"] or "")
        for r in records["dwd"]:
            field = (r["dwd_column"] or "").upper().strip()
            numbers = {n.strip().upper() for n in (r["standard_no"] or "").split("/") if n.strip()}
            dwd[((r["dwd_table"] or "").upper().strip(),field)].update(numbers)
            by_name[field].update(numbers)
        # v_dw_code_dict 的字段投影合并 DWD 和 DWS；只把唯一标准作为同名提示。
        for r in records["dws"]:
            if r["dim"] and r["standard_no"]:
                by_name[r["dim"].strip().upper()].add(r["standard_no"].strip().upper())
        for r in records["ods"]:
            ods[ods_table(r["ods_sys"], r["ods_table"]), (r["ods_column"] or "").strip().upper()].append(r)
        field_values = defaultdict(list)
        for r in records["values"]:
            field_values[((r["dwd_table"] or "").upper(),(r["dwd_column"] or "").upper())].append(r)
        ods_field_values = defaultdict(list)
        for r in records["ods_values"]:
            ods_field_values[((r["ods_table"] or "").upper(),(r["ods_column"] or "").upper())].append(r)
        _cached = {"field_values": field_values, "ods_field_values": ods_field_values, "records": records, "standard": standard, "dwd": dwd, "ods": ods, "by_name": by_name}
        _loaded = monotonic()
        return _cached


class RecordConflict(ValueError):
    """记录在打开表单后发生变化，或原记录无法唯一定位。"""


def _physical_fields(schema, refresh):
    with _lock:
        cached = _physical.get(schema)
        if cached and not refresh and monotonic() - cached[0] < 120:
            return cached[1]
        rows = db.fetch_all("SELECT table_name,column_name FROM information_schema.columns WHERE table_schema=?", (schema,))
        fields = {(t.upper(), c.upper()) for t, c in rows}
        _physical[schema] = (monotonic(), fields)
        return fields


def problems(kind, row, idx, physical=None):
    no = (row.get("standard_no") or "").strip().upper()
    codes = idx["standard"].get(no, {})
    if kind == "standard":
        labels = codes.get(row["dw_code"], set())
        if len(labels) > 1:
            return "同码多义：" + " / ".join(sorted(labels))
        if not any(re.search(r"[\u3400-\u9fff]", s) for s in labels):
            return "缺少中文释义"
    elif kind in ("values", "ods_values"):
        ref = row["ref_standard"]
        if ref and row["ref_code"] not in idx["standard"].get(ref, {}):
            return "引用标准码未登记"
    elif kind == "dwd" and not no:
        if physical is None or ((row["dwd_table"] or "").upper(),(row["dwd_column"] or "").upper()) in physical:
            return "已标记码值，待引用标准"
        return "绑定找不到当前物理字段"
    elif kind == "dws" and not no:
        return ""
    elif no not in idx["standard"]:
        return "标准编号未登记或包含多个编号"
    elif kind == "ods":
        target = row["dwd_code"]
        if target not in codes:
            return "转码目标未登记"
        if row["dwd_comment"] and row["dwd_comment"] not in codes[target]:
            return "目标释义与标准码表不同"
    if physical is not None:
        if kind == "ods":
            table, col = ods_table(row["ods_sys"], row["ods_table"]), (row["ods_column"] or "").upper()
        elif kind == "ods_values":
            table, col = (row["ods_table"] or "").upper(), (row["ods_column"] or "").upper()
        else:
            table, col = (row["dwd_table"] or "").upper(), (row["dwd_column"] or "").upper()
        if (table, col) not in physical:
            return "绑定找不到当前物理字段"
    return ""


def list_records(kind, query="", page=1, page_size=40, refresh=False, issues=False, binding="all"):
    if kind not in TABLES:
        raise KeyError("未知 DIM 码表")
    snapshot_data = snapshot(refresh)
    all_rows = snapshot_data["records"][kind]
    words = query.casefold().split()
    rows = [r for r in all_rows if all(w in " ".join(v or "" for v in r.values()).casefold() for w in words)]
    phys_schema = "dwd" if kind in ("dwd", "values") else ("ods" if kind in ("ods", "ods_values") else None)
    physical = _physical_fields(phys_schema, refresh) if phys_schema else None
    if kind == "dwd" and binding != "all":
        rows = [r for r in rows if _key(kind, r) in physical]
        if binding in ("bound", "pending"):
            rows = [r for r in rows if bool((r["standard_no"] or "").strip()) == (binding == "bound")]
    if issues:
        rows = [r for r in rows if problems(kind, r, snapshot_data, physical)]
    fields = TABLES[kind][1]
    rows.sort(key=lambda r: tuple(r[k] or "" for k in (*KEYS[kind], *fields)))
    page = min(max(1, page), max(1, (len(rows)+page_size-1)//page_size))
    visible = rows[(page-1)*page_size:page*page_size]
    return {"problems": [problems(kind,r,snapshot_data,physical) for r in visible], "table": "dim."+TABLES[kind][0], "columns": fields, "total": len(rows), "page": page,
            "items": visible, "physical": [_key(kind,r) in physical for r in visible] if kind == "dwd" else []}


def _key(kind, row):
    if kind == "ods":
        return (ods_table(row["ods_sys"], row["ods_table"]), (row["ods_column"] or "").upper(), row["ods_code"])
    return tuple((row[k] or "").strip().upper() if k in {"standard_no","dwd_table","dwd_column","ods_table","ods_column","dim"} else row[k]
                 for k in KEYS[kind])


def _validate(kind, row, index):
    fields = TABLES[kind][1]
    for name, limit in zip(fields, LIMITS[kind]):
        v = row[name]
        if v is not None and (not isinstance(v, str) or len(v)>limit or "\x00" in v):
            raise ValueError(f"{name} 格式有误或长度超过 {limit}")
    required = {"standard": ("standard_no","standard_name","dw_code","dw_comment"),
                "ods": ("standard_no","ods_sys","ods_table","ods_column","ods_code","ods_comment","dwd_code"),
                "values": ("dwd_table","dwd_column","field_code","field_label","evidence"),
                "ods_values": ("ods_table","ods_column","field_code","field_label","evidence"),
                "dwd": ("dwd_table","dwd_column"), "dws": ("dim","dim_name")}[kind]
    if any(not (row[k] or "").strip() for k in required):
        raise ValueError("请填写所有必填字段")
    no = row.get("standard_no") or row.get("ref_standard") or ""
    if no != no.strip().upper():
        raise ValueError("标准编号应使用大写且无首尾空格")
    if kind != "standard" and no and no not in index["standard"]:
        raise ValueError("标准编号未在 dim_dw_standard_code 登记")
    if kind == "ods" and row["dwd_code"] not in index["standard"][no]:
        raise ValueError("目标码不在该标准的 DIM 标准码表中")
    if kind in ("values", "ods_values"):
        if bool(no) != bool(row["ref_code"]) or no and row["ref_code"] not in index["standard"][no]:
            raise ValueError("引用标准和目标码须同时填写并存在于标准码表")
        if kind == "values" and (row["dwd_table"].upper(),row["dwd_column"].upper()) not in index["dwd"]:
            raise ValueError("请先把字段标记为 DWD 码值")
        if not re.search(r"[\u3400-\u9fff]",row["field_label"]):
            raise ValueError("请填写中文释义")
    if kind in ("dwd","ods","values","ods_values"):
        schema = "dwd" if kind in ("dwd", "values") else "ods"
        table = row["dwd_table"] if schema == "dwd" else (row["ods_table"] if kind == "ods_values" else ods_table(row["ods_sys"],row["ods_table"]))
        col = row[schema+"_column"]
        exists = db.fetch_all("SELECT column_name FROM information_schema.columns WHERE table_schema=? "
                              "AND UPPER(table_name)=? AND UPPER(column_name)=?", (schema,table.upper(),col.upper()))
        if not exists:
            raise ValueError("当前物理库中没有此表或字段")


@contextmanager
def _write_lock():
    path = app_config.ROOT_DIR / "data" / "dim-edits.jsonl"
    with path.open("a", encoding="utf-8") as journal:
        fcntl.flock(journal, fcntl.LOCK_EX)
        try:
            yield journal
        finally:
            fcntl.flock(journal, fcntl.LOCK_UN)


def _match(fields, row):
    filters, params = [], []
    for field in fields:
        value = row[field]
        if value is None:
            filters.append(field + " IS NULL")
        else:
            filters.append(f"HEX({field})=HEX(?)")
            params.append(value)
    return " AND ".join(filters), params


def _change(kind, before, after):
    table, fields = TABLES[kind]
    dest = SCHEMA + "." + table
    if before is None:
        sql = f"INSERT INTO {dest} (" + ",".join(fields) + ") VALUES (" + ",".join("?" for _ in fields) + ")"
        params = [after[k] for k in fields]
    else:
        where, params = _match(fields, before)
        if after is None:
            sql = f"DELETE FROM {dest} WHERE {where}"
        else:
            changed = [k for k in fields if before[k] != after[k]]
            sql = f"UPDATE {dest} SET " + ",".join(k + "=?" for k in changed) + " WHERE " + where
            params = [after[k] for k in changed] + params
    conn = db.connect()
    try:
        cur = conn.cursor()
        try:
            db.execute(cur, sql, params)
            if cur.rowcount == 0:
                raise RecordConflict("原记录已变化，请重新读取")
            jdbc = getattr(conn, "jconn", None)
            if jdbc is None or not jdbc.getAutoCommit():
                conn.commit()
        finally:
            cur.close()
    finally:
        conn.close()
        invalidate()


def _finish_move(path):
    # GBase 8a 的分布列不能 UPDATE。先验证新行，再按原行全字段精确移除。
    move = json.loads(path.read_text(encoding="utf-8"))
    kind, before, after = move["kind"], move["before"], move["after"]
    rows = snapshot(refresh=True)["records"][kind]
    if before in rows and after in rows:
        if rows.count(before) != 1 or rows.count(after) != 1:
            raise RecordConflict("分布列调整遇到重复记录，请核对原行和新行")
        _change(kind, before, None)
    path.unlink()
    return move


def save_record(kind, before, after):
    if kind not in TABLES:
        raise KeyError("未知 DIM 码表")
    table, fields = TABLES[kind]
    if before is None and after is None:
        raise ValueError("缺少记录")
    for row in (before, after):
        if row is not None and (not isinstance(row,dict) or set(row)!=set(fields)
                                or any(v is not None and not isinstance(v,str) for v in row.values())):
            raise ValueError("记录字段不完整或格式有误")
    with _write_lock() as journal, _lock:
        pending = app_config.ROOT_DIR / "data" / "dim-move.pending"
        if pending.exists():
            previous = _finish_move(pending)
            if previous == {"kind": kind, "before": before, "after": after}:
                rows = snapshot(refresh=True)["records"][kind]
                if rows.count(after) == 1 and before not in rows:
                    return {"changed": True}
        idx = snapshot(refresh=True)
        rows = idx["records"][kind]
        if before is not None and rows.count(before)!=1:
            raise RecordConflict("原记录已变化或存在完全相同的重复记录，请重新读取")
        if before == after:
            return {"changed":False}
        if after is not None:
            _validate(kind, after, idx)
            if any(r != before and (r == after or (before is None or _key(kind,before)!=_key(kind,after))
                                     and _key(kind,r)==_key(kind,after)) for r in rows):
                raise RecordConflict("目标码或字段绑定已存在，请编辑现有记录")
        if kind == "dwd" and before and (after is None or _key(kind,before) != _key(kind,after)):
            if idx["field_values"].get(_key(kind,before)):
                raise ValueError("该字段有枚举释义，请先调整这些记录")
        if kind=="standard" and before and (after is None or _key(kind,before)!=_key(kind,after)):
            no, code = _key(kind,before)
            if sum(_key(kind,r)==(no,code) for r in rows)==1:
                if any(r["ref_standard"]==no and r["ref_code"]==code for r in idx["records"]["values"] + idx["records"]["ods_values"]):
                    raise ValueError("此标准码已被 DWD/ODS 字段枚举引用")
                if any(r["standard_no"]==no and r["dwd_code"]==code for r in idx["records"]["ods"]):
                    raise ValueError("此标准码已被 ODS 转码引用，请先调整引用")
                if len(idx["standard"].get(no,{}))==1 and (any(no in v for v in idx["dwd"].values()) or
                    any(r["standard_no"]==no for r in idx["records"]["dws"])):
                    raise ValueError("字段仍绑定此标准，不能移走其最后一个码值")
        journal.write(json.dumps({"time": datetime.now().isoformat(timespec="seconds"), "table": SCHEMA+"."+table,
                                  "before": before, "after": after}, ensure_ascii=False) + "\n")
        journal.flush()
        os.fsync(journal.fileno())
        shard_key = {"ods": "standard_no", "dwd": "dwd_table", "values": "dwd_table", "ods_values": "ods_table"}.get(kind)
        if before and after and shard_key and before[shard_key] != after[shard_key]:
            draft = pending.with_suffix(".new")
            with draft.open("w", encoding="utf-8") as f:
                json.dump({"kind": kind, "before": before, "after": after}, f, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(draft, pending)
            _change(kind, None, after)
            _finish_move(pending)
        else:
            _change(kind, before, after)
        saved=snapshot(refresh=True)["records"][kind]
        if (after is not None and saved.count(after)!=1) or (before and before in saved):
            raise RecordConflict("写入后状态已变化，请重新读取当前记录")
        return {"changed":True}
