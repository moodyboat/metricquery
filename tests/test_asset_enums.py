from unittest.mock import patch

import pytest

from metricquery import asset_enums, dim_codes, governance


def field(**kwargs):
    return {"name": "STATUS", "type": "varchar(4)", "cn": "状态", "db_comment": "",
            "enum_info": {"source": "字段值域标准", "sets": ["DM1234"], "ods": False}, **kwargs}


def test_distribution_uses_all_rows_and_retains_unobserved_and_unknown():
    with patch.object(dim_codes, "snapshot", return_value={"standard":{"DM1234":{"01":{"启用"},"02":{"停用"}}}}), patch.object(
        asset_enums.db, "fetch_all", return_value=[(None, 1), ("", 1), ("01", 6), ("X", 2)]) as fetch:
        data = asset_enums.distribution("dwd", "t", field(), True)
    items = {r["code"]: r for r in data["items"]}
    assert data["total"] == 10
    assert sum(r["pct"] for r in items.values()) == 100
    assert items["01"]["labels"] == ["启用"] and items["01"]["pct"] == 60
    assert items["02"]["count"] == 0 and items["X"]["labels"] == []
    assert items[None]["count"] == items[""]["count"] == 1
    assert "GROUP BY" in fetch.call_args.args[0] and "LIMIT" not in fetch.call_args.args[0]


def test_source_codes_stay_in_source_namespace():
    c = field(enum_info={"sets": ["DM1234"], "source": "ODS 源码映射", "ods": True})
    mapping={"ods_code":"01","ods_comment":"人民币","dwd_code":"CNY","dwd_comment":"人民币","standard_no":"DM1234"}
    index={"ods":{("ODS_A","STATUS"):[mapping]},"standard":{"DM1234":{"CNY":{"人民币"}}}}
    with patch.object(dim_codes,"snapshot",return_value=index), patch.object(asset_enums.db,"fetch_all",return_value=[("01",2)]):
        data=asset_enums.distribution("ods","ods_a",c,True)
    assert data["items"] == [{"code":"01","labels":["人民币"],"count":2,"pct":100,
                              "targets":[("DM1234","CNY","人民币","人民币")]}]


def test_field_notes_and_absent_physical_data():
    assert asset_enums.inline_labels("账户属性0：非归集1：归集") == {"0": "非归集", "1": "归集"}
    assert asset_enums.inline_labels("范围(1=主行/0=展开行)") == {"1": "主行", "0": "展开行"}
    assert asset_enums.inline_labels("状态（0 停用 1使用）") == {"0": "停用", "1": "使用"}
    with patch.object(asset_enums.gov_store, "query_all", return_value=[{"code": "00", "label": "有效", "origin": "seed"}]), patch.object(asset_enums.db, "fetch_all") as db:
        data = asset_enums.distribution("jg_dm", "demo", field(), False)
    assert data["total"] is None and data["items"][0]["count"] is None
    db.assert_not_called()


def test_unknown_field_and_sensitive_fields_are_not_profiled():
    with patch.object(governance, "catalog_table_detail", return_value={"table": {}, "columns": []}):
        with pytest.raises(ValueError):
            governance.catalog_field_distribution("ods", "a", "password")
        with pytest.raises(ValueError):
            governance.catalog_field_distribution("ods", "a", "nonexistent")


def test_refresh_reads_new_field_even_with_warm_cache():
    old = [(1, "ID", "int", "NO", "主键")]
    current = old + [(2, "STATUS", "varchar(2)", "YES", "状态（1=启用/0=停用）")]
    governance.clear_caches()
    try:
        with patch.object(governance.db, "fetch_all", side_effect=[old, current]) as fetch:
            assert len(governance.get_live_columns("dwd", "t")[0]) == 1
            assert len(governance.get_live_columns("dwd", "t")[0]) == 1
            cols, ok = governance.get_live_columns("dwd", "t", refresh=True)
            assert ok and cols[1]["cn"] == current[1][-1]
            assert governance.get_live_columns("dwd", "t")[0] == cols
            assert fetch.call_count == 2
    finally:
        governance.clear_caches()


def test_same_name_in_another_dwd_table_is_only_a_hint():
    col = field(code_set="DM0002")
    idx = {"by_name": {"STATUS": {"DM0001"}}, "ods": {}, "dwd": {}}
    with patch.object(dim_codes, "snapshot", return_value=idx):
        asset_enums.describe_fields("dwd", "dwd_new", [col], True)
    info = col["enum_info"]
    assert info["suggested_sets"] == ["DM0001"]
    assert info["registered"] is False and info["sets"] == []


def test_composite_dwd_binding_does_not_assign_meanings_from_either_standard():
    col = field()
    index = {"by_name": {}, "ods": {}, "dwd": {("DEMO","STATUS"): {"DM0001","DM0002"}},
             "standard": {"DM0001":{"1":{"男"}}, "DM0002":{"1":{"人民币"}}}}
    with patch.object(dim_codes, "snapshot", return_value=index), patch.object(asset_enums.db, "fetch_all", return_value=[("1", 10)]):
        asset_enums.describe_fields("dwd", "demo", [col], True)
        result = asset_enums.distribution("dwd","demo",col,True)
    assert "待核对" in result["source"] and result["items"][0]["labels"] == []


def test_interrupted_distribution_key_change_finishes_only_after_copy_is_present(tmp_path, monkeypatch):
    import json
    old, new = {"standard_no": "DM0001"}, {"standard_no": "DM0002"}
    move = {"kind": "ods", "before": old, "after": new}
    path = tmp_path / "pending"
    rows = [old]
    monkeypatch.setattr(dim_codes, "snapshot", lambda refresh=False: {"records":{"ods":rows}})
    monkeypatch.setattr(dim_codes, "_change", lambda kind, before, after: rows.remove(before))
    for copied in (False, True):
        path.write_text(json.dumps(move))
        if copied:
            rows.append(new)
        dim_codes._finish_move(path)
        assert rows == ([new] if copied else [old])
        assert not path.exists()

def test_unbound_dim_field_is_visible_with_its_own_source_value():
    c = field(name="RAW", cn="原值")
    row = dict(field_code="AC03", field_label="财票", ref_standard="DM0197",ref_code="N02",evidence="源表与生产脚本")
    idx = {"ods":{}, "dwd":{("DEMO","RAW"):set()}, "by_name":{}, "field_values":{("DEMO","RAW"):[row]},
           "standard":{"DM0197":{"N02":{"财务公司承兑汇票"}}}}
    with patch.object(dim_codes,"snapshot",return_value=idx), patch.object(asset_enums.db,"fetch_all",return_value=[("AC03",3),(None,1)]):
        asset_enums.describe_fields("dwd","demo",[c],True)
        result = asset_enums.distribution("dwd","demo",c,True)
    assert result["registered"] and result["sets"] == []
    item = result["items"][0]
    assert item["labels"] == ["财票"] and item["pct"] == 75 and item["evidence"] == ["源表与生产脚本"]
    assert item["targets"] == [("DM0197","N02","","财务公司承兑汇票")]


def test_ambiguous_source_note_is_not_assigned_arbitrarily():
    assert asset_enums.inline_labels("方式（1:综合 / 1:专项）") == {}
    assert asset_enums.inline_labels("类型 1 – 非车险 2 – 车险") == {"1":"非车险","2":"车险"}
