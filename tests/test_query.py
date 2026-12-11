# -*- coding: utf-8 -*-
"""query.py 纯函数单测:白名单、参数化、路径分发、dim 解析与应用层聚合。"""
from decimal import Decimal

import pytest

from metricquery import query


def _params(**kw):
    base = dict(metric_codes=("FC-CRD-01-0004-B",))
    base.update(kw)
    return query.QueryParams(**base)


class TestNormCodes:
    def test_csv_string_split_dedupe(self):
        assert query.norm_codes("A, B,,A,C") == ("A", "B", "C")

    def test_iterable_and_cap(self):
        codes = tuple(f"M{i}" for i in range(20))
        assert query.norm_codes(codes) == codes[:query.MAX_METRICS]

    def test_empty(self):
        assert query.norm_codes(None) == ()
        assert query.norm_codes(",,,") == ()


class TestSanitized:
    def test_bad_group_falls_back_to_detail(self):
        p = _params(group="evil; DROP TABLE x").sanitized()
        assert p.group == ""

    def test_bad_agg_falls_back_to_sum(self):
        p = _params(agg="DELETE").sanitized()
        assert p.agg == "SUM"

    def test_limit_clamped(self):
        assert _params(limit=10_000_000).sanitized().limit == query.MAX_LIMIT
        assert _params(limit=0).sanitized().limit == 1
        assert _params(limit="abc").sanitized().limit == query.DEFAULT_LIMIT

    def test_empty_filters_dropped(self):
        p = _params(filters={"curr_cd": "", "cust_id": "001"}).sanitized()
        assert p.filters == {"cust_id": "001"}

    def test_no_codes_rejected(self):
        with pytest.raises(ValueError):
            _params(metric_codes=("",)).sanitized()


class TestPathDispatch:
    def test_data_dt_no_filters_is_fast_sql(self):
        assert query.use_python_path(_params(group="data_dt")) is False

    def test_data_dt_with_filters_needs_python(self):
        p = _params(group="data_dt", filters={"curr_cd": "CNY"})
        assert query.use_python_path(p) is True

    def test_dim_group_needs_python(self):
        assert query.use_python_path(_params(group="curr_cd")) is True


class TestBuildSql:
    def test_detail_parametrized(self):
        sql, params = query.build_sql(_params(group="", agg="SUM"))
        assert "SELECT `data_dt`, `metric_name`, `dim`, `val`" in sql
        assert "FROM dws.dws_metric_val WHERE" in sql
        assert "metric_code IN (?)" in sql
        assert params == ["FC-CRD-01-0004-B"]

    def test_fast_group_shape(self):
        sql, params = query.build_sql(_params(group="data_dt", agg="MAX"))
        assert "GROUP BY data_dt, metric_code" in sql
        assert "MAX(val)" in sql
        assert f"LIMIT {query.GROUP_ROW_LIMIT}" in sql

    def test_dates_bound(self):
        sql, params = query.build_sql(_params(
            start_dt="2024-01-01", end_dt="2024-12-31"))
        assert "data_dt >= ?" in sql and "data_dt <= ?" in sql
        assert params == ["FC-CRD-01-0004-B", "2024-01-01", "2024-12-31"]

    def test_multi_metric_in_placeholders(self):
        sql, params = query.build_sql(_params(
            metric_codes=("A", "B", "C"), group="data_dt"))
        assert "metric_code IN (?, ?, ?)" in sql
        assert params == ["A", "B", "C"]

    def test_stream_sql_slim_and_full_variants(self):
        sql, _ = query.stream_sql(_params(group="curr_cd"))
        assert sql.startswith("SELECT metric_code, dim, val FROM")
        sql, _ = query.stream_sql(
            _params(group=""),
            cols="data_dt, metric_code, metric_name, dim, val")
        assert "SELECT data_dt, metric_code, metric_name, dim, val" in sql
        assert "GROUP BY" not in sql and "LIMIT" not in sql

    def test_no_subquery_in_select_list(self):
        """GBase 8a 红线:SELECT 列表不允许标量子查询"""
        for group in ("", "data_dt"):
            for fn in (query.build_sql, query.stream_sql):
                sql, _ = fn(_params(group=group))
                assert "(SELECT" not in sql.upper()
                assert sql.upper().count("SELECT") == 1


class TestParseDim:
    def test_none_and_empty(self):
        assert query.parse_dim(None) == {}
        assert query.parse_dim("") == {}

    def test_invalid_json(self):
        assert query.parse_dim("{bad") == {}

    def test_non_dict_json(self):
        assert query.parse_dim("[1,2]") == {}
        assert query.parse_dim('"str"') == {}

    def test_normal_lowercases_keys(self):
        assert query.parse_dim('{"CUST_ID":"x1","CURR_CD":"CNY"}') == {
            "cust_id": "x1", "curr_cd": "CNY"}

    def test_none_values_dropped(self):
        assert query.parse_dim('{"CUST_ID":null,"CURR_CD":"CNY"}') == {
            "curr_cd": "CNY"}

    def test_empty_string_values_dropped(self):
        assert query.parse_dim('{"PRICE_STRUCT":"","CURR_CD":"CNY"}') == {
            "curr_cd": "CNY"}


class TestMatchFilters:
    def test_eq_pass_and_fail(self):
        d = {"curr_cd": "CNY", "five_lvl": "2"}
        assert query._match_filters(d, {"curr_cd": "CNY"}) is True
        assert query._match_filters(d, {"curr_cd": "USD"}) is False

    def test_like_substring(self):
        d = {"cust_id": "0010900009"}
        assert query._match_filters(d, {"cust_id": "09000"}) is True
        assert query._match_filters(d, {"cust_id": "999"}) is False

    def test_like_none_value(self):
        assert query._match_filters({}, {"cust_id": "x"}) is False


def _row(dt, code, dim, val, name="n"):
    return (code, dim, val)          # 3 列精简流:code, dim, val


class TestAggregateRows:
    CODES = ("A", "B")

    def _rows(self):
        return [
            _row("2026-01-01", "A", '{"curr_cd":"CNY","dpst_type":"1"}', "10.5"),
            _row("2026-01-01", "A", '{"curr_cd":"USD","dpst_type":"1"}', "3.5"),
            _row("2026-01-02", "A", '{"curr_cd":"CNY"}', "11"),
            _row("2026-01-01", "B", '{"curr_cd":"CNY"}', "7"),
        ]

    def test_group_sum_with_none_fill(self):
        keys, series, counts, tr = query.aggregate_rows(self._rows(), self.CODES, ("curr_cd",), {}, "SUM")
        assert keys == ["CNY", "USD"]
        assert series == {"A": [Decimal("21.5"), Decimal("3.5")],
                          "B": [Decimal("7"), None]}
        assert counts == {"A": [2, 1], "B": [1, None]}
        assert tr is False

    def test_group_avg_and_count(self):
        keys, series, counts, _ = query.aggregate_rows(self._rows(), self.CODES, ("curr_cd",), {}, "AVG")
        assert series["A"][0] == Decimal("10.75")   # (10.5+11)/2
        _, s_cnt, _, _ = query.aggregate_rows(self._rows(), self.CODES, ("curr_cd",), {}, "COUNT")
        assert s_cnt == {"A": [2, 1], "B": [1, None]}

    def test_missing_dim_key_groups_to_none_first(self):
        keys, series, _, _ = query.aggregate_rows(
            self._rows(), ("A",), ("guart_mode",), {}, "SUM")
        assert keys == [None]
        assert series == {"A": [Decimal("25")]}

    def test_filters_applied(self):
        keys, series, counts, _ = query.aggregate_rows(
            self._rows(), self.CODES, ("curr_cd",),
            {"curr_cd": "USD"}, "SUM")
        assert keys == ["USD"]
        assert series == {"A": [Decimal("3.5")], "B": [None]}

    def test_like_filter(self):
        rows = [_row("d", "A", '{"cust_id":"0010900009"}', "5")]
        keys, series, _, _ = query.aggregate_rows(
            rows, ("A",), ("cust_id",), {"cust_id": "0900"}, "SUM")
        assert series == {"A": [Decimal("5")]}
        keys, series, _, _ = query.aggregate_rows(
            rows, ("A",), ("cust_id",), {"cust_id": "zzz"}, "SUM")
        assert series == {"A": []} and keys == []

    def test_unknown_code_ignored(self):
        rows = [_row("d", "X", '{"curr_cd":"CNY"}', "1")]
        keys, series, _, _ = query.aggregate_rows(rows, ("A",), ("curr_cd",), {}, "SUM")
        assert keys == [] and series == {"A": []}

    def test_cap_truncation(self):
        rows = [_row("d", "A", '{"curr_cd":"CNY"}', str(i)) for i in range(10)]
        _, _, _, tr = query.aggregate_rows(
            rows, ("A",), ("curr_cd",), {}, "SUM", cap=5)
        assert tr is True


class TestPivotGrouped:
    def test_aligns_missing_with_none(self):
        rows = [
            ("2024-01-01", "A", "10.5", 2),
            ("2024-01-01", "B", "3.2", 1),
            ("2024-01-02", "A", "11.0", 1),
        ]
        keys, series, counts = query.pivot_grouped(rows, ("A", "B"))
        assert keys == ["2024-01-01", "2024-01-02"]
        assert series == {"A": ["10.5", "11.0"], "B": ["3.2", None]}
        assert counts == {"A": [2, 1], "B": [1, None]}

    def test_empty_rows(self):
        keys, series, counts = query.pivot_grouped([], ("A",))
        assert keys == [] and series == {"A": []} and counts == {"A": []}


class TestDisplaySql:
    def test_placeholders_filled(self):
        out = query.display_sql("a = ? AND b = ?", ["x'1", 2])
        assert out == "a = 'x''1' AND b = '2'"

    def test_in_list_filled_in_order(self):
        out = query.display_sql("IN (?, ?)", ["A", "B C"])
        assert out == "IN ('A', 'B C')"


def test_escape_like_specials():
    assert query.escape_like("100%_\\") == "100\\%\\_\\\\"


class TestCubeGroup:
    def _caches(self):
        A = {"counts": {"curr_cd": 3}, "values": {}, "cube": {"curr_cd": {
            "CNY": {"2026-01-01": [Decimal("10"), 2, 2, Decimal("4"), Decimal("6")],
                    "2026-01-02": [Decimal("5"), 1, 1, Decimal("5"), Decimal("5")]},
            "USD": {"2026-01-01": [Decimal("3"), 1, 1, Decimal("3"), Decimal("3")]}}}}
        B = {"counts": {"curr_cd": 1}, "values": {}, "cube": {"curr_cd": {
            "CNY": {"2026-01-02": [Decimal("7"), 1, 1, Decimal("7"), Decimal("7")]}}}}
        return A, B

    def test_sum_range_merge(self):
        A, B = self._caches()
        keys, series, counts = query.cube_group(
            [A, B], ("A", "B"), "curr_cd", None, None, "SUM")
        assert keys == ["CNY", "USD"]
        assert series == {"A": [Decimal("15"), Decimal("3")],
                          "B": [Decimal("7"), None]}
        assert counts == {"A": [3, 1], "B": [1, None]}

    def test_date_range_filter(self):
        """范围过滤后,范围内无任何数据的键被剪枝(陈旧取值不再出现)"""
        A, B = self._caches()
        keys, series, _ = query.cube_group(
            [A, B], ("A", "B"), "curr_cd", "2026-01-02", None, "SUM")
        assert keys == ["CNY"]                 # USD 在该日期无行 → 不再列出
        assert series == {"A": [Decimal("5")], "B": [Decimal("7")]}

    def test_agg_variants(self):
        A, _ = self._caches()
        _, s_avg, _ = query.cube_group([A], ("A",), "curr_cd", None, None, "AVG")
        assert s_avg["A"][0] == Decimal("5")
        _, s_max, _ = query.cube_group([A], ("A",), "curr_cd", None, None, "MAX")
        assert s_max["A"][0] == Decimal("6")
        _, s_cnt, _ = query.cube_group([A], ("A",), "curr_cd", None, None, "COUNT")
        assert s_cnt["A"] == [3, 1]

    def test_missing_dim_means_all_none(self):
        """指标无该维度键 → 空贡献(全列 None),不再回退流式"""
        A, _ = self._caches()
        B = {"counts": {"dpst_type": 1}, "values": {}, "cube": {}}
        keys, series, counts = query.cube_group(
            [A, B], ("A", "B"), "curr_cd", None, None, "SUM")
        assert keys == ["CNY", "USD"]
        assert series["B"] == [None, None]

    def test_wide_key_returns_none(self):
        """键存在但立方被高基数裁掉 → None(走流式)"""
        A, _ = self._caches()
        wide = {"counts": {"cust_id": 99999}, "values": {}, "cube": {}}
        assert query.cube_group(
            [A, wide], ("A", "W"), "cust_id", None, None, "SUM") is None
        assert query.cube_group(
            [None], ("A",), "curr_cd", None, None, "SUM") is None


class TestGranularity:
    def test_bucket_key(self):
        assert query.bucket_key("2026-07-18", "d") == "2026-07-18"
        assert query.bucket_key("2026-07-18", "m") == "2026-07"
        assert query.bucket_key("2026-07-18", "q") == "2026-Q3"
        assert query.bucket_key("2026-01-02", "q") == "2026-Q1"
        assert query.bucket_key("2026-12-31", "y") == "2026"

    def test_sanitized_gran_whitelist(self):
        p = query.QueryParams("M1", group="data_dt", gran="m").sanitized()
        assert p.gran == "m"
        p2 = query.QueryParams("M1", group="data_dt", gran="x").sanitized()
        assert p2.gran == "d"

    def test_bucket_series_passthrough_day(self):
        keys = ["2026-01-01"]; s = {"M": [Decimal("1")]}; c = {"M": [5]}
        assert query.bucket_series(keys, s, c, "SUM", "d") == (keys, s, c)

    def test_bucket_series_sum_and_counts(self):
        keys = ["2026-01-31", "2026-02-01", "2026-02-28"]
        s = {"M": [Decimal("1"), Decimal("2"), Decimal("3")]}
        c = {"M": [10, 20, 30]}
        bk, bs, bc = query.bucket_series(keys, s, c, "SUM", "m")
        assert bk == ["2026-01", "2026-02"]
        assert bs["M"] == [Decimal("1"), Decimal("5")]
        assert bc["M"] == [10, 50]

    def test_bucket_series_avg_weighted(self):
        keys = ["2026-02-01", "2026-02-28"]
        s = {"M": [Decimal("2"), Decimal("6")]}      # 日均值
        c = {"M": [10, 30]}                          # 日行数 → 加权
        _, bs, _ = query.bucket_series(keys, s, c, "AVG", "m")
        assert bs["M"][0] == (Decimal("2") * 10 + Decimal("6") * 30) / 40

    def test_bucket_series_min_max(self):
        keys = ["2026-02-01", "2026-02-28"]
        s = {"M": [Decimal("9"), Decimal("4")]}
        c = {"M": [1, 1]}
        _, bs, _ = query.bucket_series(keys, s, c, "MIN", "m")
        assert bs["M"][0] == Decimal("4")
        _, bs, _ = query.bucket_series(keys, s, c, "MAX", "m")
        assert bs["M"][0] == Decimal("9")


class TestCubeDtFilter:
    def _cache(self):
        return {"counts": {"curr_cd": 3, "dpst_type": 2}, "values": {},
                "cube": {"curr_cd": {
                    "CNY": {"2026-01-01": [Decimal("10"), 2, 2, Decimal("4"), Decimal("6")],
                            "2026-01-02": [Decimal("5"), 1, 1, Decimal("5"), Decimal("5")]}}},
                "cube2": {("curr_cd", "dpst_type"): {
                    ("CNY", "01"): {"2026-01-02": [Decimal("5"), 1, 1, Decimal("5"), Decimal("5")]}}}}

    def test_single_filter_trend(self):
        keys, series, counts = query.cube_dt_filter(
            [self._cache()], ("M",), {"curr_cd": "CNY"}, None, None, "SUM")
        assert keys == ["2026-01-01", "2026-01-02"]
        assert series["M"] == [Decimal("10"), Decimal("5")]
        assert counts["M"] == [2, 1]

    def test_single_filter_date_range(self):
        keys, series, _ = query.cube_dt_filter(
            [self._cache()], ("M",), {"curr_cd": "CNY"}, "2026-01-02", "2026-01-02", "SUM")
        assert keys == ["2026-01-02"]
        assert series["M"] == [Decimal("5")]

    def test_two_filters_pair(self):
        keys, series, _ = query.cube_dt_filter(
            [self._cache()], ("M",), {"curr_cd": "CNY", "dpst_type": "01"},
            None, None, "SUM")
        assert keys == ["2026-01-02"]
        assert series["M"] == [Decimal("5")]

    def test_two_filters_missing_pair_falls_back(self):
        """共生对未建 → None(走流式)"""
        c = self._cache(); c["cube2"] = {}
        assert query.cube_dt_filter(
            [c], ("M",), {"curr_cd": "CNY", "dpst_type": "01"}, None, None, "SUM") is None

    def test_metric_lacking_filter_key_contributes_none(self):
        B = {"counts": {"dpst_type": 1}, "values": {}, "cube": {}, "cube2": {}}
        keys, series, _ = query.cube_dt_filter(
            [self._cache(), B], ("A", "B"), {"curr_cd": "CNY"}, None, None, "SUM")
        assert keys == ["2026-01-01", "2026-01-02"]
        assert series["A"] == [Decimal("10"), Decimal("5")]
        assert series["B"] == [None, None]

    def test_high_card_key_falls_back(self):
        c = self._cache(); c["counts"]["cust_id"] = 9
        assert query.cube_dt_filter(
            [c], ("M",), {"cust_id": "X"}, None, None, "SUM") is None


class TestPruneEmptyKeys:
    def test_prune_drops_all_none(self):
        keys = ["a", "b", "c"]
        series = {"M1": [1, None, 2], "M2": [None, None, 4]}
        counts = {"M1": [1, 0, 2], "M2": [0, 0, 4]}
        k2, s2, c2 = query._prune_empty_keys(keys, series, counts)
        assert k2 == ["a", "c"]
        assert s2 == {"M1": [1, 2], "M2": [None, 4]}
        assert c2 == {"M1": [1, 2], "M2": [0, 4]}

    def test_prune_noop_when_all_have_data(self):
        keys = ["a"]; series = {"M": [1]}; counts = {"M": [1]}
        assert query._prune_empty_keys(keys, series, counts) == (keys, series, counts)
