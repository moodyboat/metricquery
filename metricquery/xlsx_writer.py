# -*- coding: utf-8 -*-
"""零外部依赖的纯标准库多 Sheet Excel (.xlsx) 生成器。

用于资产目录批量导出（表清单 / 表结构）及其他在线 Excel 导出，
确保在离线生产环境无需安装 openpyxl / xlsxwriter 即可生成规范可筛选的 .xlsx 文件。
"""
from __future__ import annotations

import io
import re
import zipfile
from typing import Any, Sequence
from xml.sax.saxutils import escape as xml_escape

_CTRL_XML_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_BAD_SHEET_CHARS_RE = re.compile(r"[:\\/?*\[\]]")


def _clean_text(val: Any) -> str:
    return _CTRL_XML_RE.sub("", "" if val is None else str(val))


def _col_letter(idx: int) -> str:
    out: list[str] = []
    n = idx + 1
    while n > 0:
        n, rem = divmod(n - 1, 26)
        out.append(chr(ord("A") + rem))
    return "".join(reversed(out))


def _safe_sheet_name(name: str, fallback: str, used: set[str]) -> str:
    cleaned = _BAD_SHEET_CHARS_RE.sub("_", _clean_text(name).strip())[:31] or fallback
    cand = cleaned
    n = 2
    while cand in used:
        suffix = f"_{n}"
        cand = cleaned[: max(1, 31 - len(suffix))] + suffix
        n += 1
    used.add(cand)
    return cand


def _build_sheet_xml(
    headers: Sequence[str],
    rows: Sequence[Sequence[Any]],
    *,
    widths: Sequence[int] | None = None,
    int_cols: set[int] | None = None,
) -> str:
    int_cols = int_cols or set()
    col_count = len(headers)
    eff_widths = [
        (widths[i] if widths and i < len(widths) else 18)
        for i in range(col_count)
    ]
    cols_xml = "".join(
        f'<col min="{i + 1}" max="{i + 1}" width="{w}" customWidth="1"/>'
        for i, w in enumerate(eff_widths)
    )

    row_parts: list[str] = []
    # Header row (style 1: dark navy background, bold white text)
    h_cells = []
    for ci, h in enumerate(headers):
        ref = f"{_col_letter(ci)}1"
        h_cells.append(f'<c r="{ref}" t="inlineStr" s="1"><is><t>{xml_escape(_clean_text(h))}</t></is></c>')
    row_parts.append(f'<row r="1" ht="24" customHeight="1">{"".join(h_cells)}</row>')

    # Data rows (style 2: text, style 3: integer, zebra variants 4 / 5)
    for r_offset, row in enumerate(rows, start=2):
        zebra = (r_offset % 2 == 1)
        cells = []
        for ci in range(col_count):
            val = row[ci] if ci < len(row) else ""
            ref = f"{_col_letter(ci)}{r_offset}"
            if ci in int_cols and val not in ("", None):
                try:
                    num = int(val)
                    st = 5 if zebra else 3
                    cells.append(f'<c r="{ref}" s="{st}"><v>{num}</v></c>')
                    continue
                except (TypeError, ValueError):
                    pass
            st = 4 if zebra else 2
            txt = xml_escape(_clean_text(val))
            cells.append(f'<c r="{ref}" t="inlineStr" s="{st}"><is><t xml:space="preserve">{txt}</t></is></c>')
        row_parts.append(f'<row r="{r_offset}" ht="20" customHeight="1">{"".join(cells)}</row>')

    last_col = _col_letter(max(0, col_count - 1))
    last_row = max(1, len(rows) + 1)
    auto_filter = f'<autoFilter ref="A1:{last_col}{last_row}"/>' if col_count > 0 else ""

    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<sheetViews><sheetView workbookViewId="0">'
        '<pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/>'
        '</sheetView></sheetViews>'
        f'<cols>{cols_xml}</cols>'
        f'<sheetData>{"".join(row_parts)}</sheetData>'
        f'{auto_filter}'
        '</worksheet>'
    )


def build_xlsx(sheets: Sequence[dict[str, Any]]) -> bytes:
    """将多个 sheet 定义打包为标准 .xlsx 字节流。

    每个 sheet dict 包含:
      - name: str (Sheet 名称)
      - headers: Sequence[str]
      - rows: Sequence[Sequence[Any]]
      - widths: Optional[Sequence[int]]
      - int_cols: Optional[set[int]] (0-based 整型列索引)
    """
    if not sheets:
        raise ValueError("至少需要一个工作表")

    used_names: set[str] = set()
    prepared: list[tuple[str, str]] = []
    for idx, sh in enumerate(sheets, start=1):
        sname = _safe_sheet_name(sh.get("name") or "", f"Sheet{idx}", used_names)
        xml = _build_sheet_xml(
            sh["headers"],
            sh["rows"],
            widths=sh.get("widths"),
            int_cols=set(sh.get("int_cols") or ()),
        )
        prepared.append((sname, xml))

    styles_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<fonts count="2">'
        '<font><sz val="10"/><color rgb="FF1E293B"/><name val="Microsoft YaHei"/></font>'
        '<font><b/><sz val="10"/><color rgb="FFFFFFFF"/><name val="Microsoft YaHei"/></font>'
        '</fonts>'
        '<fills count="4">'
        '<fill><patternFill patternType="none"/></fill>'
        '<fill><patternFill patternType="gray125"/></fill>'
        '<fill><patternFill patternType="solid"><fgColor rgb="FF1F4E78"/></patternFill></fill>'
        '<fill><patternFill patternType="solid"><fgColor rgb="FFF8FAFC"/></patternFill></fill>'
        '</fills>'
        '<borders count="2">'
        '<border><left/><right/><top/><bottom/><diagonal/></border>'
        '<border>'
        '<left style="thin"><color rgb="FFCBD5E1"/></left>'
        '<right style="thin"><color rgb="FFCBD5E1"/></right>'
        '<top style="thin"><color rgb="FFCBD5E1"/></top>'
        '<bottom style="thin"><color rgb="FFCBD5E1"/></bottom>'
        '<diagonal/></border>'
        '</borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
        '<cellXfs count="6">'
        '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
        '<xf numFmtId="49" fontId="1" fillId="2" borderId="1" xfId="0" applyFont="1" applyFill="1" applyBorder="1" applyAlignment="1"><alignment horizontal="center" vertical="center" wrapText="1"/></xf>'
        '<xf numFmtId="49" fontId="0" fillId="0" borderId="1" xfId="0" applyNumberFormat="1" applyBorder="1" applyAlignment="1"><alignment vertical="center" wrapText="1"/></xf>'
        '<xf numFmtId="3" fontId="0" fillId="0" borderId="1" xfId="0" applyNumberFormat="1" applyBorder="1" applyAlignment="1"><alignment horizontal="right" vertical="center"/></xf>'
        '<xf numFmtId="49" fontId="0" fillId="3" borderId="1" xfId="0" applyNumberFormat="1" applyFill="1" applyBorder="1" applyAlignment="1"><alignment vertical="center" wrapText="1"/></xf>'
        '<xf numFmtId="3" fontId="0" fillId="3" borderId="1" xfId="0" applyNumberFormat="1" applyFill="1" applyBorder="1" applyAlignment="1"><alignment horizontal="right" vertical="center"/></xf>'
        '</cellXfs>'
        '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
        '</styleSheet>'
    )

    sheet_overrides = "".join(
        f'<Override PartName="/xl/worksheets/sheet{i}.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        for i in range(1, len(prepared) + 1)
    )
    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        f'{sheet_overrides}'
        '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        '</Types>'
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
        '</Relationships>'
    )
    wb_sheets = "".join(
        f'<sheet name="{xml_escape(sname)}" sheetId="{i}" r:id="rId{i}"/>'
        for i, (sname, _) in enumerate(prepared, start=1)
    )
    wb_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f'<sheets>{wb_sheets}</sheets></workbook>'
    )
    style_rid = len(prepared) + 1
    wb_rels_items = "".join(
        f'<Relationship Id="rId{i}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{i}.xml"/>'
        for i in range(1, len(prepared) + 1)
    ) + (
        f'<Relationship Id="rId{style_rid}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
    )
    wb_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        f'{wb_rels_items}'
        '</Relationships>'
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("xl/workbook.xml", wb_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", wb_rels)
        zf.writestr("xl/styles.xml", styles_xml)
        for i, (_, xml) in enumerate(prepared, start=1):
            zf.writestr(f"xl/worksheets/sheet{i}.xml", xml)
    return buf.getvalue()
