# -*- coding: utf-8 -*-
"""零外部依赖的纯标准库 Word (.docx) 生成与同源 HTML 预览渲染器。

- `build_docx(blocks, title=...)`：把中间文档块模型打包为合规 OOXML (WordprocessingML) `.docx`；
  离线生产环境无需 python-docx / LibreOffice。
- `blocks_to_html(blocks, title=...)`：使用同一份块模型渲染 A4 纸张式在线预览，保证预览与 Word 内容一致。
- 文档块类型：title / subtitle / heading / paragraph / bullets / numbered / note / table / pagebreak。
"""
from __future__ import annotations

import datetime as _dt
import html
import io
import re
import zipfile
from typing import Any, Sequence
from xml.sax.saxutils import escape as xml_escape

_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_INLINE_RE = re.compile(r"(\*\*.+?\*\*|`[^`]+`)")
_FONT_BODY_EA = "宋体"
_FONT_HEAD_EA = "微软雅黑"
_FONT_ASCII = "Calibri"
_CONTENT_WIDTH_TWIPS = 11906 - 1134 * 2  # A4 宽减左右页边距 = 9638 twips


def _clean(v: Any) -> str:
    return _CTRL_RE.sub("", "" if v is None else str(v))


def _t(text: str) -> str:
    return f'<w:t xml:space="preserve">{xml_escape(_clean(text))}</w:t>'


def _rpr(*, bold: bool = False, italic: bool = False, color: str = "", size_half: int = 0,
         mono: bool = False, east_asia: str = "") -> str:
    parts = []
    if mono:
        parts.append(f'<w:rFonts w:ascii="Consolas" w:hAnsi="Consolas" w:eastAsia="{_FONT_BODY_EA}"/>')
    elif east_asia:
        parts.append(f'<w:rFonts w:ascii="{_FONT_ASCII}" w:hAnsi="{_FONT_ASCII}" w:eastAsia="{east_asia}"/>')
    if bold:
        parts.append("<w:b/>")
    if italic:
        parts.append("<w:i/>")
    if color:
        parts.append(f'<w:color w:val="{color}"/>')
    if size_half:
        parts.append(f'<w:sz w:val="{size_half}"/><w:szCs w:val="{size_half}"/>')
    return f"<w:rPr>{''.join(parts)}</w:rPr>" if parts else ""


def _run(text: str, *, rpr: str = "") -> str:
    raw = _clean(text)
    if not raw:
        return f"<w:r>{rpr}{_t('')}</w:r>"
    pieces = raw.split("\n")
    inner = []
    for i, piece in enumerate(pieces):
        if i:
            inner.append("<w:br/>")
        if piece:
            inner.append(_t(piece))
    return f"<w:r>{rpr}{''.join(inner)}</w:r>"


def _inline_runs(text: str, *, base_rpr: str = "") -> str:
    """支持 **加粗** 与 `代码` 的轻量行内格式。"""
    out = []
    for seg in _INLINE_RE.split(_clean(text)):
        if not seg:
            continue
        if seg.startswith("**") and seg.endswith("**") and len(seg) > 4:
            out.append(_run(seg[2:-2], rpr=base_rpr.replace("<w:rPr>", "<w:rPr><w:b/>", 1) if base_rpr else "<w:rPr><w:b/></w:rPr>"))
        elif seg.startswith("`") and seg.endswith("`") and len(seg) > 2:
            code_rpr = '<w:rPr><w:rFonts w:ascii="Consolas" w:hAnsi="Consolas" w:eastAsia="宋体"/><w:color w:val="1F4E78"/></w:rPr>'
            out.append(_run(seg[1:-1], rpr=code_rpr))
        else:
            out.append(_run(seg, rpr=base_rpr))
    return "".join(out) or _run("", rpr=base_rpr)


def _p(runs_xml: str, *, style: str = "", jc: str = "", spacing_before: int = -1,
       spacing_after: int = -1, indent_left: int = -1, keep_next: bool = False, shading: str = "") -> str:
    ppr = []
    if style:
        ppr.append(f'<w:pStyle w:val="{style}"/>')
    if keep_next:
        ppr.append("<w:keepNext/>")
    sp_attrs = []
    if spacing_before >= 0:
        sp_attrs.append(f'w:before="{spacing_before}"')
    if spacing_after >= 0:
        sp_attrs.append(f'w:after="{spacing_after}"')
    if sp_attrs:
        ppr.append(f'<w:spacing {" ".join(sp_attrs)}/>')
    if indent_left >= 0:
        ppr.append(f'<w:ind w:left="{indent_left}" w:hanging="200"/>')
    if shading:
        ppr.append(f'<w:shd w:val="clear" w:color="auto" w:fill="{shading}"/>')
    if jc:
        ppr.append(f'<w:jc w:val="{jc}"/>')
    ppr_xml = f"<w:pPr>{''.join(ppr)}</w:pPr>" if ppr else ""
    return f"<w:p>{ppr_xml}{runs_xml}</w:p>"


def _cell(text: Any, width: int, *, header: bool = False, shade: str = "", align_right: bool = False) -> str:
    fill = "1F4E78" if header else shade
    tcpr = [f'<w:tcW w:w="{width}" w:type="dxa"/>']
    if fill:
        tcpr.append(f'<w:shd w:val="clear" w:color="auto" w:fill="{fill}"/>')
    tcpr.append('<w:tcMar><w:top w:w="55" w:type="dxa"/><w:left w:w="80" w:type="dxa"/>'
                '<w:bottom w:w="55" w:type="dxa"/><w:right w:w="80" w:type="dxa"/></w:tcMar>')
    tcpr.append('<w:vAlign w:val="center"/>')
    style = "TableHeader" if header else "TableText"
    rpr = '<w:rPr><w:b/><w:color w:val="FFFFFF"/></w:rPr>' if header else ""
    jc = "right" if align_right and not header else "left"
    para = _p(_inline_runs("" if text is None else str(text), base_rpr=rpr), style=style, jc=jc, spacing_after=0)
    return f"<w:tc><w:tcPr>{''.join(tcpr)}</w:tcPr>{para}</w:tc>"


def _auto_widths(headers: Sequence[Any], count: int, widths: Sequence[float] | None = None) -> list[int]:
    if widths and len(widths) >= count:
        total = sum(float(w) for w in widths[:count]) or 1.0
        out = [int(_CONTENT_WIDTH_TWIPS * float(w) / total) for w in widths[:count]]
        out[-1] += _CONTENT_WIDTH_TWIPS - sum(out)
        return out
    w = _CONTENT_WIDTH_TWIPS // max(1, count)
    out = [w] * count
    out[-1] += _CONTENT_WIDTH_TWIPS - sum(out)
    return out


def _table(block: dict[str, Any]) -> str:
    headers = [str(h) for h in (block.get("headers") or [])]
    rows = [list(r) for r in (block.get("rows") or [])]
    ncols = max([len(headers)] + [len(r) for r in rows] + [1])
    widths = _auto_widths(headers, ncols, block.get("widths"))
    right_cols = set(block.get("right_cols") or [])
    borders = (
        '<w:tblBorders>'
        '<w:top w:val="single" w:sz="6" w:space="0" w:color="C9D3E0"/>'
        '<w:left w:val="single" w:sz="6" w:space="0" w:color="C9D3E0"/>'
        '<w:bottom w:val="single" w:sz="6" w:space="0" w:color="C9D3E0"/>'
        '<w:right w:val="single" w:sz="6" w:space="0" w:color="C9D3E0"/>'
        '<w:insideH w:val="single" w:sz="4" w:space="0" w:color="DCE3EE"/>'
        '<w:insideV w:val="single" w:sz="4" w:space="0" w:color="DCE3EE"/>'
        '</w:tblBorders>'
    )
    tblpr = (
        '<w:tblPr>'
        f'<w:tblW w:w="{_CONTENT_WIDTH_TWIPS}" w:type="dxa"/>'
        f'{borders}'
        '<w:tblLayout w:type="fixed"/>'
        '<w:tblCellMar><w:top w:w="40" w:type="dxa"/><w:left w:w="80" w:type="dxa"/>'
        '<w:bottom w:w="40" w:type="dxa"/><w:right w:w="80" w:type="dxa"/></w:tblCellMar>'
        '</w:tblPr>'
    )
    grid = "<w:tblGrid>" + "".join(f'<w:gridCol w:w="{w}"/>' for w in widths) + "</w:tblGrid>"
    xml_rows = []
    if headers:
        cells = "".join(
            _cell(headers[i] if i < len(headers) else "", widths[i], header=True, align_right=(i in right_cols))
            for i in range(ncols)
        )
        xml_rows.append(f'<w:tr><w:trPr><w:cantSplit/><w:tblHeader/></w:trPr>{cells}</w:tr>')
    for ri, row in enumerate(rows):
        shade = "F7F9FC" if ri % 2 == 1 else ""
        cells = "".join(
            _cell(row[i] if i < len(row) else "", widths[i], shade=shade, align_right=(i in right_cols))
            for i in range(ncols)
        )
        xml_rows.append(f"<w:tr><w:trPr><w:cantSplit/></w:trPr>{cells}</w:tr>")
    if not rows and not headers:
        xml_rows.append(f'<w:tr><w:tc><w:tcPr><w:tcW w:w="{_CONTENT_WIDTH_TWIPS}" w:type="dxa"/></w:tcPr>{_p(_run("（无数据）"), style="TableText")}</w:tc></w:tr>')
    return f"<w:tbl>{tblpr}{grid}{''.join(xml_rows)}</w:tbl>"


def _block_xml(block: dict[str, Any]) -> str:
    typ = str(block.get("type") or "paragraph")
    if typ == "title":
        return _p(_run(str(block.get("text") or ""), rpr='<w:rPr><w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:eastAsia="微软雅黑"/><w:b/><w:color w:val="1F3864"/><w:sz w:val="36"/><w:szCs w:val="36"/></w:rPr>'), style="Title", spacing_before=120, spacing_after=80)
    if typ == "subtitle":
        return _p(_inline_runs(str(block.get("text") or ""), base_rpr='<w:rPr><w:color w:val="5B6472"/><w:sz w:val="18"/><w:szCs w:val="18"/></w:rPr>'), style="Subtitle", spacing_after=80)
    if typ == "heading":
        level = int(block.get("level") or 1)
        style = {1: "Heading1", 2: "Heading2", 3: "Heading3"}.get(level, "Heading3")
        return _p(_inline_runs(str(block.get("text") or "")), style=style)
    if typ == "bullets":
        out = []
        for item in block.get("items") or []:
            out.append(_p(_inline_runs("• " + str(item)), style="Normal", indent_left=300, spacing_after=40))
        return "".join(out)
    if typ == "numbered":
        out = []
        for idx, item in enumerate(block.get("items") or [], start=1):
            out.append(_p(_inline_runs(f"{idx}. " + str(item)), style="Normal", indent_left=300, spacing_after=40))
        return "".join(out)
    if typ == "note":
        return _p(_inline_runs(str(block.get("text") or ""), base_rpr='<w:rPr><w:color w:val="334155"/><w:sz w:val="19"/><w:szCs w:val="19"/></w:rPr>'),
                  style="Note", shading="F4F8FF", spacing_before=60, spacing_after=120)
    if typ == "table":
        return _table(block) + _p(_run(""), spacing_after=40)
    if typ == "pagebreak":
        return '<w:p><w:r><w:br w:type="page"/></w:r></w:p>'
    # paragraph
    muted = bool(block.get("muted"))
    base_rpr = '<w:rPr><w:color w:val="6B7280"/><w:sz w:val="18"/><w:szCs w:val="18"/></w:rPr>' if muted else ""
    return _p(_inline_runs(str(block.get("text") or ""), base_rpr=base_rpr), style="Normal",
              spacing_after=80 if not muted else 60)


def _styles_xml() -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:styles xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        '<w:docDefaults>'
        '<w:rPrDefault><w:rPr>'
        f'<w:rFonts w:ascii="{_FONT_ASCII}" w:hAnsi="{_FONT_ASCII}" w:eastAsia="{_FONT_BODY_EA}" w:cs="{_FONT_ASCII}"/>'
        '<w:sz w:val="21"/><w:szCs w:val="21"/><w:color w:val="1F2937"/>'
        '<w:lang w:val="en-US" w:eastAsia="zh-CN"/>'
        '</w:rPr></w:rPrDefault>'
        '<w:pPrDefault><w:pPr><w:spacing w:line="300" w:lineRule="auto" w:after="100"/></w:pPr></w:pPrDefault>'
        '</w:docDefaults>'
        '<w:style w:type="paragraph" w:default="1" w:styleId="Normal">'
        '<w:name w:val="Normal"/><w:qFormat/>'
        '<w:pPr><w:widowControl/><w:spacing w:line="300" w:lineRule="auto" w:after="100"/></w:pPr>'
        '</w:style>'
        '<w:style w:type="paragraph" w:styleId="Title">'
        '<w:name w:val="Title"/><w:basedOn w:val="Normal"/><w:next w:val="Normal"/><w:qFormat/>'
        '<w:pPr><w:spacing w:before="120" w:after="80"/><w:jc w:val="left"/></w:pPr>'
        f'<w:rPr><w:rFonts w:ascii="{_FONT_ASCII}" w:hAnsi="{_FONT_ASCII}" w:eastAsia="{_FONT_HEAD_EA}"/><w:b/><w:color w:val="1F3864"/><w:sz w:val="36"/><w:szCs w:val="36"/></w:rPr>'
        '</w:style>'
        '<w:style w:type="paragraph" w:styleId="Subtitle">'
        '<w:name w:val="Subtitle"/><w:basedOn w:val="Normal"/><w:next w:val="Normal"/>'
        '<w:pPr><w:spacing w:after="80"/></w:pPr>'
        '<w:rPr><w:color w:val="5B6472"/><w:sz w:val="18"/><w:szCs w:val="18"/></w:rPr>'
        '</w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading1">'
        '<w:name w:val="heading 1"/><w:basedOn w:val="Normal"/><w:next w:val="Normal"/><w:qFormat/>'
        '<w:pPr><w:keepNext/><w:keepLines/>'
        '<w:pBdr><w:bottom w:val="single" w:sz="8" w:space="4" w:color="D0D7E5"/></w:pBdr>'
        '<w:spacing w:before="300" w:after="120"/><w:outlineLvl w:val="0"/></w:pPr>'
        f'<w:rPr><w:rFonts w:ascii="{_FONT_ASCII}" w:hAnsi="{_FONT_ASCII}" w:eastAsia="{_FONT_HEAD_EA}"/><w:b/><w:color w:val="1F4E78"/><w:sz w:val="28"/><w:szCs w:val="28"/></w:rPr>'
        '</w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading2">'
        '<w:name w:val="heading 2"/><w:basedOn w:val="Normal"/><w:next w:val="Normal"/><w:qFormat/>'
        '<w:pPr><w:keepNext/><w:spacing w:before="220" w:after="90"/><w:outlineLvl w:val="1"/></w:pPr>'
        f'<w:rPr><w:rFonts w:ascii="{_FONT_ASCII}" w:hAnsi="{_FONT_ASCII}" w:eastAsia="{_FONT_HEAD_EA}"/><w:b/><w:color w:val="1F4E78"/><w:sz w:val="24"/><w:szCs w:val="24"/></w:rPr>'
        '</w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading3">'
        '<w:name w:val="heading 3"/><w:basedOn w:val="Normal"/><w:next w:val="Normal"/><w:qFormat/>'
        '<w:pPr><w:keepNext/><w:spacing w:before="160" w:after="70"/><w:outlineLvl w:val="2"/></w:pPr>'
        f'<w:rPr><w:rFonts w:ascii="{_FONT_ASCII}" w:hAnsi="{_FONT_ASCII}" w:eastAsia="{_FONT_HEAD_EA}"/><w:b/><w:color w:val="334155"/><w:sz w:val="22"/><w:szCs w:val="22"/></w:rPr>'
        '</w:style>'
        '<w:style w:type="paragraph" w:styleId="TableText">'
        '<w:name w:val="Table Text"/><w:basedOn w:val="Normal"/>'
        '<w:pPr><w:spacing w:line="260" w:lineRule="auto" w:after="0"/></w:pPr>'
        '<w:rPr><w:sz w:val="18"/><w:szCs w:val="18"/><w:color w:val="1F2937"/></w:rPr>'
        '</w:style>'
        '<w:style w:type="paragraph" w:styleId="TableHeader">'
        '<w:name w:val="Table Header"/><w:basedOn w:val="TableText"/>'
        '<w:rPr><w:b/><w:color w:val="FFFFFF"/><w:sz w:val="18"/><w:szCs w:val="18"/></w:rPr>'
        '</w:style>'
        '<w:style w:type="paragraph" w:styleId="Note">'
        '<w:name w:val="Note"/><w:basedOn w:val="Normal"/>'
        '<w:pPr><w:pBdr><w:left w:val="single" w:sz="18" w:space="6" w:color="3B6FD8"/></w:pBdr>'
        '<w:shd w:val="clear" w:color="auto" w:fill="F4F8FF"/><w:spacing w:before="80" w:after="100"/><w:ind w:left="120" w:right="80"/></w:pPr>'
        '<w:rPr><w:color w:val="334155"/><w:sz w:val="19"/><w:szCs w:val="19"/></w:rPr>'
        '</w:style>'
        '</w:styles>'
    )


def _footer_xml(title: str) -> str:
    def _field(instr: str, fallback: str) -> str:
        return (
            '<w:r><w:fldChar w:fldCharType="begin"/></w:r>'
            f'<w:r><w:instrText xml:space="preserve"> {instr} </w:instrText></w:r>'
            '<w:r><w:fldChar w:fldCharType="separate"/></w:r>'
            f'<w:r><w:rPr><w:sz w:val="16"/><w:color w:val="6B7280"/></w:rPr><w:t>{fallback}</w:t></w:r>'
            '<w:r><w:fldChar w:fldCharType="end"/></w:r>'
        )
    rpr = '<w:rPr><w:sz w:val="16"/><w:color w:val="6B7280"/></w:rPr>'
    body = (_run(title + " · 第 ", rpr=rpr) + _field("PAGE", "1") + _run(" 页 / 共 ", rpr=rpr)
            + _field("NUMPAGES", "1") + _run(" 页", rpr=rpr))
    return (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:ftr xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        '<w:p><w:pPr><w:jc w:val="center"/></w:pPr>'
        + body +
        '</w:p></w:ftr>'
    )


def build_docx(blocks: Sequence[dict[str, Any]], *, title: str = "", author: str = "数据资产管理与应用平台") -> bytes:
    """把块模型打包为合规 .docx 字节流（纯标准库）。"""
    doc_title = _clean(title or "报告")
    body_xml = "".join(_block_xml(b) for b in blocks)
    sect_pr = (
        '<w:sectPr>'
        '<w:footerReference w:type="default" r:id="rId2"/>'
        '<w:pgSz w:w="11906" w:h="16838"/>'
        '<w:pgMar w:top="1134" w:right="1134" w:bottom="1134" w:left="1134" w:header="720" w:footer="720" w:gutter="0"/>'
        '<w:cols w:space="720"/><w:docGrid w:linePitch="312"/>'
        '</w:sectPr>'
    )
    document_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f'<w:body>{body_xml}{sect_pr}</w:body></w:document>'
    )
    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>'
        '<Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/>'
        '<Override PartName="/word/footer1.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.footer+xml"/>'
        '<Override PartName="/docProps/core.xml" ContentType="application/vnd.openxmlformats-package.core-properties+xml"/>'
        '<Override PartName="/docProps/app.xml" ContentType="application/vnd.openxmlformats-officedocument.extended-properties+xml"/>'
        '</Types>'
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/package/2006/relationships/metadata/core-properties" Target="docProps/core.xml"/>'
        '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/extended-properties" Target="docProps/app.xml"/>'
        '</Relationships>'
    )
    doc_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/footer" Target="footer1.xml"/>'
        '</Relationships>'
    )
    now = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    core_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" '
        'xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:dcterms="http://purl.org/dc/terms/" '
        'xmlns:dcmitype="http://purl.org/dc/dcmitype/" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
        f'<dc:title>{xml_escape(doc_title)}</dc:title>'
        f'<dc:creator>{xml_escape(_clean(author))}</dc:creator>'
        f'<cp:lastModifiedBy>{xml_escape(_clean(author))}</cp:lastModifiedBy>'
        f'<dcterms:created xsi:type="dcterms:W3CDTF">{now}</dcterms:created>'
        f'<dcterms:modified xsi:type="dcterms:W3CDTF">{now}</dcterms:modified>'
        '</cp:coreProperties>'
    )
    app_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Properties xmlns="http://schemas.openxmlformats.org/officeDocument/2006/extended-properties" '
        'xmlns:vt="http://schemas.openxmlformats.org/officeDocument/2006/docPropsVTypes">'
        '<Application>数据资产管理与应用平台</Application><Company>企业数据资产平台</Company>'
        '</Properties>'
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("word/document.xml", document_xml)
        zf.writestr("word/styles.xml", _styles_xml())
        zf.writestr("word/footer1.xml", _footer_xml(doc_title))
        zf.writestr("word/_rels/document.xml.rels", doc_rels)
        zf.writestr("docProps/core.xml", core_xml)
        zf.writestr("docProps/app.xml", app_xml)
    return buf.getvalue()


def blocks_to_html(blocks: Sequence[dict[str, Any]], *, title: str = "") -> str:
    """使用同一块模型渲染 A4 纸张式 HTML，用于 Word 报告的在线预览。"""
    esc = html.escape
    def _inline(text: str) -> str:
        s = esc(_clean(text))
        s = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", s)
        s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
        return s.replace("\n", "<br>")
    parts: list[str] = []
    for block in blocks:
        typ = str(block.get("type") or "paragraph")
        if typ == "title":
            parts.append(f'<h1 class="doc-title">{esc(_clean(block.get("text")))}</h1>')
        elif typ == "subtitle":
            parts.append(f'<div class="doc-subtitle">{_inline(str(block.get("text") or ""))}</div>')
        elif typ == "heading":
            level = int(block.get("level") or 1)
            tag = {1: "h2", 2: "h3", 3: "h4"}.get(level, "h4")
            parts.append(f'<{tag} class="doc-h{level}">{_inline(str(block.get("text") or ""))}</{tag}>')
        elif typ == "bullets":
            items = "".join(f"<li>{_inline(str(x))}</li>" for x in (block.get("items") or []))
            parts.append(f"<ul>{items}</ul>")
        elif typ == "numbered":
            items = "".join(f"<li>{_inline(str(x))}</li>" for x in (block.get("items") or []))
            parts.append(f"<ol>{items}</ol>")
        elif typ == "note":
            parts.append(f'<div class="doc-note">{_inline(str(block.get("text") or ""))}</div>')
        elif typ == "table":
            headers = [str(h) for h in (block.get("headers") or [])]
            rows = [list(r) for r in (block.get("rows") or [])]
            ncols = max([len(headers)] + [len(r) for r in rows] + [1])
            right = set(block.get("right_cols") or [])
            th = "".join(f'<th class="{"r" if i in right else ""}">{_inline(headers[i] if i < len(headers) else "")}</th>' for i in range(ncols))
            body = "".join(
                "<tr>" + "".join(
                    f'<td class="{"r" if i in right else ""}">{_inline(str(row[i]) if i < len(row) else "")}</td>'
                    for i in range(ncols)
                ) + "</tr>"
                for row in rows
            )
            if not rows and not headers:
                body = f'<tr><td colspan="{ncols}">（无数据）</td></tr>'
            parts.append(f'<table class="doc-table"><thead><tr>{th}</tr></thead><tbody>{body}</tbody></table>')
        elif typ == "pagebreak":
            parts.append('<div class="page-break"></div>')
        else:
            cls = "doc-p muted" if block.get("muted") else "doc-p"
            parts.append(f'<p class="{cls}">{_inline(str(block.get("text") or ""))}</p>')
    doc_title = esc(_clean(title or "报告预览"))
    return f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{doc_title} · Word 在线预览</title>
<style>
*{{box-sizing:border-box}}
body{{margin:0;background:#e9edf3;font-family:"Calibri","宋体","SimSun",-apple-system,"PingFang SC","Microsoft YaHei",sans-serif;color:#1f2937}}
.toolbar{{position:sticky;top:0;z-index:5;display:flex;align-items:center;justify-content:space-between;gap:12px;padding:10px 22px;background:#fff;border-bottom:1px solid #d7dde8;font-size:12.5px;color:#4b5563;flex-wrap:wrap}}
.toolbar b{{color:#1f2937;font-size:13.5px}}
.toolbar a{{display:inline-flex;align-items:center;gap:5px;padding:6px 12px;border-radius:5px;text-decoration:none;font-weight:600;font-size:12.5px}}
.toolbar .pri{{background:#1f4e78;color:#fff}}.toolbar .ghost{{border:1px solid #c9d3e0;color:#1f2937}}
.paper{{width:min(830px,calc(100% - 28px));margin:22px auto 40px;background:#fff;padding:56px 62px 64px;box-shadow:0 2px 14px rgba(15,23,42,.12);min-height:1120px;line-height:1.75;font-size:10.5pt}}
.doc-title{{font-family:"Microsoft YaHei","微软雅黑","Heiti SC",sans-serif;font-size:18pt;color:#1f3864;margin:0 0 10px;line-height:1.4}}
.doc-subtitle{{color:#5b6472;font-size:9pt;margin:0 0 12px;line-height:1.7}}
.doc-h1{{font-family:"Microsoft YaHei","微软雅黑",sans-serif;font-size:14pt;color:#1f4e78;margin:24px 0 10px;padding-bottom:4px;border-bottom:1px solid #d0d7e5}}
.doc-h2{{font-family:"Microsoft YaHei","微软雅黑",sans-serif;font-size:12pt;color:#1f4e78;margin:18px 0 8px}}
.doc-h3{{font-family:"Microsoft YaHei","微软雅黑",sans-serif;font-size:11pt;color:#334155;margin:12px 0 6px}}
.doc-p{{margin:0 0 8px;font-size:10.5pt}} .doc-p.muted{{color:#6b7280;font-size:9pt}}
ul,ol{{margin:2px 0 8px 20px;padding:0}}li{{margin:3px 0}}
.doc-note{{background:#f4f8ff;border-left:4px solid #3b6fd8;padding:8px 12px;margin:8px 0 12px;color:#334155;font-size:9.5pt;line-height:1.7}}
.doc-table{{width:100%;border-collapse:collapse;margin:8px 0 12px;table-layout:fixed;font-size:9pt}}
.doc-table th{{background:#1f4e78;color:#fff;font-weight:600;text-align:left;padding:6px 7px;border:1px solid #c9d3e0;word-break:break-word}}
.doc-table td{{padding:6px 7px;border:1px solid #dce3ee;vertical-align:top;word-break:break-word;line-height:1.55}}
.doc-table tbody tr:nth-child(even) td{{background:#f7f9fc}}
.doc-table .r{{text-align:right;font-variant-numeric:tabular-nums}}
code{{font-family:Consolas,monospace;font-size:8.8pt;color:#1f4e78;background:#f1f5f9;padding:1px 3px;border-radius:3px}}
.page-break{{page-break-after:always;height:1px;background:#e5e7eb;margin:24px 0}}
@media print{{body{{background:#fff}}.toolbar{{display:none}}.paper{{width:auto;margin:0;padding:0;box-shadow:none;min-height:0}}}}
@media(max-width:700px){{.paper{{padding:26px 18px;width:100%;margin:0}}.toolbar{{padding:8px 12px}}}}
</style></head><body>
<div class="toolbar"><b>{doc_title} · Word 在线预览</b>
  <span><a class="pri" id="tb-download" href="#">下载 Word (.docx)</a></span>
</div>
<div class="paper" id="doc-preview">{''.join(parts)}</div>
<script>
(function(){{var d=document.getElementById('tb-download');var m=location.pathname.match(/quality-reports\\/(\\d{{4}}-\\d{{2}})\\/preview/);if(m){{d.href='../'+encodeURIComponent(m[1])+'/download?format=docx';}}else{{d.href='?format=docx';}}}})();
</script>
</body></html>"""
