"""Standard DW SQL Formatter for ADMS Studio (GBase 8a).

Enforces unified SQL standards:
- Leading commas with 4-space indentation (5 spaces for first item, 4 spaces + ',' for subsequent items)
- Auto `AS <TARGET_COLUMN>` on every SELECT column matching INSERT column list
- Auto `/* 中文注释 */` resolved from mapping -> ADMS model metadata -> GBase column comments -> fallback
- Clean CJK display-width alignment for `AS` aliases and comments
- `WHERE 1=1` + newline-indented `AND` conditions (token-aware: respects quotes, parens, CASE, BETWEEN..AND, top-level OR)
- Indented JOIN / ON / AND, GROUP BY, ORDER BY, multi-line expressions, and subqueries
"""
from __future__ import annotations

import re
import unicodedata
from typing import Any

# Standard DW / metric column fallback Chinese comments
DEFAULT_COL_COMMENTS: dict[str, str] = {
    "METRIC_CODE": "指标编码",
    "METRIC_NAME": "指标名称",
    "DATA_DT": "数据日期",
    "BIZ_DT": "业务日期",
    "DIM": "维度",
    "VAL": "指标值",
    "ETL_DATE": "采集日期",
    "LOAD_DT": "加载日期",
    "START_DT": "开始日期",
    "END_DT": "结束日期",
    "DEL_IND": "删除标识",
    "CUST_ID": "客户ID",
    "ORG_ID": "机构ID",
    "CCY": "币种",
    "CREATE_TIME": "创建时间",
    "UPDATE_TIME": "更新时间",
}

# Keywords that can validly end a SQL expression (must NEVER be mistaken for an implicit alias)
_SQL_END_KEYWORDS: set[str] = {
    "END", "NULL", "TRUE", "FALSE", "ASC", "DESC", "DISTINCT", "ALL",
    "ELSE", "THEN", "WHEN", "AND", "OR", "NOT", "IS", "IN", "LIKE",
    "BETWEEN", "CASE", "FROM", "WHERE", "GROUP", "ORDER", "HAVING",
    "UNION", "SELECT", "DATE", "TIME", "TIMESTAMP", "INTERVAL",
    "DAY", "DAYS", "MONTH", "MONTHS", "YEAR", "YEARS", "HOUR", "MINUTE", "SECOND",
    "SIGNED", "UNSIGNED", "CHAR", "VARCHAR", "INT", "INTEGER", "BIGINT",
    "SMALLINT", "TINYINT", "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "BINARY",
    "JSON", "TEXT", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
    "SYSDATE", "NOW", "UNKNOWN",
}

# Tokens before an identifier that mean the identifier is part of an expression, NOT an alias
_SQL_PREV_EXPR_KEYWORDS: set[str] = {
    "THEN", "ELSE", "WHEN", "AND", "OR", "NOT", "CASE", "CAST", "AS", "IS",
    "IN", "LIKE", "RLIKE", "REGEXP", "BETWEEN", "DATE", "TIME", "TIMESTAMP",
    "INTERVAL", "DISTINCT", "ALL", "BY", "ON", "FROM", "JOIN", "OVER",
    "PARTITION", "ORDER", "DIV", "MOD", "XOR", "ESCAPE", "COLLATE", "BINARY",
    "SELECT", "WHERE", "HAVING", "SET", "INTO", "VALUES", "LIMIT", "OFFSET",
}

_JOIN_MAP: dict[str, str] = {
    "LEFT JOIN": "LEFT JOIN",
    "LEFT OUTER JOIN": "LEFT OUTER JOIN",
    "RIGHT JOIN": "RIGHT JOIN",
    "RIGHT OUTER JOIN": "RIGHT OUTER JOIN",
    "INNER JOIN": "INNER JOIN",
    "CROSS JOIN": "CROSS JOIN",
    "FULL JOIN": "FULL JOIN",
    "FULL OUTER JOIN": "FULL OUTER JOIN",
    "JOIN": "INNER JOIN",
    "LFET JON": "LEFT JOIN",
    "LEFT JON": "LEFT JOIN",
}

# GBase 8a / MySQL reserved keywords that must be backtick-quoted as column names or aliases
_GBASE_RESERVED_KEYWORDS: set[str] = {
    "ADD", "ALL", "ALTER", "ANALYZE", "AND", "AS", "ASC", "BEFORE", "BETWEEN",
    "BIGINT", "BINARY", "BLOB", "BOTH", "BY", "CALL", "CASCADE", "CASE", "CHANGE",
    "CHAR", "CHARACTER", "CHECK", "COLLATE", "COLUMN", "CONDITION", "CONSTRAINT",
    "CONTINUE", "CONVERT", "CREATE", "CROSS", "CURRENT_DATE", "CURRENT_TIME",
    "CURRENT_TIMESTAMP", "CURRENT_USER", "CURSOR", "DATABASE", "DATABASES",
    "DEC", "DECIMAL", "DECLARE", "DEFAULT", "DELAYED", "DELETE", "DESC", "DESCRIBE",
    "DETERMINISTIC", "DISTINCT", "DISTINCTROW", "DIV", "DOUBLE", "DROP", "DUAL",
    "EACH", "ELSE", "ELSEIF", "ENCLOSED", "ESCAPED", "EXISTS", "EXIT", "EXPLAIN",
    "FALSE", "FETCH", "FLOAT", "FOR", "FORCE", "FOREIGN", "FROM", "FULLTEXT",
    "GRANT", "GROUP", "HAVING", "HIGH_PRIORITY", "IF", "IGNORE", "IN", "INDEX",
    "INFILE", "INNER", "INOUT", "INSENSITIVE", "INSERT", "INT", "INTEGER",
    "INTERVAL", "INTO", "IS", "ITERATE", "JOIN", "KEY", "KEYS", "KILL", "LEADING",
    "LEAVE", "LEFT", "LIKE", "LIMIT", "LINEAR", "LINES", "LOAD", "LOCALTIME",
    "LOCALTIMESTAMP", "LOCK", "LONG", "LONGBLOB", "LONGTEXT", "LOOP", "LOW_PRIORITY",
    "MATCH", "MEDIUMBLOB", "MEDIUMINT", "MEDIUMTEXT", "MOD", "MODIFIES", "NATURAL",
    "NOT", "NULL", "NUMERIC", "ON", "OPTIMIZE", "OPTION", "OPTIONALLY", "OR", "ORDER",
    "OUT", "OUTER", "OUTFILE", "PRECISION", "PRIMARY", "PROCEDURE", "PURGE", "RANGE",
    "READ", "READS", "REAL", "REFERENCES", "REGEXP", "RELEASE", "RENAME", "REPEAT",
    "REPLACE", "REQUIRE", "RESTRICT", "RETURN", "REVOKE", "RIGHT", "RLIKE", "SCHEMA",
    "SCHEMAS", "SELECT", "SENSITIVE", "SEPARATOR", "SET", "SHOW", "SMALLINT",
    "SPATIAL", "SPECIFIC", "SQL", "SQLEXCEPTION", "SQLSTATE", "SQLWARNING",
    "STARTING", "STRAIGHT_JOIN", "TABLE", "TERMINATED", "THEN", "TINYBLOB",
    "TINYINT", "TINYTEXT", "TO", "TRAILING", "TRIGGER", "TRUE", "UNDO", "UNION",
    "UNIQUE", "UNLOCK", "UNSIGNED", "UPDATE", "USAGE", "USE", "USING", "UTC_DATE",
    "UTC_TIME", "UTC_TIMESTAMP", "VALUES", "VARBINARY", "VARCHAR", "VARYING",
    "WHEN", "WHERE", "WHILE", "WITH", "WRITE", "XOR", "ZEROFILL",
}


def quote_ident_if_reserved(ident: str) -> str:
    raw = (ident or "").strip()
    if not raw:
        return raw
    if raw.startswith("`") and raw.endswith("`"):
        inner = raw[1:-1]
        return raw if inner.upper() in _GBASE_RESERVED_KEYWORDS else inner
    if raw.upper() in _GBASE_RESERVED_KEYWORDS:
        return f"`{raw}`"
    return raw


def append_semicolon(sql: str) -> str:
    core = (sql or "").rstrip()
    if not core:
        return ""
    last_ln = core.splitlines()[-1]
    if core.endswith(";") and _find_line_comment_start(last_ln) == -1:
        return core
    if _find_line_comment_start(last_ln) != -1:
        return core + "\n;"
    return core + ";"



def display_width(s: str) -> int:
    """Compute monospace visual width treating East Asian Wide/Fullwidth chars as 2."""
    w = 0
    for ch in s or "":
        w += 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1
    return w


def rpad_display(s: str, width: int) -> str:
    """Right-pad string with spaces to reach target visual display width (at least 1 space)."""
    text = s or ""
    pad = max(1, width - display_width(text))
    return text + (" " * pad)


def fix_gbase_line_comments(sql: str) -> str:
    """Ensure `--comment` outside quotes has a space after `--` (GBase 8a requires `-- `)."""
    if not sql or "--" not in sql:
        return sql or ""
    out: list[str] = []
    in_sq = False
    in_dq = False
    in_blk = False
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_blk:
            out.append(ch)
            if ch == "*" and nxt == "/":
                out.append(nxt)
                in_blk = False
                i += 2
                continue
            i += 1
            continue
        if in_sq:
            out.append(ch)
            if ch == "\\" and nxt:
                out.append(nxt)
                i += 2
                continue
            if ch == "'" and nxt == "'":
                out.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if in_dq:
            out.append(ch)
            if ch == "\\" and nxt:
                out.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "/" and nxt == "*":
            in_blk = True
            out.append("/*")
            i += 2
            continue
        if ch == "'":
            in_sq = True
            out.append(ch)
            i += 1
            continue
        if ch == '"':
            in_dq = True
            out.append(ch)
            i += 1
            continue
        if ch == "-" and nxt == "-":
            # Consume full line comment; if 3rd char is non-space and not '-'/'\n'/'\r', insert space
            out.append("--")
            j = i + 2
            if j < n and sql[j] not in (" ", "\t", "\n", "\r", "-"):
                out.append(" ")
            while j < n and sql[j] != "\n":
                out.append(sql[j])
                j += 1
            i = j
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _strip_trailing_comments(expr: str) -> tuple[str, str]:
    """Strip trailing `-- note` and/or `/* note */` from an expression outside quotes.

    Returns (cleaned_sql, extracted_note).
    """
    text = fix_gbase_line_comments((expr or "").strip())
    if not text:
        return "", ""
    notes: list[str] = []

    # Iteratively peel trailing comments from the end of the expression
    for _ in range(4):
        changed = False
        # 1. Check trailing /* ... */ at very end
        m_blk = re.search(r"/\*([\s\S]*?)\*/\s*$", text)
        if m_blk:
            # Verify the `/*` is NOT inside a single-quoted string
            prefix = text[: m_blk.start()]
            if not _ends_inside_quotes(prefix):
                note = m_blk.group(1).strip()
                if note:
                    notes.insert(0, note)
                text = prefix.rstrip()
                changed = True
                continue
        # 2. Check trailing `-- ...` on the last line
        lines = text.splitlines()
        if lines:
            last = lines[-1]
            dash_pos = _find_line_comment_start(last)
            if dash_pos != -1:
                note = last[dash_pos + 2 :].strip().lstrip("-").strip()
                before = last[:dash_pos].rstrip()
                if before:
                    lines[-1] = before
                else:
                    lines.pop()
                if note:
                    notes.insert(0, note)
                text = "\n".join(lines).rstrip()
                changed = True
        if not changed:
            break

    # Deduplicate notes cleanly
    clean_notes: list[str] = []
    for nt in notes:
        nt_clean = re.sub(r"\s+", " ", nt).strip(" -|/")
        if nt_clean and nt_clean not in clean_notes:
            clean_notes.append(nt_clean)
    return text.strip(), " ".join(clean_notes)


def _ends_inside_quotes(s: str) -> bool:
    in_sq = False
    in_dq = False
    in_blk = False
    in_line = False
    i = 0
    n = len(s)
    while i < n:
        ch = s[i]
        nxt = s[i + 1] if i + 1 < n else ""
        if in_line:
            if ch == "\n":
                in_line = False
            i += 1
            continue
        if in_blk:
            if ch == "*" and nxt == "/":
                in_blk = False
                i += 2
                continue
            i += 1
            continue
        if in_sq:
            if ch == "\\" and nxt:
                i += 2
                continue
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if in_dq:
            if ch == "\\" and nxt:
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            in_line = True
            i += 2
            continue
        if ch == "/" and nxt == "*":
            in_blk = True
            i += 2
            continue
        if ch == "'":
            in_sq = True
        elif ch == '"':
            in_dq = True
        i += 1
    return in_sq or in_dq or in_blk


def _find_line_comment_start(line: str) -> int:
    """Find `--` start index on a single line outside quotes and /*...*/ comments."""
    in_sq = False
    in_dq = False
    in_blk = False
    i = 0
    n = len(line)
    while i < n:
        ch = line[i]
        nxt = line[i + 1] if i + 1 < n else ""
        if in_blk:
            if ch == "*" and nxt == "/":
                in_blk = False
                i += 2
                continue
            i += 1
            continue
        if in_sq:
            if ch == "\\" and nxt:
                i += 2
                continue
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if in_dq:
            if ch == "\\" and nxt:
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "/" and nxt == "*":
            in_blk = True
            i += 2
            continue
        if ch == "'":
            in_sq = True
            i += 1
            continue
        if ch == '"':
            in_dq = True
            i += 1
            continue
        if ch == "-" and nxt == "-":
            return i
        i += 1
    return -1


def _strip_existing_alias(expr: str) -> str:
    """Safely remove an existing top-level trailing alias (`AS col` or implicit `expr col`).

    Never touches anything inside parentheses (e.g. `CAST(x AS VARCHAR)` ends with `)`),
    nor keywords like `END`, `NULL`, nor arithmetic/concat expressions like `a + b`.
    """
    s = (expr or "").rstrip()
    if not s:
        return s

    # 1. Explicit `... AS <ident>` at end (depth 0 guaranteed if last char is not `)` and we verify paren balance of prefix)
    m_as = re.search(r"\s+AS\s+([`\"']?[a-zA-Z_][a-zA-Z0-9_]*[`\"']?)\s*$", s, re.IGNORECASE)
    if m_as:
        prefix = s[: m_as.start()].rstrip()
        if prefix and not _ends_inside_quotes(prefix) and _paren_depth(prefix) == 0:
            return prefix

    # 2. Implicit trailing alias: `<expr><ws><ident>` at depth 0
    m_imp = re.search(r"([)\]'\"a-zA-Z0-9_])([ \t]+)([a-zA-Z_][a-zA-Z0-9_]*)\s*$", s)
    if m_imp:
        alias_tok = m_imp.group(3)
        alias_up = alias_tok.upper()
        if alias_up not in _SQL_END_KEYWORDS:
            prefix = s[: m_imp.start(2)].rstrip()
            if prefix and not _ends_inside_quotes(prefix) and _paren_depth(prefix) == 0:
                # Ensure previous token is not a SQL operator/keyword (e.g. `CASE WHEN x THEN y` or `DATE x`)
                m_prev = re.search(r"([a-zA-Z_][a-zA-Z0-9_]*)\s*$", prefix)
                prev_kw = m_prev.group(1).upper() if m_prev else ""
                # Also make sure prefix doesn't end with an operator or dot
                if prev_kw not in _SQL_PREV_EXPR_KEYWORDS and not prefix.endswith((".", "+", "-", "*", "/", "|", "=", "<", ">", "!", ",", "(")):
                    # Check it's not a CASE..END interior (prefix shouldn't have unclosed CASE)
                    if _case_depth(prefix) == 0:
                        return prefix
    return s


def _paren_depth(s: str) -> int:
    depth = 0
    in_sq = False
    in_dq = False
    in_blk = False
    in_line = False
    i = 0
    n = len(s)
    while i < n:
        ch = s[i]
        nxt = s[i + 1] if i + 1 < n else ""
        if in_line:
            if ch == "\n":
                in_line = False
            i += 1
            continue
        if in_blk:
            if ch == "*" and nxt == "/":
                in_blk = False
                i += 2
                continue
            i += 1
            continue
        if in_sq:
            if ch == "\\" and nxt:
                i += 2
                continue
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if in_dq:
            if ch == "\\" and nxt:
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            in_line = True
            i += 2
            continue
        if ch == "/" and nxt == "*":
            in_blk = True
            i += 2
            continue
        if ch == "'":
            in_sq = True
        elif ch == '"':
            in_dq = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        i += 1
    return depth


def _case_depth(s: str) -> int:
    """Count unclosed CASE..END blocks outside quotes/comments."""
    no_str = _mask_strings_and_comments(s)
    opens = len(re.findall(r"\bCASE\b", no_str, re.IGNORECASE))
    closes = len(re.findall(r"\bEND\b", no_str, re.IGNORECASE))
    return max(0, opens - closes)


def _mask_strings_and_comments(s: str) -> str:
    """Replace content of string literals and comments with spaces (preserving length & indices)."""
    out = list(s)
    in_sq = False
    in_dq = False
    in_blk = False
    in_line = False
    i = 0
    n = len(s)
    while i < n:
        ch = s[i]
        nxt = s[i + 1] if i + 1 < n else ""
        if in_line:
            if ch == "\n":
                in_line = False
            else:
                out[i] = " "
            i += 1
            continue
        if in_blk:
            if ch != "\n":
                out[i] = " "
            if ch == "*" and nxt == "/":
                out[i + 1] = " "
                in_blk = False
                i += 2
                continue
            i += 1
            continue
        if in_sq:
            if ch != "\n":
                out[i] = " "
            if ch == "\\" and nxt:
                if nxt != "\n":
                    out[i + 1] = " "
                i += 2
                continue
            if ch == "'" and nxt == "'":
                out[i + 1] = " "
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if in_dq:
            if ch != "\n":
                out[i] = " "
            if ch == "\\" and nxt:
                if nxt != "\n":
                    out[i + 1] = " "
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            in_line = True
            out[i] = " "
            out[i + 1] = " "
            i += 2
            continue
        if ch == "/" and nxt == "*":
            in_blk = True
            out[i] = " "
            out[i + 1] = " "
            i += 2
            continue
        if ch == "'":
            in_sq = True
            out[i] = " "
            i += 1
            continue
        if ch == '"':
            in_dq = True
            out[i] = " "
            i += 1
            continue
        i += 1
    return "".join(out)


def _indent_multiline_expr(expr: str, base_indent: int = 5) -> str:
    """Re-indent lines 1..N of a multi-line SELECT expression cleanly."""
    lines = expr.splitlines()
    if len(lines) <= 1:
        return expr.strip()
    first = lines[0].strip()
    rest = [ln.rstrip() for ln in lines[1:]]
    # Remove leading/trailing empty lines in rest
    while rest and not rest[-1].strip():
        rest.pop()
    if not rest:
        return first

    # Compute common minimum indent of non-empty interior lines
    non_empty = [ln for ln in rest if ln.strip()]
    min_ind = min(len(ln) - len(ln.lstrip(" \t")) for ln in non_empty) if non_empty else 0

    out_lines = [first]
    sub_pad = " " * (base_indent + 4)
    close_pad = " " * base_indent
    for idx, ln in enumerate(rest):
        if not ln.strip():
            continue
        stripped = ln.strip()
        is_last = (idx == len(rest) - 1)
        if is_last and (stripped.startswith(")") or re.match(r"^END\b", stripped, re.IGNORECASE)):
            out_lines.append(close_pad + stripped)
        else:
            rel = ln[min_ind:] if len(ln) >= min_ind else stripped
            # Expand tabs to 4 spaces
            rel = rel.replace("\t", "    ")
            # Keep relative indentation on top of sub_pad
            rel_ind = len(rel) - len(rel.lstrip(" "))
            if re.match(r"^(WHEN|ELSE)\b", stripped, re.IGNORECASE):
                out_lines.append(sub_pad + stripped)
            elif stripped.startswith(")") or re.match(r"^END\b", stripped, re.IGNORECASE):
                out_lines.append((" " * (base_indent + min(rel_ind, 4))) + stripped)
            else:
                out_lines.append(sub_pad + (" " * min(rel_ind, 12)) + stripped)
    return "\n".join(out_lines)


def normalize_select_expr(expr: str, target_col: str = "") -> tuple[str, str]:
    """Normalize a SELECT expression: strip trailing comments & old alias, fix `--` spacing, indent multi-line."""
    no_cmt, note = _strip_trailing_comments(expr)
    clean_sql = _strip_existing_alias(no_cmt)
    # Strip again if removing alias exposed another trailing comment (rare)
    clean_sql, note2 = _strip_trailing_comments(clean_sql)
    if note2:
        note = f"{note2} {note}".strip() if note and note2 not in note else (note or note2)
    if "\n" in clean_sql:
        clean_sql = _indent_multiline_expr(clean_sql, base_indent=5)
    return clean_sql, note


def resolve_column_comment(
    target_schema: str,
    target_table: str,
    target_col: str,
    tcn: str = "",
    scn: str = "",
    inline_note: str = "",
    col_comments: dict[tuple[str, str], dict[str, str]] | None = None,
) -> str:
    """Resolve Chinese comment for a target column with multi-level metadata fallback."""
    col_up = (target_col or "").strip().upper()
    sch_lo = (target_schema or "").strip().lower()
    tbl_lo = (target_table or "").strip().lower()

    base = (tcn or "").strip()
    if not base and col_comments:
        base = (
            (col_comments.get((sch_lo, tbl_lo)) or {}).get(col_up)
            or (col_comments.get(("", tbl_lo)) or {}).get(col_up)
            or ""
        ).strip()
    if not base:
        base = (scn or "").strip()
    if not base:
        base = DEFAULT_COL_COMMENTS.get(col_up, "")

    # Clean whitespace and avoid nested `*/` breaking block comment
    base = re.sub(r"\s+", " ", base).replace("*/", "* /").strip()
    note = re.sub(r"\s+", " ", (inline_note or "")).replace("*/", "* /").strip()

    if base and note:
        if note.lower() == base.lower() or note in base:
            return base
        if base in note:
            return note
        return f"{base} ({note})"
    return base or note


def format_insert_columns(cols_with_comments: list[tuple[str, str]], indent: int = 4) -> str:
    """Format INSERT INTO (...) column list with leading commas & aligned /* comments */."""
    if not cols_with_comments:
        return ""
    first_pad = " " * (indent + 1)
    next_pad = (" " * indent) + ","
    max_w = max((display_width(c) for c, _ in cols_with_comments), default=20)
    align_w = max(36, min(56, max_w + 4))
    lines: list[str] = []
    for idx, (col, cmt) in enumerate(cols_with_comments):
        qcol = quote_ident_if_reserved(col)
        prefix = next_pad if idx > 0 else first_pad
        if cmt:
            lines.append(f"{prefix}{rpad_display(qcol, align_w)}/* {cmt} */")
        else:
            lines.append(f"{prefix}{qcol}")
    return "\n".join(lines)


def format_select_items(items: list[tuple[str, str, str]], indent: int = 4) -> str:
    """Format SELECT field list with leading commas, auto `AS <TARGET_COLUMN>`, and aligned /* comments */.

    Each item is `(clean_expr, target_col, comment)`.
    """
    if not items:
        return ""
    first_pad = " " * (indent + 1)
    next_pad = (" " * indent) + ","

    # Compute tidy alignment column for `AS <target_col>` based on single-line expressions
    single_widths = [display_width(expr) for expr, _, _ in items if "\n" not in expr]
    if single_widths:
        sw_sorted = sorted(single_widths)
        p85 = sw_sorted[min(len(sw_sorted) - 1, int(len(sw_sorted) * 0.85))]
        expr_align = max(32, min(54, p85 + 2))
    else:
        expr_align = 40

    max_col_w = max((display_width(tc) for _, tc, _ in items if tc), default=16)
    alias_align = max(18, min(36, max_col_w + 2))

    lines: list[str] = []
    for idx, (expr, tcol, cmt) in enumerate(items):
        prefix = next_pad if idx > 0 else first_pad
        tcol_clean = quote_ident_if_reserved((tcol or "").strip())
        # Handle multi-line vs single-line expression
        if "\n" in expr:
            elns = expr.splitlines()
            body_head = "\n".join([f"{prefix}{elns[0]}"] + elns[1:-1])
            last_ln = elns[-1]
            # Pad last line to line up with single-line `AS` column where sensible
            target_last_w = (indent + 1) + expr_align
            if tcol_clean:
                if display_width(last_ln) < target_last_w:
                    last_with_as = f"{rpad_display(last_ln, target_last_w)}AS {tcol_clean}"
                else:
                    last_with_as = f"{last_ln}  AS {tcol_clean}"
            else:
                last_with_as = last_ln
            if cmt:
                as_target_w = target_last_w + 3 + alias_align
                if display_width(last_with_as) < as_target_w:
                    last_final = f"{rpad_display(last_with_as, as_target_w)}/* {cmt} */"
                else:
                    last_final = f"{last_with_as}  /* {cmt} */"
            else:
                last_final = last_with_as
            lines.append(f"{body_head}\n{last_final}")
        else:
            if tcol_clean:
                if display_width(expr) < expr_align:
                    left = f"{prefix}{rpad_display(expr, expr_align)}AS {tcol_clean}"
                else:
                    left = f"{prefix}{expr}  AS {tcol_clean}"
                if cmt:
                    cmt_col = (indent + 1) + expr_align + 3 + alias_align
                    if display_width(left) < cmt_col:
                        lines.append(f"{rpad_display(left, cmt_col)}/* {cmt} */")
                    else:
                        lines.append(f"{left}  /* {cmt} */")
                else:
                    lines.append(left)
            else:
                left = f"{prefix}{expr}"
                if cmt:
                    cmt_col = (indent + 1) + expr_align
                    lines.append(f"{rpad_display(left, cmt_col)}/* {cmt} */")
                else:
                    lines.append(left)
    return "\n".join(lines)


def _split_top_level_and(cond: str) -> list[str]:
    """Split a boolean expression on top-level `AND` respecting parens, quotes, comments, CASE, and BETWEEN..AND."""
    text = (cond or "").strip()
    if not text:
        return []
    masked = _mask_strings_and_comments(text)
    parts: list[str] = []
    start = 0
    depth = 0
    case_d = 0
    pending_between = False
    i = 0
    n = len(masked)
    while i < n:
        ch = masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch.isalpha() or ch == "_"):
            j = i
            while j < n and (masked[j].isalnum() or masked[j] == "_"):
                j += 1
            word = masked[i:j].upper()
            if word == "CASE":
                case_d += 1
            elif word == "END":
                case_d = max(0, case_d - 1)
            elif case_d == 0 and word == "BETWEEN":
                pending_between = True
            elif case_d == 0 and word == "AND":
                if pending_between:
                    pending_between = False
                else:
                    seg = text[start:i].strip()
                    if seg:
                        parts.append(seg)
                    start = j
            i = j
            continue
        i += 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _has_top_level_or(cond: str) -> bool:
    """Check if `cond` contains an `OR` at paren/CASE depth 0 outside quotes/comments."""
    masked = _mask_strings_and_comments(cond)
    depth = 0
    case_d = 0
    i = 0
    n = len(masked)
    while i < n:
        ch = masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (ch.isalpha() or ch == "_"):
            j = i
            while j < n and (masked[j].isalnum() or masked[j] == "_"):
                j += 1
            word = masked[i:j].upper()
            if word == "CASE":
                case_d += 1
            elif word == "END":
                case_d = max(0, case_d - 1)
            elif case_d == 0 and word == "OR":
                return True
            i = j
            continue
        i += 1
    return False


def _split_top_level_commas(text: str) -> list[str]:
    """Split on top-level commas outside quotes/comments/parens."""
    masked = _mask_strings_and_comments(text)
    parts: list[str] = []
    start = 0
    depth = 0
    for i, ch in enumerate(masked):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and ch == ",":
            seg = text[start:i].strip()
            if seg:
                parts.append(seg)
            start = i + 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _split_trailing_clauses(text: str) -> list[tuple[str, str]]:
    """Split a clause string containing e.g. `WHERE ... GROUP BY ... HAVING ... ORDER BY ... LIMIT ...` at depth 0.

    Returns ordered list of `(CLAUSE_KW, body)`.
    """
    raw = fix_gbase_line_comments((text or "").strip())
    if not raw:
        return []
    masked = _mask_strings_and_comments(raw)
    kw_rx = re.compile(r"\b(WHERE|GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|UNION\s+ALL|UNION)\b", re.IGNORECASE)
    hits: list[tuple[int, int, str]] = []
    depth = 0
    i = 0
    n = len(masked)
    while i < n:
        ch = masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0:
            m = kw_rx.match(masked, i)
            if m and (i == 0 or not (masked[i - 1].isalnum() or masked[i - 1] == "_")):
                kw_norm = re.sub(r"\s+", " ", m.group(1).upper())
                hits.append((m.start(), m.end(), kw_norm))
                i = m.end()
                continue
        i += 1
    if not hits:
        return [("", raw)]
    out: list[tuple[str, str]] = []
    if hits[0][0] > 0:
        pre = raw[: hits[0][0]].strip()
        if pre:
            out.append(("", pre))
    for idx, (s, e, kw) in enumerate(hits):
        nxt_s = hits[idx + 1][0] if idx + 1 < len(hits) else len(raw)
        body = raw[e:nxt_s].strip()
        out.append((kw, body))
    return out


def _indent_cond_item(cond: str, prefix: str, indent: int = 4) -> str:
    """Format a single AND/ON condition item (preserving clean multi-line indentation if present)."""
    lines = [ln.rstrip() for ln in cond.splitlines() if ln.strip()]
    if not lines:
        return ""
    if len(lines) == 1:
        return f"{prefix}{lines[0].strip()}"
    first = lines[0].strip()
    rest = lines[1:]
    min_ind = min(len(ln) - len(ln.lstrip(" \t")) for ln in rest)
    sub_pad = " " * (indent + 4)
    close_pad = " " * indent
    out = [f"{prefix}{first}"]
    for idx, ln in enumerate(rest):
        st = ln.strip()
        if idx == len(rest) - 1 and st.startswith(")"):
            out.append(f"{close_pad}{st}")
        elif st.startswith(",'") or st.startswith(',"'):
            out.append(f"{sub_pad}{st}")
        elif st.startswith("'") or st.startswith('"'):
            out.append(f"{sub_pad} {st}")
        else:
            rel = ln[min_ind:].replace("\t", "    ")
            rel_ind = len(rel) - len(rel.lstrip(" "))
            out.append(f"{sub_pad}{' ' * min(rel_ind, 12)}{st}")
    return "\n".join(out)


def format_on_clause(on_body: str, indent: int = 4) -> str:
    """Format JOIN ON conditions: 4-space indented `ON ...` + `AND ...` per line."""
    clean = re.sub(r"^ON\b", "", fix_gbase_line_comments(on_body or "").strip(), flags=re.IGNORECASE).strip()
    if not clean:
        return ""
    parts = _split_top_level_and(clean)
    if not parts:
        return ""
    pad = " " * indent
    out: list[str] = []
    for idx, p in enumerate(parts):
        if _has_top_level_or(p) and len(parts) > 1 and not (p.startswith("(") and p.endswith(")") and _paren_depth(p[1:-1]) == 0):
            p = f"({p})"
        kw = f"{pad}ON " if idx == 0 else f"{pad}AND "
        out.append(_indent_cond_item(p, kw, indent=indent))
    return "\n".join(out)


def format_where_clause(where_body: str, indent: int = 4) -> str:
    """Format WHERE clause with `WHERE 1=1` + 4-space indented `AND ...` lines.

    Also cleanly formats any trailing GROUP BY / HAVING / ORDER BY / LIMIT if bundled in `where_body`.
    """
    raw = fix_gbase_line_comments((where_body or "").strip())
    if not raw:
        return ""
    # If caller passed bare condition without leading WHERE, treat as WHERE body
    clauses = _split_trailing_clauses(raw)
    if clauses and clauses[0][0] == "":
        clauses[0] = ("WHERE", clauses[0][1])

    pad = " " * indent
    out_parts: list[str] = []
    for kw, body in clauses:
        if kw == "WHERE":
            parts = _split_top_level_and(body)
            filtered: list[str] = []
            for p in parts:
                # Skip redundant 1=1
                if re.fullmatch(r"\(?\s*1\s*=\s*1\s*\)?", p):
                    continue
                if _has_top_level_or(p) and not (p.startswith("(") and p.endswith(")") and _paren_depth(p[1:-1]) == 0):
                    p = f"({p})"
                filtered.append(p)
            lines = ["WHERE 1=1"]
            for p in filtered:
                lines.append(_indent_cond_item(p, f"{pad}AND ", indent=indent))
            out_parts.append("\n".join(lines))
        elif kw in ("GROUP BY", "ORDER BY"):
            out_parts.append(format_group_order_clause(kw, body, indent=indent))
        elif kw == "HAVING":
            h_parts = _split_top_level_and(body)
            h_lines = ["HAVING 1=1"] if len(h_parts) > 1 else []
            if len(h_parts) == 1:
                out_parts.append(f"HAVING {h_parts[0]}")
            else:
                for p in h_parts:
                    h_lines.append(_indent_cond_item(p, f"{pad}AND ", indent=indent))
                out_parts.append("\n".join(h_lines))
        elif kw in ("UNION", "UNION ALL"):
            out_parts.append(f"{kw}\n{body}")
        else:
            out_parts.append(f"{kw} {body}".strip())
    return "\n".join(out_parts)


def format_group_order_clause(kw: str, body: str, indent: int = 4) -> str:
    """Format GROUP BY / ORDER BY with leading commas and 4-space indentation."""
    clean = re.sub(rf"^{re.escape(kw)}\b", "", fix_gbase_line_comments(body or "").strip(), flags=re.IGNORECASE).strip()
    if not clean:
        return ""
    items = _split_top_level_commas(clean)
    if not items:
        return ""
    first_pad = " " * (indent + 1)
    next_pad = (" " * indent) + ","
    lines = [kw.upper()]
    for idx, it in enumerate(items):
        p = next_pad if idx > 0 else first_pad
        lines.append(f"{p}{it.strip()}")
    return "\n".join(lines)


def format_subquery_block(subq: str, indent: int = 4) -> str:
    """Normalize indentation of a parenthesized subquery `(SELECT ...)` cleanly to 4-space indent."""
    text = fix_gbase_line_comments((subq or "").strip())
    if not text.startswith("("):
        return text
    # Verify outer parens actually wrap the entire block (e.g. `(SELECT ...)` or `(SELECT ...) T1`)
    masked = _mask_strings_and_comments(text)
    depth = 0
    close_idx = -1
    for i, ch in enumerate(masked):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                close_idx = i
                break
    if close_idx == -1:
        return text
    inner = text[1:close_idx].strip()
    suffix = text[close_idx + 1 :].strip()
    if not inner:
        return text

    inner_lines = inner.splitlines()
    if len(inner_lines) <= 1:
        out = f"(\n{' ' * indent}{inner}\n)"
    else:
        non_empty = [ln for ln in inner_lines if ln.strip()]
        # Preserve relative indentation inside subquery, shifted to `indent` spaces
        min_ind = min(len(ln.replace("\t", "    ")) - len(ln.replace("\t", "    ").lstrip(" ")) for ln in non_empty)
        pad = " " * indent
        reindented: list[str] = []
        for ln in inner_lines:
            if not ln.strip():
                continue
            exp = ln.replace("\t", "    ").rstrip()
            rel = exp[min_ind:] if len(exp) >= min_ind else exp.lstrip()
            reindented.append(pad + rel)
        out = "(\n" + "\n".join(reindented) + "\n)"
    if suffix:
        out = f"{out} {suffix}"
    return out


def normalize_join_type(jt: str) -> str:
    raw = re.sub(r"\s+", " ", (jt or "").strip().replace("_", " ")).upper()
    if not raw:
        return "LEFT JOIN"
    if raw in _JOIN_MAP:
        return _JOIN_MAP[raw]
    if "JOIN" in raw:
        return raw
    return "LEFT JOIN"


def _format_metric_in_clause(rest: str, indent: int = 4) -> str:
    masked = _mask_strings_and_comments(rest)
    m = re.search(r"\b(METRIC_CODE)\s+IN\s*\(", masked, re.IGNORECASE)
    if not m:
        return rest
    open_pos = m.end() - 1
    depth = 0
    close_pos = -1
    for i in range(open_pos, len(masked)):
        if masked[i] == "(":
            depth += 1
        elif masked[i] == ")":
            depth -= 1
            if depth == 0:
                close_pos = i
                break
    if close_pos == -1:
        return rest

    inner = rest[open_pos + 1 : close_pos]
    col_tok = rest[m.start(1) : m.end(1)].upper()
    if "--" not in inner and "/*" not in inner:
        items = [x.strip() for x in _split_top_level_commas(inner) if x.strip()]
        if len(items) <= 1:
            rep = f"{col_tok} IN ({', '.join(items)})"
        else:
            p1 = " " * (indent + 5)
            p2 = (" " * (indent + 4)) + ","
            body = "\n".join(f"{p2 if i > 0 else p1}{it}" for i, it in enumerate(items))
            rep = f"{col_tok} IN (\n{body}\n{' ' * indent})"
        return rest[: m.start()] + rep + rest[close_pos + 1 :]

    p1 = " " * (indent + 5)
    p2 = (" " * (indent + 4)) + ","
    cmt_pad = " " * (indent + 4)
    out_lines: list[str] = []
    seen_active = False
    for raw_ln in inner.splitlines():
        st = raw_ln.strip()
        if not st:
            continue
        if st.startswith("--"):
            out_lines.append(f"{cmt_pad}{st}")
            continue
        cpos = _find_line_comment_start(st)
        code_part = st[:cpos].strip() if cpos != -1 else st
        cmt_part = ("  " + st[cpos:].strip()) if cpos != -1 else ""
        code_clean = code_part.strip().strip(",").strip()
        if not code_clean:
            if cmt_part:
                out_lines.append(f"{cmt_pad}{cmt_part.strip()}")
            continue
        if not seen_active:
            out_lines.append(f"{p1}{code_clean}{cmt_part}")
            seen_active = True
        else:
            out_lines.append(f"{p2}{code_clean}{cmt_part}")
    rep = f"{col_tok} IN (\n" + "\n".join(out_lines) + f"\n{' ' * indent})"
    return rest[: m.start()] + rep + rest[close_pos + 1 :]


def format_delete_stmt(stmt: str, indent: int = 4) -> str:
    raw = fix_gbase_line_comments((stmt or "").strip())
    if not raw:
        return raw
    has_semi = False
    core = raw.rstrip()
    if core.endswith(";"):
        last_ln = core.splitlines()[-1]
        if _find_line_comment_start(last_ln) == -1:
            has_semi = True
            core = core[:-1].rstrip()
    m = re.match(r"^(DELETE\s+FROM\s+[a-zA-Z0-9_.`\"]+)\s*([\s\S]*)$", core, re.IGNORECASE)
    if not m:
        return raw
    head = re.sub(r"\s+", " ", m.group(1)).strip()
    head = re.sub(r"^delete\s+from\b", "DELETE FROM", head, flags=re.IGNORECASE)
    rest = m.group(2).strip()
    if not rest:
        return append_semicolon(head) if has_semi else head
    rest = _format_metric_in_clause(rest, indent=indent)
    rest = re.sub(r"\b(ETL_DATE|METRIC_CODE)\s*=\s*", r"\1 = ", rest, flags=re.IGNORECASE)
    formatted_where = format_where_clause(rest, indent=indent)
    out = f"{head}\n{formatted_where}"
    return append_semicolon(out) if has_semi else out


def _split_sql_stmts_keep_leading_comments(sql: str) -> list[str]:
    """Split SQL into top-level statements by `;` outside strings/comments."""
    stmts: list[str] = []
    buf: list[str] = []
    in_sq = False
    in_dq = False
    in_blk = False
    in_line = False
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_line:
            buf.append(ch)
            if ch == "\n":
                in_line = False
            i += 1
            continue
        if in_blk:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                in_blk = False
                i += 2
                continue
            i += 1
            continue
        if in_sq:
            buf.append(ch)
            if ch == "\\" and nxt:
                buf.append(nxt)
                i += 2
                continue
            if ch == "'" and nxt == "'":
                buf.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if in_dq:
            buf.append(ch)
            if ch == "\\" and nxt:
                buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            in_line = True
            buf.append("--")
            i += 2
            continue
        if ch == "/" and nxt == "*":
            in_blk = True
            buf.append("/*")
            i += 2
            continue
        if ch == "'":
            in_sq = True
            buf.append(ch)
            i += 1
            continue
        if ch == '"':
            in_dq = True
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            s = "".join(buf).strip()
            if s:
                stmts.append(append_semicolon(s))
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    rem = "".join(buf).strip()
    if rem:
        stmts.append(rem)
    return stmts


def _extract_leading_comments(stmt: str) -> tuple[str, str]:
    """Separate leading `--` / `/*...*/` comments from SQL statement body."""
    s = stmt.lstrip()
    lead: list[str] = []
    while s:
        if s.startswith("/*"):
            end = s.find("*/")
            if end == -1:
                break
            lead.append(s[: end + 2])
            s = s[end + 2 :].lstrip()
        elif s.startswith("--"):
            nl = s.find("\n")
            if nl == -1:
                lead.append(s)
                s = ""
            else:
                lead.append(s[:nl])
                s = s[nl + 1 :].lstrip()
        else:
            break
    return "\n".join(lead), s


def _find_top_level_keyword(text: str, kw_regex: str, start: int = 0) -> re.Match[str] | None:
    masked = _mask_strings_and_comments(text)
    rx = re.compile(kw_regex, re.IGNORECASE)
    depth = 0
    i = start
    n = len(masked)
    while i < n:
        ch = masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0:
            m = rx.match(masked, i)
            if m and (i == 0 or not (masked[i - 1].isalnum() or masked[i - 1] == "_")):
                return m
        i += 1
    return None


def _format_from_tail_raw(from_and_tail: str, indent: int = 4) -> str:
    """Format a raw `FROM ... [JOIN ... ON ...] [WHERE ...] [GROUP BY ...] [ORDER BY ...]` clause."""
    raw = fix_gbase_line_comments((from_and_tail or "").strip())
    if not raw:
        return ""
    masked = _mask_strings_and_comments(raw)
    # Locate top-level clauses: FROM, JOINs, ON, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, UNION
    kw_rx = re.compile(
        r"\b("
        r"FROM|LEFT\s+OUTER\s+JOIN|LEFT\s+JOIN|RIGHT\s+OUTER\s+JOIN|RIGHT\s+JOIN|"
        r"INNER\s+JOIN|CROSS\s+JOIN|FULL\s+OUTER\s+JOIN|FULL\s+JOIN|JOIN|"
        r"ON|WHERE|GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|UNION\s+ALL|UNION"
        r")\b",
        re.IGNORECASE,
    )
    hits: list[tuple[int, int, str]] = []
    depth = 0
    i = 0
    n = len(masked)
    while i < n:
        ch = masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0:
            m = kw_rx.match(masked, i)
            if m and (i == 0 or not (masked[i - 1].isalnum() or masked[i - 1] == "_")):
                kw_norm = re.sub(r"\s+", " ", m.group(1).upper())
                hits.append((m.start(), m.end(), kw_norm))
                i = m.end()
                continue
        i += 1
    if not hits:
        return raw

    out: list[str] = []
    for idx, (s, e, kw) in enumerate(hits):
        nxt_s = hits[idx + 1][0] if idx + 1 < len(hits) else len(raw)
        body = raw[e:nxt_s].strip()
        if kw == "FROM" or "JOIN" in kw:
            if body.startswith("("):
                body = format_subquery_block(body, indent=indent)
            out.append(f"{kw} {body}".rstrip())
        elif kw == "ON":
            out.append(format_on_clause(body, indent=indent))
        elif kw == "WHERE":
            out.append(format_where_clause(body, indent=indent))
        elif kw in ("GROUP BY", "ORDER BY"):
            out.append(format_group_order_clause(kw, body, indent=indent))
        elif kw in ("UNION", "UNION ALL"):
            out.append(f"{kw}\n{body}")
        else:
            out.append(f"{kw} {body}".strip())
    return "\n".join(out)


def _format_insert_select_stmt(
    stmt: str,
    default_schema: str = "",
    default_table: str = "",
    col_comments: dict[tuple[str, str], dict[str, str]] | None = None,
    indent: int = 4,
) -> str:
    """Format a standalone `INSERT INTO sch.tbl (cols) SELECT ... FROM ...` statement."""
    raw = fix_gbase_line_comments(stmt.strip())
    has_semi = False
    core = raw.rstrip()
    if core.endswith(";") and _find_line_comment_start(core.splitlines()[-1]) == -1:
        has_semi = True
        core = core[:-1].rstrip()

    m_ins = re.match(r"^INSERT\s+INTO\s+([a-zA-Z0-9_.`\"]+)\s*\(", core, re.IGNORECASE)
    if not m_ins:
        return stmt

    full_tgt = m_ins.group(1).replace('"', "").replace("`", "")
    if "." in full_tgt:
        t_schema, t_table = full_tgt.split(".", 1)
    else:
        t_schema, t_table = default_schema, full_tgt

    # Find matching closing paren of INSERT column list
    masked = _mask_strings_and_comments(core)
    open_pos = m_ins.end() - 1
    depth = 0
    close_pos = -1
    for i in range(open_pos, len(masked)):
        if masked[i] == "(":
            depth += 1
        elif masked[i] == ")":
            depth -= 1
            if depth == 0:
                close_pos = i
                break
    if close_pos == -1:
        return stmt

    ins_cols_raw = core[open_pos + 1 : close_pos]
    raw_col_parts = _split_top_level_commas(ins_cols_raw)
    insert_cols: list[tuple[str, str]] = []
    for part in raw_col_parts:
        clean_c, existing_cmt = _strip_trailing_comments(part)
        # Also strip leading /* ... */ if comment preceded column
        lead_c, clean_c2 = _extract_leading_comments(clean_c)
        c_name = clean_c2.strip().strip('"`')
        if not c_name or not re.match(r"^[a-zA-Z0-9_]+$", c_name):
            return stmt
        cmt = resolve_column_comment(
            t_schema, t_table, c_name,
            tcn=existing_cmt,
            col_comments=col_comments,
        )
        insert_cols.append((c_name, cmt))

    after_ins = core[close_pos + 1 :].lstrip()
    m_sel = re.match(r"^SELECT(\s+DISTINCT)?\b", after_ins, re.IGNORECASE)
    if not m_sel:
        return stmt
    distinct_kw = " DISTINCT" if m_sel.group(1) else ""
    sel_rest = after_ins[m_sel.end() :]

    # If top-level UNION exists, keep safe formatting on first SELECT or skip complex multi-UNION rewrites
    m_union = _find_top_level_keyword(sel_rest, r"UNION(?:\s+ALL)?\b")
    if m_union:
        # Format INSERT column list cleanly, and format each UNION branch's SELECT if column counts match
        branches_raw: list[tuple[str, str]] = []
        rem = after_ins
        while True:
            mu = _find_top_level_keyword(rem, r"UNION\s+ALL\b|UNION\b")
            if not mu:
                branches_raw.append(("", rem.strip()))
                break
            branches_raw.append((re.sub(r"\s+", " ", mu.group(0).upper()), rem[: mu.start()].strip()))
            rem = rem[mu.end() :].strip()

        formatted_branches: list[str] = []
        for idx_b, (u_kw, b_sql) in enumerate(branches_raw):
            fb = _format_select_branch(b_sql, insert_cols, t_schema, t_table, col_comments, indent=indent)
            if fb is None:
                return stmt
            formatted_branches.append(fb)
            if u_kw:
                formatted_branches.append(u_kw)
        out = (
            f"INSERT INTO {full_tgt} (\n"
            f"{format_insert_columns(insert_cols, indent=indent)}\n"
            f")\n"
            + "\n".join(formatted_branches)
        )
        return append_semicolon(out) if has_semi else out

    fb = _format_select_branch(after_ins, insert_cols, t_schema, t_table, col_comments, indent=indent)
    if fb is None:
        return stmt
    out = (
        f"INSERT INTO {full_tgt} (\n"
        f"{format_insert_columns(insert_cols, indent=indent)}\n"
        f")\n"
        f"{fb}"
    )
    return append_semicolon(out) if has_semi else out


def _format_select_branch(
    sel_sql: str,
    insert_cols: list[tuple[str, str]],
    t_schema: str,
    t_table: str,
    col_comments: dict[tuple[str, str], dict[str, str]] | None,
    indent: int = 4,
) -> str | None:
    """Format a single `SELECT ... [FROM ...]` branch matched to `insert_cols`."""
    m_sel = re.match(r"^SELECT(\s+DISTINCT)?\b", sel_sql.strip(), re.IGNORECASE)
    if not m_sel:
        return None
    distinct_kw = " DISTINCT" if m_sel.group(1) else ""
    rest = sel_sql.strip()[m_sel.end() :]
    m_from = _find_top_level_keyword(rest, r"FROM\b")
    if m_from:
        sel_body = rest[: m_from.start()].strip()
        from_tail = rest[m_from.start() :].strip()
    else:
        sel_body = rest.strip()
        from_tail = ""

    raw_exprs = _split_top_level_commas(sel_body)
    if len(raw_exprs) != len(insert_cols):
        return None

    sel_items: list[tuple[str, str, str]] = []
    for raw_ex, (tcol, t_cmt) in zip(raw_exprs, insert_cols):
        # Preserve any leading comment inside raw_ex by folding it into note if needed
        lead_c, ex_body = _extract_leading_comments(raw_ex)
        clean_ex, note = normalize_select_expr(ex_body, tcol)
        if not clean_ex:
            return None
        cmt = resolve_column_comment(
            t_schema, t_table, tcol,
            tcn=t_cmt,
            inline_note=note,
            col_comments=col_comments,
        )
        sel_items.append((clean_ex, tcol, cmt))

    parts = [
        f"SELECT{distinct_kw}",
        format_select_items(sel_items, indent=indent),
    ]
    if from_tail:
        parts.append(_format_from_tail_raw(from_tail, indent=indent))
    return "\n".join(parts)


def format_sql_standard(
    sql_text: str,
    target_schema: str = "",
    target_table: str = "",
    col_comments: dict[tuple[str, str], dict[str, str]] | None = None,
    indent: int = 4,
) -> str:
    """Standardize a full GBase SQL script (DELETE + INSERT..SELECT) while preserving headers & temp DDL."""
    if not (sql_text or "").strip():
        return sql_text or ""
    raw = fix_gbase_line_comments(sql_text)
    stmts = _split_sql_stmts_keep_leading_comments(raw)
    out_stmts: list[str] = []
    for st in stmts:
        lead, body = _extract_leading_comments(st)
        if not body:
            if lead:
                out_stmts.append(lead)
            continue
        up = body.lstrip().upper()
        if up.startswith("DELETE "):
            formatted = format_delete_stmt(body, indent=indent)
        elif up.startswith("INSERT "):
            formatted = _format_insert_select_stmt(
                body,
                default_schema=target_schema,
                default_table=target_table,
                col_comments=col_comments,
                indent=indent,
            )
        else:
            formatted = body
        if lead:
            out_stmts.append(f"{lead}\n{formatted}")
        else:
            out_stmts.append(formatted)
    return "\n\n".join(out_stmts).rstrip() + "\n"
