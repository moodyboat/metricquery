"""Reverse-engineer GBase DML into editable ADMS blocks. No SQL execution."""
from __future__ import annotations

import json
from functools import lru_cache
import re
from dataclasses import dataclass


class TargetTableMissing(ValueError):
    """INSERT 目标表在可读 GBase 中不存在（疑似已删除），该流程不纳入同步。"""

# Keep quoted values opaque even when they contain comments, delimiters or SQL.
_LEX = re.compile(
    r"""(?P<space>\s+)|(?P<comment>--[^\r\n]*|/\*[\s\S]*?\*/)"""
    r"""|(?P<quoted>'(?:''|\\[\s\S]|[^'\\])*'|"(?:""|\\[\s\S]|[^"\\])*"|`(?:``|[^`])*`)"""
    r"""|(?P<bad>['"`]|/\*)|(?P<word>\$\{[^{}]*\}|[\w$]+)"""
    r"""|<=>|<>|!=|<=|>=|\|\||&&|:=|<<|>>|."""
)
_IDENT = r'(?:[\w$]+|`[^`]+`|"[^"]+"|\$\{[\w.]+\})'
_NAME = rf'{_IDENT}(?:\s*\.\s*{_IDENT})?'
_CODES = {"MAPPING_INSERT", "MAPPING_UNION", "MAPPING_UPDATE", "MAPPING_VALUES", "MAPPING_VIEW"}


def managed(block):
    return block.get("STMT_CODE") in _CODES


def _tokens(sql):
    for match in _LEX.finditer(sql):
        if match.lastgroup == 'bad':
            raise ValueError(f"引号或注释未闭合，位置 {match.start() + 1}")
        yield match


def signature(sql):
    """Ignore only layout, ordinary comments, unquoted case and final semicolon."""
    items = []
    for m in _tokens(sql):
        if m.lastgroup == 'space' or (m.lastgroup == 'comment' and not m[0].startswith(('/*+', '/*!'))):
            continue
        if m[0] == ';' and (not items or items[-1] == ';'):
            continue  # empty top-level statements carry no SQL
        items.append(m[0].upper() if m.lastgroup == 'word' and not m[0].startswith('$') else m[0])
    if items and items[-1] == ';':
        items.pop()
    return items


def _clean(sql):
    out = []
    for m in _tokens(sql):
        if m.lastgroup == 'comment':
            if m[0].startswith(('/*+', '/*!')):
                raise ValueError("含执行提示或条件注释，不能丢弃，请核对后再拆解")
            out.append(' ')
        else:
            out.append(m[0])
    return ''.join(out).strip()


@dataclass(frozen=True)
class Token:
    key: str
    start: int
    end: int


def _top(sql):
    depth = 0
    for m in _tokens(sql):
        if m.lastgroup in ('space', 'comment'):
            continue
        if m[0] == '(':
            if depth == 0:
                start = m.start()
            depth += 1
        elif m[0] == ')':
            depth -= 1
            if depth < 0:
                raise ValueError("多余的右括号")
            if not depth:
                yield Token('()', start, m.end())
        elif not depth:
            yield Token(m[0].upper(), m.start(), m.end())
    if depth:
        raise ValueError("括号未闭合")


def _split(sql, delimiter=','):
    pos = 0
    for token in _top(sql):
        if token.key == delimiter:
            yield sql[pos:token.start].strip()
            pos = token.end
    yield sql[pos:].strip()


def _cut(sql, keys):
    for token in _top(sql):
        if token.key in keys:
            return sql[:token.start].strip(), token.key, sql[token.end:].strip()
    return sql.strip(), '', ''


def _name(text):
    if not re.fullmatch(_NAME, text):
        raise ValueError("无法唯一识别表名或列名")
    parts = re.findall(_IDENT, text)
    return (parts[0] if len(parts) == 2 else ''), parts[-1]


def _bare(s):
    return s.strip('`"')


def _tables(text):
    if not text:
        return [], []
    tokens = list(_top(text))
    pieces, start, op = [], 0, ''
    for i, token in enumerate(tokens):
        if token.key not in ('JOIN', ','):
            continue
        j = i
        if token.key == 'JOIN':
            if j and tokens[j-1].key == 'OUTER':
                j -= 1
            if j and tokens[j-1].key in ('LEFT', 'RIGHT', 'FULL', 'CROSS', 'INNER'):
                j -= 1
        pieces.append((op, text[start:tokens[j].start].strip()))
        op = ' '.join(t.key for t in tokens[j:i+1])
        start = token.end
    pieces.append((op, text[start:].strip()))
    tables, as_flags = [], []
    for idx, (join, piece) in enumerate(pieces, 1):
        src, kw, cond = _cut(piece, {'ON', 'USING'})
        if kw and not cond:
            raise ValueError(f"第 {idx} 个来源缺少关联条件")
        if kw == 'USING':
            cond = 'USING ' + cond
        sub = src.startswith('(')
        end = next(_top(src)).end if sub else 0
        if sub:
            match = re.fullmatch(rf'(?:(?:(AS)\s+)?({_IDENT}))?', src[end:].strip(), re.I)
        else:
            match = re.fullmatch(rf'({_NAME})(?:\s+(?:(AS)\s+)?({_IDENT}))?', src, re.I)
        if not match:
            raise ValueError(f"第 {idx} 个来源无法拆出表和别名")
        alias = match.groups()[-1] or ''
        as_flags.append(bool(match.groups()[-2]))
        tables.append(dict(TABLE_NAME=src[:end] if sub else match[1], ALIAS_NAME=alias,
                           TABLE_DESC='', JOIN_TYPE=join, RELATION_CONDITION=cond,
                           GROUP_BY_CONDITION='', ORDINAL=idx))
    return tables, as_flags


def references(rule, tables):
    """Return only references attributable to this scope. Do not guess through subqueries."""
    lookup = {}
    for t in tables:
        name = t['TABLE_NAME']
        schema, table = ('', '') if name.startswith('(') else _name(name)
        alias = t.get('ALIAS_NAME') or table
        if alias:
            lookup[_bare(alias).upper()] = (_bare(schema), _bare(table or alias))
    refs = []
    body = _cut(rule, {'AS'})[0]
    if re.fullmatch(_IDENT, body) and len(tables) == 1 and lookup:
        if body.upper() not in ('NULL', 'TRUE', 'FALSE', 'CURRENT_DATE', 'CURRENT_TIMESTAMP', 'SYSDATE') and not body[0].isdigit() and not body.startswith(('$','"')):
            return [(*next(iter(lookup.values())), _bare(body))]
    toks = [m[0] for m in _tokens(body) if m.lastgroup not in ('space', 'comment')]
    if any(x.upper() == 'SELECT' for x in toks):
        return []
    if len(tables) == 1 and lookup and tables[0]['TABLE_NAME'].startswith('('):
        cols = _projected_names(tables[0]['TABLE_NAME'])
        for i, name in enumerate(toks):
            if (i and toks[i-1] == '.') or (i+1 < len(toks) and toks[i+1] in ('(', '.')):
                continue
            column = cols.get(_bare(name).upper())
            if column and not name.startswith(("'", '"')):
                ref = (*next(iter(lookup.values())), column)
                if ref not in refs:
                    refs.append(ref)
    for i in range(len(toks) - 2):
        prefix, dot, column = toks[i:i+3]
        key = _bare(prefix).upper()
        if dot == '.' and key in lookup and re.fullmatch(_IDENT, column):
            ref = (*lookup[key], _bare(column))
            if ref not in refs:
                refs.append(ref)
    return refs


def _fields(columns, expressions, tables):
    if not columns or len(columns) != len(expressions):
        raise ValueError(f"目标列 {len(columns)} 个，表达式 {len(expressions)} 个，不能按顺序对应")
    rows = []
    for i, (col, expr) in enumerate(zip(columns, expressions), 1):
        if not expr or not re.fullmatch(_IDENT, col):
            raise ValueError(f"第 {i} 列缺少列名或表达式")
        refs = references(expr, tables)
        schema, table, column = refs[0] if len(refs) == 1 else ('', '', '')
        rows.append(dict(TARGET_COLUMN=col, TARGET_COLUMN_CN_NAME='', TARGET_COLUMN_DATA_TYPE='',
                         TARGET_COLUMN_IS_PK='N', TRANS_RULE=expr, SOURCE_SCHEMA=schema,
                         SOURCE_TABLE=table, SOURCE_COLUMN=column, SOURCE_COLUMN_CN_NAME='',
                         DATA_TRANS_CODE='', GROUP_FLAG='', ORDINAL=i, references=['.'.join(filter(None, r)) for r in refs]))
    if len({_bare(c).upper() for c in columns}) != len(columns):
        raise ValueError("目标列重名")
    return rows


def _block(code, target, columns, expressions, tables, tail, meta):
    schema, table = _name(target)
    return dict(stmt_code=code, stmt_type='MAPPING', target_schema=schema, target_table=table,
                stmt_desc=f"{code[8:]} · {table}", end_proc_stmt=tail,
                stmt_content=json.dumps(meta, ensure_ascii=False, separators=(',', ':')),
                distinct_flag='Y' if meta.get('select') == 'DISTINCT' else '',
                mappings=_fields(columns, expressions, tables), tables=tables)


_TAIL = {'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT', 'QUALIFY'}


def _tail(text):
    body, kw, rest = _cut(text, _TAIL)
    return body, (kw + ' ' + rest).strip()


@lru_cache(maxsize=128)
def _projected_names(src):
    try:
        return {_bare(c).upper(): _bare(c) for c in _derived_columns(src)}
    except ValueError:
        # A derived table with anonymous projections has no reliable name list.
        return {}


def _derived_columns(src):
    # An expanded star is editable only when every projected name is unambiguous.
    projection, sep, _ = _cut(src[1:-1].strip(), {'FROM'})
    if not sep or not re.match(r'SELECT\s', projection, re.I):
        raise ValueError("派生表无法核实字段顺序")
    projection = re.sub(r'^SELECT\s+(?:(?:ALL|DISTINCT)\s+)?', '', projection, flags=re.I)
    cols = []
    for part in _split(projection):
        body, _, name = _cut(part, {'AS'})
        if not name and re.fullmatch(_NAME, body):
            name = _name(body)[1]
        if not re.fullmatch(_IDENT, name):
            raise ValueError("派生表星号需要明确投影列名")
        cols.append(name)
    if len({_bare(c).upper() for c in cols}) != len(cols):
        raise ValueError("派生表投影列重名")
    return cols


def _insert(stmt, resolve):
    match = re.match(rf'INSERT\s+INTO\s+({_NAME})', stmt, re.I)
    if not match:
        raise ValueError("需要 INSERT INTO 目标表")
    target = match[1]
    text = stmt[match.end():].strip()
    head = next(_top(text), None)
    implicit = not head or head.key != '()'
    if implicit:
        if not head or head.key not in ('SELECT', 'WITH'):
            raise ValueError("仅支持 INSERT INTO ... SELECT")
        cols = resolve(target)
    else:
        cols = list(_split(text[1:head.end-1]))
        text = text[head.end:].strip()
    if not cols:
        raise TargetTableMissing(f"目标表 {target} 在 ADMS 可读的 GBase 中不存在（疑似已删除），不纳入同步；如确认废弃请在开发平台删除该流程")
    if re.match(r'VALUES\b', text, re.I):
        for i, values in enumerate(_split(text[6:].strip())):
            if [t.key for t in _top(values)] != ['()']:
                raise ValueError("VALUES 每行必须为一个完整元组")
            yield _block('MAPPING_VALUES' if i else 'MAPPING_INSERT', target, cols,
                         list(_split(values[1:-1])), [], '',
                         dict(values=True, qualified=bool(_name(target)[0])))
        return
    cte = ''
    if re.match(r'WITH\b', text, re.I):
        cte, sep, query = _cut(text, {'SELECT'})
        if not sep or not cte.endswith(')'):
            raise ValueError("WITH 缺少完整定义或主查询")
        text = 'SELECT ' + query
    # Preserve an outer SELECT * verbatim while mapping each inner UNION branch.
    wrap = re.match(rf'(SELECT\s*\*\s*FROM\s*)\(', text, re.I)
    wrapper = ''
    if wrap:
        closing = next(t.end for t in _top(text) if t.key == '()')
        suffix = text[closing:].strip()
        if re.fullmatch(rf'(?:AS\s+)?{_IDENT}', suffix, re.I):
            wrapper = ') ' + suffix
            text = text[wrap.end():closing-1].strip()
    op = ''
    while True:
        branch, union, rest = _cut(text, {'UNION', 'EXCEPT', 'INTERSECT'})
        if union and union != 'UNION':
            raise ValueError(f"暂不支持顶层 {union}")
        sel = re.match(r'SELECT\s+(?:(DISTINCT|ALL)\s+)?', branch, re.I)
        if not sel:
            raise ValueError("未找到 INSERT 对应的 SELECT")
        data, sep, from_part = _cut(branch[sel.end():], {'FROM'})
        if not sep or not from_part:
            raise ValueError("缺少 FROM 来源表，常量查询请写 FROM DUAL")
        from_part, tail = _tail(from_part)
        tables, as_flags = _tables(from_part)
        if not tables:
            raise ValueError("未识别到 SELECT 来源表")
        exprs = list(_split(data))
        meta = dict(op=op, select=(sel[1] or '').upper(), qualified=bool(_name(target)[0]),
                    as_flags=as_flags)
        if implicit:
            meta['implicit'] = cols
        if cte and not op:
            meta['cte'] = cte
        if wrapper:
            if not op:
                meta['wrapper_open'] = 'SELECT * FROM ('
            if not union:
                meta['wrapper_end'] = wrapper
        stars = [i for i,e in enumerate(exprs) if re.fullmatch(rf'(?:{_IDENT}\s*\.\s*)?\*', e)]
        if stars:
            if len(stars) != 1 or len(tables) != 1:
                raise ValueError("多来源星号需要明确投影列")
            pos = stars[0]
            star = exprs[pos]
            alias = star.rsplit('.', 1)[0].strip() if '.' in star else ''
            src = tables[0]['TABLE_NAME']
            if alias and alias.upper() != (tables[0]['ALIAS_NAME'] or _name(src)[1]).upper():
                raise ValueError("星号限定符与源表不一致")
            source_cols = _derived_columns(src) if src.startswith('(') else resolve(src)
            if not source_cols:
                raise ValueError(f"无法核实 {src} 星号字段顺序")
            meta['star'] = star
            meta['projection'] = exprs[:]
            exprs[pos:pos+1] = [(alias+'.' if alias else '') + c for c in source_cols]
            meta['expanded'] = exprs
        yield _block('MAPPING_UNION' if op else 'MAPPING_INSERT', target, cols, exprs, tables, tail, meta)
        if not union:
            break
        modifier = re.match(r'(ALL|DISTINCT)\b\s*', rest, re.I)
        op = 'UNION' + (' ' + modifier[1].upper() if modifier else '')
        text = rest[modifier.end():] if modifier else rest


def _update(stmt):
    sources, _, rest = _cut(stmt[6:].strip(), {'SET'})
    tables, as_flags = _tables(sources)
    if not tables or not rest:
        raise ValueError("UPDATE 缺少目标表或 SET")
    lhs = tables[0]
    assignments, tail = _tail(rest)
    columns, rules, prefixes = [], [], {}
    for item in _split(assignments):
        col, _, rule = _cut(item, {'='})
        if re.fullmatch(rf'{_NAME}\s*\.\s*{_IDENT}', col):
            alias, label = (part.strip() for part in col.rsplit('.', 1))
            expected = lhs['ALIAS_NAME'] or lhs['TABLE_NAME']
        else:
            alias, label = _name(col)
            expected = lhs['ALIAS_NAME'] or _name(lhs['TABLE_NAME'])[1]
        if alias and alias.upper() != expected.upper():
            raise ValueError("不支持一条 UPDATE 更新多个表")
        if alias:
            prefixes[label] = alias
        columns.append(label)
        rules.append(rule)
    return _block('MAPPING_UPDATE', lhs['TABLE_NAME'], columns, rules, tables, tail,
                  dict(prefixes=prefixes, as_flags=as_flags))


_VIEW = re.compile(rf'(CREATE\s+(?:OR\s+REPLACE\s+)?VIEW)\s+({_NAME})\s+AS\s+(SELECT\b[\s\S]*)', re.I)


def _view(match, resolve):
    kind, target, query = match.groups()
    cols = _derived_columns('(' + query + ')')
    for p in _insert('INSERT INTO ' + target + '(' + ','.join(cols) + ') ' + query, resolve):
        if p['stmt_code'] == 'MAPPING_INSERT':
            meta = json.loads(p['stmt_content'])
            meta['view'] = kind
            p.update(stmt_code='MAPPING_VIEW', stmt_desc='VIEW · ' + p['target_table'],
                     stmt_content=json.dumps(meta, ensure_ascii=False))
        yield p


def parse(sql, resolve=lambda name: []):
    blocks = []
    for i, stmt in enumerate(_split(_clean(sql), ';'), 1):
        if not stmt:
            continue
        try:
            keys = [t.key for t in _top(stmt)]
            if any(x in keys[1:] for x in ('INSERT', 'UPDATE', 'MERGE')):
                raise ValueError("存在未分隔的写入语句或嵌套 DML")
            if keys[0] == 'INSERT':
                blocks.extend(_insert(stmt, resolve))
            elif keys[0] == 'UPDATE':
                blocks.append(_update(stmt))
            elif keys[0] == 'CREATE' and (view := _VIEW.fullmatch(stmt)):
                blocks.extend(_view(view, resolve))
            elif keys[0] in ('WITH', 'DELETE', 'TRUNCATE', 'USE', 'SET', 'DROP', 'CREATE', 'SELECT', 'ALTER', 'ANALYZE'):
                blocks.append(dict(stmt_code='SYNC_STEP', stmt_type='SQL', stmt_desc=keys[0],
                                   stmt_content=stmt, end_proc_stmt='', mappings=[], tables=[]))
            else:
                raise ValueError("仅接受可识别的 SQL 语句，不能直接纳管 Shell 或未支持的写入语法")
        except TargetTableMissing:
            raise
        except ValueError as exc:
            raise ValueError(f"第 {i} 条语句拆解失败，{exc}") from exc
    if not any(b['mappings'] for b in blocks):
        raise ValueError("该脚本无可纳管的写入目标（INSERT/UPDATE/视图），多为报表查询、表结构导出或 Shell，无需从开发同步")
    for n, b in enumerate(blocks, 1):
        b['ordinal'] = n
    return blocks


def render(block, mappings, tables):
    """Only syntax flags live on the block. SQL is generated from the editable rows."""
    meta = json.loads(block['STMT_CONTENT'])
    if not mappings or (not tables and not meta.get('values')):
        raise ValueError("同步映射及来源表不能为空")
    code = block['STMT_CODE']
    cols = [str(m.get('TARGET_COLUMN') or '').strip() for m in mappings]
    exprs = [str(m.get('TRANS_RULE') or '').strip() for m in mappings]
    if not all(exprs) or not all(re.fullmatch(_IDENT, c) for c in cols):
        raise ValueError("映射列名或表达式为空，或列名无效")
    if len({_bare(c).upper() for c in cols}) != len(cols):
        raise ValueError("映射目标列重复")
    lines = []
    if code == 'MAPPING_INSERT':
        prefix = (block['TARGET_SCHEMA'] + '.') if meta['qualified'] else ''
        lines.append('INSERT INTO ' + prefix + block['TARGET_TABLE'])
        if meta.get('implicit') != cols:
            lines.append('(\n     ' + '\n    ,'.join(cols) + '\n)')
    elif code == 'MAPPING_VIEW':
        prefix = (block['TARGET_SCHEMA'] + '.') if meta['qualified'] else ''
        if cols != _derived_columns('(SELECT ' + ','.join(exprs) + ' FROM DUAL)'):
            raise ValueError("视图目标字段名必须和表达式别名一致")
        lines.append(meta['view'] + ' ' + prefix + block['TARGET_TABLE'] + ' AS')
    elif code == 'MAPPING_UNION':
        lines.append(meta['op'])
    if meta.get('values'):
        if tables or block.get('END_PROC_STMT'):
            raise ValueError("常量行不支持附加来源表或条件")
        lines.append(('VALUES ' if code == 'MAPPING_INSERT' else ', ') + '(' + ', '.join(exprs) + ')')
        return '\n'.join(lines)
    for key in ('cte', 'wrapper_open'):
        if meta.get(key):
            lines.append(meta[key])
    if code != 'MAPPING_UPDATE':
        lines.append(('SELECT ' + meta['select']).rstrip())
        if meta.get('expanded') == exprs:
            exprs = meta.get('projection') or [meta['star']]
        lines.append('     ' + '\n    ,'.join(exprs))
    tail = (block.get('END_PROC_STMT') or '').strip()
    for i, table in enumerate(tables):
        op = table.get('JOIN_TYPE') or 'LEFT JOIN'
        if i == 0:
            op = 'UPDATE' if code == 'MAPPING_UPDATE' else 'FROM'
        part = op + ' ' + table['TABLE_NAME']
        alias = table.get('ALIAS_NAME')
        if alias:
            part += (' AS ' if i < len(meta['as_flags']) and meta['as_flags'][i] else ' ') + alias
        cond = (table.get('RELATION_CONDITION') or '').strip()
        if cond:
            if not i:
                if tail:
                    raise ValueError("主表条件请合并到已有 WHERE 中")
                tail = cond if re.match(r'WHERE\b', cond, re.I) else 'WHERE ' + cond
            else:
                part += (' ' if re.match(r'USING\b', cond, re.I) else ' ON ') + cond
        lines.append(part)
    if code == 'MAPPING_UPDATE':
        update_schema, update_table = _name(tables[0]['TABLE_NAME'])
        if update_table != block['TARGET_TABLE'] or (update_schema and update_schema != block['TARGET_SCHEMA']):
            raise ValueError("不能通过编辑来源表更换 UPDATE 写入目标")
        assignments = []
        for c, expr in zip(cols, exprs):
            prefix = meta['prefixes'].get(c)
            assignments.append(((prefix + '.') if prefix else '') + c + ' = ' + expr)
        lines.append('SET ' + '\n    ,'.join(assignments))
    if tail:
        lines.append(tail)
    if meta.get('wrapper_end'):
        lines.append(meta['wrapper_end'])
    return '\n'.join(lines)


def render_job(blocks, maps, sources):
    statements = []
    previous = None
    for block in blocks:
        sid = block['ID']
        if block['STMT_CODE'] == 'SYNC_STEP':
            statements.append(block['STMT_CONTENT'])
            previous = None
            continue
        if not managed(block):
            raise ValueError("不能混用导入脚本与算法模板，请在 SQL 编辑器统一保存")
        fields = maps.get(sid, [])
        sql = render(block, fields, sources.get(sid, []))
        identity = (block.get('TARGET_SCHEMA'), block['TARGET_TABLE'], [r['TARGET_COLUMN'] for r in fields])
        if block['STMT_CODE'] in ('MAPPING_UNION','MAPPING_VALUES'):
            if previous != identity:
                raise ValueError("UNION 或 VALUES 分支与主映射的目标字段或顺序不同，请在 SQL 编辑器统一修改")
            statements[-1] += '\n' + sql
        else:
            statements.append(sql)
        previous = identity if block['STMT_CODE'] != 'MAPPING_UPDATE' else None
    if not any(managed(b) for b in blocks):
        raise ValueError('缺少写入映射')
    return ';\n\n'.join(statements) + ';\n'


def bundle(parsed, schema):
    blocks, maps, sources = [], {}, {}
    for i, p in enumerate(parsed, 1):
        blocks.append(dict(ID=i, STMT_CODE=p['stmt_code'], STMT_TYPE=p['stmt_type'],
                           STMT_CONTENT=p['stmt_content'], END_PROC_STMT=p['end_proc_stmt'],
                           TARGET_SCHEMA=p.get('target_schema') or schema, TARGET_TABLE=p.get('target_table'),
                           ORDINAL=i))
        maps[i], sources[i] = p['mappings'], p['tables']
    return blocks, maps, sources


def shell_sections(script):
    """Read SQL heredocs as data only. Never run shell or concatenate mutually exclusive branches."""
    sections = []
    marker = re.compile(r"(?m)^[ \t]*(?:cat\b|[\w./$-]*gbase\b|mysql\b)[^\n]*?<<-?\s*['\"]?(\w+)['\"]?[^\n]*\n")
    pos = 0
    while True:
        start = marker.search(script, pos)
        if not start:
            break
        label = start[1]
        end = re.compile(r'(?m)^[ \t]*' + re.escape(label) + r'[ \t]*\r?$').search(script, start.end())
        if not end:
            raise ValueError("调度 SQL 未找到结束标记")
        body = script[start.end():end.start()].strip()
        pos = end.end()
        if re.search(r'(?im)^\s*(?:INSERT\s+INTO|UPDATE\s+|DELETE\s+FROM|CREATE\s+|USE\s+|TRUNCATE\s+)', body):
            sections.append(dict(label=label, sql=body))
    if not sections and re.match(r'(?i)^(INSERT|DELETE|UPDATE|CREATE|USE|TRUNCATE|SET|SELECT|DROP)\b', _clean(script) if not script.lstrip().startswith('#!') else ''):
        sections.append(dict(label='SQL', sql=script.strip()))
    return sections
