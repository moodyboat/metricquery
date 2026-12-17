"""Read-only SQL field lineage. Never alters generation inputs or executes SQL."""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from dataclasses import dataclass, field

from . import sql_mapping as sm

# Isolate the pinned, licensed pure Python build from the shared virtualenv.
_vendor = str(Path(__file__).resolve().parent / 'lib' / 'sqlglot-30.0.2.zip')
if _vendor not in sys.path:
    sys.path.insert(0, _vendor)
from sqlglot import exp, parse_one
from sqlglot.dialects.mysql import MySQL
from sqlglot.errors import SqlglotError, ErrorLevel, UnsupportedError
from sqlglot.optimizer.scope import Scope, build_scope, find_all_in_scope
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers


class GBase(MySQL):
    DPIPE_IS_STRING_CONCAT = True

    class Generator(MySQL.Generator):
        TRANSFORMS = {
            **MySQL.Generator.TRANSFORMS,
            exp.ToChar: lambda gen, e: gen.func('TO_CHAR', e.this, e.args.get('format')),
            exp.ToNumber: lambda gen, e: gen.func('TO_NUMBER', e.this, e.args.get('format')),
            exp.Trunc: lambda gen, e: gen.func('TRUNC', e.this, e.args.get('decimals')),
        }


def display_sql(expr):
    try:
        return expr.sql(dialect=GBase, unsupported_level=ErrorLevel.RAISE)
    except UnsupportedError:
        return '中间表达式无法完整展示，请核对脚本原文'


def parse_tree(text):
    # Mask only bare template arguments. Leave quoted values alone.
    source = ''.join('adms_param_' + re.sub(r'\W', '_', m[0])
                     if m.lastgroup == 'word' and m[0].startswith('$'+'{') else m[0]
                     for m in sm._tokens(text))
    return normalize_identifiers(parse_one(source, read=GBase))


def name(value):
    return sm._bare(str(value or '').strip()).upper()


def table_key(table):
    return '.'.join(name(part.name) for part in table.parts)


@dataclass
class Trace:
    sources: list = field(default_factory=list)
    steps: list = field(default_factory=list)
    issues: list = field(default_factory=list)
    codes: list = field(default_factory=list)
    constant: bool = False

    def add(self, other):
        for dest, values in ((self.sources, other.sources), (self.steps, other.steps),
                             (self.issues, other.issues), (self.codes, other.codes)):
            for value in values:
                if value not in dest:
                    dest.append(value)
        return self

    def step(self, label, expression):
        self.steps.append(dict(field=label, expression=expression))
        return self

    def result(self):
        status = ('partial' if self.sources else 'unknown') if self.issues else (
            'resolved' if self.sources else 'constant' if self.constant else 'expression')
        return dict(status=status, sources=self.sources, steps=self.steps,
                    issues=self.issues, codes=self.codes)


def issue(reason):
    return Trace(issues=[reason])


def _terms(expr):
    if isinstance(expr, exp.Paren):
        yield from _terms(expr.this)
    elif isinstance(expr, exp.And):
        yield from _terms(expr.left)
        yield from _terms(expr.right)
    elif isinstance(expr, exp.EQ):
        yield expr


def _code_rule(scope, alias):
    """Bind only literal AND conditions relating to this alias in this scope."""
    root = scope.expression
    rule = dict(alias=alias,standard_no='',ods_sys='',ods_table='',ods_column='')
    inputs = []
    clauses = [j.args.get('on') for j in root.args.get('joins', []) if name(j.this.alias_or_name) == alias]
    if root.args.get('where'):
        clauses.append(root.args['where'].this)
    for clause in clauses:
        for eq in _terms(clause):
            for col, val in ((eq.left, eq.right), (eq.right, eq.left)):
                if not isinstance(col, exp.Column) or name(col.table) != alias:
                    continue
                key = col.name.lower()
                if key in ('standard_no','ods_sys','ods_table','ods_column') and isinstance(val,exp.Literal):
                    if rule[key] and rule[key] != val.this:
                        rule['conflict'] = True
                    rule[key] = val.this
                if key == 'ods_code' and not isinstance(val, exp.Literal):
                    inputs.append(val)
    rule['complete'] = bool(rule['standard_no'] and rule['ods_table'] and rule['ods_column']
                            and not rule.get('conflict'))
    rule['input'] = display_sql(inputs[0]) if len(inputs) == 1 else ''
    return rule, inputs


class Resolver:
    def __init__(self, lookup):
        self.lookup = lookup
        self.catalog = {}
        self.intermediate = {}
        self.memo = {}
        self.projected = {}
        self.busy = set()
        self.rule_entries = {}
        self.rules = []
        self.warnings = []

    def columns(self, table):
        key = table_key(table)
        if key in self.intermediate:
            return list(self.intermediate[key])
        if key not in self.catalog:
            self.catalog[key] = ([name(x) for x in self.lookup(*key.split('.'))]
                                 if key.count('.') == 1 and self.lookup else [])
        return self.catalog[key]

    def projections(self, scope):
        if scope in self.projected:
            return self.projected[scope]
        if scope.union_scopes:
            return self.projections(scope.union_scopes[0])
        out = []
        for expr in scope.expression.selects:
            if not expr.is_star:
                out.append((name(expr.alias_or_name),expr))
                continue
            alias = name(getattr(expr, 'table', ''))
            expanded = []
            for k, (_, src) in scope.selected_sources.items():
                if alias and alias != name(k):
                    continue
                fields = self.labels(src)
                if not fields:
                    raise ValueError('无法核实星号来源 ' + k)
                expanded.extend((f, exp.column(f, table=k)) for f in fields)
            if not expanded:
                raise ValueError('星号没有确定来源')
            out.extend(expanded)
        self.projected[scope] = out
        return out

    def labels(self, src):
        if isinstance(src, exp.Table):
            return self.columns(src)
        if isinstance(src, Scope):
            return [name(x) for x in src.outer_columns] or [k for k, _ in self.projections(src)]
        return []

    def resolve(self, scope, col):
        field = name(col.name)
        if field.startswith('ADMS_PARAM_'):
            return Trace(constant=True)
        alias = name(col.table)
        sources = {name(k): v for k, (_,v) in scope.selected_sources.items()}
        if len(sources)!=len(scope.selected_sources):
            return issue('来源表别名重名 ' + field)
        if not alias:
            if len(sources) == 1:
                alias = next(iter(sources))
            else:
                matches = []
                for k, src in sources.items():
                    labels = self.labels(src)
                    if not labels or field in labels:
                        matches.append(k)
                if len(matches) != 1:
                    return issue('无法唯一确定来源列 ' + field)
                alias = matches[0]
        src = sources.get(alias)
        if isinstance(src, Scope):
            labels = self.labels(src)
            if labels.count(field) != 1:
                return issue(f'{alias}.{field} 的投影缺失或重名')
            return self.output(src, labels.index(field), alias + '.' + field)
        if not isinstance(src, exp.Table):
            return issue(f'未找到来源 {alias}.{field}')
        table = table_key(src)
        if table in self.intermediate:
            return self.intermediate[table].get(field, issue(f'中间表缺少字段 {table}.{field}'))
        ref = table + '.' + field
        out = Trace()
        if self.lookup is None or field in self.columns(src):
            out.sources.append(ref)
        else:
            out.issues.append('实表元数据未核实 ' + ref)
        if table == 'DIM.DIM_CODE_ODS2DW' and field in ('DWD_CODE','DWD_COMMENT'):
            rule, inputs = self.rule_entries[scope,alias]
            out.codes.append(rule)
            if not rule['complete']:
                out.issues.append('转码条件不完整 ' + alias)
            if len(inputs)==1 and all(c.table and name(c.table)!=alias for c in inputs[0].find_all(exp.Column)):
                key = (scope, alias, field)
                if key in self.busy:
                    return issue('转码条件存在循环 ' + alias)
                self.busy.add(key)
                try:
                    out.add(self.expression(scope, inputs[0]))
                    out.step(alias + '.' + field, rule['input'] + ' → ' + rule['standard_no'])
                finally:
                    self.busy.remove(key)
            else:
                out.issues.append('无法唯一确定转码输入 ' + alias)
        return out

    def expression(self, scope, expr):
        out = Trace()
        value = expr.unalias()
        for col in find_all_in_scope(value, exp.Column):
            if not col.is_star:
                out.add(self.resolve(scope, col))
        for sub in scope.subquery_scopes:
            if any(sub.expression is x for x in value.walk()):
                out.add(self.output(sub, 0, '标量子查询'))
        out.constant = isinstance(value, (exp.Null, exp.Literal, exp.Boolean, exp.Parameter, exp.Placeholder))
        return out

    def output(self, scope, pos, label):
        key = (id(scope), pos, label)
        if key in self.memo:
            return self.memo[key]
        if key in self.busy or len(self.busy)>80:
            return issue('存在循环或过深的引用 ' + label)
        self.busy.add(key)
        try:
            if scope.union_scopes:
                result = Trace()
                for i, branch in enumerate(scope.union_scopes, 1):
                    result.add(self.output(branch, pos, f'{label} · 分支 {i}'))
            else:
                items = self.projections(scope)
                if pos >= len(items):
                    return issue('投影字段数不一致 ' + label)
                _, expr = items[pos]
                result = self.expression(scope, expr)
                result.step(label, display_sql(expr.unalias()))
            self.memo[key] = result
            return result
        finally:
            self.busy.remove(key)

    def prepare(self, query):
        self.memo.clear()
        self.projected.clear()
        self.rule_entries.clear()
        scope = build_scope(query)
        if not scope:
            raise ValueError('未找到查询作用域')
        for child in scope.traverse():
            for alias, (_, src) in child.selected_sources.items():
                if isinstance(src, exp.Table) and table_key(src) == 'DIM.DIM_CODE_ODS2DW':
                    binding = _code_rule(child,name(alias))
                    binding[0]['ref_id'] = len(self.rules)+1
                    self.rule_entries[child,name(alias)] = binding
                    self.rules.append(binding[0])
        return scope

    def setup(self, stmt):
        if not re.match(r'^(?:CREATE|DROP|TRUNCATE)\s+(?:TEMPORARY\s+)?TABLE\b',stmt,re.I):
            return
        tree = parse_tree(stmt)
        if isinstance(tree, exp.TruncateTable):
            for table in tree.expressions:
                self.intermediate.pop(table_key(table),None)
            return
        table = tree.this
        definition = table if isinstance(table, exp.Schema) else None
        if definition:
            table = definition.this
        if not isinstance(table, exp.Table):
            return
        key = table_key(table)
        self.intermediate.pop(key, None)
        if not isinstance(tree, exp.Create):
            return
        self.intermediate[key] = {}
        if tree.expression:
            scope = self.prepare(tree.expression)
            labels = ([name(x.name) for x in definition.expressions] if definition
                      else self.labels(scope))
            if not all(labels) or len(set(labels)) != len(labels):
                raise ValueError('中间表字段重名或无别名 ' + key)
            self.intermediate[key] = {col:self.output(scope,i,key+'.'+col) for i,col in enumerate(labels)}

    def group(self, block, rows, tables, cte):
        meta = json.loads(block['STMT_CONTENT'])
        if meta.get('values'):
            return [Trace(constant=True) for _ in rows]
        sql = sm.render(dict(block,STMT_CONTENT=json.dumps(dict(meta,expanded=None))),rows,tables)
        if meta.get('wrapper_open'):
            sql = sql.replace(meta['wrapper_open'], '', 1)
        if meta.get('wrapper_end'):
            sql = sql[:-len(meta['wrapper_end'])]
        if block['STMT_CODE']=='MAPPING_UNION':
            sql = cte + ' ' + sql[len(meta['op']):].strip()
        tree = parse_tree(sql)
        if isinstance(tree,exp.Update):
            table = tree.this
            tree = exp.select(*(expr.expression.copy() for expr in tree.expressions)).from_(table.copy())
        if isinstance(tree,(exp.Insert,exp.Create)):
            tree = tree.expression
        scope = self.prepare(tree)
        if len(self.projections(scope))!=len(rows):
            raise ValueError('投影数量和映射不一致')
        return [self.output(scope,i,name(m['TARGET_COLUMN'])) for i,m in enumerate(rows)]


def analyze(blocks, maps, sources, lookup):
    """Return annotations keyed by statement ID and ordinal. Original rows stay intact."""
    resolver = Resolver(lookup)
    groups = {}
    cte = ''
    for block in blocks:
        sid = block['ID']
        rows = maps.get(sid, [])
        try:
            if block['STMT_CODE'] == 'SYNC_STEP':
                resolver.setup(block['STMT_CONTENT'])
                continue
            if not sm.managed(block):
                continue
            if block['STMT_CODE']!='MAPPING_UNION':
                cte = json.loads(block['STMT_CONTENT']).get('cte','')
            traces = resolver.group(block,rows,sources.get(sid,[]),cte)
            target = '.'.join(name(block[k]) for k in ('TARGET_SCHEMA','TARGET_TABLE'))
            if target in resolver.intermediate or target.startswith('TMP.'):
                target_fields = resolver.intermediate.setdefault(target,{})
                for m, trace in zip(rows,traces):
                    col = name(m['TARGET_COLUMN'])
                    target_fields.setdefault(col,Trace()).add(trace).step(target+'.'+col, m['TRANS_RULE'])
            for row,trace in zip(rows,traces):
                if trace.steps and trace.steps[-1]['field'] == name(row['TARGET_COLUMN']):
                    trace.steps[-1] = dict(field=trace.steps[-1]['field'],expression=row['TRANS_RULE'])
            groups[sid] = [trace.result() for trace in traces]
        except (SqlglotError,ValueError,RecursionError,IndexError) as exc:
            reason = f'第 {block.get("ORDINAL",sid)} 段无法完整解析 · {str(exc).splitlines()[0][:140]}'
            resolver.warnings.append(reason)
            groups[sid] = [issue(reason).result() for m in rows]
    return dict(groups=groups, rules=resolver.rules, warnings=resolver.warnings)
