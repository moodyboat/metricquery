"""Optional, read-only Yuanqi review of multi-input projection expressions."""
import http.client
import json
import re

import config
import sql_mapping

_ROLES = {"取值", "条件", "分组", "排序", "多用途", "不确定"}
_ALLOWED = set("CASE WHEN THEN ELSE END AND OR NOT NULL IS IN BETWEEN LIKE IF IFNULL COALESCE NVL NULLIF SUM COUNT AVG MAX MIN ROW_NUMBER RANK OVER PARTITION BY ORDER ASC DESC DISTINCT AS CAST ROUND".split())


def _masked(rule, tables, refs):
    # Only transmit an allowlist of SQL operators, keywords and local numbers.
    parts = []
    toks = sql_mapping.signature(rule)
    i = 0
    while i < len(toks):
        token = toks[i]
        if i + 2 < len(toks) and toks[i+1] == '.':
            candidate = sql_mapping.references(''.join(toks[i:i+3]), tables)
            key = '.'.join(filter(None, candidate[0])).upper() if candidate else ''
            parts.append('C' + str(refs.index(key)) if key in refs else '?')
            i += 3
        else:
            parts.append(token if token in _ALLOWED or re.fullmatch(r'[=<>!+*/(),%|-]{1,2}', token) else '?')
            i += 1
    return ' '.join(parts)


def _request(inputs):
    token = config._env("ADMS_YUANQI_TOKEN")
    if not token:
        raise ValueError("未配置 AI 桥接凭据")
    conn = http.client.HTTPConnection("127.0.0.1", 8921, timeout=35)
    instruction = ("按输入顺序分析每个 SQL 表达式。按 C0,C1,…的下标顺序为每个来源字段选择一个角色，"
                   "只能选取值、条件、分组、排序、多用途、不确定。只输出 JSON 二维数组，如 [[\"条件\",\"取值\"]]。")
    payload = dict(model="CYBGXT", stream=False, temperature=0, messages=[
        {"role": "system", "content": instruction},
        {"role": "user", "content": json.dumps(inputs)}])
    try:
        conn.request("POST", "/v1/chat/completions", json.dumps(payload).encode(),
                     {"Content-Type": "application/json", "Authorization": "Bearer " + token})
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError(f"AI 桥接返回 HTTP {response.status}")
        message = json.loads(response.read(131072))['choices'][0]['message']['content']
        return json.loads(message)
    except (OSError, http.client.HTTPException, KeyError, TypeError, IndexError, json.JSONDecodeError) as exc:
        raise ValueError("AI 桥接请求失败或未返回有效的字段角色，请检查桥接服务") from exc
    finally:
        conn.close()


def annotate(blocks):
    rows, inputs = [], []
    for block in blocks:
        for m in block['mappings']:
            refs = [s.upper() for s in m['references']]
            if len(refs) > 1:
                rows.append(m)
                inputs.append(_masked(m['TRANS_RULE'], block['tables'], refs))
    if not rows:
        raise ValueError("未检测到可分析的多字段表达式")
    if len(rows) > 40 or sum(map(len, inputs)) > 12000:
        raise ValueError("多字段表达式过多，请分段预览")
    result = _request(inputs)
    if not isinstance(result, list) or len(result) != len(rows) or any(
            not isinstance(labels, list) or len(labels) != len(row['references']) or
            any(not isinstance(label, str) or label not in _ROLES for label in labels)
            for row, labels in zip(rows, result)):
        raise ValueError("AI 桥接返回的角色与字段不匹配，未采纳")
    for row, labels in zip(rows, result):
        row['suggested_roles'] = labels
