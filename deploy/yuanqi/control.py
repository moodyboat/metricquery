from flow import *
import pg_flow, pg_semantics, re
import os, hashlib, hmac, socket, time, datetime, traceback, uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from functools import partial

ds = "dapdsmpdb.t_ds_"
dd = "dapddpdb.t_algorithm_"
ex = "dapexchangedb.t_task_info"
das = "dapdataapidb.api_"
project = 43000001
tenant = 430


def dump(x):
    return json.dumps(x, default=str, ensure_ascii=False, separators=(",", ":"))


def get(c, st, *a):
    c.execute(st, a)
    return c.fetchone() or {}


def add(c, t, values):
    c.execute(
        "insert into "
        + t
        + " ("
        + ",".join(chr(96) + k + chr(96) for k in values)
        + ") values ("
        + ",".join(["%s"] * len(values))
        + ")",
        list(values.values()),
    )
    return c.lastrowid


def port(n):
    try:
        with socket.create_connection(("127.0.0.1", n), timeout=0.25):
            return True
    except OSError:
        return False


def ports():
    return {
        k: port(p)
        for k, p in dict(
            mysql=3306,
            redis=6379,
            zookeeper=2181,
            nacos=8848,
            ddp=9105,
            query=9107,
            executor=9106,
            master=5678,
            worker=1234,
            api=12345,
            das=9188,
            das_core=8889,
            exchange=9980,
            auth=5000,
            portal_gateway=9101,
        ).items()
    }


def key(k):
    n = 3103 if k == "lending" else DATASETS[k]
    return n, "mq_" + k + "_daily", 4300000000 + n, 4400000000 + n


def cuid(name):
    return uuid.uuid5(uuid.NAMESPACE_URL, "hu-lab/" + name).hex


def deploy(c, k, owner=1):
    pg = k == "lending"
    engine = "PostgreSQL" if pg else "MySQL"
    n, name, pc, tc = key(k)
    now = datetime.datetime.now().replace(microsecond=0)
    dates = dict(create_time=now, update_time=now)
    if get(c, "select id from " + dd + "flow where id=%s", cuid(name)):
        return "exists"
    if not pg and not get(c, "select count(*) n from source where dataset=%s", k)["n"]:
        raise ValueError("source_unavailable")
    task = dict(
        task_name=name,
        task_type="DB2DB" if pg else "TABLE2TABLE",
        task_mode="BATCH",
        src_datasource_type="MYSQL",
        src_datasource_id="mq_lab_source",
        src_datasource_name="mq_lab",
        src_entities=dump(["source"]),
        tar_datasource_type="MYSQL",
        tar_datasource_id="mq_lab_target",
        tar_datasource_name="mq_lab",
        tar_entities=dump(["landing"]),
        plugins=dump(
            {
                "source": "source",
                "target": "landing",
                "dataset": k,
                "columns": ["dataset", "seq", "biz_date", "org", "amount"],
            }
        ),
        description="HU MySQL lab",
        version="1",
        project_id=str(project),
        tenant_id="bdap",
        create_user_name="mq_lab",
        **dates,
    )
    if pg:
        task.update(
            src_datasource_type="POSTGRESQL",
            src_datasource_id="hu_business",
            src_datasource_name="hu_business",
            src_entities=dump([x["source"] for x in pg_flow.MAPPING]),
            tar_datasource_type="POSTGRESQL",
            tar_datasource_id="hu_dw",
            tar_datasource_name="hu_dw",
            tar_entities=dump([x["target"] for x in pg_flow.MAPPING]),
            plugins=dump(pg_flow.MAPPING),
            description="HU 信贷全量快照与主键合并",
        )
    add(c, ex, dict(id=cuid(name + "ex"), **task))
    add(c, ex + "_version", dict(id=cuid(name + "ex1"), task_id=cuid(name + "ex"), version_sort=1, **task))
    alg = get(c, "select id from " + dd + "info where name=%s and program='GENERAL_SQL_ALG'", engine)["id"]
    f, node, v = cuid(name), cuid(name + "node"), cuid(name + "v1")
    canvas = dump(
        {
            "cells": [
                {
                    "shape": "flow-node",
                    "id": node,
                    "position": {"x": 80, "y": 100},
                    "data": dict(
                        algrithmId=alg,
                        algorithmName=engine,
                        flowType="OFFLINE",
                        nodeName=name,
                        id=node,
                        flowId=f,
                        nodeType="GENERAL_SQL_ALG",
                    ),
                }
            ]
        }
    )
    flow = dict(
        flow_name=name,
        flow_group_id="mq_asset_daily",
        version=1,
        workspace_id=1,
        project_id=str(project),
        flow_type="OFFLINE",
        flow_canvas_json=canvas,
        create_user_name="mq_lab",
        create_user="1",
        **dates,
    )
    add(c, dd + "flow", dict(id=f, lock_status=0, editable_status=1, **flow))
    add(
        c,
        dd + "flow_version",
        dict(id=v, flow_id=f, type="NORMAL", editable_status=1, flow_version_approval_status=-1, **flow),
    )
    a = dict(
        algrithm_id=alg,
        flow_id=f,
        node_name=name,
        node_type="GENERAL_SQL_ALG",
        flow_type="OFFLINE",
        create_time=now,
        create_user="1",
    )
    add(c, dd + "flow_node", dict(id=node, output_node=0, **a))
    add(
        c,
        dd + "flow_node_version",
        dict(id=cuid(name + "node1"), flow_node_id=node, version_id=v, version=1, **a),
    )
    for field, value in [
        ("datasource", task["tar_datasource_id"]),
        ("sqlText", pg_flow.merge_sql() if pg else sql(k)),
    ]:
        prop = get(
            c, "select id from " + dd + "info_input_property where algrithm_id=%s and name=%s", alg, field
        )["id"]
        a = dict(
            flow_id=f,
            flow_alg_node_id=node,
            input_property_id=prop,
            name=field,
            value=value,
            create_time=now,
            create_user="1",
        )
        add(c, dd + "flow_node_config", dict(id=cuid(name + field), **a))
        add(c, dd + "flow_node_config_version", dict(id=cuid(name + field + "1"), version_id=v, **a))
    if not get(c, "select id from " + ds + "project where code=%s", project):
        add(
            c,
            ds + "project",
            dict(
                code=project,
                name="MQ_LAB",
                bdap_project_id=str(project),
                user_id=1,
                flag=1,
                third_system_code="2",
                **dates,
            ),
        )
        add(c, ds + "tenant", dict(id=tenant, tenant_code="bdap", queue_id=1, **dates))
    a = dict(
        code=pc,
        name=name,
        version=1,
        project_code=project,
        release_state=0,
        user_id=owner,
        global_params="[]",
        flag=1,
        locations=dump([{"taskCode": tc, "x": 90, "y": 85}]),
        warning_group_id=0,
        timeout=0,
        tenant_id=tenant,
        execution_type=0,
        is_lock=0,
        third_system_code="2",
        exec_user="bdap",
        **dates,
    )
    task = dict(
        code=tc,
        flow_code=pc,
        name=name,
        version=1,
        project_code=project,
        user_id=owner,
        task_type="SHELL",
        task_execute_type=0,
        task_params=script(k),
        flag=1,
        task_priority=2,
        worker_group_id=1,
        worker_group="default",
        environment_code=-1,
        fail_retry_times=0,
        fail_retry_interval=1,
        timeout_flag=0,
        timeout_notify_strategy=0,
        timeout=0,
        delay_time=0,
        resource_ids="",
        task_group_id=0,
        task_group_priority=0,
        cpu_quota=-1,
        memory_max=-1,
        exec_user="bdap",
        **dates,
    )
    rel = dict(
        name="",
        project_code=project,
        process_definition_code=pc,
        process_definition_version=1,
        pre_task_code=0,
        pre_task_version=0,
        post_task_code=tc,
        post_task_version=1,
        condition_type=0,
        condition_params="{}",
        **dates,
    )
    for t, row in [("process_definition", a), ("task_definition", task), ("process_task_relation", rel)]:
        add(c, ds + t, row)
        add(c, ds + t + "_log", dict(operator=owner, operate_time=now, **row))
    add(
        c,
        ds + "schedules",
        dict(
            process_definition_code=pc,
            start_time=now,
            end_time=now + datetime.timedelta(days=365 if pg else 90),
            timezone_id="Asia/Shanghai",
            crontab="0 0 3 * * ?",
            failure_strategy=0,
            user_id=owner,
            release_state=0,
            warning_type=0,
            warning_group_id=0,
            process_instance_priority=2,
            worker_group="default",
            environment_code=-1,
            **dates,
        ),
    )
    if pg:
        return "created"
    base = dict(api_id=name, api_version="V1", tenant_id="bdap")
    api = dict(api_name=name, **base)
    query = service_sql(k)
    add(
        c,
        das + "attr",
        dict(
            id=pc,
            project_id=str(project),
            pro_code=str(project),
            create_user_id="1",
            modify_time=now,
            api_desc="HU lab",
            api_path="/" + name,
            api_method="POST",
            api_status="0",
            api_type="1",
            use_status="0",
            sql_template=query,
            create_time=now,
            create_user="mq_lab",
            **api,
        ),
    )
    add(c, das + "info", dict(id=pc, request_demo=dump({"biz_date": "2026-12-16"}), **base))
    add(
        c,
        das + "workflow",
        dict(
            id=pc,
            workflow=dump(
                {"nodes": [{"id": node, "type": "sql", "sql": query, "datasource": "mq_lab_target"}]}
            ),
            create_time=now,
            **api,
        ),
    )
    add(
        c,
        das + "workflow_parse",
        dict(
            id=pc,
            flow_id=f,
            node_id=node,
            node_type="sql",
            datasource="mq_lab_target",
            schemaname="mq_lab",
            tables="daily",
            columns="biz_date,n,amount",
            sql_message=query,
            ds_type="MYSQL",
            created_time=now,
            **base,
        ),
    )
    add(
        c,
        das + "attr_parameter",
        dict(
            id=pc,
            project_id=str(project),
            create_time=now,
            parameter_name="biz_date",
            parameter_type="String",
            required_not_required="1",
            **api,
        ),
    )
    return "created"


def script(k):
    if k not in DATASETS and k != "lending":
        raise ValueError()
    return dump(
        {
            "dependence": None,
            "localParams": [],
            "rawScript": "#!/bin/sh\nset -eu\n/usr/bin/python3 /opt/lab/"
            + ("pg_flow.py" if k == "lending" else "flow.py " + k)
            + "\n",
            "resourceList": [],
        }
    )


def save_flow(c, k, statement):
    _, name, pc, tc = key(k)
    f, node = cuid(name), cuid(name + "node")
    flow = get(c, "select * from " + dd + "flow where id=%s and project_id=%s for update", f, project)
    if not flow or flow["lock_status"] or flow["editable_status"] != 1:
        raise ValueError("manual_review")
    current = pipeline(c, k)
    if current["flow_id"] != f or current["version"] != flow["version"]:
        raise ValueError("manual_review")
    if current["sql_text"] == statement:
        return False
    old = get(c, "select * from " + dd + "flow_version where flow_id=%s and version=%s", f, flow["version"])
    prev = old["id"]
    ver = flow["version"] + 1
    vid = cuid(name + "v" + str(ver))
    now = datetime.datetime.now().replace(microsecond=0)
    c.execute(
        "update "
        + dd
        + 'flow_node_config set value=%s where flow_id=%s and flow_alg_node_id=%s and name="sqlText" and value=%s',
        (statement, f, node, current["sql_text"]),
    )
    if c.rowcount != 1:
        raise ValueError("manual_review")
    c.execute(
        "update " + dd + "flow set version=%s,update_time=%s where id=%s and version=%s",
        (ver, now, f, flow["version"]),
    )
    if c.rowcount != 1:
        raise ValueError("manual_review")
    old.update(
        id=vid,
        p_version_id=prev,
        version=ver,
        create_time=now,
        update_time=now,
        flow_name=name,
        flow_canvas_json=flow["flow_canvas_json"],
    )
    add(c, dd + "flow_version", old)
    node_ver = get(
        c, "select * from " + dd + "flow_node_version where flow_node_id=%s and version_id=%s", node, prev
    )
    if not node_ver:
        raise ValueError("manual_review")
    node_ver.update(id=cuid(name + "node" + str(ver)), version_id=vid, version=ver, create_time=now)
    add(c, dd + "flow_node_version", node_ver)
    c.execute("select * from " + dd + "flow_node_config where flow_id=%s and flow_alg_node_id=%s", (f, node))
    configs = c.fetchall()
    if len(configs) != 2 or {row["name"] for row in configs} != {"sqlText", "datasource"}:
        raise ValueError("manual_review")
    for row in configs:
        attrs = {
            k: row[k]
            for k in ("flow_id", "flow_alg_node_id", "input_property_id", "name", "value", "create_user")
        }
        add(
            c,
            dd + "flow_node_config_version",
            dict(**attrs, id=cuid(name + row["name"] + str(ver)), version_id=vid, create_time=now),
        )
    if pipeline(c, k)["sql_text"] != statement:
        raise ValueError("readback_failed")
    return True


def evidence(c, k):
    counts = get(
        c,
        "select (select count(*) from source where dataset=%s) source_rows,(select count(*) from landing where dataset=%s) landed_rows,(select count(*) from daily where dataset=%s) days",
        k,
        k,
        k,
    )
    c.execute("select biz_date,n,amount from daily where dataset=%s order by biz_date desc limit 3", (k,))
    counts["preview"] = c.fetchall()
    c.execute("select id,action,created from audit where dataset=%s order by id desc limit 8", (k,))
    counts["history"] = c.fetchall()
    return counts


def service_config(k, options):
    import re

    code = options.get("api_id", "")
    if not re.fullmatch(r"mq_[a-z][a-z0-9_]{2,43}", code) or code in (
        "mq_loan_daily",
        "mq_deposit_daily",
        "mq_lending_daily",
    ):
        raise ValueError("invalid_api")
    projections = {"summary": "biz_date,n,amount", "balance": "biz_date,amount", "count": "biz_date,n"}
    shape = options.get("fields", "summary")
    if shape not in projections:
        raise ValueError("invalid_api")
    query = (
        "SELECT biz_date,n,amount FROM etl.repayment_daily WHERE biz_date=${biz_date}"
        if k == "lending"
        else service_sql(k)
    ).replace("biz_date,n,amount", projections[shape])
    return code, projections[shape], query


def api_graph(k, code, name, query):
    pg = k == "lending"
    node = cuid(code + "-sql")
    start, end = cuid(code + "-start"), cuid(code + "-end")
    return dict(
        name=name + "的流程",
        id=cuid(key(k)[1]),
        nodeList=[
            dict(
                id=start,
                type="start",
                name="流程开始组件",
                left="500px",
                top="50px",
                ico="flowStart_comp",
                mark=False,
                state="success",
            ),
            dict(
                id=node,
                type="dataapi",
                name="数据接入组件",
                left="460px",
                top="240px",
                ico="dataapi-comp",
                mark=False,
                state="success",
                dataSource="hu_dw" if pg else "mq_lab_target",
                dbType="POSTGRESQL" if pg else "MYSQL",
                schema="etl" if pg else "mq_lab",
                saveType="cache",
                sql=query,
                transParams=[dict(type="2", name="${biz_date}", isSet=False, isMust=True)],
            ),
            dict(
                id=end,
                type="end",
                name="流程结束组件",
                left="500px",
                top="460px",
                ico="flowEnd_comp",
                mark=False,
                state="success",
                returnType="json",
            ),
        ],
        lineList=[{"from": start, "to": node}, {"from": node, "to": end}],
    )


def provision_api(c, k, options, actor):
    code, columns, query = service_config(k, options)
    name = (
        ("贷款" if k == "loan" else "存款")
        + {"biz_date,n,amount": "余额与笔数", "biz_date,n": "笔数", "biz_date,amount": "余额"}[columns]
        + "按日查询"
    )
    pg = k == "lending"
    target = "hu_dw" if pg else "mq_lab_target"
    if pg:
        name = (
            "信贷已入账还款"
            + {"biz_date,n,amount": "本金与笔数", "biz_date,n": "笔数", "biz_date,amount": "本金"}[columns]
            + "按日查询"
        )
    flow_name = key(k)[1]
    node = cuid(code + "-sql")
    f = cuid(flow_name)
    today = (
        pg_flow.repayment_day(query)[0]["biz_date"]
        if pg
        else get(c, "select max(biz_date) d from daily where dataset=%s", k)["d"]
    )
    if not today:
        raise ValueError("no_result")
    old = get(c, "select id from " + das + "attr where api_id=%s or api_path=%s for update", code, "/" + code)
    if not old:
        now = datetime.datetime.now().replace(microsecond=0)
        rowid = 5000000000 + int(cuid(code)[:10], 16)
        base = dict(id=rowid, api_id=code, tenant_id="bdap", api_version="V1")
        api = dict(**base, api_name=name, create_time=now)
        add(
            c,
            das + "attr",
            dict(
                **api,
                project_id=str(project),
                pro_code=str(project),
                create_user_id=actor,
                create_user=actor,
                modify_time=now,
                api_path="/" + code,
                api_desc=name,
                api_method="GET",
                api_status="0",
                use_status="0",
                api_type="1",
                sql_template=query,
            ),
        )
        add(c, das + "info", dict(**base, request_demo=dump(dict(biz_date=today))))
        add(
            c,
            das + "workflow",
            dict(
                **api,
                workflow=dump(api_graph(k, code, name, query)),
            ),
        )
        add(
            c,
            das + "workflow_parse",
            dict(
                **base,
                flow_id=f,
                node_id=node,
                node_type="sql",
                datasource=target,
                schemaname="etl" if pg else "mq_lab",
                tables="repayment_daily" if pg else "daily",
                columns=columns,
                sql_message=query,
                ds_type="POSTGRESQL" if pg else "MYSQL",
                created_time=now,
            ),
        )
        add(
            c,
            das + "attr_parameter",
            dict(
                **api,
                project_id=str(project),
                parameter_name="biz_date",
                parameter_type="String",
                required_not_required="1",
            ),
        )
    return {**read_api(c, k, options), "created": not old}


def list_api(c, k):
    c.execute(
        """select a.api_id,a.api_name,a.api_version,p.columns as fields
         from dapdataapidb.api_attr a join dapdataapidb.api_workflow_parse p on a.id=p.id and a.api_id=p.api_id
         where a.project_id=%s and a.tenant_id='bdap' and a.api_status='0' and a.api_method='GET'
         and p.flow_id=%s order by a.create_time desc limit 12""",
        (project, cuid(key(k)[1])),
    )
    return c.fetchall()


def read_api(c, k, options):
    code = options["api_id"]
    target = "hu_dw" if k == "lending" else "mq_lab_target"
    config = get(
        c,
        """select a.api_name,a.api_id,a.api_version,a.sql_template,p.sql_message,p.columns as fields,
        t.parameter_name,w.workflow from dapdataapidb.api_attr a
        join dapdataapidb.api_workflow_parse p on a.id=p.id and a.api_id=p.api_id
        join dapdataapidb.api_attr_parameter t on a.id=t.id and t.api_id=a.api_id
        join dapdataapidb.api_workflow w on a.id=w.id and w.api_id=a.api_id
        where a.api_id=%s and a.project_id=%s and a.tenant_id='bdap' and a.pro_code=%s
        and a.api_status='0' and a.api_method='GET' and a.api_version='V1' and a.api_path=%s
        and p.flow_id=%s and p.datasource=%s and t.parameter_name='biz_date'""",
        code,
        project,
        project,
        "/" + code,
        cuid(key(k)[1]),
        target,
    )
    if not config:
        raise ValueError("api_conflict")
    fields = {"biz_date,n,amount": "summary", "biz_date,n": "count", "biz_date,amount": "balance"}.get(
        config["fields"]
    )
    if not fields or options.get("fields", fields) != fields:
        raise ValueError("api_conflict")
    _, columns, sql_text = service_config(k, dict(api_id=code, fields=fields))
    graph = json.loads(config.pop("workflow"))
    if (
        config.pop("sql_template") != sql_text
        or config.pop("sql_message") != sql_text
        or graph != api_graph(k, code, config["api_name"], sql_text)
    ):
        raise ValueError("api_conflict")
    if k == "lending":
        day = datetime.date.fromisoformat(options["biz_date"]) if "biz_date" in options else None
        row, instance = pg_flow.repayment_day(sql_text, day)
        return dict(
            **config,
            sql=sql_text,
            verified=True,
            record=row,
            instance_id=instance,
            scope="源启 API 工厂 V1 草稿，经门户保护的 GET 路径查询 PG 已入账还款本金，与本批 STG 核对，未发布至原生网关",
        )
    day = options.get("biz_date") or str(get(c, "select max(biz_date) d from daily where dataset=%s", k)["d"])
    try:
        day = datetime.date.fromisoformat(day)
    except (TypeError, ValueError):
        raise ValueError("invalid_date")
    row = get(c, sql_text.replace("${biz_date}", "%s"), day)
    if not row:
        raise ValueError("no_result")
    source = get(
        c, "select count(*) n,sum(amount) amount from source where dataset=%s and biz_date=%s", k, day
    )
    if not source["n"] or any(row[field] != source[field] for field in row if field != "biz_date"):
        raise ValueError("reconcile_failed")
    return dict(
        **config,
        sql=sql_text,
        verified=True,
        record=row,
        scope="已在受门户身份保护的试调接口执行数据服务草稿，未发布到数据服务网关",
    )


def quality(c, k):
    data = get(
        c,
        """select count(*) source_rows,count(distinct biz_date) days,
    count(*)-count(so.amount) + count(*)-count(so.biz_date) + sum(so.org is null or trim(so.org)='') missing,
    (select count(*) from landing where dataset=%s) as landing_rows,
    (select count(*) from daily where dataset=%s) as daily_rows
    from source so where dataset=%s""",
        k,
        k,
        k,
    )
    same = get(
        c,
        """select count(*) n from source s join landing l on s.dataset=l.dataset and s.seq=l.seq
        and s.biz_date=l.biz_date and s.amount=l.amount and binary s.org=binary l.org where s.dataset=%s""",
        k,
    )["n"]
    days = get(
        c,
        """select count(*) n from (select biz_date,sum(amount) amount,count(*) n from source
        where dataset=%s group by biz_date) s join daily d
        on d.dataset=%s and d.biz_date=s.biz_date and d.n=s.n and d.amount=s.amount""",
        k,
        k,
    )["n"]
    data["bad_rows"] = max(data["source_rows"], data["landing_rows"]) - same
    data["bad_days"] = max(data["days"], data["daily_rows"]) - days
    return data


def snapshot(c, k):
    n, name, pc, tc = key(k)
    f = cuid(name)
    flow = get(
        c,
        "select flow_name,version,lock_status from " + dd + "flow where id=%s and project_id=%s",
        f,
        project,
    )
    job = get(
        c,
        "select name,version,third_system_code,is_lock,release_state from "
        + ds
        + "process_definition where code=%s and project_code=%s",
        pc,
        project,
    )
    task = get(
        c,
        "select name,version,worker_group,worker_group_id,task_group_id,task_params from "
        + ds
        + "task_definition where code=%s and project_code=%s",
        tc,
        project,
    )
    trusted = task.pop("task_params", "") == script(k)
    sch = get(
        c, "select id,crontab,release_state from " + ds + "schedules where process_definition_code=%s", pc
    )
    api = get(c, "select api_id,api_status from " + das + "attr where id=%s and project_id=%s", pc, project)
    intake = get(c, "select id,task_name,version from " + ex + " where id=%s", cuid(name + "ex"))
    run = get(
        c,
        "select id,started,source_rows,days,engine,instance_id,flow_version,batch_ref from runs where dataset=%s order by id desc limit 1",
        k,
    )
    inst = get(
        c,
        "select id,state,start_time,end_time from "
        + ds
        + "process_instance where process_definition_code=%s order by id desc limit 1",
        pc,
    )
    pending = get(c, "select id,start_time from " + ds + "command where process_definition_code=%s", pc)
    errors = get(c, "select count(*) n from " + ds + "error_command where process_definition_code=%s", pc)[
        "n"
    ]
    proof = evidence(c, k)
    proof["services"] = list_api(c, k)
    issues = []
    if any([flow, job, api, task, intake, sch]):
        if not all([flow, job, api, task, intake, sch]):
            issues.append("missing_definition")
        if not trusted or not get(
            c,
            "select id from " + ds + "task_definition_log where code=%s and version=%s and task_params=%s",
            tc,
            task.get("version"),
            script(k),
        ):
            issues.append("task_changed")
        if not get(
            c, "select id from " + dd + "flow_version where flow_id=%s and version=%s", f, flow.get("version")
        ):
            issues.append("snapshot_missing")
        if flow.get("flow_name") != name:
            issues.append("flow_name")
        if job.get("name") != name or task.get("name") != name:
            issues.append("schedule_name")
        if flow.get("lock_status") or job.get("is_lock"):
            issues.append("locked")
        if str(job.get("third_system_code")) != "2":
            issues.append("origin")
        if task.get("task_group_id") is None:
            issues.append("task_group")
        if not task.get("worker_group") or not task.get("worker_group_id"):
            issues.append("worker_group")
        if "flow_name" not in issues:
            try:
                p = pipeline(c, k)
                if p["flow_id"] != f or p["task_id"] != cuid(name + "ex"):
                    raise ValueError("mapping_changed")
                proof.update(
                    sql=p["sql_text"], strategy="org" if p["sql_text"] == org_sql(k) else "day", flow_id=f
                )
            except ValueError as err:
                issues.append(str(err))
        if not get(
            c,
            "select id from " + das + "workflow_parse where api_id=%s and sql_message=%s",
            name,
            service_sql(k),
        ):
            issues.append("service_changed")
    return dict(
        dataset=k,
        quality=quality(c, k),
        evidence=proof,
        exchange=intake,
        ddp=flow,
        dsmp=job,
        task=task,
        schedule=sch,
        service=api,
        issues=issues,
        process_code=pc,
        instance=inst,
        pending=pending,
        errors=errors,
        last_run=run,
    )


def stage_source(c, k, rows):
    if not isinstance(rows, list) or not 0 < len(rows) <= 50000:
        raise ValueError("source_unavailable")
    if not all(
        isinstance(r, list) and len(r) == 3 and isinstance(r[1], str) and 0 < len(r[1]) <= 50 for r in rows
    ):
        raise ValueError("source_unavailable")
    c.executemany(
        "insert into source(dataset,seq,biz_date,org,amount) values(%s,%s,%s,%s,%s) on duplicate key update biz_date=values(biz_date),org=values(org),amount=values(amount)",
        [(k, i, *r) for i, r in enumerate(rows)],
    )
    c.execute("delete from source where dataset=%s and seq >=%s", (k, len(rows)))
    c.execute("delete from landing where dataset=%s and seq >=%s", (k, len(rows)))
    c.execute(
        "delete from daily where dataset=%s and biz_date not in (select biz_date from source where dataset=%s)",
        (k, k),
    )
    c.execute("select biz_date,org,amount from source where dataset=%s order by seq", (k,))
    if [[str(r["biz_date"]), r["org"], str(r["amount"])] for r in c.fetchall()] != rows:
        raise ValueError("readback_failed")
    return dict(
        source_table="dws.dws_metric_val",
        source_rows=len(rows),
        source_hash=hashlib.sha256(dump(rows).encode()).hexdigest(),
    )


def submit_command(c, pc, result, actor):
    now = datetime.datetime.now()
    result["batch_ref"] = uuid.uuid4().hex
    result["command_id"] = add(
        c,
        ds + "command",
        dict(
            command_type=0,
            process_definition_code=pc,
            process_definition_version=1,
            process_instance_id=0,
            command_param=dump(dict(mqBatch=result["batch_ref"])),
            task_depend_type=2,
            failure_strategy=1,
            warning_type=0,
            warning_group_id=0,
            start_time=now,
            trigger_time=now,
            schedule_time=now,
            executor_id=get(
                c,
                "select id from dapdsmpdb.t_ds_user where tenant_id=%s and state=1 and login_name=%s",
                tenant,
                "admin" if str(actor) == "1" else "yw",
            )["id"],
            update_time=now,
            process_instance_priority=2,
            worker_group="default",
            environment_code=-1,
            dry_run=0,
            calendar_flag=0,
        ),
    )


PG_KEY = "lending"
PG_CLASS = "com.gientech.gienscheduler.scheduler.timer.task.ProcessSchedulerTask"
PG_ZONE = datetime.timezone(datetime.timedelta(hours=8))


def pg_status(c):
    _, name, pc, tc = key(PG_KEY)
    schedule = get(
        c,
        "select id,crontab,timezone_id,release_state,start_time,end_time from "
        + ds
        + "schedules where process_definition_code=%s",
        pc,
    )
    flow = get(
        c,
        "select id,version,release_state,flag from "
        + ds
        + "process_definition where code=%s and project_code=%s and name=%s",
        pc,
        project,
        name,
    )
    pid = get(c, "select id from " + ds + "project where code=%s", project)["id"]
    timer = {}
    if schedule:
        timer = get(
            c,
            "select id,job_class_name,job_data,cron_expression,time_zone_id,trigger_state,next_fire_time,prev_fire_time from "
            + ds
            + "schedules_timer where job_name=%s and job_group=%s",
            "job_" + str(schedule["id"]),
            "jobgroup_" + str(pid),
        )
    if timer:
        data = json.loads(timer.pop("job_data"))
        if (
            timer.pop("job_class_name") != PG_CLASS
            or data["projectId"] != pid
            or data["scheduleId"] != schedule["id"]
        ):
            raise ValueError("manual_review")
        timer["next_at"] = datetime.datetime.fromtimestamp(
            timer["next_fire_time"] / 1000, PG_ZONE
        ).isoformat()
    task_ok = True
    if flow:
        for suffix in ("", "_log"):
            row = get(
                c,
                "select task_params,flag from "
                + ds
                + "task_definition"
                + suffix
                + " where code=%s and flow_code=%s and project_code=%s and version=1",
                tc,
                pc,
                project,
            )
            if row.get("task_params") != script(PG_KEY) or row.get("flag") != 1:
                task_ok = False
            c.execute(
                "select post_task_code,post_task_version from "
                + ds
                + "process_task_relation"
                + suffix
                + " where process_definition_code=%s and process_definition_version=1",
                (pc,),
            )
            if c.fetchall() != [{"post_task_code": tc, "post_task_version": 1}]:
                task_ok = False
    inst = get(
        c,
        "select id,state,command_type,start_time,end_time from "
        + ds
        + "process_instance where process_definition_code=%s order by id desc limit 1",
        pc,
    )
    pending = get(c, "select id,start_time from " + ds + "command where process_definition_code=%s", pc)
    errors = get(c, "select count(*) n from " + ds + "error_command where process_definition_code=%s", pc)[
        "n"
    ]
    issues = []
    valid = flow and task_ok and flow["flag"] == 1 and flow["version"] == 1 and schedule
    if (flow or schedule) and not valid:
        issues.append("调度定义或任务版本已变更")
    online = bool(
        valid
        and flow["release_state"] == 1
        and schedule["release_state"] == 1
        and timer
        and timer["trigger_state"] == "WAITING"
        and timer["cron_expression"] == schedule["crontab"]
        and timer["time_zone_id"] == schedule["timezone_id"] == "Asia/Shanghai"
        and timer["next_fire_time"] > time.time() * 1000 - 60000
    )
    if (timer or schedule.get("release_state")) and not online:
        issues.append("定时配置不一致或已失效")
    services = list_api(c, PG_KEY)
    return dict(
        dataset=PG_KEY,
        task_name=name,
        process_code=pc,
        project_id=pid,
        source_db="hu_business",
        target_db="hu_dw",
        source=pg_flow.source_counts(),
        mapping=pg_flow.MAPPING,
        model=pg_semantics.inspect(),
        services=services,
        latest_day=pg_flow.latest_day() if services else None,
        dsmp=flow,
        instance=inst,
        pending=pending,
        errors=errors,
        schedule=schedule,
        timer=timer,
        online=online,
        last_run=pg_flow.last_batch(),
        issues=issues,
    )


def pg_enable(c, pre, clock):
    sid = pre["schedule"]["id"]
    pc, pid = pre["process_code"], pre["project_id"]
    hour, minute = map(int, clock.split(":"))
    cron = f"0 {minute} {hour} * * ?"
    now = datetime.datetime.now(PG_ZONE)
    fire = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if fire <= now:
        fire += datetime.timedelta(days=1)
    end = pre["schedule"]["end_time"].replace(tzinfo=PG_ZONE)
    if fire > end:
        raise ValueError("manual_review")
    for suffix in ("", "_log"):
        c.execute(
            "update "
            + ds
            + "process_definition"
            + suffix
            + " set release_state=1,update_time=now() where project_code=%s and code=%s and version=1",
            (project, pc),
        )
    c.execute(
        "update "
        + ds
        + "schedules set release_state=1,crontab=%s,calendar_flag=0,update_time=now() where id=%s and process_definition_code=%s",
        (cron, sid, pc),
    )
    payload = dump(
        dict(
            projectId=pid,
            scheduleId=sid,
            schedule=dump(
                dict(
                    id=sid,
                    processDefinitionCode=pc,
                    crontab=cron,
                    timezoneId="Asia/Shanghai",
                    releaseState="ONLINE",
                )
            ),
        )
    )
    if pre["timer"]:
        if pre["timer"]["cron_expression"] != cron:
            c.execute(
                "update "
                + ds
                + "schedules_timer set cron_expression=%s,job_data=%s,next_fire_time=%s,update_time=now() where id=%s and trigger_state='WAITING' and next_fire_time=%s",
                (
                    cron,
                    payload,
                    int(fire.timestamp() * 1000),
                    pre["timer"]["id"],
                    pre["timer"]["next_fire_time"],
                ),
            )
            if c.rowcount != 1:
                raise ValueError("busy")
    else:
        add(
            c,
            ds + "schedules_timer",
            dict(
                job_name=f"job_{sid}",
                job_group=f"jobgroup_{pid}",
                job_class_name=PG_CLASS,
                job_data=payload,
                cron_expression=cron,
                time_zone_id="Asia/Shanghai",
                next_fire_time=int(fire.timestamp() * 1000),
                prev_fire_time=-1,
                trigger_state="WAITING",
                start_time=int(now.timestamp() * 1000),
                end_time=int(end.timestamp() * 1000),
                create_time=now.replace(tzinfo=None),
                update_time=now.replace(tzinfo=None),
            ),
        )


def pg_command(action, opts, actor):
    if action not in ("pg_status", "pg_sync", "pg_enable", "pg_model", "pg_metrics", "build_api", "call_api"):
        raise ValueError("invalid_action")
    with connect("ctl") as db, db.cursor() as c:
        if not get(c, "select get_lock('mq_lab_ops',3) ok")["ok"]:
            raise ValueError("busy")
        if action == "pg_metrics":
            return dict(action=action, dataset=PG_KEY, **pg_semantics.analysis(opts.get("group")))
        pre = pg_status(c)
        if action == "pg_status":
            return dict(action=action, **pre)
        if action == "call_api":
            return dict(dataset=PG_KEY, action=action, **read_api(c, PG_KEY, opts))
        if not actor or not str(actor).isdigit():
            raise ValueError("missing_actor")
        if pre["pending"] or pre["instance"].get("state") in (0, 1, 2, 4):
            raise ValueError("busy")
        if pre["issues"]:
            raise ValueError("manual_review")
        if action == "pg_model":
            inst = pre["instance"]
            if inst.get("state") != 7 or inst.get("id") != pre["last_run"].get("instance_id"):
                raise ValueError("no_result")
            result = dict(
                action=action, dataset=PG_KEY, actor=actor, model=pg_semantics.build(actor, inst["id"])
            )
            result["audit_id"] = add(
                c,
                "audit",
                dict(dataset=PG_KEY, action=action, before_state=dump(pre), after_state=dump(result)),
            )
            db.commit()
            return result
        if action == "build_api":
            if not pre["last_run"].get("verified"):
                raise ValueError("no_result")
            result = dict(dataset=PG_KEY, actor=actor, action=action, **provision_api(c, PG_KEY, opts, actor))
            result["audit_id"] = add(
                c,
                "audit",
                dict(
                    dataset=PG_KEY,
                    action=action,
                    before_state=dump(pre),
                    after_state=dump(dict(**pg_status(c), receipt=result)),
                ),
            )
            db.commit()
            return result
        clock = opts.get("daily_at", "")
        if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", clock):
            raise ValueError("invalid_clock")
        result = dict(action=action, actor=actor, daily_at=clock)
        if action == "pg_sync":
            if not all(port(x) for x in (5678, 1234)):
                raise ValueError("scheduler_unavailable")
            owner = get(
                c,
                "select id from " + ds + "user where tenant_id=%s and state=1 and login_name=%s",
                tenant,
                "admin" if str(actor) == "1" else "yw",
            )["id"]
            result["change"] = deploy(c, PG_KEY, owner)
            after = pg_status(c)
            if not after["dsmp"] or after["issues"]:
                raise ValueError("readback_failed")
            submit_command(c, pre["process_code"], result, actor)
        else:
            run = pre["last_run"]
            prior = get(
                c,
                "select id,after_state from audit where dataset=%s and action='pg_sync' order by id desc limit 1",
                PG_KEY,
            )
            request = json.loads(prior["after_state"])["receipt"] if prior else {}
            if (
                request.get("batch_ref") != opts.get("batch_ref")
                or request.get("actor") != actor
                or request.get("daily_at") != clock
                or run.get("batch_ref") != opts.get("batch_ref")
                or not run.get("verified")
                or pre["instance"].get("state") != 7
                or run["instance_id"] != pre["instance"]["id"]
                or run["flow_version"] != 1
            ):
                raise ValueError("readback_failed")
            pg_enable(c, pre, clock)
        post = pg_status(c)
        if post["issues"] or (action == "pg_enable" and not post["online"]):
            raise ValueError("readback_failed")
        result["audit_id"] = add(
            c,
            "audit",
            dict(
                dataset=PG_KEY,
                action=action,
                before_state=dump(pre),
                after_state=dump(dict(**post, receipt=result)),
            ),
        )
        db.commit()
        return {**result, **post}


def command(k, action, rows=None, options=None, actor=None):
    if k == "lending":
        return pg_command(action, options or {}, actor)
    n, name, pc, tc = key(k)
    result = dict(actor=actor, environment="HU 合成数据隔离库", native_ports=ports(), action=action)
    with connect("ctl") as db:
        with db.cursor() as c:
            if not get(c, "SELECT GET_LOCK('mq_lab_ops',3) AS ok")["ok"]:
                raise ValueError("busy")
            pre = snapshot(c, k)
            if action == "call_api":
                return dict(**result, dataset=k, **read_api(c, k, options))
            if action == "inspect":
                return {**result, **pre}
            if action in ("extract", "collect", "submit", "configure"):
                if pre["pending"] or pre["instance"].get("state") in (0, 1, 2, 4):
                    raise ValueError("busy")
                result.update(stage_source(c, k, rows))
            if action == "configure":
                result["change"] = deploy(c, k)
                result["scope"] = "源启四个模块的元数据。数据服务为草稿，定时未发布。"
            elif not pre["ddp"]:
                raise ValueError("not_configured")
            elif action == "repair_data":
                if pre["issues"] or pre["pending"] or pre["instance"].get("state") in (0, 1, 2, 4):
                    raise ValueError("manual_review")
                if not pre["quality"]["source_rows"] or pre["quality"]["missing"] or not pre["last_run"]:
                    raise ValueError("manual_review")
                c.execute(
                    "select biz_date,org,amount from source where dataset=%s order by seq for update", (k,)
                )
                if [[str(r["biz_date"]), r["org"], str(r["amount"])] for r in c.fetchall()] != rows:
                    raise ValueError("source_changed")
                if not (pre["quality"]["bad_rows"] or pre["quality"]["bad_days"]):
                    raise ValueError("no_change")
                if (
                    pre["quality"]["landing_rows"] > len(rows)
                    or pre["quality"]["daily_rows"] > pre["quality"]["days"]
                ):
                    raise ValueError("manual_review")
                result.update(transform(c, k, "recovery"), scope="按同一来源重建派生数据并逐日对账")
                check = quality(c, k)
                if check["bad_rows"] or check["bad_days"]:
                    raise ValueError("readback_failed")
            elif action == "repair":
                if pre["dsmp"].get("version") != 1 or pre["task"].get("version") != 1:
                    raise ValueError("manual_review")
                if (
                    set(pre["issues"]) - {"flow_name", "origin", "task_group", "worker_group"}
                    or pre["instance"].get("state") in (0, 1, 2, 4)
                    or pre["pending"]
                ):
                    raise ValueError("manual_review")
                if "flow_name" in pre["issues"]:
                    if pre["ddp"]["flow_name"].strip() != name:
                        raise ValueError("manual_review")
                    c.execute(
                        "update " + dd + "flow set flow_name=%s where id=%s and flow_name=%s",
                        (name, cuid(name), pre["ddp"]["flow_name"]),
                    )
                if "origin" in pre["issues"]:
                    for suffix in ["", "_log"]:
                        c.execute(
                            "update "
                            + ds
                            + "process_definition"
                            + suffix
                            + " set third_system_code=2 where code=%s and version=1 and project_code=%s",
                            (pc, project),
                        )
                if {"task_group", "worker_group"} & set(pre["issues"]):
                    for suffix in ["", "_log"]:
                        c.execute(
                            "update "
                            + ds
                            + "task_definition"
                            + suffix
                            + " set worker_group_id=1,task_group_id=coalesce(task_group_id,0),worker_group=coalesce(nullif(worker_group,''),'default') where code=%s and version=1 and project_code=%s",
                            (tc, project),
                        )
                result["repaired"] = pre["issues"]
            elif pre["issues"]:
                raise ValueError("requires_repair")
            elif pre["pending"] or pre["instance"].get("state") in (0, 1, 2, 4):
                raise ValueError("busy")
            elif action == "build_api":
                if not actor or not str(actor).isdigit():
                    raise ValueError("missing_actor")
                result.update(provision_api(c, k, options, actor))
            elif action == "extract":
                result.update(extract(c, k), scope="依据集成任务映射执行入库与逐行核对")
            elif action in ("develop", "develop_org"):
                statement = org_sql(k) if action == "develop_org" else sql(k)
                result["version_created"] = save_flow(c, k, statement)
                result.update(
                    develop(c, k, "SQL"), scope="适配器读取源启开发版本并在 MySQL 执行，按日核对笔数和金额"
                )
            elif action == "collect":
                result.update(transform(c, k, "lab_adapter"))
                result["scope"] = "适配器执行 MySQL 采集和开发 SQL，未调用源启执行器"
            elif action == "submit":
                if not all(result["native_ports"][p] for p in ("master", "worker")):
                    raise ValueError("scheduler_unavailable")
                if pre["pending"] or pre["instance"].get("state") in (0, 1, 2, 4):
                    raise ValueError("busy")
                if pre["dsmp"]["version"] != 1 or pre["task"]["version"] != 1:
                    raise ValueError("manual_review")
                submit_command(c, pc, result, actor)
                result["scope"] = "仅提交 DSMP 命令，需查实例和执行结果"
            elif action == "verify":
                q = get(c, "select sql_message from " + das + "workflow_parse where api_id=%s", name)[
                    "sql_message"
                ]
                if q != service_sql(k):
                    raise ValueError("manual_review")
                day = get(c, "select max(biz_date) d from source where dataset=%s", k)["d"]
                row = get(c, q.replace("${biz_date}", "%s"), day)
                if not row:
                    raise ValueError("no_result")
                compare = get(
                    c,
                    "select count(*) n,sum(amount) amount from source where dataset=%s and biz_date=%s",
                    k,
                    day,
                )
                if row["amount"] != compare["amount"] or row["n"] != compare["n"]:
                    raise ValueError("reconcile_failed")
                result.update(
                    verified=True,
                    amount=row["amount"],
                    date=day,
                    rows=row["n"],
                    scope="校验服务草稿 SQL，未调用已发布 API",
                )
            else:
                raise ValueError("invalid_action")
            post = snapshot(c, k)
            if post["issues"]:
                raise ValueError("readback_failed")
            result["audit_id"] = add(
                c,
                "audit",
                dict(
                    dataset=k,
                    action=action,
                    before_state=dump(pre),
                    after_state=dump(
                        dict(**post, receipt={k: v for k, v in result.items() if k != "native_ports"})
                    ),
                ),
            )
            post["evidence"]["history"] = [dict(id=result["audit_id"], action=action)] + post["evidence"][
                "history"
            ][:7]
            db.commit()
            return {**result, **post}


if __name__ == "__main__" and len(sys.argv) == 3:
    print(dump(command(*sys.argv[1:])))
KEY = Path("/opt/lab/lab.key")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        self.connection.settimeout(5)
        if self.path != "/v1/execute" or self.client_address[0] != os.environ["MQ_CONTROLLER_IP"]:
            return self.send_error(403)
        try:
            n = int(self.headers.get("Content-Length", "0"))
            if not 1 <= n <= 8388608:
                raise ValueError()
            raw = self.rfile.read(n)
            key = KEY.read_bytes()
            if not hmac.compare_digest(
                hmac.digest(key, raw, "sha256").hex(), self.headers.get("X-Lab-Signature", "")
            ):
                raise ValueError()
            msg = json.loads(raw)
            now = time.time()
            for nonce in list(self.server.used):
                if self.server.used[nonce] < now:
                    del self.server.used[nonce]
            token = msg["nonce"]
            if abs(now - msg["at"]) > 30 or token in self.server.used:
                raise ValueError()
            self.server.used[token] = now + 65
            if msg["dataset"] not in DATASETS and msg["dataset"] != "lending":
                raise ValueError()
        except Exception:
            return self.send_error(403)
        try:
            res = {
                "ok": True,
                "result": command(
                    msg["dataset"], msg["action"], msg.get("rows"), msg.get("options"), msg.get("actor")
                ),
            }
        except ValueError as e:
            res = {"ok": False, "error": str(e)}
        except Exception:
            traceback.print_exc()
            res = {"ok": False, "error": "backend_error"}
        data = dump(res).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Content-Type", "application/json")
        self.send_header("X-Lab-Signature", hmac.digest(key, token.encode() + data, "sha256").hex())
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__" and len(sys.argv) == 1:
    srv = HTTPServer((os.environ["MQ_LISTEN_IP"], 18692), Handler)
    srv.used = {}
    srv.serve_forever()
