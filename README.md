# MetricQuery 数据资产目录

团队可以用 MetricQuery 检索表和字段、查看字段枚举的实际分布、追踪指标血缘，并按日期、币种或机构分析余额。公开版提供 FastAPI 后端、中文网页和一套独立的合成示例数据。

## 产品方案与 DSH 接入

给同事评审可从[产品方案总览](docs/product/README.md)开始。文档涵盖资产治理与消费、DSH（DeepSeek Harness）问数、定时巡检、受控处置和分阶段验收，并用匿名行业案例说明这些设计如何产生。

开发者可按[参考代码与运行方法](examples/asset-operations/README.md)复验两条路径。库存和订阅样例展示怎样区分期末零值、缺期与逾期补达。启动平台演示后，DSH 可以查询平台实际生成的指标明细，值班任务可以读取与页面同源的质量和对账摘要。

## 获取源码

```sh
git clone https://github.com/moodyboat/metricquery.git
cd metricquery
```

也可以在 GitHub 页面选择 **Code → Download ZIP**。

## 运行完整演示

准备 Docker Compose，在项目根目录执行以下命令。第一条命令为自己的演示数据库生成随机密码，只需执行一次。

```sh
python3 -c "from pathlib import Path; import secrets; p=Path('.env'); p.open('x').write('METRICQUERY_DEMO_PASSWORD='+secrets.token_hex(24)+'\n'); p.chmod(0o600)"
docker compose up --build -d
```

首次启动会创建 MySQL 演示库并生成 90 天存贷款数据。打开 [资产目录](http://127.0.0.1:8686/web/catalog.html#table=dwd.dwd_sts_dep)，在字段列表点击 `ACCT_STS` 的「枚举分布」，可看到正常 360 条、冻结 90 条、销户 90 条。点击「数据预览」可以核对对应明细。

- [指标查询](http://127.0.0.1:8686/web/index.html#metric_code=DEMO-DEP-BAL,DEMO-LOAN-BAL&group=data_dt) 展示两条余额趋势，可进一步按币种分组。
- [主数据](http://127.0.0.1:8686/web/mdm.html) 包含 13 类合成记录，行政组织提供四个节点的组织树。
- [血缘查询](http://127.0.0.1:8686/api/lineage/trace?node_id=metric.DEMO-DEP-BAL) 展示存款明细表与余额指标的关联。
- [质量预警](http://127.0.0.1:8686/web/alerts.html) 中搜索 `DEMO-STOCK-EOM`，可核对主仓月报连续缺少的两个完整报告月。保留该筛选导出 CSV，异常数量应为 2，单位为月。

用 `docker compose down` 停止演示。Docker 卷保存数据库与治理标注。下次执行 `docker compose up -d` 会复用已有数据。

## 只浏览目录与源码

安装 Python 3.11，在项目根目录执行：

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m metricquery serve --host 127.0.0.1
```

[目录页](http://127.0.0.1:8686/web/catalog.html) 和 [接口文档](http://127.0.0.1:8686/docs) 可直接访问。内置目录、标准和血缘从 JSON 初始化到 SQLite；余额查询、数据预览及枚举分布需要上面的 MySQL 演示环境。

## 源码入口

| 路径 | 内容 |
|---|---|
| `metricquery/api.py` | Web 与 API 路由 |
| `metricquery/gov_store.py`、`metricquery/governance.py` | 资产目录、标准、语义模型与血缘 |
| `metricquery/query.py`、`metricquery/reconcile.py` | 指标查询与对账 |
| `metricquery/operations.py` | 供 DSH 与定时任务读取的质量和对账摘要，对应 `GET /api/operations/summary` |
| `metricquery/web/` | 十个业务页面与共享前端资源 |
| `metricquery/data/`、`scripts/seed_demo.py` | 示例元数据与合成业务记录生成脚本 |
| `tests/` | 指标聚合和字段枚举测试 |
| `third_party/echarts/` | Apache ECharts 的许可证和声明 |
