# 复验问数、缺期检查和 DSH 接入

以下命令均在本文件所在的 `examples/asset-operations/` 目录执行。月末计算和巡检脚本只依赖 Python 3.10 及以上版本的标准库，接入 MCP 再安装对应依赖。样例中的资产、读数和凭据编号都是构造数据。

## 用两种业务复验同一规则

```sh
python3 asset_service.py catalog
python3 asset_service.py snapshot inventory.on_hand 2026-10 2026-12-13
python3 asset_service.py snapshot inventory.on_hand 2026-11 2026-12-13
python3 asset_service.py snapshot inventory.on_hand 2026-12 2026-12-13
python3 asset_service.py inspect inventory.on_hand 2026-09 2026-12-13
python3 asset_service.py inspect subscriptions.active 2026-10 2026-12-13
```

| 观察对象 | 应看到的结果 |
| --- | --- |
| 主仓 10 月末 | `available`，值为 `"0"` 件，有来源凭据 `sample-stock-10` |
| 主仓 11 月末 | `missing`，值为 `null`。11 月 29 日有记录，仍保留 11 月 30 日的缺口 |
| 主仓 12 月截至 13 日 | `partial`，观察日为 12 月 13 日，值为 `"18"` 件 |
| 主仓交付检查 | 9、10 月已交付，11 月到期日为 12 月 5 日且已逾期，12 月开放中。逾期清单仅含 11 月 |
| 基础订阅服务 | 单位变为“户”。11 月缺数且交付日尚无约定，状态为 `unconfirmed`，逾期清单为空 |

运行环境通过 `--catalog 文件路径` 指定整份目录，命令行选项放在子命令之前。每项定义带资产编号、版本、范围、来源、单位、负责人、生效月和交付宽限天数。读数同时记录业务日期和可见日期。查询只使用截至指定日期已经可见的读数，数值以十进制字符串返回。重复观察日、无效数值和缺失的来源文件会报错。[样例目录](sample_catalog.json) · [公共计算代码](asset_service.py)

样例采用自然月，按 `as_of` 当日结束时评价。宽限期最后一天结束仍缺数即为 `overdue`。有回执且实际到数日晚于应到日时为 `received_late`。检查标识由资产、定义版本、报告期和规则构成，可供工单系统去重。本地参考实现每次读取输入、返回判断。历史版本、修订冲销、节假日历与工单持久化由实际适配器承接。

## 将同一组工具提供给 DSH

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest -v test_reference
python dsh_server.py --print-overlay > asset-review.local.yml
dsh headless --patch asset-review.local.yml --dump-config
```

最后一条命令需已安装 DSH。生成的 overlay 使用当前 Python 解释器和本机目录，适用于包含 `@deepseek-ai/dsh-mcp-manager/server` 的 DSH 配置。读者可以在展开结果中找到 `asset_review`，并在已有模型配置的会话中试问下列问题。

```sh
dsh headless --patch asset-review.local.yml "请用资产工具查主仓 2026 年 11 月的期末库存，截至 12 月 13 日，给出观察日、到期日和取证结果。"
```

MCP 服务以 stdio 运行。自动回归会启动真实子进程，完成握手、工具发现、读取快照与缺期检查，并逐项比较 MCP 与公共服务的返回。这里验证的是计算与工具契约。自然语言回答质量需用所选模型另行验收。[DSH 入口代码](dsh_server.py) · [回归用例](test_reference.py)

## 接到已有平台的定时巡检

已有 MetricQuery 服务可提供质量和对账两份缓存摘要。把以下地址替换为自己的演示服务或授权代理入口。

演示容器在启动时预热这两份摘要。若需每日重算，可在仓库根目录的 `.env` 中设置 `MQ_ALERT_SCHEDULE=08:30`，再运行 `docker compose up -d web` 应用配置。时间按服务进程所在时区解释，也可用逗号指定多个时刻。平台先刷新目录、运行质量检查，再执行对账。将下列巡检命令安排在这批任务完成之后，按业务日和结果生成时间核对是否拿到了当次结果。

```sh
python3 platform_inspection.py http://127.0.0.1:8686
python dsh_server.py --platform-url http://127.0.0.1:8686 --print-overlay > asset-review.local.yml
```

第一条命令可交给现有调度器。它向 `GET /api/operations/summary` 请求一次，逐项输出取证状态、来源和检查计数。已生成的结果还带业务日和生成时间。CLI 退出码 0 表示两项取证就绪，业务差异随报告返回。退出码 1 表示覆盖不全（`partial`）或出错，2 表示仍有检查待就绪（`not_ready`）。访问被拒或返回无效数据时，CLI 报错退出，MCP 将相同情况作为工具错误返回。

第二条命令把 MCP 切换到指定平台。加载这份 overlay 后可依次调用以下工具。运行[仓库的完整演示](../../README.md#运行完整演示)即可使用 `DEMO-DEP-BAL` 复验。

| DSH 工具 | 输入与返回 |
| --- | --- |
| `platform_metric_catalog` | 传入 `keyword="DEMO-DEP-BAL"`。从平台目录返回匹配编码、名称、单位、频度和登记维度，最多 20 项 |
| `platform_metric_day` | 传入上述 `metric_code` 和演示库中一个有数的 `business_date`。返回该日的日期、指标名、维度、值与截断标志，最多 20 行。可以与网页上的同日明细逐行核对 |
| `platform_inspection` | 无参数，返回与巡检命令相同的质量和对账结果 |

服务端启动配置固定目标地址。指标目录工具要求平台读到登记源，并随结果给出目录加载时间。多人部署时由受控代理或连接器落实身份、资产范围和字段权限。样例配置只适合合成数据或对调用者已经授权的入口。

也可以在演示平台的质量页搜索 `DEMO-STOCK-EOM`。合成库存相对演示库的基准日连续缺少两个完整月，打开详情可查到这两个月末。保持相同筛选导出 CSV，可核对数量和单位。这个用例验证平台如何识别停更，前面的库存台账还可按交付承诺判定逾期。[演示数据生成代码](../../scripts/seed_demo.py)

DSH 的“自动化任务”可以在约定的上游交付窗口后发起巡检。建议的任务内容是“调用平台巡检工具，按质量与对账分别列出业务日、异常数量和来源。未就绪或失败的项目单列，交给该来源的责任岗位”。接收人用同一业务日查看页面。试运行时分别核对任务已触发、结果已投递、异常已接手三项回执。[巡检适配器](platform_inspection.py)

## 与已有实现如何对应

- 公开指标服务集中解析维度、过滤条件和聚合方式。这里的样例另将行业实施中验证过的精确观察日、截至日、缺数状态和来源依据提取成可单独执行的规则。[公开指标查询实现](https://github.com/moodyboat/metricquery/blob/a996a686a56b37805dfc041185a77741cbb3a8a2/metricquery/query.py)
- 已有治理服务管理资产、标准、本体与血缘。实施团队可接入该服务的资产编号及元数据，替换样例目录读取。[公开治理服务实现](https://github.com/moodyboat/metricquery/blob/a996a686a56b37805dfc041185a77741cbb3a8a2/metricquery/governance.py)
- 巡检接口读取质量与对账模块现有缓存，和页面摘要共用结果。质量预警对已登记为月频的指标按最近有数月份之后的完整报告月计数。页面与筛选导出保留相同的数量和单位。[巡检汇总](../../metricquery/operations.py) · [质量检查](../../metricquery/monitor.py) · [对账](../../metricquery/reconcile.py)
