# 源启联调

该适配器面向隔离的源启 4.3 项目。部署包、用户、票据、证书和密钥由实施环境提供。禁止将隔离项目配置指向生产库。

## 运行条件

1. 在门户中为治理岗配置 HU_OPERATIONS，为分析岗配置 HU_ANALYSIS。仅在门户校验会话之后调用 metricquery.portal_access.workspace 和 check，并将核验得到的员工编号设置到当前请求的 metricquery.yuanqi.actor。应用服务绑定回环地址，外部用户统一从门户访问。角色在服务端校验。
2. 先准备源启各模块自己的数据库、MySQL 8 项目 43000001 和本机专用账号 mq_ctl、mq_runner。核对表结构及租户后执行 schema.sql。views.sql 仅供缺失同名统计视图的空白数据服务库初始化使用。指标源采用资产应用平台连接的 dws.dws_metric_val，按存款、贷款指标编码读取人民币数据。不能读取时停止采集。
3. 控制端与工作节点安装 PyMySQL。将 control.py、flow.py 放在 /opt/lab。连接信息从各自可读的 ctl.json、runner.json 获取，验证数据库 CA。控制端监听地址由 MQ_LISTEN_IP 指定，MQ_CONTROLLER_IP 限定宿主机地址。仅在隔离网络内运行 python3 control.py。密钥 lab.key 仅控制端可读，工作节点只需要 flow.py、runner.json 和 CA。
4. 应用宿主机设置 MQ_YUANQI_HOST、MQ_YUANQI_KEY_FILE、MQ_YUANQI_MODE、MQ_AGENT_DB。默认关闭，observe 为只读，operate 允许授权的变更。密钥文件只允许所有者访问。使用 configure 初始化两条日批的集成任务、开发节点、调度定义与服务草稿。初始化不自动发布定时或网关服务。
5. 通过进程管理器独立运行 python3 -m metricquery.agent_watch，与门户使用同一 MQ_AGENT_DB。单进程锁防止重复巡检。调度和派生数据每 30 秒检查，质量、标准与业财核验每 5 分钟执行。业务金额不自动修改。
6. Java 适配器使用部署包原有的 Java 8 和类路径。PortalServiceGrants 以 Spring 上下文初始化器注册到数据服务客户端，按真实角色、租户、项目、精确路径及方法核验权限。SchedulerTenantClient 作为 Spring Boot 自动配置类注册在调度 API 服务，使用相同登录票据请求门户的租户清单。

## 验收边界

集成任务映射、开发版本、调度命令和 API 草稿保存于源启各模块。采集和 SQL 试跑由受限适配器执行。DSMP 工作节点回写批次、实例和开发版本。仅本次回执、成功实例及产出都匹配才计为成功。数据服务支持业务日期查询余额、笔数或两者，受保护的试调路径为 GET /metricquery/api/agent/yuanqi/services/{dataset}/{api_id}?biz_date=YYYY-MM-DD。对外发布另行审批。

## HU 信贷采集与本体

项目号、状态字段、角色名称、调度表结构和工作节点路径均针对本次隔离的 4.3 环境。不得直接在其他租户执行。原厂模块、认证入口、许可证及模型配置均由部署环境提供。

1. 校验现有项目与租户后使用 `project.sql` 对齐项目状态、项目成员、作业目录与版本。目录兼容修复仅针对还未写入记录的旧类型表。运维角色支持 HU_OPERATIONS 和 HU_OPERATIONS_PROJ。只按可信门户的登录档案分配工作区。代理在转发业务模块 API 之前调用 `check_native`。会话可用 `TicketVerifier` 合并同会话的并行静态资源查询，所有变更重新鉴权。
2. HU 虚拟机使用独立 PostgreSQL 14，关闭 TCP 监听，采用 Unix socket 和本机 peer 认证。数据库由宿主启动顺序拉起。以 postgres 账号运行 `pg_source.sql`，随后在 hu_business 应用 `pg_dictionary.sql`。仅隔离环境可导入 `pg_seed.sql` 的合成业务数据。调度工作账号 bdap 对源表仅有 SELECT，labctl 只能读源数量及系统目录。
3. 在 MySQL 初始化 `schema.sql` 后运行 `pg_timer.sql`。部署 `control.py`、`flow.py`、`pg_flow.py`、`pg_semantics.py` 和 `pg_warehouse.sql` 至 /opt/lab，额外安装 psycopg2。以 bdap 身份在 hu_dw 应用 `pg_warehouse.sql` 与 `pg_model.sql`。首批也能自动创建 STG 与 ODS，但建模和分析需要另外初始化 pg_model.sql 中的只读视图与模型版本表。已有旧版简图的项目可在备份后运行 `upgrade_graphs.py`，只转换能与原模板逐项匹配的未发布接口并记录前后状态。
4. 应用根目录下 `.dsh/skills/enterprise-ontology/` 存放用户提供的独立技能包。每个治理会话复制这一个目录给临时 DSH 用户目录，加载 skill、skill-filesystem 和 tool-skill。分析岗只有聚合查询工具。仓库不包含用户提供的包。
5. 运维岗选择全流程委托或分别发出采集、建模和开发服务指令。工作节点只读取校验通过的源启映射和 SQL 定版。首次运行逐行核验后，控制端核对实例、批次、版本、调度计划与 timer，再启用每日定时。设定按 Asia/Shanghai 执行，首次配置的计划窗口为 365 天。PG 服务只查询已入账还款本金，逐日对照最新 STG 汇总。原生 API 工厂保存草稿，门户提供独立的受保护 GET 查询。
6. 隔离验证可在安装目录以数据库维护账号运行 `python3 pg_verify.py`，需同目录下提供相关 SQL、工作节点和模型程序。它生成两个随机命名的临时库，测试后清理，业务库与数仓不会被用于写入测试。

### 分层约定

- STG 保留源字段名、类型、精度、状态和更新时间。每次跑批在可重复读事务内提取合同与还款全量快照，以 batch_id 和源主键联合唯一，每表上限 50,000 行，超过上限直接中止。
- ODS 每个业务主键仅保留一条当前记录，新版本须满足 updated_at 递增。源端缺失行、旧版本冲突、孤立还款、还款早于签约、已入账本金超限、空源或核验失败均回滚整批。实际变更批次写入 batch_id。无变更时复跑只增加 STG 快照和批次证据。
- 企业本体由 PostgreSQL 的字段字典、主外键、已注册映射和实测关联生成。合同、入账和冲正指标采用本项目的信贷定义。按机构先汇总每份合同的还款，避免重复累计合同本金。按日仅返回有流水的日期。模型版本按定义摘要复用，指标查询前核对最新批次、逐行差异、维度汇总和字典版本。未知表或口径需先登记和验证。

该链路由 DSMP 原生调度执行受限采集程序。它不使用独立的 SeaTunnel 引擎，开发平台中的作业也未经原生推送向导提交。外部网关发布及授权审批保持原有流程。
