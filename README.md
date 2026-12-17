# 源启 · 数据资产应用平台

| 独立工作空间 | 可直接尝试的任务 |
| --- | --- |
| [资产分析与应用](http://127.0.0.1:8686/) | 对比最近七天存款和贷款余额，核对最新日差额，保存为可重复执行的分析应用 |
| [资产治理与管理](http://127.0.0.1:8686/warehouse) | 查找存款明细表，追踪 `dwd.dwd_sts_dep` 的直接上下游，保存为治理任务 |

两条线分别显示各自的会话、工具、巡检记录和资料。对话和工具记录保存在服务端，用户创建的应用和治理任务保存在当前浏览器。这个公开版本采用合成数据和演示元数据。调度系统、企业门户和外部数据服务需要另行接入。内置空间划分仅用于区分工作内容，生产环境还需独立的身份认证和数据授权。

企业集成部署见 [源启门户、PostgreSQL 与 DSMP 配置](deploy/yuanqi/README.md)。可用能力取决于已安装的模块、项目权限和本机运行配置。

## 在本机运行

准备 Python 3.11 和 MySQL 8。初始化器在项目目录下创建独立 MySQL 实例，默认仅监听 `127.0.0.1:18686`，随后初始化本地 SQLite。请使用独立目录，避免与已有数据源配置共用。

```sh
git clone https://github.com/moodyboat/metricquery.git
cd metricquery
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python scripts/bootstrap_local_demo.py
MQ_ALERT_SCHEDULE=off python -m metricquery serve --host 127.0.0.1 --port 8686
```

## 启用智能体

安装 Git、npm 和 Node.js 24.22.3 以上的 24.x 版本。执行 `python scripts/install_dsh.py`。安装脚本从 [DeepSeek 官方 GitHub](https://github.com/deepseek-ai/deepseek-harness/releases/tag/dsh-v0.3.0-rc.4) 取 SDK，校验 Git 提交，用锁文件安装同版本 CLI。依赖保存在本地 `runtime/`。

在 `config/agent.env` 设置 `MQ_AGENT_AI_API_KEY`，文件权限设为 0600。默认使用 `deepseek-flash`，可通过 `MQ_AGENT_AI_MODEL` 调整。密钥只由服务器加载。模型服务会收到提问、同条线会话最近六条消息、选中对象和查证所需的工具结果。接入自有数据前请确认数据使用范围。

- 分析空间提供指标检索、指标取数、业财对账及补录进度。
- 治理空间提供资产检索、血缘追踪、质量告警、调度查询及 SQL 静态检查。
- DSH 根据问题与工具反馈自主选择下一步。主机校验工具名和参数，模型不能通过这些工具执行终端命令、读取任意文件或执行任意 SQL。工具原始结果供图表和依赖视图使用。
- 未配置密钥时界面标记为本地工具。配置密钥后，运行时缺失或模型失败会明确提示。

## 数据库与种子

| 文件 | 用途 |
| --- | --- |
| [01_mysql_ddl.sql](demo/01_mysql_ddl.sql) | 在独立空演示库创建库、表和视图 |
| [02_mysql_seed.sql](demo/02_mysql_seed.sql) | 首次导入 90 天合成数据，包括 8 个指标、3,420 条指标值、存贷款明细各 540 条、13 类主数据 |
| [init.sql](demo/init.sql) | Docker 首次启动时写入安装标记并给演示账号分配只读查询权限 |
| [bootstrap_local_demo.py](scripts/bootstrap_local_demo.py) | 同一套数据生成逻辑，提供本机初始化、离线 SQL 生成和 SQLite 业务表初始化 |
| [metricquery/data](metricquery/data) | 演示目录、主数据定义、字段映射和血缘 |

独立 SQL 按文件名顺序执行，第二个文件只导入一次。离线生成指定日期的数据可执行 `python scripts/bootstrap_local_demo.py --export-sql runtime/demo --end-date 2026-12-16`，该操作不连接数据库。本机直接初始化以昨天为截止日。SQLite 的会话与巡检、治理、知识库、补录、应用等由各模块自行建表和初始化。

## 用 Docker Compose 启动

在全新目录内生成一次性数据库密码，按需准备 `config/agent.env`，然后启动。首次构建需要访问 GitHub、npm 和 PyPI。Web 服务只绑定本机，两个新版数据卷与旧版演示库分开。

```sh
mkdir -p config
python3 -c "from pathlib import Path; import secrets; p=Path('.env'); p.open('x').write('METRICQUERY_DEMO_PASSWORD='+secrets.token_hex(24)+'\n'); p.chmod(0o600)"
docker compose up -d --build
```

执行 `docker compose down` 停止服务，数据卷会保留。公开演示请另设访问保护和到期策略，请勿直接暴露开发端口。

## 回归测试

安装 `pytest` 与 `httpx` 后执行 `python -m pytest -q`。常规回归不会调用外部模型。安装 DSH 后，协议测试会使用本机 HTTP 测试端验证实际 SDK、工具清单和多步工具调用。
