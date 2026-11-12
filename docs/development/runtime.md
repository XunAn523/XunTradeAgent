# 开发环境与验证入口

本机常驻研究界面当前为 <http://127.0.0.1:5173/research>，按用户 2026-11-12 要求已恢复精简前固定源码 `c688d681084c` 的原界面，默认 `research_new/deepseek-flash`；AlphaMaster 验证子集、F3、内置模拟回放和交易终端保留。实际回退、数据保留与重启验收见[恢复旧版记录](frontend-rollback-20261112.md)。U0–U7 精简方案已撤回。独立合成 Paper 数据/版本保留，其 API/界面/供数与 worker 仍关闭，持续试运行仍待后续证据。以下安装命令用于准备开发或明确的新隔离环境，不用于覆盖常驻部署。

2026-11-12 新增[四组件统一架构审计及迁移标准](../architecture/backend-stack-convergence-20261112.md)。现有配置不等同于全量 Kafka/PG/ClickHouse/Redis 目标；该文档的 K1–K8 尚未实施，不能直接切几个环境变量当成迁移已完成。

后端统一由 uv 0.13.7 和 `backend/uv.lock` 管理，项目 Python 基线为 3.11。前端使用 Node 24.14.1、pnpm 10.33.0 和现有锁文件，版本同时记录在根目录 `.tool-versions`。Windows 启动脚本只调用项目 `.venv`。

锁文件使用官方 `https://pypi.org/simple` 及 `files.pythonhosted.org` 分发地址，保留包版本和 SHA-256。原镜像在 CI 下载单个 wheel 时返回 403，已核对全部分发元数据后切换来源；不要以忽略锁或关闭哈希/TLS 检查解决下载问题。

## 后端安装和运行

安装所需版本的 uv 后，在 `backend` 执行：

```powershell
uv sync --locked --extra dev
$env:XUNTRADE_LOAD_LOCAL_CONFIG = '0'
.\.venv\Scripts\python.exe -m pytest -q -m "not browser"
.\scripts\start_local_api.ps1 -Check
.\scripts\start_local_api.ps1
```

Linux 使用 `.venv/bin/python` 或 `uv run --no-sync python`。`--locked` 检查声明与锁文件一致；修改依赖后执行 `uv lock`，同时提交声明和锁文件。

`XUNTRADE_LOAD_LOCAL_CONFIG=0` 只关闭文件/注册表回退，已存在的进程环境仍有效；先核对 worker 的 `--check` 模式。基础安装包含原生模型 HTTP 依赖 httpx，不需要为模型传输安装 dev 组。依赖锁包含可选组，基础安装不会安装 Torch、存储或事件依赖。按任务启用：

```powershell
uv sync --locked --extra dev --extra storage --extra events
.\scripts\start_local_workers.ps1 -Check
.\scripts\start_local_workers.ps1
```

启动脚本按当前模式启动实际需要的发布、撮合、回测、F1 和恢复 worker，`-Check` 展示无凭据清单；进程归属、两平台命令及停止方式见[独立 worker 启动](worker-startup.md)。默认 F1 使用模板引擎；[AlphaMaster 已验证子集](qualified-alphamaster.md)需要明确配置独立解释器/冻结源码，[F3](f3-factor-combination.md)需要合格固定修订。旧完整上游 `alpha_master_rl_v1` 仍为 NOT_ENABLED，安装可选依赖不自动开放它。锁文件使用官方 HTTPS PyPI 分发及制品摘要。

## 新数据库与 F1 研究

先创建专用空数据库和 DDL 账户，不复用生产或原研究库。将连接地址通过当前进程环境注入；下面的占位值需要替换。在 backend 执行：

```powershell
$env:XUNTRADE_LOAD_LOCAL_CONFIG = '0'
$env:DATABASE_URL = 'postgresql://<app-role>:<password>@127.0.0.1:<port>/<new-database>'
$env:MIGRATION_DATABASE_URL = 'postgresql://<ddl-role>:<password>@127.0.0.1:<port>/<new-database>'
$env:MIGRATION_DATABASE_OWNER_ROLE = ''
uv run --no-sync python -m scripts.migrate --plan
uv run --no-sync python -m scripts.migrate
uv run --no-sync python -m scripts.migrate --plan
```

空库正常执行全部四十项；最后一次应全部 skipped。`--plan` 只读，记录表不存在时显示 pending；已登记 SQL 内容变化则 checksum 拒绝。只有已核对原 0001–0009 schema、且缺迁移登记的旧安装才使用 `--adopt-existing`；它不会猜测/跳过其他编号。不要改已应用 SQL 或默认反向删列。升级与只读回退实测见 [G09](optimization/acceptance/joint-acceptance.md#g092-固定旧版本升级恢复与只读应用回退)。

以下研究配置使用文件产物、内存缓存和已有种子目录，不需要 Kafka/Flink；显式覆盖旧进程中可能遗留的 Paper/采集配置：

```powershell
$env:CATALOG_BACKEND = 'seeded'
$env:WATCHLIST_BACKEND = 'memory'
$env:MARKET_CACHE_BACKEND = 'memory'
$env:MARKET_FACT_STORE = 'disabled'
$env:MARKET_INGESTION_BACKEND = 'disabled'
$env:MVP_RESEARCH_BACKEND = 'postgres'
$env:STRATEGY_STATE_BACKEND = 'postgres'
$env:AGENT_RUN_BACKEND = 'postgres'
$env:AGENT_ANALYSIS_ENGINE = 'deterministic'
$env:ARTIFACT_STORE = 'filesystem'
$env:ARTIFACT_LOCAL_DIR = (Join-Path $PWD 'var/objects')
$env:TRADING_STATE_BACKEND = 'memory'
$env:FACTOR_MINING_ENABLED = '1'
$env:EVENT_PUBLISHING_ENABLED = '0'
$env:CONSUMER_REPLAY_ENABLED = '0'
$env:PAPER_STRATEGY_ROUTING_ENABLED = '0'
uv sync --locked --extra dev --extra storage
uv run --no-sync python -m scripts.worker_runtime --check
uv run --no-sync python -m scripts.worker_runtime
.\scripts\start_local_api.ps1
Invoke-RestMethod http://127.0.0.1:8000/readyz
```

计划应包含版本回测和 F1 两个 worker。Linux 用项目解释器运行 uvicorn，并在另一个终端启动前端。`/healthz` 的 200 只表示 API 存活，`/readyz` 必须在真实依赖及心跳就绪后为 200。F1 还需要已闭合、用途授权、足量且日历/规格合格的快照；种子目录或模型返回成功不会代替这些条件。结束时用同检出的 `python -m scripts.worker_runtime --stop` 停止登记进程，API 按自己的启动方式停止。

## 完整 Paper 开发部署

Paper 在上述安装基础上另装 events/storage，并使用 PostgreSQL、Kafka、ClickHouse 和 Flink。Compose 是本地开发配置；文件中的账户为公开开发值。先在仓库根目录验证展开配置并启动基础服务：

```powershell
docker compose -f infra/compose/compose.yaml --profile core --profile platform config --quiet
docker compose -f infra/compose/compose.yaml --profile core --profile platform up -d postgres redis clickhouse kafka kafka-init flink-jobmanager flink-taskmanager
```

按实际部署设置 DATABASE_URL/MIGRATION_DATABASE_URL 后，在 backend 执行全部 PG 迁移及 `python -m scripts.migrate_clickhouse`，用 `python -m scripts.register_event_schemas` 验证当前事件合同；接入可选 Schema Registry 时先启动该服务，再加 `--publish` 注册。Java 17 下在 `backend/jobs/flink/normalize-bars` 用固定 Maven 3.10.0 执行 `mvn -B -ntp verify`，生成 `target/normalize-bars.jar`，再从根目录启动 `flink-normalize-bars` 服务。Compose 四个 Flink 服务固定至与真实 CI 相同的 1.20.0/Java 17 镜像摘要；不能用浮动标签冒充已验证发布。

API 与 worker 同时设置 `MVP_RESEARCH_BACKEND=postgres`、`STRATEGY_STATE_BACKEND=postgres`、`TRADING_STATE_BACKEND=postgres`、`MARKET_INGESTION_BACKEND=postgres`、`MARKET_FACT_STORE=clickhouse`、`PAPER_STRATEGY_ROUTING_ENABLED=1`、`FACTOR_MINING_ENABLED=1`、`CONSUMER_REPLAY_ENABLED=1`，并共享产物目录、数据库、`PAPER_MATCHING_GROUP_ID`、`FLINK_NORMALIZER_GROUP_ID`。本机连接使用 `KAFKA_BOOTSTRAP_SERVERS=localhost:9094`、`CLICKHOUSE_URL=http://localhost:8123` 和 `FLINK_REST_URL=http://localhost:8082`；ClickHouse 用户/密码与 Compose 一致。Kafka metadata 广播为 Docker Desktop 的 `host.docker.internal`；更换外部端口必须同步客户端，Compose 会同步广播端口。非 Docker Desktop 主机应先配置可从主机和容器解析的广播域名。

`uv run --no-sync python -m scripts.check_compose` 实际展开默认及改为 19094 的配置，检查广播/映射一致、固定 Flink 镜像和 raw 隔离主题；不启动服务。`worker_runtime --check` 在完整配置下应列出五个 worker。启动后等首个已完成 Flink checkpoint 和全部必要 worker READY，再核对 `/readyz`、`/v1/runtime/status` 及 `/runtime`。明确批准固定策略/账户绑定后才产生新的自动委托，来源/日历/账户资格不能靠开启总开关获得。

升级时先按[Paper 部署顺序](paper-strategy-routing.md#部署与恢复)停止旧消费与发布，再迁移及启动同版 API/worker；保留消费组、offset、收据及账本。完整链路与故障验证现使用[本机隔离入口](local-pipeline-acceptance.md)，新建并只操作归属明确的实验容器，不使用持续试运行资源；历史 [S07](optimization/acceptance/07-paper-loop-and-recovery.md) 证据保留。MinIO/Spark 是可选基础设施，不属于文件产物/F1 Paper 的必需路径。

## 配置来源

统一模式使用 `infra/compose/unified.env.example`，职责固定为 PG 事务与复杂元数据、CH 时序查询、Redis 缓存/协调、Kafka 分发。设置 `XUNTRADE_STACK_PROFILE=unified`，研究界面使用 `EXECUTION_MODE=disabled`，Paper 使用 `paper`；持久化 PG 不代表开启交易。统一模式启动前执行 `python -m scripts.check_stack`、全部 PG/CH 迁移及 `python -m scripts.setup_unified_topics --check`。独立处理与 Redis 配置可用：

2026-11-12 本机已完成统一研究部署，当前来源 `484e0ef`，入口、逐步验收、历史迁移、重启及回退见[部署交接](unified-stack-deployment-20261112.md)。旧独立 Paper 继续暂停；以下原五 worker 命令描述 legacy 路径，当前统一研究部署使用七类 worker。

```powershell
docker compose -p xun-unified-research -f infra/compose/unified-processing.yaml -f infra/compose/unified-cache.yaml config --quiet
docker compose -p xun-unified-research -f infra/compose/unified-processing.yaml -f infra/compose/unified-cache.yaml up -d
```

统一研究模式启用七类独立 worker，Paper 为九类；API 与 Agent worker 使用相同冻结模型配置，其他 worker 清除模型凭据。可使用 `python -m scripts.worker_runtime --supervise` 监护退出子进程；关闭部署时先停止归属明确的监护父进程，再执行 `--stop`，防止被自动重启。该进程监护不替代主机开机服务。各数据库环境使用独立 Kafka/Redis，避免相同本地租户与消费组跨库争抢。

历史投影按[本轮验收](stack-unification-acceptance-20261112.md)执行；迁移前必须验证 PG/CH/冻结归档的备份恢复。历史报告重新组合内容校验成功后才移除 PG 长序列；应用回退前先 `python -m scripts.analytics_history --restore-reports`，保留向前兼容迁移表和新组件数据。

开发默认先读取白名单内的 `backend/.env`，它作为用户明确编辑的本机配置覆盖继承的旧进程字段；其余字段由进程环境、原 `backend/.env.local` 及 Windows 用户环境依次补缺。显式空值禁用旧值回退。部署/测试设置 `XUNTRADE_LOAD_LOCAL_CONFIG=0` 关闭全部本机文件及注册表读取；详见[本机模型配置](local-model-env.md)。

设置 `XUNTRADE_LOAD_LOCAL_CONFIG=0` 后，不读取本地文件及注册表。测试公共配置在导入应用之前禁用回退，并切到内存后端、关闭行情事实写入和真实模型配置。专用集成测试通过 `XUNTRADE_TEST_DATABASE_URL` 显式注入数据库，不沿用用户 `DATABASE_URL`。

开关支持 `0`、`1`、`false` 和 `true`，拼写错误直接报错。部署应禁用开发回退，只注入该部署需要的配置。

## 前端

在 `frontend` 执行：

```powershell
pnpm install --frozen-lockfile
pnpm build
pnpm check:bundle
pnpm dev
```

API 地址由 `VITE_API_BASE_URL` 配置。后端运行日志位于被 Git 忽略的 `backend/var/runtime/`。

## 浏览器与数据库验收

先为本机 `xuntradeagent_test_*` 数据库执行项目迁移并安装前端依赖，再在 `backend` 执行：

```powershell
uv sync --locked --extra dev --extra storage --extra browser
uv run --no-sync python -m playwright install chromium
$env:XUNTRADE_TEST_DATABASE_URL = 'postgresql://<test-role>:<test-password>@127.0.0.1:<port>/xuntradeagent_test_browser'
$env:XUNTRADE_BROWSER_CHANNEL = 'chromium'
$env:XUNTRADE_BROWSER_PORT = '5173'
uv run --no-sync python -m pytest -q tests/e2e/test_strategy_authoring_browser.py
```

测试只启动和关闭自己的服务。Windows 可使用已安装的 Edge，即默认 `msedge` 通道。5173 模式验证默认来源白名单；未指定端口时使用空闲测试端口及显式白名单。

完整前端验收先在 frontend 执行 `node scripts/build-chart-benchmark.mjs`，再于 backend 执行 `python -m pytest -q -m browser`；包括十个生产冷路由、图表、策略保存、研究/因子/回测/Paper 和请求生命周期。升级用例需要固定旧 Git 对象 `b54f575a91eeff45579e971382539bdcbebeecfb`，浅克隆先执行 `git fetch --no-tags --depth=1 origin <该完整 SHA>`，CI 已显式执行。测试数据库账户需可创建/删除随机测试库，不可指向业务数据库。

## 本地验收与历史 CI

2026-11-09 用户明确不再需要 GitHub CI。原工作流移出 `.github/workflows/`，保存在[历史定义](ci-workflow-reference.yml)，远端 CI 工作流停用；不再因账户账单/消费限额阻塞开发，也不再要求每次 push 等待九项 Actions。当前执行规则见[本地验收政策](local-acceptance-policy.md)。

历史九任务涵盖 Ubuntu/Windows 后端、前端/Compose、PG/浏览器、ClickHouse、Kafka、Ubuntu/Windows Flink 及真实 Flink/Paper 升级与十七种金融故障场景，原[联合验收](optimization/acceptance/joint-acceptance.md)作为历史证据保留。对应测试、冻结输入及原财务比较不删除；本地跳过外部集成不等于这些场景通过。原先只允许专用 CI 运行的故障夹具仍保留归属保护，后续迁移到本机隔离验收入口，不能伪造 CI 标志绕过保护。

[完整优化与验收](optimization/complete-optimization-plan.md) · [第二步方案](optimization/02-runtime-dependencies-and-ci.md)
