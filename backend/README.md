# XunTradeAgent Backend

当前后端包含数据中台、两阶段 Agent、因子研究、策略编写、回测与 Paper 交易实现。数据中台提供多来源行情、格式转换、Catalog、缓存、派生周期和可选持久化适配；完整因子挖掘的范围与实施状态见下文。

EastMoney 的公开行情 CDN 可能对个别编号节点（如 `82.push2`）直接断连。Provider 使用经验证的 `push2delay` 镜像优先、固定备用镜像回退、低并发与一次退避重试；不会修改系统 DNS、关闭防火墙或规避访问控制。

## 本地运行

用户策略可对指定发布修订和固定快照进行单次研究评估并读取持久化结果，支持冻结因子修订及真实持仓反馈，见[求值合同](../docs/development/user-strategy-runtime.md)。固定策略/账户绑定的自动 Paper 路由已通过[第七步完整验收](../docs/development/optimization/acceptance/07-paper-loop-and-recovery.md)，仍需明确启用开关、授权来源和账户批准。

PostgreSQL Paper 的新委托已接入共享费用、数量、资金、T+1、部分成交及所属批次保护，限定已登记规格/日历的 CN 普通主板日频研究模型。旧订单保持可读，普通未完成委托可幂等取消；内存模式是进程内演示。支持范围、前收盘依据和管理 API 见[共享成交合同](../docs/development/execution-and-backtest.md)。有序传输及十七种完整故障场景已与冻结经济/财务基线比较通过，不代表其他市场或实盘支持。

数据用途和快照预检见[服务端合同](../docs/development/data-use-and-preflight.md)。公共行情可用于观察和冻结后的研究，Paper/订单权限独立校验；旧无来源证明的快照保留读取，新执行重新冻结。新接口 `POST /v1/factor-data-preflight` 返回 F1 分段与拒绝原因，不以运行下限替代正式评价门槛。

版本、配置隔离、可选依赖与 CI 入口见[开发环境说明](../docs/development/runtime.md)。

```powershell
cd backend
uv sync --locked --extra dev
uv run --no-sync uvicorn apps.api.src.main:app --app-dir . --reload
```

默认 `MARKET_CACHE_BACKEND=memory`，方便无基础设施调试。启动 Redis 后设定：

```powershell
$env:MARKET_CACHE_BACKEND='redis'
$env:REDIS_URL='redis://localhost:6379/0'
uv run --no-sync uvicorn apps.api.src.main:app --app-dir . --reload
```

`InstrumentCatalog` 默认使用两个本地种子标的，便于无基础设施调试。启动 PostgreSQL 后可切换为权威参考数据，并同步东财公开清单中的沪深北 A 股标的：

```powershell
cd ..
docker compose -f infra/compose/compose.yaml --profile core up -d postgres redis
cd backend
# 按运行手册先注入 DATABASE_URL / MIGRATION_DATABASE_URL。
uv run --no-sync python -m scripts.migrate
uv run --no-sync python -m scripts.sync_cn_equity_catalog
$env:CATALOG_BACKEND='postgres'
$env:MARKET_CACHE_BACKEND='redis'
uv run --no-sync uvicorn apps.api.src.main:app --app-dir . --reload
```

PostgreSQL 只包含标的、映射、日历、交易规格、Provider 能力与查询审计摘要；迁移中没有 K 线事实表。

目录同步先完整拉取并校验 A 股快照，再在一个事务中写入 `instruments`、`symbol_mappings` 与 `instrument_trading_specs`。若有效标的少于 3,000 条会拒绝写入；可先运行 `python -m scripts.sync_cn_equity_catalog --dry-run` 验证上游响应。同步会关闭旧的东财映射有效期而不删除历史标的，以保留映射审计轨迹。

若在 WSL 中执行且只安装了 PostgreSQL 客户端，可使用 `python3 -m scripts.sync_cn_equity_catalog --psql`。该模式通过本机 `psql` 的 `COPY` 协议执行相同的原子同步，不需要在 WSL 额外安装 Python 数据库驱动。

开发前端默认可从 `http://127.0.0.1:5173` 或 `http://localhost:5173` 调用只读市场接口；部署环境必须通过 `CORS_ALLOWED_ORIGINS` 显式配置允许的来源。`MARKET_CACHE_BACKEND=redis` 时，缓存、单飞锁、令牌桶和熔断状态均由 Redis 在多实例之间协调；内存模式只用于本地开发与单元测试。

接口：

- `GET /healthz`
- `GET /readyz`
- `GET /v1/runtime/status`、前端 `/runtime`：依赖、独立 worker 与队列状态；就绪失败返回 503，存活接口保持独立。恢复接口只入队，另启恢复 worker。配置、预算及模式见[运行状态合同](../docs/development/runtime-health.md)。
- `GET /v1/market/providers`
- `GET /v1/market/instruments?provider_id=eastmoney_public&query=600519`
- `GET /v1/market/bars?provider_id=eastmoney_public&instrument_id=EQUITY:CN.SSE:600519&timeframe=5m&limit=120`

若已取得经核验的沪深北公开目录 CSV，可按[公开标的目录增补](../docs/operations/public-equity-catalog.md)同时补齐两套 PostgreSQL 目录，并保留已有映射和自选。

## 自选接口

自选标的以统一 `instrument_id` 保存，报价读取时由标的关联的 Provider 刷新；收藏记录不会随页面刷新而丢失。

- `GET /v1/watchlist/items`
- `POST /v1/watchlist/items`，请求体：`{"instrument_id":"EQUITY:CN.SSE:600519","provider_id":"eastmoney_public"}`
- `PATCH /v1/watchlist/items/{instrument_id}`，请求体：`{"group_id":"<uuid>"}`；传 `null` 归入未分类
- `DELETE /v1/watchlist/items/{instrument_id}`
- `GET /v1/watchlist/groups`
- `POST /v1/watchlist/groups`、`PATCH /v1/watchlist/groups/{group_id}`，请求体：`{"name":"成长科技"}`
- `DELETE /v1/watchlist/groups/{group_id}`；删除板块仅清空归类，不删除其中标的

执行 `python -m scripts.migrate` 后，`CATALOG_BACKEND=postgres` 会默认启用 `WATCHLIST_BACKEND=postgres`，将自选写入 PostgreSQL。无 PostgreSQL 的本地启动仍使用进程内存回退，方便前端开发但重启后不保留收藏。

东财 Provider 的质量标签为 `DISPLAY_ONLY`，Agent 另有 `LIVE_OBSERVATION` 观察模式；数据用途已通过统一服务端策略和快照证明校验。公共来源可用于观察和冻结研究，Paper/订单另行授权，未知来源不默认允许。详见[数据用途合同](../docs/development/data-use-and-preflight.md)。

## Agent 两阶段分析与审计

执行 `python -m scripts.migrate` 时必须包含 `0006_agent_analysis_artifacts.sql`。该迁移会持久化每份 Agent 输入快照的完整规范化 K 线，并以追加方式保存 Stage 1、Stage 2、策略路由、语义校验和模型审计记录。运行时也会在本地 `backend/var/agent_audit/` 生成 JSON 审计副本；该目录被 Git 忽略。

默认 `AGENT_ANALYSIS_ENGINE=deterministic`，使用 PA 风格确定性回退引擎，但仍按独立 Stage 1/Stage 2 编排、校验和审计。接入任一 OpenAI 兼容模型服务时设置：

```powershell
$env:AGENT_ANALYSIS_ENGINE='openai_compatible'
$env:AGENT_LLM_BASE_URL='https://<provider>/v1'
$env:AGENT_LLM_API_KEY='<local-secret>'
$env:AGENT_LLM_MODEL='<model-name>'
# Optional: 45 seconds and two retries are defaults.
$env:AGENT_LLM_TIMEOUT_SECONDS='45'
$env:AGENT_LLM_MAX_RETRIES='2'
# auto is the default; PA_Agent's Tencent DeepSeek Flash route uses prompt_only.
$env:AGENT_LLM_JSON_MODE='auto'
```

多个模型通过注册表接入和切换；注册表只引用密钥环境变量，不能包含明文 `api_key`。例如：

```powershell
$env:AGENT_LLM_PROVIDERS_JSON='[
  {"provider_id":"pa_deepseek_flash","adapter":"openai_compatible","base_url":"https://copilot.tencent.com/v2","model":"openclaw_wb/deepseek-v4-flash","api_key_env":"PA_DEEPSEEK_FLASH_API_KEY","json_mode":"auto"},
  {"provider_id":"another_openai_model","adapter":"openai_compatible","base_url":"https://example.com/v1","model":"model-id","api_key_env":"ANOTHER_LLM_API_KEY"}
]'
$env:AGENT_LLM_ACTIVE_PROVIDER='pa_deepseek_flash'
```

运行创建接口可传 `model_provider_id` 覆盖默认模型；省略时使用 `AGENT_LLM_ACTIVE_PROVIDER`。`GET /v1/capabilities` 仅返回可用模型的非敏感元数据和密钥是否已配置。新协议适配器可通过 `ModelProviderEngineFactory.register_adapter()` 注册，不影响 Agent 的两阶段、校验和审计契约。

LLM 路径严格执行“市场诊断 → 策略文件路由与历史经验 → 交易决策”。所有输入均为数据中台的规范化闭合 K 线；Stage 2 的 JSON 会校验来源权限、K 线引用、止损字段（字段必须存在且可为 `null`）、可选止盈、方向价格关系与首个止盈的风险收益比。`POST /v1/workspaces/{workspace_id}/incremental-runs` 是数据中台在产生新闭合 K 线后调用的增量入口；未传 `parent_run_id` 时会自动绑定同数据源、同标的、同周期的最近完成运行。

## 因子挖掘与研究发布

F1 已接通规范快照、五类有限模板、独立进程搜索/验证、去重、因子库、指定修订发布及原执行器重算。DSL 引用和版本回测固定原修订与映射。逐项证据见 [F1 矩阵](../docs/development/optimization/acceptance/05-f1-matrix.md)。

新研究入口：

- `/v1/factor-mining/capabilities`、`/validate-request`、`/preflight`。
- `/v1/factor-mining/runs` 及指定运行的取消、事件、trials 和按需详情。
- `/v1/factor-mining/factors`、指定修订的详情/引用/重算/撤销及 `/publications`。
- `/v1/versioned-backtests`：指定修订的原留出复现或探索任务。

默认 `FACTOR_MINING_ENABLED=0`。启用 PostgreSQL、执行现有全部迁移、配置产物存储后，分别启动 API 与 `python -m apps.factor_mining_service.worker`；回测另启 `python -m apps.backtest_service.worker`。API 不隐式启动计算。正式研究还需要匹配的交易日历、来源与单位证明，以及至少 120/40/40 个有效样本。

Paper 固定修订启用使用 `/v1/paper-strategies` 与 `0038/0039`，默认 `PAPER_STRATEGY_ROUTING_ENABLED=0`。旧路由预览不自动升级；新命令明确修订及已校验历史快照，固定账户、版本和批准时点。正常消费与恢复 worker 已接入自动求值及 STRATEGY 委托，信号、订单与消费效果同事务；API 与 worker 的开关必须一致，修改后重启。界面管理与完整联合故障基线继续实施，部署及预算见[路由合同](../docs/development/paper-strategy-routing.md)。

旧 `/v1/factor-runs` 的确定性基线新结果为 DRAFT/LEGACY/NOT_RUN，旧状态及报告保持读取，旧发布接口不能绕过 F1 报告门槛。AlphaMaster 为 NOT_ENABLED，不因依赖就绪而启用新搜索。完整请求、分页、预算、发布与回退见 [F1 合同](../docs/development/factor-mining-contract.md)。

实施见[第五步方案](../docs/development/optimization/05-factor-runtime-consistency.md)，验证见[因子挖掘验收清单](../docs/development/factor-mining-acceptance.md)。

## Flink 行情流构建与状态

使用 Java 17、Maven 3.10.0 构建，Flink 依赖固定为 1.20.0，Kafka connector 为 3.3.0-1.20。CI 在 Linux/Windows 分别执行，Maven 分发包按 [Apache 官方 SHA-512](https://archive.apache.org/dist/maven/maven-3/3.10.0/binaries/apache-maven-3.10.0-bin.zip.sha512) 核对；编译、测试及打包插件版本进入 POM。项目根目录先进入 `backend`：

```powershell
mvn -B -ntp -f jobs/flink/normalize-bars/pom.xml verify
```

产物为 `jobs/flink/normalize-bars/target/normalize-bars.jar`。三项真实 Flink keyed-state 测试覆盖租户/来源/时间/修订隔离、重复抑制、冲突及 checkpoint 恢复；分区身份与 PG/Python 协议一致。形成中观察继续由网关缓存提供，已闭合行情才进入不可变事实与闭合事件流。

默认消费者组升级为 `xuntrade-flink-normalize-bars-v2`，状态 UID 为 `series-revision-dedup-v2`。升级先停旧标准化和发布程序，迁移至 `0035`、构建/部署匹配版本，再恢复发布及处理。v1 的逐根 Integer 状态键不能直接当作 v2 的流内 String 状态恢复；保留旧 offset/savepoint 供核对，新组从可用保留区间读取，PG 下游按原业务身份抑制重放。历史跨分区乱序不能靠升级自动重排，进入隔离的触发按原证据审核。完整 Kafka/Flink/ClickHouse/Paper 故障矩阵继续按 S07 验收。

## 消费隔离恢复

迁移 `0036` 后，`python -m scripts.replay_market_deliveries list` 查看原隔离及最近恢复状态，`request --delivery-id <uuid> --reason "已核对的恢复原因"` 创建幂等队列请求，`status --replay-id <uuid>` 读取结果。另启 `python -m apps.trading_service.replay_market_worker` 执行，`--once` 用于单次验收；使用与普通 Paper 消费相同的数据库、ClickHouse 和 `PAPER_MATCHING_GROUP_ID`。恢复保留原失败及字节，不回退 Kafka offset，权限和业务去重仍生效。新消费写入的代次约束与旧程序不同，升级先停旧 worker，具体预算和部署顺序见[消费恢复合同](../docs/development/market-consumption.md)。
