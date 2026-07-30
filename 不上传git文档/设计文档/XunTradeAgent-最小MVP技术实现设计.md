# XunTradeAgent：最小 MVP 技术实现设计

- 文档状态：实施细化 v1.1；不替代冻结规范
- 日期：2026-07-30
- 唯一实施基线：`XunTradeAgent-MVP最终实施规范.md`（冻结版 v1.1）
- 上游架构：`XunTradeAgent-智能体交互与Skill-MCP能力设计文档.md`
- 目标：以最小可运行闭环验证五中台边界、实时数据、因子信号、Agent 决策、订单意图和模拟交易，不牺牲后续扩展能力。

本文只展开冻结规范已经确定的技术实现。若与冻结规范或详细目录树冲突，依次以冻结规范、详细目录树为准；本文不再定义额外的实盘模式、前端中台或根目录结构。

## 1. MVP 的交付边界

MVP 不追求一次实现完整的多券商、多模型、多资产和全自动实盘交易；它必须形成如下可审计闭环：

```text
行情源 / 回放数据
  → Python Gateway：原始事件归档 + canonical Protobuf
  → Kafka `market.canonical.v1`
  → Java Flink 实时校验、去重、K 线收盘判定与指标计算
  → 统一市场快照
  → 因子信号 + PA 两阶段 Agent 决策
  → 必填止损、可选止盈的 OrderIntent
  → 交易中台风险校验
  → Paper Broker 模拟订单 / 成交 / 持仓
  → Kafka 事件 + ClickHouse 行情查询 + PostgreSQL Agent/交易审计 + 前端实时展示
  → Spark 批量验证与回放报告
```

### 1.1 本期必须具备

| 五中台 | MVP 必须交付 | MVP 暂不交付 |
| --- | --- | --- |
| 数据中台 | 一个真实数据源（MT5）和一个回放源（Parquet/CSV）；统一 K 线、数据快照、格式转换工厂、Flink 实时处理 | 全部数据供应商、逐笔数据、跨市场主连自动切换 |
| 交易中台 | Paper Broker、订单/成交/持仓账本、风控、订单转换工厂、订单状态机 | 实盘下单；复杂组合单；跨券商资金划转 |
| 因子挖掘中台 | AlphaMaster StackVM 公式执行、已有策略回放、基础回测、信号发布 | 强化学习大规模训练、GPU 集群调度、自动策略上线 |
| Agent 自动交易中台 | PA_Agent Stage 1/2 结构化决策、决策树、Skill/MCP 目录、订单意图、规则校验 | 自由多 Agent 群体、未审计的自动实盘执行 |
| 前端交互 | 工作区、分析回合、K 线/指标、时间线、决策树、订单意图与模拟订单状态 | 团队协作、外部渠道、完整文档编辑器 |

### 1.2 明确的安全切线

MVP 的唯一可执行券商是 `paper`。项目保留 `MT5BrokerAdapter` 的端口、请求转换器和契约测试夹具，但生产配置中不提供实盘凭据、不注册 `submit live order` MCP。这样既保留下单接口和未来扩展点，也避免在数据、风险、对账尚未经验证时直接自动实盘交易。

## 2. 技术栈与选型理由

| 层 | 选型 | 用途与理由 |
| --- | --- | --- |
| 前端 | React + TypeScript + Vite | 复用 LangAlpha 的前端结构；类型化事件与组件边界清晰。 |
| API / Agent / 因子服务 | Python 3.12 + FastAPI + Pydantic + `asyncpg` | 与 PA_Agent、AlphaMaster 的 Python / PyTorch 实现直接兼容；异步 I/O 可处理 API、SSE 和 Kafka 协调。 |
| Kafka 客户端 | `confluent-kafka`（Python，底层 librdkafka） | 数据源网关与业务服务的高吞吐、低延迟事件发布/消费。 |
| 实时计算与传输 | Apache Flink（JVM / Java 实现 DataStream 作业） | 事件时间、水位线、状态、去重、窗口、Kafka 事务兼容 checkpoint 和可水平扩展流处理；外部 Sink 以幂等收敛。 |
| 消息队列 | Apache Kafka（KRaft 模式）+ Schema Registry | 实时数据与领域事件总线；分区顺序、回放、消费者隔离和模式演进。 |
| 行情 / 分析数据库 | ClickHouse | 高吞吐追加和列式查询：股票等多资产 K 线、指标、特征、不可变快照、数据质量事件及订单/回测分析副本。 |
| 事务与 Agent 历史数据库 | PostgreSQL + `pgBouncer` | 工作区、Agent 回合与消息、工具调用、决策树、订单意图、审批、订单/成交/持仓权威账本、风控、审计、Outbox。 |
| 批量验证 | Apache Spark（Spark SQL + PySpark） | 对 ClickHouse 行情、历史 Parquet、Kafka 落盘和 PostgreSQL Agent/交易审计做可重复的质量、因子/订单回放验证。 |
| 对象存储 | S3 兼容 MinIO（本地）/ 云对象存储（生产） | Provider 原始载荷、历史 Parquet、回测曲线、检查点、报告和 Spark 输入输出；不承担热查询。 |
| 缓存 / 分布式锁 | Redis | 最新快照索引、短时查询缓存、SSE 游标、幂等/限流辅助；不存最终订单事实。 |
| 可观测性 | OpenTelemetry + Prometheus + Grafana + Loki/Tempo | 追踪从市场事件到订单意图、模拟成交的链路和延迟。 |

### 2.1 为什么 Kafka、Flink、Spark 同时存在

- **Kafka** 是传输和事件日志：服务解耦、按分区保序、可回放。
- **Flink** 是在线计算：消费 Kafka，完成实时转换、窗口、收盘判定、特征计算和实时风险输入，结果写回 Kafka、ClickHouse 和对象存储。
- **Spark** 是离线验证：读取 ClickHouse、已落盘事件和 Parquet 做全量重放、质量核验、因子/订单不变量验证和报告生成；不在订单决策链路上。

因此，实时交易路径不等待 Spark；Spark 的失败会阻止策略/Adapter 晋升，但不干扰已在运行的模拟回放任务。

## 3. MVP 服务与部署拓扑

```mermaid
flowchart LR
    P[MT5 / Parquet Replay] --> MG[market-gateway]
    MG --> K1[(Kafka: market.raw.v1)]
    MG --> KC[(Kafka: market.canonical.v1)]
    K1 --> O[(Object storage / Parquet)]
    KC --> F1[Flink: normalize-bars]
    F1 --> K2[(Kafka: market.bar.v1)]
    F1 --> CH[(ClickHouse: bars / quality)]
    K2 --> F2[Flink: feature-snapshot]
    F2 --> K3[(Kafka: market.snapshot.v1)]
    F2 --> CH
    K3 --> FS[factor-service]
    K3 --> AS[agent-service]
    FS --> K4[(Kafka: factor.signal.v1)]
    K4 --> AS
    AS --> K5[(Kafka: order.intent.v1)]
    K5 --> TS[trading-service]
    TS --> PB[paper-broker]
    PB --> K6[(Kafka: trade.execution.v1)]
    TS --> PG
    API[api-service] <--> PG
    API <--> R[(Redis)]
    WEB[React Web] <-->|REST / SSE| API
    K6 --> O
    O --> SP[Spark verification jobs]
    PG --> SP
```

### 3.1 最少进程

本地开发使用 Docker Compose 启动：PostgreSQL、ClickHouse、Kafka、Schema Registry、Flink JobManager / TaskManager、MinIO、Redis、API、Market Gateway、Agent Service、Factor Service、Trading Service、Web 与 Spark 的按需作业容器。生产部署将每个无状态服务和 Flink/Spark 计算资源独立扩容。

| 进程 | 同步接口 | 异步接口 | 关键职责 |
| --- | --- | --- | --- |
| `api-service` | REST、SSE、WebSocket | Outbox 发布 / 事件投影 | 工作区、认证、回合、订单确认、前端 DTO |
| `market-gateway` | Adapter 健康接口 | 同一 Kafka 事务产出 `market.raw.v1`、`market.canonical.v1` | 接入 MT5 / 回放源；Python Factory 转换并保留原始载荷与映射版本 |
| `flink-normalize-bars` | 无 | 消费 `market.canonical.v1`、发布 Kafka | canonical 校验、去重、修订、收盘判定、质量事件 |
| `flink-feature-snapshot` | 无 | 消费/发布 Kafka | 指标、最新完整快照和轻量特征 |
| `factor-service` | 因子/回测 REST | 消费快照、发布信号 | StackVM 公式、已有策略回放、基础回测 |
| `agent-service` | 回合、Skill/MCP REST | 消费快照/信号，发布订单意图 | PA 两阶段决策、规则校验、决策树 |
| `trading-service` | 预检、确认、查询 REST | 消费意图、发布订单/成交事件 | 风控、Paper Broker、账本、对账、通知 |
| `spark-verifier` | 作业启动/报告 REST | 读取 Parquet、Kafka 落盘和 PG | 离线验证、回放、不变量报告 |

## 4. 仓库与模块落地树

MVP 遵循主设计中的五中台；本期在下列目录内实现，禁止跨越 `ports` 直接依赖 Adapter：

```text
xuntardeagent/
├── backend/
│   ├── apps/api/                          # FastAPI：REST、SSE、鉴权、投影 API
│   ├── platforms/
│   │   ├── shared/{contracts,events,kernel,observability}/
│   │   ├── data_hub/{domain,application,ports,factories,transformers,adapters}/
│   │   ├── trading_hub/{domain,application,ports,factories,transformers,adapters}/
│   │   ├── factor_hub/{domain,application,ports,adapters}/
│   │   └── agent_trading_hub/{domain,application,ports,skills,mcp,policies,adapters}/
│   ├── jobs/
│   │   ├── flink/{common,normalize-bars,feature-snapshot}/  # Java DataStream
│   │   └── spark/{verify_market_data,verify_factor_replay,verify_order_intents}.py
│   ├── proto/                             # Kafka / gRPC（如启用）的 Protobuf schema
│   ├── migrations/
│   ├── tests/{contract,integration,e2e}/
│   └── scripts/
├── frontend/                              # React/TypeScript：LangAlpha 风格工作台
├── infra/
│   ├── compose/
│   ├── kafka/
│   ├── flink/
│   ├── spark/
│   ├── clickhouse/
│   ├── postgres/
│   └── observability/
└── THIRD_PARTY_NOTICES.md
```

## 5. 实时事件模型：Kafka + Protobuf

### 5.1 事件 Envelope

所有 topic 使用 Protobuf（Schema Registry 管理兼容性）。各 Topic wrapper 复用 `EventMeta` 并以 `oneof` 声明允许的业务载荷，禁止用无类型 `bytes` 绕过 schema 校验。市场流按 `instrument_id` 分区；订单流按 `account_id` 分区，保证同一标的或账户内的有序处理。

```protobuf
message EventMeta {
  string event_id = 1;          // UUIDv7
  string event_type = 2;        // 例：market.bar.closed.v1
  uint32 schema_version = 3;
  google.protobuf.Timestamp occurred_at = 4;
  string correlation_id = 5;    // 一次分析/订单全链路关联
  string causation_id = 6;      // 上游事件 ID
  string tenant_id = 7;
  string producer = 8;
}
```

价格、数量和金额统一使用 `DecimalValue { bytes unscaled = 1; sint32 scale = 2; }`；禁止 `float`、`double` 或 JSON 数字/字符串承载金融精度。Python 使用 `Decimal`，ClickHouse 使用 `Decimal(38,12)`，PostgreSQL 使用 `NUMERIC`。

### 5.2 MVP Topic 目录

| Topic | Key | 生产者 → 消费者 | 保留策略 / 说明 |
| --- | --- | --- | --- |
| `market.raw.v1` | `provider_id:provider_symbol` | Gateway → 对象存储归档 / Spark | 保留原始请求/载荷摘要，短期可回放 |
| `market.canonical.v1` | `instrument_id:timeframe` | Gateway → Flink | 已转换候选 K 线，含 raw 引用、映射与 Transformer 版本 |
| `market.bar.v1` | `instrument_id:timeframe` | Flink → ClickHouse、因子、Agent、对象存储 | 仅标准化 OHLCV 与质量信息 |
| `market.snapshot.v1` | `instrument_id:timeframe` | Flink → 因子、Agent、API 投影 | 已收盘快照，供决策和信号使用 |
| `factor.signal.v1` | `instrument_id` | 因子 → Agent、API | 策略版本和快照 hash 必填 |
| `agent.run.v1` | `run_id` | API/Agent → API 投影 | 回合阶段、Skill/MCP 轨迹 |
| `order.intent.v1` | `account_id:instrument_id` | Agent → Trading | 命令：仅 `proposed` 意图，含 command/idempotency key；交易中台为唯一消费者 |
| `trade.execution.v1` | `account_id` | Trading → API、ClickHouse（分析副本）、对象存储 | `TradeLifecycleEvent.oneof`：订单、成交、持仓、风险事件；PG 账本为权威 |
| `dead-letter.v1` | 原 topic/key | 所有服务 → 运维 / Spark | 反序列化、schema、业务不可恢复错误 |

Topic 的兼容策略采用“只增字段、不改语义、不复用字段号”。破坏性修改必须创建新 topic 或新 major schema；消费者先双读后切换，禁止直接在生产 topic 上删改字段。

### 5.3 可靠投递与幂等

- HTTP/API 写 PostgreSQL 与 `outbox_events` 在同一事务中完成；Outbox Publisher 才将事件投递 Kafka。
- Kafka 消费者使用事件 `event_id` 幂等表或业务唯一键去重；数据库写入带唯一约束。
- Flink 对 Kafka 可以使用 checkpoint/事务；对 ClickHouse 和对象存储固定为“至少一次投递 + stable key 幂等收敛”，以 `event_id`、`snapshot_key`、`(instrument_id,timeframe,open_time,revision)` 去重，不把行情写入 PG。
- 订单永远使用 `client_order_id` / 幂等键；网络超时先查询本地账本与 Broker，再决定重试。
- 命令结果以关联相同 `correlation_id`、`causation_id=command_id` 的领域事件返回；API/SSE 只投影事件，绝不因重发命令推断订单状态。

## 6. 数据中台 MVP：格式转换工厂与 Flink 实时计算

### 6.1 统一数据流

```mermaid
flowchart LR
    A[MT5Adapter / ParquetReplayAdapter] --> B[RawMarketEvent]
    B --> C[market.raw.v1 + raw artifact]
    B --> E[Python FormatTransformerFactory]
    E --> F[market.canonical.v1]
    F --> D[Flink NormalizeBarsJob]
    D --> G[market.bar.v1 + ClickHouse + Parquet]
    G --> H[Flink FeatureSnapshotJob]
    H --> I[MarketSnapshot + QualityReport]
    I --> J[market.snapshot.v1 + ClickHouse + artifact]
```

### 6.2 可扩展 Adapter / Transformer 契约

复用 PA_Agent `DataSource` 与 `create_data_source()` 的思想，但升级为“连接”和“格式转换”两类可独立替换的端口：

```python
class MarketDataProvider(Protocol):
    provider_id: str
    async def health(self) -> ProviderHealth: ...
    async def fetch_history(self, request: ProviderHistoryRequest) -> AsyncIterator[RawMarketEvent]: ...
    async def subscribe(self, request: ProviderSubscription) -> AsyncIterator[RawMarketEvent]: ...

class MarketFormatTransformer(Protocol):
    provider_id: str
    payload_kind: str
    def to_canonical(self, raw: RawMarketEvent, mapping: SymbolMapping) -> CanonicalMarketBar: ...

class DataSourceFactory(Protocol):
    def create(self, provider_id: str, credential_ref: str | None) -> MarketDataProvider: ...

class FormatTransformerFactory(Protocol):
    def resolve(self, provider_id: str, payload_kind: str, version: str) -> MarketFormatTransformer: ...
```

MVP 注册 `mt5` 与 `parquet_replay` 两组 Provider + Transformer。未来接入 TradingView、东方财富、AkShare、Tushare、OKX 时，只增加 Adapter、Transformer、品种映射和契约测试，不修改 Agent 或因子代码。

Factory 仅由 Python `market-gateway` 执行：同一 Kafka 事务同时发布 `market.raw.v1` 与 `market.canonical.v1`。`market.raw.v1` 保存原始载荷引用，`market.canonical.v1` 必须包含 raw event ID、SymbolMapping 版本、Transformer 版本和 `CanonicalMarketBar`。Java `NormalizeBarsJob` 不调用 Python，也不复制 Provider 解析逻辑；它只针对 canonical 消息执行校验、去重、revision 与收盘判定。

### 6.3 Flink 作业 A：`NormalizeBarsJob`

输入为 `market.canonical.v1`，按 `instrument_id + timeframe` keyBy，使用事件时间与 watermark：

1. 验证原始消息、解析 Provider 时间戳与时区。
2. 通过已发布的品种映射和时间框映射转换为统一 `CanonicalMarketBar`。
3. 校验 OHLC 合法性、tick 对齐、重复 / 乱序 / 缺口、`is_closed` 状态。
4. 使用 keyed state 去重、修正同一 bar 的更新；形成 bar 时只发布 `market.bar.closed.v1`。
5. 将坏消息和不可映射品种投递 `dead-letter.v1`，并产生 `market.quality.warning.v1`。
6. 标准化 bar 写入 Kafka 与按日期 / 品种 / 周期分区的 Parquet。

Flink 的 checkpoint、watermark 延迟、状态 TTL 和 Kafka 分区数均按数据频率配置；默认决策只订阅 `closed` 输出，形成中 bar 只用于可选前端预览。

### 6.4 Flink 作业 B：`FeatureSnapshotJob`

按 `instrument_id + timeframe` 消费已收盘 K 线，以状态维护最近 N 根 bar，在线计算 MVP 指标：EMA20、ATR14、最近高低点、收益率和波动率。快照的稳定业务唯一键为 `snapshot_key = instrument_id + timeframe + close_time + bar_revision + feature_set_version`，以固定命名空间 UUIDv5 派生 `snapshot_id`；运行、事件、意图和订单仍使用 UUIDv7。作业每收到一根闭合 bar 生成不可变 `MarketSnapshot`：

- `snapshot_id` 与 `bar_hash`；
- 统一 K 线窗口、指标值、质量报告、数据源与截止时间；
- 输出到 `market.snapshot.v1`；
- 快照与特征写 ClickHouse，完整 payload 归档为 Parquet / 对象存储；PG 的 Agent/订单记录只保存 `snapshot_id`、hash 和 artifact 引用。

Flink 到 Kafka/ClickHouse/对象存储采用至少一次投递和 stable key 幂等收敛。`market_features` 必须持久化 `event_id`、`snapshot_key`、`revision`，并以 `argMax` 读模型读取最新修订；高频 API 不依赖 `FINAL`。复杂因子计算、模型训练和大范围历史验证不放入该作业，避免实时状态膨胀；它们由因子中台和 Spark 批处理承担。

## 7. 存储架构：ClickHouse 行情库、PostgreSQL Agent/交易历史与对象存储

### 7.1 存储选型矩阵

| 数据倾向 | 主存储 | 原因 | 访问模式 |
| --- | --- | --- | --- |
| 股票、外汇、期货、加密货币 K 线；行情指标；特征序列；市场快照；数据质量事件 | **ClickHouse** | 列式、按时间追加、高压缩、按品种/周期/时间范围聚合快 | Flink 高吞吐写；因子、行情 API、Spark 和前端查询读 |
| Agent 分析历史、对话/工具轨迹、决策树、订单意图、审批、订单、成交、持仓、风控、Outbox | **PostgreSQL** | 事务、关联、约束、幂等和审计一致性 | API、Agent、交易中台读写 |
| 原始 Provider payload、长期历史 Parquet、模型检查点、回测明细、报告、Spark 输出 | **对象存储** | 成本低、不可变、大对象/批处理友好 | Flink/Spark/因子批量任务读写 |
| 最新快照索引、短期结果、限流、SSE 游标、分布式锁 | **Redis** | 低延迟临时状态 | 服务热路径读写；不作为事实源 |

PostgreSQL 与 ClickHouse 不互为备份：PG 是 Agent/交易领域的权威库，ClickHouse 是市场时序和分析查询库。订单/成交可异步复制一份到 ClickHouse 供统计和回测分析，但其权威状态始终以 PG 为准。

### 7.2 ClickHouse：市场时序与分析表

ClickHouse 的市场表使用 UTC、`Decimal`、分区和排序键。K 线的同一时间桶允许修正，使用 revision 驱动的 `ReplacingMergeTree`；查询必须通过 `FINAL` 或聚合到最大 revision 的视图获取最终修正版。高频 tick 如后续接入，使用独立表，不能混入 K 线表。

```sql
create table market_bars (
  event_id UUID,
  instrument_id String,
  timeframe LowCardinality(String),
  open_time DateTime64(3, 'UTC'),
  close_time DateTime64(3, 'UTC'),
  open Decimal(38, 12), high Decimal(38, 12),
  low Decimal(38, 12), close Decimal(38, 12),
  volume Decimal(38, 12),
  turnover Nullable(Decimal(38, 12)),
  is_closed UInt8,
  source LowCardinality(String),
  source_revision String,
  revision UInt64,
  ingested_at DateTime64(3, 'UTC')
) engine = ReplacingMergeTree(revision)
partition by toYYYYMM(open_time)
order by (instrument_id, timeframe, open_time);

create table market_features (
  event_id UUID,
  snapshot_id UUID,
  snapshot_key String,
  instrument_id String,
  timeframe LowCardinality(String),
  closed_at DateTime64(3, 'UTC'),
  feature_set_version LowCardinality(String),
  ema20 Nullable(Decimal(38, 12)),
  atr14 Nullable(Decimal(38, 12)),
  return_1 Nullable(Decimal(38, 12)),
  volatility Nullable(Decimal(38, 12)),
  quality_status LowCardinality(String),
  snapshot_hash String,
  artifact_uri String,
  revision UInt64,
  created_at DateTime64(3, 'UTC')
) engine = ReplacingMergeTree(revision)
partition by toYYYYMM(closed_at)
order by (instrument_id, timeframe, closed_at, feature_set_version);

create table market_quality_events (
  event_id UUID,
  instrument_id String,
  timeframe LowCardinality(String),
  occurred_at DateTime64(3, 'UTC'),
  severity LowCardinality(String),
  code LowCardinality(String),
  details String
) engine = MergeTree
partition by toYYYYMM(occurred_at)
order by (instrument_id, timeframe, occurred_at, code);
```

Flink 只向 ClickHouse 写规范化行情、特征和质量事件；Agent 及交易服务通过数据中台的查询端口读取确定的 `snapshot_id` / `snapshot_hash`，不允许直接拼接 ClickHouse SQL。

### 7.3 PostgreSQL：Agent 分析、交易事实与 Outbox

PostgreSQL 保存 Agent 和交易的可变、关联、需强约束的历史。`snapshot_id` 是指向 ClickHouse `market_features` / 对象存储 artifact 的跨库逻辑引用，因此不建立跨库外键；写入 Agent 或订单前由数据中台验证它存在且 hash 一致。

所有金额、价格、数量、成本与风险字段使用 `NUMERIC`；所有时间使用 `timestamptz`（UTC）；事件、运行、意图、订单等实体主键使用 UUIDv7，快照使用由 `snapshot_key` 派生的 UUIDv5；JSONB 只放决策细节、schema 片段和可变说明，关键过滤字段需独立列和索引。MVP 使用 `tenant_id='default'`，但该字段必须同时存在于工作区、账户、运行、意图、订单、审计和事件元数据，不能只存在于 Kafka header。

```sql
create table analysis_runs (
  id uuid primary key,
  tenant_id text not null default 'default',
  workspace_id uuid not null,
  task_type text not null,
  status text not null,
  snapshot_id uuid,
  snapshot_hash text,
  mode text not null check (mode in ('research','paper')),
  plan jsonb not null default '[]',
  created_at timestamptz not null default now(),
  completed_at timestamptz
);

create table agent_messages (
  id uuid primary key,
  run_id uuid not null references analysis_runs(id),
  role text not null check (role in ('user','agent','tool','system')),
  content jsonb not null,
  created_at timestamptz not null default now()
);

create table decision_records (
  id uuid primary key,
  run_id uuid not null references analysis_runs(id),
  stage text not null check (stage in ('diagnosis','route','decision')),
  schema_version text not null,
  decision jsonb not null,
  trace_uri text not null,
  created_at timestamptz not null default now()
);

create table order_intents (
  id uuid primary key,
  tenant_id text not null default 'default',
  run_id uuid not null references analysis_runs(id),
  snapshot_id uuid not null,
  snapshot_hash text not null,
  account_id uuid,
  instrument_id text not null,
  decision_policy_version text not null,
  strategy_version text,
  schema_version text not null,
  idempotency_key text not null,
  side text not null check (side in ('buy','sell')),
  order_kind text not null check (order_kind in ('market','limit','stop')),
  entry_price numeric,
  stop_loss_price numeric not null,
  take_profits jsonb not null default '[]',
  confidence integer not null check (confidence between 0 and 100),
  risk_budget_amount numeric not null,
  paper_submit_policy text not null check (paper_submit_policy in ('auto_after_precheck','require_human_approval')),
  status text not null,
  expires_at timestamptz not null,
  decision_trace_uri text not null,
  created_at timestamptz not null default now(),
  check (status = 'draft' or account_id is not null),
  unique (tenant_id, idempotency_key)
);

create table orders (
  id uuid primary key,
  tenant_id text not null default 'default',
  intent_id uuid not null references order_intents(id),
  account_id uuid not null,
  client_order_id text not null unique,
  broker_kind text not null,
  broker_order_id text,
  status text not null,
  requested_quantity numeric not null,
  filled_quantity numeric not null default 0,
  avg_fill_price numeric,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table outbox_events (
  id uuid primary key,
  tenant_id text not null default 'default',
  aggregate_type text not null,
  aggregate_id uuid not null,
  event_type text not null,
  payload jsonb not null,
  idempotency_key text not null unique,
  status text not null default 'pending',
  attempt_count integer not null default 0,
  available_at timestamptz not null default now(),
  locked_at timestamptz,
  lock_owner text,
  occurred_at timestamptz not null default now(),
  published_at timestamptz
);
create index ix_outbox_unpublished on outbox_events (occurred_at) where published_at is null;
```

应用迁移还需创建 `workspaces`、`accounts`、`tool_invocations`、`fills`、`positions`、`risk_decisions`、`approvals`、`audit_events`、`strategy_versions` 与 `idempotency_keys`；这些事实表同样带 `tenant_id`。Outbox Publisher 以租约领取 `pending` 事件、指数退避重试并在成功后填充 `published_at`；表关系以领域模型为准，禁止用单一 JSON 文档代替 Agent 或订单历史。

## 8. 因子挖掘中台 MVP

### 8.1 可执行的最小能力

1. 从数据中台取得已收盘 `MarketSnapshot` 或历史 Parquet。
2. 复用 AlphaMaster 的词表、`StackVM`、特征计算和回测引擎，运行一个已审核 token 公式。
3. 产生带 `strategy_version`、`snapshot_id`、公式 hash、特征版本和数据质量的 `SignalIntent`。
4. 对选定时间区间运行基础回测，输出指标、交易列表、资金曲线和成本假设 artifact。
5. 通过 Kafka 发布 `factor.signal.v1`，供 Agent 决策树读取；绝不直接发布券商订单。

所有因子计算、回测与信号必须使用 point-in-time/as-of 边界：输入仅包含 `close_time <= snapshot.close_time` 且当时已可获得的 revision；在时点 *t* 收盘产生的信号，最早以 *t+1* 的可交易价格模拟执行并计入成本和滑点。`SignalIntent`、回测 artifact 和 Spark 报告必须保存 as-of 时间、输入 revision、特征版本与数据 hash，防止前视偏差。

### 8.2 本期非目标与接口预留

强化学习训练、Island Engine 多实验调度、检查点管理和策略自动晋升不在 MVP 主路径；但 `StrategyVersion` 与 `BacktestRun` 已预留。训练完成的策略只有满足 Spark 回放验证、人工审批、数据/特征版本一致性后，才可以标记为 `approved` 并被 Agent 使用。

## 9. Agent 自动交易中台 MVP

### 9.1 最小 Skill / MCP 集

| Skill / MCP | 输入 | 输出 | 是否可触发订单 |
| --- | --- | --- | --- |
| `market.snapshot` MCP | 品种、周期、截止时间 | 已收盘快照和质量报告 | 否 |
| `factor.signal` MCP | 策略版本、快照 ID | `SignalIntent` | 否 |
| `price-action-decision` Skill | 快照、可选因子信号、任务目标 | Stage 1、Stage 2、决策树、`OrderIntent` 草案 | 仅生成草案 |
| `trading.precheck` MCP | `OrderIntent`、账户 | 风险检查、可执行性、拒绝原因 | 否 |
| `trading.submit_intent` MCP | 已通过预检的意图；按策略附带审批 | MVP 中仅对 `paper` 生效 | 是，模拟盘 |

### 9.2 PA_Agent 决策迁入原则

直接迁入并封装 PA_Agent 的 `STAGE1_SCHEMA`、`STAGE2_SCHEMA`、`stage2_normalizer`、`coherence_checks` 和关键决策轨迹规则。对外结果转换为平台统一 `TradeDecision` 与 `OrderIntent`。

MVP 对可交易意图执行下列硬规则：

- `order_kind` 仅为 `market`、`limit` 或 `stop`；PA 的突破语义建模为 `stop` 触发条件。三类可交易意图的 `stop_loss_price` 均必填；无止损立即拒绝。
- `take_profits` 可为空；提供时必须与买卖方向、入场价、tick 和分配比例一致。
- 订单、止损、可选止盈必须引用同一个已收盘 `snapshot_id/hash`、`instrument_id` 和 `decision_policy_version`；有因子输入时还必须引用该 `strategy_version`。
- 突破价格必须从 K 线 high/low 和最小 tick 由程序重新计算或验证。
- `research` 模式只保存草案；`paper` 模式由工作区 `paper_submit_policy` 控制：默认 `auto_after_precheck` 可在预检通过后提交，`require_human_approval` 必须由已授权用户审批。策略、审批人和时间必须审计，Agent 不得绕过。
- LLM 输出不直接产生数量。交易中台根据 `risk_per_trade`、止损距离、合约乘数和账户约束计算或审核数量。

### 9.3 最小 Agent 回合

```mermaid
sequenceDiagram
    participant U as 用户
    participant API as API
    participant A as Agent Service
    participant D as 数据/因子 MCP
    participant T as Trading Service
    participant P as Paper Broker

    U->>API: 提交品种、周期、目标、模式
    API->>A: 创建 run
    A->>D: 读取已收盘快照/可选信号
    D-->>A: 快照、质量、因子信号
    A->>A: Stage 1→Stage 2→schema/语义校验
    A-->>API: 决策树和 OrderIntent（proposed）
    alt research
      API-->>U: 显示研究结果
    else paper
      A->>T: 发送 OrderIntent 命令并预检
      alt require_human_approval
        T-->>API: 等待授权审批
        API->>T: 审批后提交
      else auto_after_precheck
        T->>T: 自动提交模拟盘
      end
      T->>P: 规范订单
      P-->>T: 模拟回执/成交
      T-->>API: 订单事件
      API-->>U: SSE 更新订单状态
    end
```

## 10. 交易中台 MVP：Paper Broker 与接口预留

### 10.1 统一端口与工厂

```python
class BrokerGateway(Protocol):
    broker_kind: str
    async def capabilities(self, account_id: UUID) -> BrokerCapabilities: ...
    async def precheck(self, request: CanonicalOrderRequest) -> BrokerPrecheck: ...
    async def submit(self, request: CanonicalOrderRequest, idempotency_key: str) -> BrokerOrderAck: ...
    async def cancel(self, broker_order_id: str, idempotency_key: str) -> BrokerOrderAck: ...
    async def snapshot(self, account_id: UUID) -> AccountSnapshot: ...

class BrokerAdapterFactory(Protocol):
    def resolve(self, broker_kind: str, mode: TradingMode) -> BrokerGateway: ...

class OrderTransformerFactory(Protocol):
    def resolve(self, broker_kind: str) -> OrderTransformer: ...
```

`PaperBrokerGateway` 是 MVP 唯一的真实现；`MT5BrokerGateway` 仅实现能力读取、请求转换和契约 fixture，`submit()` 在非测试环境返回明确的 `LIVE_TRADING_DISABLED`。因此，未来启用 MT5 只需实现同一端口和运行审批，不会改动 PA_Agent / Factor / 前端代码。

### 10.2 Paper Broker 成交模型

- 市价单：以快照产生后的下一可交易 bar/open 或明确的模拟撮合事件加可配置滑点成交；不使用未来价格，也不以已用于决策的 close 反向成交。
- 限价单：仅当后续已收盘或模拟撮合事件的 high/low 穿越限价时成交。
- 突破单：价格触发后进入市价/止损单逻辑；按最小 tick 和滑点计算。
- 止损：持仓建立后独立监控；触发时产生保护性成交。止损始终必填。
- 止盈：可选；若存在则按配置生成一个或多个退出指令。MVP 先支持单目标或等比例多目标，不支持复杂 OCO 链式策略。
- 每次成交、撤单、过期和风险拒绝均写 PG、发 `trade.execution.v1`、关联 `intent_id` / `snapshot_id` / `run_id`。

### 10.3 MVP 风控顺序

```text
OrderIntent
 → schema / snapshot / 过期校验
 → 必填止损与多空价格关系校验
 → Broker capability 与最小单位校验
 → 根据止损反算/校验数量
 → 单笔风险、总敞口、频率、日损失、Kill Switch
 → 创建 CanonicalOrderRequest
 → Paper Broker
```

任一步失败均不创建 `orders`，只记录 `risk_decision=REJECTED` 和理由。`OrderIntent` 的状态应从 `proposed` 变为 `rejected`，前端实时显示原因。

完整状态机固定为：

```text
draft → proposed → risk_pending → accepted → submitted → working
accepted → awaiting_approval → submitted
working → partially_filled | filled | cancelled | expired
proposed/risk_pending/accepted/awaiting_approval/submitted → rejected
```

`auto_after_precheck` 由 `accepted` 直接进入 `submitted`；`require_human_approval` 必须先进入 `awaiting_approval`。状态跃迁、审批和每个 `TradeLifecycleEvent.oneof` 事件必须在 PG 账本和 Outbox 中原子记录。

## 11. Spark：离线验证、回放与发布闸门

Spark 读取不可变或版本固定的数据：ClickHouse 中按 revision 固化的标准化 K 线/特征/质量事件、对象存储中的 Parquet 与 Factor artifact、Flink 事件落盘，以及 PostgreSQL 中导出的 Agent / 订单审计。每次作业以 `verification_run_id`、ClickHouse 查询条件、输入路径、schema 版本、代码版本和输出 hash 留档。

### 11.1 三个 MVP 验证作业

| 作业 | 核验内容 | 输出 | 失败影响 |
| --- | --- | --- | --- |
| `verify_market_data.py` | OHLC 合法性、时间连续性、UTC、重复、快照 hash、闭合 bar 一致性 | `MarketVerificationReport` | 标记数据源/快照不可用于策略或订单 |
| `verify_factor_replay.py` | 读取同一 Parquet 重放公式；比对 as-of 边界、因子信号、下一可交易价格、成本、资金曲线、版本 | `FactorReplayReport` | 策略不可晋升为 `approved` |
| `verify_order_intents.py` | 止损必填、可选止盈方向、快照引用、风险公式、Paper 成交无前视 | `OrderIntentVerificationReport` | 阻断 `paper` 自动提交，生成告警 |

### 11.2 Spark 发布闸门

策略、数据源映射、Flink 转换器或 Broker Transformer 的新版本必须经 Spark 验证通过，才能被标记为 `approved`。MVP 的批准可由管理员写入 PG；后续可扩展为双人审批、CI 门禁和性能基线对比。

## 12. 前端 MVP：可观察的研究与模拟交易工作台

以 LangAlpha 的 React / TypeScript 组件、工作区、线程和流式交互为基础，实现五个页面：

| 页面 | MVP 内容 |
| --- | --- |
| 工作区 / 线程 | 创建研究主题、查看历史 run 和 artifact |
| 市场画布 | 已收盘 K 线、EMA/ATR、快照质量、数据源与更新时间 |
| Agent 回合 | 计划、Skill/MCP 卡、阶段、决策树、错误/重试、继续追问 |
| 因子 / 回测 | 策略版本、公式摘要、信号、基础指标和资金曲线 artifact |
| 模拟订单 | `OrderIntent`、必填止损、可选止盈、风险预检、订单状态、成交与持仓 |

前端使用 SSE 消费回合、数据质量、信号和订单状态；刷新时携带 `last_event_id` 重放。前端不得根据本地动画假定订单已成交，状态只能来自 `trade.execution.v1` 的 API 投影。

## 13. 性能、扩展与可用性基线

### 13.1 分区与水平扩展

- Kafka 市场 topic 按 `instrument_id:timeframe` 哈希分区；同一 key 保序，多个标的可并行。
- Flink 按相同 key `keyBy`，使用可恢复 state；增加 TaskManager 即可扩展不同标的吞吐。
- Agent / Factor / API 服务保持无状态，session 与回合状态落 PG/Redis/Kafka，可水平扩容。
- Trading Service 按 `account_id` 分区消费，确保同一账户的风险/订单顺序；账户锁由 PG 事务或分区消费者保证。
- PG 经 `pgBouncer` 连接池访问；订单、outbox、快照索引采用针对性索引和按月分区（达到规模阈值后）。

### 13.2 MVP 性能目标

这些为验收目标而不是金融 SLA；压测环境、机器规格和样本数须随部署文件记录。

| 指标 | MVP 目标 |
| --- | --- |
| 已收盘 bar 从 Kafka ingress 到 `market.snapshot.v1` | p95 小于 2 秒（单数据源、正常负载） |
| ClickHouse 最新快照查询 | p95 小于 300 ms |
| 已有快照上的 PA 决策（不含外部 LLM 排队） | p95 小于 10 秒 |
| Paper 订单通过预检到初始回执 | p95 小于 500 ms |
| API / SSE 事件可见延迟 | p95 小于 1 秒 |
| 服务重启后的 Kafka/Flink 恢复 | 不重复生成快照、订单或成交 |

每次压测必须提交版本化的 `benchmark_profile`：机器规格、Kafka 分区数、Flink 并行度、数据源与品种数、周期、持续时间、输入事件速率、预热时间和样本量。没有该 profile 的 p95 数据不能作为验收结论。

## 14. 安全与运维最低要求

- 所有凭据以环境引用或密钥管理服务挂载，禁止进 Git、PG JSONB、Kafka payload、SSE 和日志。
- Provider、MCP、LLM、Broker 分别使用最小 scope 凭据；Agent 不能读取 Broker 密钥。
- Kafka ACL、ClickHouse 行情只读/写入角色、PG 独立账号、对象存储桶策略和内部服务 mTLS / 网络策略在生产环境启用。
- 每个服务输出 `correlation_id`、`run_id`、`snapshot_id`、`intent_id`、`order_id`，用 OpenTelemetry 串联。
- 为 Kafka 消费积压、Flink checkpoint 失败、数据源延迟、ClickHouse 写入/查询延迟、PG 连接池、订单拒绝率、Paper 对账差异和 Spark 验证失败配置告警。
- 提供全局 Kill Switch：一经启用，Trading Service 拒绝所有新订单意图；模拟盘可保留撤单和保护性止损处理。

## 15. 实施顺序与可验收里程碑

### M0：基础设施与契约

- Docker Compose：PG、Kafka、Schema Registry、Flink、MinIO、Redis。
- 创建 Protobuf/JSON Schema、PG migration、ClickHouse DDL、Outbox、`EventMeta`/Topic wrapper、契约测试。
- 完成 `DataSourceFactory`、`FormatTransformerFactory`、`BrokerAdapterFactory`、`OrderTransformerFactory` 的端口和空实现。

验收：本地一条模拟 K 线可由 Gateway 产出 raw/canonical 事件，经 Flink 落为标准 bar 与 ClickHouse 快照；schema 破坏性变化被 CI 拒绝。

### M1：数据与研究闭环

- 迁入 PA_Agent 的 MT5 / Parquet 回放数据适配能力。
- 实现两个 Flink 作业、数据质量、ClickHouse 行情/特征写入及对象存储 Parquet 落盘。
- 迁入 AlphaMaster StackVM 和一个已审核公式；发布 `factor.signal.v1`。
- 实现 Spark 市场/因子验证作业。

验收：同一历史数据可在 Flink 与 Spark 中复现一致的快照 hash；因子信号关联清晰的策略与数据版本。

### M2：Agent 决策与 Paper 交易

- 迁入 PA_Agent 两阶段 schema、normalizer、coherence / semantic checks。
- 实现 Skill / MCP 目录、回合 SSE、决策树和 `OrderIntent`。
- 实现 Paper Broker、订单状态机、必填止损、可选止盈、风控、账本和 `paper_submit_policy` 两条可审计路径。
- 实现 Spark 订单意图/模拟成交验证。

验收：一个 `paper` 回合从已收盘快照到模拟成交、持仓、前端时间线和 Spark 报告全程可追溯；自动提交和人工审批路径均可审计；没有止损的意图被交易中台拒绝。

### M3：质量、压测与实盘接口准备

- API、Flink、Kafka、PG、Paper Broker 和前端端到端压测。
- 故障演练：消费者重启、Flink checkpoint 恢复、重复事件、订单超时、数据源断开。
- 完成 `MT5BrokerGateway` 的能力/转换/fixture 契约，仍保持实盘禁用。

验收：故障演练不造成重复 Paper 订单；所有异常均可由 `correlation_id` 追溯；MT5 实盘开关默认关闭且受配置/权限双重保护。

## 16. MVP 完成定义

只有同时满足下列条件，才视为 MVP 完成：

1. 数据中台拥有至少两个数据 Adapter（MT5 与 Parquet 回放），且通过转换工厂和 Flink 发布统一、已收盘快照。
2. Kafka、Flink、ClickHouse、PostgreSQL、Spark 都已在真实闭环中运行，而非仅作为占位依赖；K 线/特征位于 ClickHouse，Agent 分析与交易历史位于 PostgreSQL。
3. 因子中台能在统一快照上发布可追溯的信号，Spark 能验证回放。
4. Agent 中台能生成并校验 PA 风格的决策树和 `OrderIntent`；止损必填，止盈可选。
5. 交易中台只对模拟盘执行，具有风险闸门、幂等、账本、订单状态机与对账。
6. 前端能通过 SSE 观察从数据到模拟成交的全过程，并可查看快照、决策、风险和 artifact。
7. 所有事件、订单和验证报告可用 `correlation_id`、`tenant_id`、`snapshot_id/hash/key`、`decision_policy_version`、`strategy_version`、`intent_id` 交叉追溯。

在这七项完成之前，不开启实盘自动交易。MVP 成功后，再以相同的 Adapter Factory 和风控边界增加 MT5 实盘、其他券商、更多数据源和更复杂的 Agent / 因子能力。
