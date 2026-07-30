# XunTradeAgent MVP 最终实施规范（冻结版 v1.1）

- 状态：**冻结，作为 MVP 唯一实施基线**
- 日期：2026-07-30
- 代码根目录：`xuntardeagent/`
- 目标：实现可本地部署、可回放、可审计的“行情 → 因子/Agent 决策 → 订单意图 → 模拟交易”闭环。
- 实盘状态：**MVP 禁用实盘下单**；仅实现 Paper Broker。MT5 实盘接口只保留端口和契约夹具。

本文覆盖范围内的技术选择、服务边界、目录、消息 Topic、数据存储和验收条件均为确定项。`XunTradeAgent-最小MVP技术实现设计.md` 只补充实现细节，`XunTradeAgent-MVP详细目录树.md` 是物理目录的展开说明；与本文冲突时以本文为准。v1.1 固化前后端并列目录、Python Gateway 与 Java Flink 的转换边界、可重放快照幂等、订单状态/审批策略和避免前视偏差的规则。

## 1. MVP 完整闭环

```mermaid
flowchart LR
    S[MT5 / Parquet 回放] --> MG[数据中台：Market Gateway]
    MG --> KR[(Kafka: market.raw.v1)]
    MG --> KC[(Kafka: market.canonical.v1)]
    KR --> OBJ
    KC --> FN[Flink：Normalize Bars]
    FN --> KB[(Kafka: market.bar.v1)]
    FN --> CH[(ClickHouse：K线与质量)]
    KB --> FF[Flink：Feature Snapshot]
    FF --> KS[(Kafka: market.snapshot.v1)]
    FF --> CH
    KS --> FH[因子挖掘中台]
    KS --> AH[Agent 自动交易中台]
    FH --> KF[(Kafka: factor.signal.v1)]
    KF --> AH
    AH --> KI[(Kafka: order.intent.v1)]
    KI --> TH[交易中台]
    TH --> PB[Paper Broker]
    TH --> KT[(Kafka: trade.execution.v1)]
    TH --> PG[(PostgreSQL：Agent/交易权威历史)]
    AH --> PG
    KT --> API[API + SSE]
    API --> WEB[React 工作台]
    CH --> SP[Spark 验证]
    PG --> SP
    CH --> OBJ[(对象存储：Parquet/产物)]
    SP --> OBJ
```

闭环只允许使用已收盘 `MarketSnapshot`。K 线形成中数据可以用于前端预览，但不得用于因子信号、Agent 下单意图、模拟成交或 Spark 验证基准。

## 2. 技术栈（确定）

| 领域 | 固定技术 | 用途 |
| --- | --- | --- |
| 前端 | React、TypeScript、Vite | 工作区、K 线、决策树、事件时间线、订单卡片 |
| API / Agent / 因子 / 交易服务 | Python 3.12、FastAPI、Pydantic、`asyncpg`、`confluent-kafka` | 复用 PA_Agent / AlphaMaster Python 代码；提供 REST、SSE 与领域服务 |
| 流处理 | Apache Flink，Java DataStream 作业 | 事件时间、去重、收盘判定、状态、指标计算、Kafka/ClickHouse Sink |
| 消息总线 | Apache Kafka（KRaft）+ Schema Registry + Protobuf | 所有实时数据和领域事件的传输、保序、回放、模式演进 |
| 行情时序与分析库 | ClickHouse | K 线、指标、特征、市场快照、质量事件和分析副本 |
| Agent / 交易事务库 | PostgreSQL + `pgBouncer` | 工作区、Agent 历史、决策、订单、成交、持仓、审批、风控、审计、Outbox |
| 批量验证 | Apache Spark（Spark SQL + PySpark） | 数据质量、因子重放、订单意图与模拟成交验证 |
| 对象存储 | MinIO（开发）/ S3 兼容对象存储（生产） | 原始载荷、Parquet、回测、模型、报告、Spark 产物 |
| 临时状态 | Redis | 热缓存、SSE 游标、限流、短期幂等辅助；不保存事实 |
| 可观测性 | OpenTelemetry、Prometheus、Grafana、Loki/Tempo | 指标、日志、追踪、告警 |

Flink 负责实时计算，Kafka 负责实时传输，Spark 只负责批量验证。任何订单决策链路都不等待 Spark。

## 3. 五中台边界（确定）

| 中台 | 负责 | 不负责 |
| --- | --- | --- |
| 数据中台 | Provider 接入、格式转换、品种/周期映射、数据质量、市场快照、行情查询 | 因子结论、Agent 决策、订单发送 |
| 交易中台 | 风控、订单转换、Paper Broker、订单/成交/持仓账本、对账、Kill Switch | LLM 决策、原始行情解析 |
| 因子挖掘中台 | 特征、StackVM 公式、策略版本、回测、因子信号 | 直接交易、账户凭据 |
| Agent 自动交易中台 | PA 两阶段分析、决策树、Skill/MCP 编排、订单意图 | 直接调用券商、绕过风控 |
| 前端交互 | 工作区、可视化、SSE、人工确认、结果与审计阅读 | 保存密钥、直接连接 Broker/MCP |

唯一允许提交订单的服务是交易中台；唯一允许写入真实交易事实的数据库是 PostgreSQL；唯一允许写入市场时序主表的服务是 Flink 数据中台作业。

## 4. 代码目录（确定）

```text
xuntardeagent/
├── backend/                                  # 后端总工作区
│   ├── apps/
│   │   └── api/                              # FastAPI：REST、SSE、认证、投影；按进程启动各平台服务
│   ├── platforms/
│   │   ├── shared/
│   │   │   ├── contracts/                    # Pydantic、JSON Schema、Protobuf 源码
│   │   │   ├── events/                       # Topic、EventMeta、oneof wrapper、schema 版本
│   │   │   ├── kernel/                       # UUIDv7、UTC、Decimal、错误、幂等
│   │   │   └── observability/
│   │   ├── data_hub/
│   │   │   ├── domain/
│   │   │   ├── application/
│   │   │   ├── ports/                        # MarketDataProvider、MarketQuery
│   │   │   ├── factories/                    # DataSourceFactory、FormatTransformerFactory
│   │   │   ├── transformers/                 # Provider payload → CanonicalMarketBar
│   │   │   └── adapters/providers/{mt5,parquet_replay}/
│   │   ├── trading_hub/
│   │   │   ├── domain/                       # OrderIntent、Order、Fill、Position、Risk
│   │   │   ├── application/                  # Precheck、Submit、Reconcile
│   │   │   ├── ports/                        # BrokerGateway、RiskPolicy
│   │   │   ├── factories/                    # BrokerAdapterFactory、OrderTransformerFactory
│   │   │   ├── transformers/{paper,mt5_stub}/
│   │   │   └── adapters/brokers/{paper,mt5_stub}/
│   │   ├── factor_hub/
│   │   │   ├── application/{evaluate_formula,backtest,publish_signal}.py
│   │   │   ├── ports/{feature_store,backtest_engine}.py
│   │   │   └── adapters/alphamaster/
│   │   └── agent_trading_hub/
│   │       ├── application/{run_analysis,track_decision,create_intent}.py
│   │       ├── skills/{price-action-decision,factor-research}/SKILL.md
│   │       ├── mcp/{market,factor,trading}_server.py
│   │       ├── policies/{schema,semantic,risk_gate}.py
│   │       └── adapters/pa_agent/
│   ├── jobs/
│   │   ├── flink/{common,normalize-bars,feature-snapshot}/
│   │   └── spark/{verify_market_data,verify_factor_replay,verify_order_intents}.py
│   ├── proto/
│   ├── migrations/
│   ├── tests/{contract,integration,e2e}/
│   └── scripts/
├── frontend/                                 # React/TypeScript/Vite 独立工作区
├── infra/{compose,kafka,flink,spark,clickhouse,postgres,observability}/
└── THIRD_PARTY_NOTICES.md
```

跨中台只允许导入 `backend/platforms/shared/contracts` 与目标中台的 `ports`。禁止导入其他中台的 `adapters`、数据库连接或内部模型。前端只通过 `backend/apps/api` 的 REST/SSE 与 OpenAPI/Protobuf 生成契约交互，不能导入后端实现或直接连接 Kafka、数据库、MCP、LLM、Flink/Spark、对象存储和 Broker。

## 5. 已授权代码复用范围

| 参考项目 | 迁入模块 | 迁入位置 | MVP 用法 |
| --- | --- | --- | --- |
| PA_Agent | `data/base.py`、`data/factory.py`、MT5/数据源 Adapter、Stage 1/2 Schema、normalizer、coherence/semantic checks、决策节点 | `backend/platforms/data_hub`、`backend/platforms/agent_trading_hub/adapters/pa_agent` | 统一 K 线、两阶段决策、订单意图校验 |
| AlphaMaster | `data_pipeline`、特征/词表/StackVM、回测与信号逻辑 | `backend/platforms/factor_hub/adapters/alphamaster` | 已审核公式执行、回测、`SignalIntent` |
| LangAlpha | React 工作台基础、工作区/线程/SSE 思路、Skill frontmatter、MCP Registry/连接机制 | `frontend`、`backend/apps/api`、`backend/platforms/agent_trading_hub` | 可观察 Agent、Skill/MCP、流式事件 |

每个迁入文件必须登记到 `THIRD_PARTY_NOTICES.md`：来源项目、原路径、源版本/提交、授权凭据索引、迁入日期、改造说明和维护责任人。迁入后先套 Adapter，不直接让旧脚本连接生产服务。

## 6. 数据中台：统一格式与 Flink 作业

### 6.1 标准市场数据契约

```python
CanonicalMarketBar = {
    "event_id": "UUIDv7",
    "raw_event_id": "UUIDv7",
    "instrument_id": "CN:SH600000",           # 不使用 provider 原始代码作主键
    "timeframe": "1m | 5m | 1h | 1d",
    "open_time": "UTC ISO-8601",
    "close_time": "UTC ISO-8601",
    "open": "Decimal", "high": "Decimal", "low": "Decimal", "close": "Decimal",
    "volume": "Decimal", "turnover": "Decimal | null",
    "is_closed": True,
    "source": "mt5 | parquet_replay",
    "source_revision": "string",
    "revision": 1
}
```

价格、数量与金额在应用层使用 `Decimal`，在线事件使用 Protobuf decimal 编码，ClickHouse 使用 `Decimal(38,12)`，PostgreSQL 使用 `NUMERIC`。所有内部时间均为 UTC。

### 6.2 工厂接口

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

MVP 固定实现 `mt5` 与 `parquet_replay`。新数据源只能通过新增 Provider、Transformer、SymbolMapping 与契约测试接入。

`DataSourceFactory` 与 `FormatTransformerFactory` 的运行边界固定在 Python `market-gateway`：Gateway 同一 Kafka 事务内发布保留原始载荷引用的 `market.raw.v1` 和已转换的 `market.canonical.v1`。Java Flink 作业只消费 Protobuf 的 canonical 事件，不导入、调用或复制 Python Factory；它负责统一校验、去重、revision、收盘判定和特征计算。`SymbolMapping`、Transformer 版本和原始 `event_id` 必须写入 canonical 事件，保证所有转换可追溯。

### 6.3 Flink 作业

| 作业 | 输入 | 必做处理 | 输出 |
| --- | --- | --- | --- |
| `NormalizeBarsJob` | `market.canonical.v1` | 时区、品种/周期映射版本、OHLC/tick 校验、keyed 去重、修正 revision、收盘判定、质量事件 | `market.bar.v1`、ClickHouse `market_bars`/质量表、Parquet、DLQ |
| `FeatureSnapshotJob` | 已收盘 `market.bar.v1` | keyed state 保存最近 N 根 bar；计算 EMA20、ATR14、收益率、波动率、生成 hash 和快照 | `market.snapshot.v1`、ClickHouse `market_features`、Parquet |

作业按 `instrument_id:timeframe` `keyBy`。使用 watermark 和 checkpoint；不可映射数据、非法 OHLC、重复异常和反序列化失败写 `dead-letter.v1`。只有 `is_closed=true` 的 bar 才能进入快照作业。

### 6.4 快照、重放与投递语义

快照的业务唯一键固定为 `snapshot_key = instrument_id + timeframe + close_time + bar_revision + feature_set_version`，`snapshot_hash` 为其输入 bar、指标版本与质量报告的 SHA-256。事件、运行、意图和订单使用 UUIDv7；可重放快照使用固定命名空间的 UUIDv5 由 `snapshot_key` 派生。Flink 到 Kafka/ClickHouse/对象存储采用“至少一次投递 + 稳定键幂等”，不得承诺跨 Kafka 与 ClickHouse 的物理 Exactly-once。

ClickHouse 的写入必须带 `event_id`、`snapshot_key` 与 revision；查询最新修订使用 `argMax` 读模型或预聚合视图，不在高频 API 上依赖 `FINAL`。同一 `snapshot_key` 的重放只能收敛为一个当前版本；测试必须验证重复输入不会多生成快照或因子/订单触发。

## 7. 数据库职责（确定）

### 7.1 ClickHouse：市场与分析数据

| 表 | 内容 | 引擎与主键 |
| --- | --- | --- |
| `market_bars` | 股票等多资产标准 OHLCV K 线，含 source/revision | `ReplacingMergeTree(revision)`；`(instrument_id, timeframe, open_time)` |
| `market_features` | 快照、`snapshot_key`、EMA20、ATR14、收益率、波动率、质量状态、snapshot hash、revision | `ReplacingMergeTree(revision)`；`(instrument_id, timeframe, closed_at, feature_set_version)` |
| `market_quality_events` | 数据缺失、乱序、映射错误、延迟等质量事件 | `MergeTree`；`(instrument_id, timeframe, occurred_at, code)` |
| `trade_execution_analytics` | 订单/成交的只读分析副本 | `MergeTree`；PG 权威账本异步投影 |

表按月分区、按品种/周期/时间排序。Flink 是 K 线/特征主写入者；行情 API、因子服务、Spark 和前端读模型从数据中台查询 ClickHouse。Agent、交易服务不得直接拼写 ClickHouse SQL。

### 7.2 PostgreSQL：Agent 与交易历史

| 表 | 内容 | 事务要求 |
| --- | --- | --- |
| `workspaces`、`threads`、`analysis_runs` | 工作区、研究线程、Agent 回合、关联的 `snapshot_id/hash`；运行模式仅 `research`、`paper` | Agent 回合状态更新必须原子 |
| `agent_messages`、`tool_invocations`、`decision_records` | 提示/消息、Skill/MCP 调用、Stage 1/2 决策树与输出 | 保留审计时间线；敏感内容脱敏 |
| `order_intents`、`risk_decisions`、`approvals` | 下单意图、必填止损检查、风控和可选人工确认 | 意图/预检不可跳过；确认策略可审计 |
| `orders`、`fills`、`positions`、`accounts` | Paper Broker 的权威订单、成交、持仓与账户状态 | 单账户串行风控；幂等提交 |
| `outbox_events`、`audit_events`、`idempotency_keys` | Kafka 可靠发布、完整审计、重复防护 | 与领域状态同一 PG 事务 |

PostgreSQL 不保存 K 线数组或完整特征矩阵。`analysis_runs` 与 `order_intents` 使用 `snapshot_id + snapshot_hash` 逻辑引用 ClickHouse/对象存储中的行情快照；写入前由数据中台验证该快照和 hash 存在。

可执行的 `OrderIntent` 必须保存 `account_id`、`decision_policy_version`、`schema_version`、`idempotency_key`、`snapshot_id/hash`、`instrument_id`、`stop_loss_price`、风险预算快照和有效期。存在因子输入时还必须保存 `strategy_version`；纯 PA 决策的 `strategy_version` 可为空，但 `decision_policy_version` 仍必填。草案可暂不选账户；状态进入 `proposed` 前必须补齐账户。`outbox_events` 还必须具有业务幂等键、发布状态、重试次数、下次可投递时间和租约字段。

### 7.3 对象存储与 Redis

- 对象存储：原始 Provider payload、Flink/Spark Parquet、回测明细、模型检查点、图表、报告和验证产物；PG/ClickHouse 只保存 URI、hash、版本和元数据。
- Redis：最新快照索引、查询缓存、SSE `last_event_id`、短期限流和锁；Redis 失效不会影响订单事实恢复。

### 7.4 租户与审计边界

MVP 以单租户实现，但仍固定写入 `tenant_id='default'` 到工作区、账户、运行、意图、订单、审计和事件元数据；API 必须按工作区和账户做授权校验。不得只在 Kafka header 声明而在 PostgreSQL 事实表中缺失该字段。未来多租户只能扩展该字段与访问策略，不能重写事件或账本主键。

## 8. Kafka 事件协议（确定）

所有消息使用 Protobuf + Schema Registry。通用元数据与业务载荷分离：Topic 的 wrapper 使用 `oneof` 定义其允许的业务消息，禁止以无类型 `bytes` 绕过 schema 校验。

```protobuf
message EventMeta {
  string event_id = 1;              // UUIDv7
  string event_type = 2;            // 例：market.bar.closed.v1
  uint32 schema_version = 3;
  google.protobuf.Timestamp occurred_at = 4;
  string correlation_id = 5;
  string causation_id = 6;
  string tenant_id = 7;
  string producer = 8;
}
```

价格、数量、金额禁止使用 `float`/`double` 或 JSON 字符串；Protobuf 固定使用 `DecimalValue { bytes unscaled = 1; sint32 scale = 2; }`，并在 Python `Decimal`、ClickHouse `Decimal(38,12)`、PostgreSQL `NUMERIC` 间无损转换。

| Topic | Key | 生产者 → 消费者 | 用途 |
| --- | --- | --- | --- |
| `market.raw.v1` | `provider_id:provider_symbol` | Gateway → 对象存储归档 / Spark | 原始 Provider 行情与可追溯载荷引用 |
| `market.canonical.v1` | `instrument_id:timeframe` | Gateway → Flink | 已转换、含原始载荷引用与映射版本的候选 K 线 |
| `market.bar.v1` | `instrument_id:timeframe` | Flink → 因子、Agent、ClickHouse Sink | 标准化、已收盘 K 线与质量摘要 |
| `market.snapshot.v1` | `instrument_id:timeframe` | Flink → 因子、Agent、API | 已收盘市场快照 |
| `factor.signal.v1` | `instrument_id` | 因子 → Agent、API | 版本化因子信号 |
| `agent.run.v1` | `run_id` | Agent → API | 阶段、Skill/MCP、决策事件 |
| `order.intent.v1` | `account_id:instrument_id` | Agent → 交易中台 | **命令**：仅 `proposed` 意图，含 command/idempotency key；交易中台为唯一消费者 |
| `trade.execution.v1` | `account_id` | 交易中台 → API/ClickHouse | **事件**：`TradeLifecycleEvent.oneof` 的接受、拒绝、提交、成交、撤单、到期、持仓与风险结果 |
| `dead-letter.v1` | 原 key | 所有服务 → 运维/Spark | 不可恢复消息错误 |

Topic 兼容规则：只增加字段；不删除/改写既有语义或复用字段号；破坏性修改创建新 topic 或新 major schema。Kafka 消费按 `event_id` 与业务幂等键去重。PG 领域变更与 `outbox_events` 在同一事务中完成，Outbox Publisher 再发送 Kafka。命令的结果必须以关联相同 `correlation_id`、`causation_id=command_id` 的领域事件返回，API/SSE 只投影事件，绝不以重复命令推断订单状态。

## 9. 因子挖掘中台（MVP）

MVP 只实现 AlphaMaster 的已审核公式执行与基础回测：

1. 从数据中台读取固定 `snapshot_id` 或 ClickHouse 历史窗口。
2. 复用 `StackVM`、词表、特征计算与回测逻辑，执行一个明确版本的 token 公式。
3. 发布 `SignalIntent`，其中必须包含 `strategy_version`、`formula_hash`、`feature_set_version`、`snapshot_id/hash`、信号方向和强度。
4. 将回测曲线、交易列表和成本假设写对象存储，摘要索引写 PG，分析结果可选投影 ClickHouse。
5. 因子中台没有 Broker 端口，也不能创建 `OrderIntent`。

因子计算与回测必须使用 point-in-time/as-of 边界：输入只包含 `close_time <= snapshot.close_time` 且当时已可获得的 revision；在时点 *t* 收盘生成的信号，回测和 Paper 撮合最早只能使用 *t+1* 的可交易价格并计入滑点/成本。每个 `SignalIntent`、回测和验证报告必须记录该 as-of 时间、输入 revision、特征版本与数据 artifact hash。

强化学习训练、Island Engine、GPU 集群和自动策略晋升不属于 MVP。Spark `verify_factor_replay` 通过且管理员批准前，策略状态只能是 `draft` 或 `verified`，不能被 Agent 用于 `paper` 提交。

## 10. Agent 自动交易中台（MVP）

### 10.1 固定 Skill / MCP

| 名称 | 类型 | 输入 | 输出 | 是否产生订单 |
| --- | --- | --- | --- | --- |
| `market.snapshot` | MCP | 品种、周期、截止时间 | 已收盘快照、质量报告 | 否 |
| `factor.signal` | MCP | 策略版本、快照 ID | `SignalIntent` | 否 |
| `price-action-decision` | Skill | 快照、可选因子信号、研究目标 | Stage 1、Stage 2、决策树、`OrderIntent` 草案 | 仅草案 |
| `trading.precheck` | MCP | `OrderIntent`、账户 | 风险决定、可执行性、拒绝理由 | 否 |
| `trading.submit_intent` | MCP | 已通过预检的意图 | Paper Broker 回执 | 仅 `paper` |

Skills 使用 `SKILL.md` YAML frontmatter，字段固定为 `name`、`description`、`license`、`compatibility`、`allowed-tools`、输入/输出 schema 版本。MCP 仅提供当前工作区、运行模式和 scope 授权的工具摘要；完整端点和凭据不进入模型上下文。

### 10.2 PA_Agent 订单意图规则（硬性）

1. 迁入 PA_Agent Stage 1 / Stage 2 schema、normalizer、coherence checks、semantic checks 与 decision trace。
2. 可交易类型为 `market`、`limit`、`stop`；`no_trade` 只保存观察结果。
3. 可交易 `OrderIntent` **必须**具有 `stop_loss_price`；无止损立即拒绝。
4. `take_profits` **可选**，允许空数组；提供时买入 TP 必须大于入场，卖出 TP 必须小于入场。
5. 买入止损必须低于入场，卖出止损必须高于入场；所有价格必须符合 tick、品种和同一 `snapshot_id`。
6. 突破入场由程序根据指定已收盘 K 线 high/low 与最小 tick 重算或验证。
7. LLM 不决定仓位数量。交易中台由账户风险预算、止损距离、合约乘数和最小单位计算/校验数量。
8. `research` 模式仅保存意图，绝不提交。`paper` 模式由工作区的 `paper_submit_policy` 决定：默认 `auto_after_precheck` 在风控通过后提交模拟盘；`require_human_approval` 则必须由已授权用户审批后提交。该策略、审批人和时间必须审计，Agent 不得绕过。

```json
{
  "intent_id": "uuidv7",
  "run_id": "uuidv7",
  "snapshot_id": "uuidv7",
  "snapshot_hash": "sha256",
  "instrument_id": "CN:SH600000",
  "decision_policy_version": "pa-v1",
  "strategy_version": "alphamaster-formula-v3",
  "side": "buy",
  "order_kind": "limit",
  "entry_price": "10.25",
  "stop_loss_price": "9.98",
  "take_profits": [],
  "confidence": 68,
  "expires_at": "2026-07-30T08:00:00Z",
  "status": "proposed"
}
```

## 11. 交易中台（MVP）

### 11.1 Broker 端口与工厂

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

MVP 的唯一可用 Adapter 是 `PaperBrokerGateway`。`MT5BrokerGateway` 只能读取能力/执行转换契约测试，非测试环境调用 `submit()` 固定返回 `LIVE_TRADING_DISABLED`。

### 11.2 风控和状态机

```text
OrderIntent
 → schema / snapshot hash / 过期校验
 → 必填止损、可选止盈、多空价格、tick 校验
 → Broker capability、最小单位、交易时段校验
 → 根据止损计算或校验数量
 → 单笔风险、总敞口、频率、日损失、Kill Switch
 → CanonicalOrderRequest
 → Paper Broker
```

风控失败时不创建 `orders`，只写 `risk_decisions=REJECTED`、更新意图状态并发布事件。所有状态必须遵循：

```text
proposed → risk_pending → accepted → submitted → working
accepted → awaiting_approval → submitted
working → partially_filled | filled | cancelled | expired
proposed/risk_pending/accepted/awaiting_approval/submitted → rejected
```

`paper_submit_policy=auto_after_precheck` 时 `accepted` 直接进入 `submitted`；`require_human_approval` 时先进入 `awaiting_approval`，仅 API 的授权审批动作可继续流转。Paper Broker 规则：市价单按下一可交易 bar/open 或明确的模拟撮合事件加滑点成交；限价单仅在后续 bar high/low 穿越限价时成交；突破单按触发后的市价逻辑成交；止损为独立保护订单；可选止盈支持一个或等比例多个目标。任何模拟成交不得使用未来数据。

## 12. 前端与 API（MVP）

前端固定提供五个页面：工作区/线程、市场画布、Agent 回合、因子/回测、模拟订单。API 固定提供：

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `POST` | `/v1/workspaces/{id}/runs` | 创建研究或模拟交易回合 |
| `POST` | `/v1/runs/{id}/steer` | 追问、补充条件、停止 |
| `GET` | `/v1/runs/{id}/events?after={event_id}` | SSE 事件与断线重放 |
| `POST` | `/v1/data/snapshots` | 请求/读取已收盘快照 |
| `POST` | `/v1/factors/backtests` | 创建基础回测 |
| `POST` | `/v1/order-intents/{id}/precheck` | 风险预检 |
| `POST` | `/v1/order-intents/{id}/approve` | 写入批准；MVP 仅 paper 使用 |
| `GET` | `/v1/orders` | 查询模拟订单、成交、持仓 |
| `GET` | `/v1/capabilities` | 返回过滤后的 Skill/MCP 目录 |

SSE 事件固定包含 `event_id`、`run_id`、`sequence`、`timestamp`、`type` 和 `payload`。核心类型为 `plan_updated`、`phase_changed`、`tool_started`、`tool_completed`、`decision_updated`、`order_intent_created`、`risk_check_completed`、`order_status_changed`、`artifact_created`、`run_completed`、`run_failed`。刷新或断网重连只重放事件，绝不重新提交订单。

订单意图卡必须显著展示运行模式、入场、**必填止损**、**可选止盈**、风险金额、快照、有效期和当前状态。前端不能自行判断成交；只渲染交易中台事件。

## 13. Spark 验证（MVP）

| 作业 | 输入 | 核验 | 失败结果 |
| --- | --- | --- | --- |
| `verify_market_data.py` | ClickHouse K 线/特征、Parquet | OHLC、时间连续性、UTC、revision、快照 hash、闭合一致性 | 快照/数据源标为不可用 |
| `verify_factor_replay.py` | ClickHouse 历史、策略/回测 artifact | 公式重放、as-of 边界、特征口径、下一可交易价格、成本和曲线一致性 | 策略不能 `approved` |
| `verify_order_intents.py` | PG 意图/订单审计、ClickHouse 快照 | 止损必填、TP 可选方向、风险公式、无前视模拟成交 | 阻断 paper 提交并告警 |

每次 Spark 作业写 `verification_run_id`、输入查询/路径、schema/代码版本、结果 hash 和报告 URI。策略、数据源转换器、Flink 作业、Broker Transformer 的新版本只有 Spark 验证通过后才能标为 `approved`。

## 14. 可靠性、安全与性能基线

### 14.1 可靠性

- API/Agent/交易服务：PG 领域状态与 Outbox 同事务。
- Kafka 消费者：以 `event_id` 或业务幂等键去重。
- Flink：checkpoint、watermark、状态 TTL；ClickHouse 写入以 `(instrument_id,timeframe,open_time,revision)` 去重。
- 订单：`client_order_id` 唯一；超时先查 PG/Paper Broker，再决定是否重试。
- 单账户：按 `account_id` 分区串行处理风险和订单。
- ClickHouse 与对象存储 Sink：至少一次投递、稳定键幂等、可重放收敛；重复输入不得触发新的 SignalIntent 或订单。

### 14.2 安全

- Provider、LLM、MCP、Broker 凭据仅存在后端密钥库，按最小 scope 注入；不进入 Git、Kafka、PG JSONB、ClickHouse、SSE 或日志。
- Agent 没有 Broker 凭据和直接订单端口；MCP 返回、网页和附件视为不可信数据。
- Kafka ACL、ClickHouse 读写角色、PG 独立账号、对象存储桶策略、内部网络策略和 mTLS 在生产部署启用。
- 全局 Kill Switch 启用后，交易中台拒绝所有新订单；保留撤单和保护性止损路径。

### 14.3 性能目标

| 指标 | MVP 验收目标 |
| --- | --- |
| 已收盘 bar 进入 Kafka 到生成 `market.snapshot.v1` | p95 < 2 秒 |
| ClickHouse 最新快照查询 | p95 < 300 ms |
| 已有快照上的 PA 决策（不含外部 LLM 排队） | p95 < 10 秒 |
| Paper 订单预检至初始回执 | p95 < 500 ms |
| API/SSE 事件可见延迟 | p95 < 1 秒 |
| 重启恢复 | 不重复生成快照、订单或成交 |

每次性能验收必须提交版本化的 `benchmark_profile`：机器规格、Kafka 分区、Flink 并行度、数据源/品种数、周期、持续时间、输入事件速率、预热时间和样本量。没有该 profile 的 p95 数据不能作为验收结论。

## 15. 实施里程碑与完成条件

### M0：基础设施与契约

交付 Docker Compose（PostgreSQL、ClickHouse、Kafka、Schema Registry、Flink、MinIO、Redis）、Protobuf、PG migration、ClickHouse DDL、Outbox、四个 Factory 端口和契约测试。

验收：模拟 K 线经 Kafka 和 Flink 写入 ClickHouse；schema 破坏性修改被 CI 拒绝。

### M1：数据与因子

交付 MT5 和 Parquet Replay Adapter、两个 Flink 作业、ClickHouse 行情/特征表、对象存储 Parquet、StackVM 单公式、基础回测与 Spark 市场/因子验证。

验收：同一数据可由 Flink 生成快照、由 Spark 重放验证 hash；`SignalIntent` 关联固定策略和快照版本。

### M2：Agent 与 Paper 交易

交付 PA 两阶段决策、决策树、Skill/MCP、SSE、OrderIntent、Paper Broker、风险闸门、PG 账本和 Spark 订单验证。

验收：已收盘快照可生成决策和带必填止损的意图，自动完成模拟成交、持仓与前端时间线；无止损意图被拒绝。

### M3：稳定性

交付压测、消费者/Flink/服务重启演练、重复事件演练、订单超时和数据源断开演练、MT5 Broker 契约夹具。

验收：故障演练不产生重复 Paper 订单；所有数据、决策和成交可按 `correlation_id`、`snapshot_id/hash`、`strategy_version`、`intent_id`、`order_id` 追溯。

## 16. MVP 完成定义

MVP 只有同时满足以下七项才可宣告完成：

1. MT5 与 Parquet Replay 通过数据转换工厂接入，Flink 生成统一、已收盘的市场快照。
2. Kafka、Flink、ClickHouse、PostgreSQL、Spark 均在实际闭环中运行；K 线/特征在 ClickHouse，Agent/交易历史在 PostgreSQL。
3. 因子中台发布版本化 `SignalIntent`，Spark 可重放验证。
4. Agent 中台发布 PA 风格决策树和 `OrderIntent`；止损必填，止盈可选。
5. 交易中台仅运行 Paper Broker，具有风控、幂等、账本、订单状态机、对账和 Kill Switch。
6. React 前端通过 SSE 显示从快照到模拟成交的真实事件、决策、风险与 artifact。
7. 任意结果均能由关联 ID、版本和 hash 追溯；所有契约、集成和端到端测试通过。

在以上条件完成前，严禁启用实盘下单或 `guarded_auto_live`。后续扩展 MT5 实盘或其他券商时，只能新增交易中台 Adapter/Transformer，并通过同一风控、验证和审批边界。
