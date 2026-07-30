# XunTradeAgent MVP 详细目录树

- 状态：与《XunTradeAgent-MVP最终实施规范（冻结版 v1.1）》一致的目录基线
- 性质：已落地的 MVP 目录骨架说明；本文不包含业务实现
- 根目录：`xuntardeagent/`

## 1. 目录设计原则

1. **前后端总目录并列**：`backend/` 是所有后端代码的总目录，`frontend/` 是独立前端工作区；前端不导入后端实现。
2. **五中台物理隔离**：数据、交易、因子、Agent 四个后端中台位于 `backend/platforms/`，前端交互位于独立 `frontend/` 工作区。
3. **依赖单向**：`backend/apps → backend/platforms/*/application → backend/platforms/*/domain + ports → backend/platforms/shared`；Adapter 只实现 Port，不能反向被 Domain 引用。
4. **市场时序与事务分库**：ClickHouse 相关读写只放数据中台 Adapter/Flink 作业；PostgreSQL 相关读写只放 Agent、交易、API 的 Repository/Outbox Adapter。
5. **流作业独立**：Flink 与 Spark 不导入 Web/Agent/交易实现，只依赖 Protobuf 契约、公共基础类型和数据访问配置。
6. **可授权迁入、可维护改造**：参考项目的迁入代码必须置于特定 `adapters/`，外层使用目标端 Port 封装，禁止把迁入目录变成全项目公共依赖。
7. **生成物不进 Git**：`__pycache__/`、`node_modules/`、Flink build、Spark 输出、Kafka/PG/CH 本地卷、Parquet、模型与报告均由 `.gitignore` 规则排除。
8. **跨语言边界固定**：Python Market Gateway 执行 Provider/Transformer Factory 并发布 raw/canonical Protobuf；Java Flink 只消费 canonical 事件，不导入 Python 实现。
9. **重放收敛**：市场快照以 `snapshot_key`、UUIDv5、hash 与 revision 定义；ClickHouse/对象存储使用至少一次投递和稳定键幂等，而非跨存储 Exactly-once 声明。
10. **交易命令受控**：MVP 运行模式只有 `research`、`paper`；`order.intent.v1` 是单消费者命令，提交策略和审批状态必须由交易中台的 PG 账本管理。

## 2. 仓库总览

```text
xuntardeagent/
├── backend/                                # 后端总工作区
│   ├── apps/                                # 后端可部署服务
│   ├── platforms/                           # 后端四中台与共享领域代码
│   ├── jobs/                                # Flink、Spark 独立计算作业
│   ├── proto/                               # Kafka 事件与跨服务协议
│   ├── migrations/                          # PostgreSQL 业务库迁移
│   ├── tests/                               # 跨模块测试
│   └── scripts/                             # 开发、迁移、校验辅助脚本
├── frontend/                               # 独立前端总工作区
├── infra/                                  # 前后端共用的本地/生产基础设施配置
├── docs/                                   # 可提交的公开开发/API 文档
├── .github/                                # CI、依赖/安全扫描工作流
├── .gitignore
├── README.md
├── THIRD_PARTY_NOTICES.md                  # 授权复用代码登记
├── pyproject.toml                          # Python 单体工作区配置
├── uv.lock                                 # Python 依赖锁定
└── Makefile                                # 统一开发命令
```

`backend/` 是后端总目录：其中 `apps/` 只放后端对外进程，`platforms/` 是后端业务能力，`jobs/` 是异步/批处理运行时；`frontend/` 是并列的独立前端总工作区，拥有自己的依赖、构建、测试和容器定义。为保持后续图示紧凑，除明确标有 `backend/` 的路径外，本文所有纯后端路径均省略该前缀；实际物理路径必须以 `backend/` 开头。根目录禁止堆放一次性训练、数据拉取、手工回测或真实账户脚本。

## 3. `backend/apps/`：后端可部署服务

```text
apps/
├── api/
│   ├── src/
│   │   ├── main.py                         # FastAPI 启动与生命周期
│   │   ├── config.py                       # API 层配置读取，不保存明文密钥
│   │   ├── dependencies.py                 # 依赖注入：Service、Repository、鉴权
│   │   ├── routers/
│   │   │   ├── health.py                   # /healthz、/readyz
│   │   │   ├── workspaces.py               # 工作区与线程
│   │   │   ├── runs.py                     # Agent 回合、steering、SSE
│   │   │   ├── market.py                   # 快照与行情查询（经数据中台）
│   │   │   ├── factors.py                  # 因子策略、回测任务
│   │   │   ├── order_intents.py            # 意图预检、批准
│   │   │   ├── orders.py                   # 模拟订单、成交、持仓查询
│   │   │   └── capabilities.py             # 当前授权 Skill/MCP 目录
│   │   ├── sse/
│   │   │   ├── event_mapper.py             # Kafka/领域事件 → 前端事件 DTO
│   │   │   ├── replay.py                   # last_event_id 重放
│   │   │   └── stream.py                   # SSE 响应与心跳
│   │   ├── projections/
│   │   │   ├── market_projection.py        # ClickHouse 快照的前端读模型
│   │   │   ├── run_projection.py           # Agent 回合的 PG 读模型
│   │   │   └── trade_projection.py         # PG 订单 + 交易事件读模型
│   │   └── middleware/
│   │       ├── correlation.py               # correlation_id 注入
│   │       ├── auth.py
│   │       ├── error_handler.py
│   │       └── telemetry.py
│   ├── tests/
│   └── Dockerfile
```

`backend/apps/api` 不实现四个后端中台的业务规则，只完成鉴权、参数校验、服务编排、读模型和事件输出。前端代码、Node 依赖和 Web Dockerfile 均不再放入后端工作区。

## 4. `backend/platforms/shared/`：跨中台契约与基础能力

```text
platforms/shared/
├── contracts/
│   ├── market.py                           # Instrument、MarketBar、MarketSnapshot、QualityReport
│   ├── trading.py                          # OrderIntent、CanonicalOrderRequest、Order、Fill、Position
│   ├── factor.py                           # Formula、StrategyVersion、SignalIntent、BacktestResult
│   ├── agent.py                            # Diagnosis、DecisionTrace、TradeDecision、RunState
│   ├── frontend.py                         # SSE/前端只读 DTO
│   ├── errors.py                           # 稳定错误码与可序列化错误体
│   └── schema_versions.py                  # 契约版本常量
├── events/
│   ├── topics.py                           # 唯一 Topic 名称清单
│   ├── envelope.py                         # EventMeta + Topic oneof wrapper 映射
│   ├── serializer.py                       # Protobuf 序列化/反序列化
│   └── routing.py                          # event_type → consumer/handler 映射
├── kernel/
│   ├── ids.py                              # UUIDv7；由 snapshot_key 派生的 UUIDv5；correlation/causation ID
│   ├── clock.py                             # UTC 时钟、时间解析
│   ├── decimal.py                           # Decimal 精度、tick 对齐工具
│   ├── idempotency.py                      # 幂等键规则
│   ├── result.py                            # Result / DomainError 模型
│   └── security.py                          # 脱敏和密钥引用类型
└── observability/
    ├── logging.py
    ├── metrics.py
    └── tracing.py
```

`shared` 不允许导入任何 `data_hub`、`trading_hub`、`factor_hub`、`agent_trading_hub` 或 Web 模块；它是最底层依赖。

## 5. `backend/platforms/data_hub/`：数据中台

```text
platforms/data_hub/
├── domain/
│   ├── instrument.py                       # 统一 instrument_id、asset class、交易所
│   ├── symbol_mapping.py                   # provider symbol ↔ instrument_id
│   ├── timeframe.py                        # CanonicalTimeframe 与 Provider 映射
│   ├── market_snapshot.py                  # 快照不变量、snapshot_key、hash、UUIDv5
│   ├── quality.py                          # 质量状态、错误、阈值
│   └── market_calendar.py                  # MVP 的交易时段/收盘定义
├── application/
│   ├── ingest_history.py                   # 历史拉取 → raw + canonical 事件
│   ├── subscribe_market.py                 # 实时订阅 → raw + canonical 事件
│   ├── resolve_symbol.py
│   ├── query_snapshot.py                   # 受控 ClickHouse 查询端口
│   ├── query_bars.py
│   └── validate_snapshot.py                # 供 Agent/交易中台使用的快照+hash 校验
├── ports/
│   ├── market_data_provider.py             # MarketDataProvider Protocol
│   ├── market_format_transformer.py        # MarketFormatTransformer Protocol
│   ├── market_query_repository.py          # ClickHouse 查询接口
│   ├── artifact_store.py                   # Parquet/Object Storage 接口
│   └── symbol_mapping_repository.py
├── factories/
│   ├── data_source_factory.py              # provider_id → Provider
│   └── format_transformer_factory.py       # provider/payload/version → Transformer
├── transformers/
│   ├── canonical_validator.py              # OHLC、tick、UTC、closed 统一校验
│   ├── mt5_transformer.py
│   └── parquet_replay_transformer.py
├── adapters/
│   ├── providers/
│   │   ├── mt5/
│   │   │   ├── client.py                   # MT5 连接、读取；不含交易 API
│   │   │   ├── mapper.py                   # MT5 原始 payload 映射
│   │   │   ├── provider.py
│   │   │   └── health.py
│   │   └── parquet_replay/
│   │       ├── reader.py
│   │       └── provider.py
│   ├── gateways/
│   │   └── market_gateway.py               # Python Factory 唯一运行位置；同一事务发布 raw/canonical
│   ├── storage/
│   │   ├── clickhouse_market_reader.py     # ClickHouse 只读查询实现
│   │   ├── object_store_artifacts.py       # Parquet/原始载荷 URI
│   │   └── redis_snapshot_cache.py
│   └── repositories/
│       └── pg_symbol_mapping_repository.py # 品种映射元数据；不存 K 线
├── consumers/
│   └── quality_event_consumer.py
└── tests/
    ├── unit/
    ├── contract/
    └── fixtures/
```

MVP Provider 固定为 `mt5` 与 `parquet_replay`。`market_gateway.py` 是 Python `DataSourceFactory`、`FormatTransformerFactory` 的唯一运行位置：在同一 Kafka 事务发布 `market.raw.v1` 和 `market.canonical.v1`；Java Flink 只消费 canonical 消息，禁止调用或复制 Python Provider 解析逻辑。未来 TradingView、东方财富、AkShare、Tushare、OKX 等只能新增 `adapters/providers/<provider>/`、Transformer、映射和测试，不允许在 Agent 中添加数据源特判。

## 6. `backend/platforms/trading_hub/`：交易中台

```text
platforms/trading_hub/
├── domain/
│   ├── order_intent.py                     # 止损必填、TP 可选、账户/版本/幂等/快照不变量
│   ├── canonical_order.py                  # 可被 Broker 转换的规范订单
│   ├── order.py                            # 状态机与订单领域事件
│   ├── fill.py
│   ├── position.py
│   ├── account.py
│   ├── risk.py                             # 风险额度、敞口、Kill Switch
│   └── broker_capability.py
├── application/
│   ├── precheck_order_intent.py            # 首先执行的风险闸门
│   ├── approve_order_intent.py
│   ├── resolve_paper_submit_policy.py       # auto_after_precheck / require_human_approval
│   ├── submit_order.py                     # MVP 仅 paper 模式可提交
│   ├── cancel_order.py
│   ├── reconcile_account.py
│   ├── project_trade_analytics.py          # 交易事件 → ClickHouse 分析副本
│   └── publish_trade_event.py
├── ports/
│   ├── broker_gateway.py
│   ├── order_transformer.py
│   ├── risk_policy.py
│   ├── order_repository.py                 # PostgreSQL 权威账本
│   ├── account_repository.py
│   ├── market_snapshot_reader.py           # 经数据中台读取
│   └── notifier.py
├── factories/
│   ├── broker_adapter_factory.py           # broker_kind + mode → Gateway
│   └── order_transformer_factory.py        # Canonical → Broker 请求
├── transformers/
│   ├── canonical_order_validator.py
│   ├── paper_order_transformer.py
│   └── mt5_order_transformer.py            # 契约/夹具；MVP 不实盘提交
├── adapters/
│   ├── brokers/
│   │   ├── paper/
│   │   │   ├── gateway.py
│   │   │   ├── matching_engine.py          # 无前视模拟撮合
│   │   │   ├── stop_monitor.py             # 必填保护性止损
│   │   │   └── fee_slippage.py
│   │   └── mt5_stub/
│   │       ├── gateway.py                  # submit() 返回 LIVE_TRADING_DISABLED
│   │       └── fixtures.py
│   ├── repositories/
│   │   ├── pg_order_repository.py
│   │   ├── pg_account_repository.py
│   │   ├── pg_risk_repository.py
│   │   └── clickhouse_trade_analytics_writer.py
│   ├── risk/
│   │   ├── account_limit_policy.py
│   │   ├── position_exposure_policy.py
│   │   ├── daily_loss_policy.py
│   │   └── kill_switch_policy.py
│   └── notify/
│       ├── feishu_notifier.py              # 可迁入 PA_Agent 通知逻辑
│       └── noop_notifier.py
├── consumers/
│   └── order_intent_consumer.py            # 消费 order.intent.v1
└── tests/
    ├── unit/
    ├── contract/
    └── integration/
```

`order_intent.py` 必须在领域层强制：可交易订单具有 `stop_loss_price`，止盈列表可为空；买/卖的入场、止损与 TP 方向合法；同一 `snapshot_id/hash`、`instrument_id`、`decision_policy_version` 与 tick 对齐；有因子输入时还必须固定 `strategy_version`。进入 `proposed` 前必须存在 `account_id` 与 `idempotency_key`。`paper_submit_policy` 只能是 `auto_after_precheck` 或 `require_human_approval`；后者必须进入 `awaiting_approval`。任何服务均不得绕过 `precheck_order_intent.py` 直接调用 `BrokerGateway.submit()`。

## 7. `backend/platforms/factor_hub/`：因子挖掘中台

```text
platforms/factor_hub/
├── domain/
│   ├── formula.py                          # token 公式、hash、词表版本
│   ├── feature_set.py                      # 特征集版本与不变量
│   ├── as_of_boundary.py                    # point-in-time 输入与下一可交易价格边界
│   ├── strategy_version.py                 # draft/verified/approved 状态
│   ├── signal_intent.py
│   └── backtest_run.py
├── application/
│   ├── evaluate_formula.py                 # StackVM 执行
│   ├── backtest_strategy.py
│   ├── resolve_as_of_dataset.py             # 固定 snapshot/revision/artifact
│   ├── publish_signal.py
│   ├── register_strategy.py
│   └── verify_strategy_status.py
├── ports/
│   ├── feature_store.py                    # 通过数据中台读取 ClickHouse/Parquet
│   ├── formula_engine.py
│   ├── backtest_engine.py
│   ├── strategy_repository.py              # PG 摘要/版本
│   └── artifact_store.py
├── adapters/
│   ├── alphamaster/
│   │   ├── stack_vm_adapter.py
│   │   ├── vocab_adapter.py
│   │   ├── feature_adapter.py
│   │   └── backtest_adapter.py
│   ├── repositories/
│   │   ├── pg_strategy_repository.py
│   │   └── object_store_backtest_artifacts.py
│   └── messaging/
│       └── factor_signal_producer.py
├── consumers/
│   └── market_snapshot_consumer.py
└── tests/
    ├── unit/
    ├── replay/
    └── fixtures/
```

MVP 只注册一个已审核策略；`as_of_boundary.py` 必须保证输入只含在快照截止时已经可获得的数据，回测与 Paper 撮合从下一可交易价格开始。训练、Island Engine、GPU 调度和自动策略晋升不创建目录或运行入口。因子中台不能依赖 `trading_hub`。

## 8. `backend/platforms/agent_trading_hub/`：Agent 自动交易中台

```text
platforms/agent_trading_hub/
├── domain/
│   ├── analysis_run.py                     # 回合状态与阶段机
│   ├── market_diagnosis.py                 # Stage 1
│   ├── strategy_route.py                   # Stage 2 路由
│   ├── trade_decision.py                   # Stage 2 决策
│   ├── decision_trace.py                   # 可视化决策树
│   ├── capability.py                       # Skill/MCP 元数据与授权
│   └── steering.py                         # 用户中途引导事件
├── application/
│   ├── run_analysis.py                     # 回合编排入口
│   ├── load_snapshot.py
│   ├── load_factor_signal.py
│   ├── execute_skill.py
│   ├── create_order_intent.py
│   ├── track_decision.py                   # 增量追踪
│   ├── apply_steering.py
│   └── publish_run_event.py
├── ports/
│   ├── llm_client.py
│   ├── skill_runtime.py
│   ├── mcp_runtime.py
│   ├── market_snapshot_gateway.py
│   ├── factor_signal_gateway.py
│   ├── trading_gateway.py                  # 仅 precheck/submit intent
│   ├── run_repository.py                   # PostgreSQL 回合、消息、决策
│   └── memory_store.py
├── skills/
│   ├── price-action-decision/
│   │   ├── SKILL.md
│   │   ├── schemas/
│   │   ├── prompts/
│   │   └── tests/
│   └── factor-research/
│       ├── SKILL.md
│       ├── schemas/
│       └── tests/
├── mcp/
│   ├── market_server.py                    # market.snapshot
│   ├── factor_server.py                    # factor.signal
│   ├── trading_server.py                   # trading.precheck/submit_intent
│   ├── registry.py                         # 允许能力目录
│   └── authorization.py                    # workspace + mode + scope 过滤
├── policies/
│   ├── stage_schema_validator.py
│   ├── stage_normalizer.py
│   ├── coherence_policy.py
│   ├── semantic_policy.py
│   ├── order_intent_policy.py
│   ├── prompt_injection_policy.py
│   └── mode_policy.py                      # research/paper；MVP 无实盘模式
├── adapters/
│   ├── pa_agent/
│   │   ├── schemas_adapter.py
│   │   ├── stage2_normalizer_adapter.py
│   │   ├── coherence_checks_adapter.py
│   │   └── decision_nodes_adapter.py
│   ├── llm/
│   │   ├── openai_compatible_client.py
│   │   └── fake_llm_client.py
│   ├── repositories/
│   │   ├── pg_run_repository.py
│   │   └── pg_memory_store.py
│   └── messaging/
│       └── run_event_producer.py
├── consumers/
│   ├── market_snapshot_consumer.py
│   └── factor_signal_consumer.py
└── tests/
    ├── unit/
    ├── contract/
    └── scenario/
```

`adapters/pa_agent/` 的迁入代码负责输出/校验，不得访问数据库、Kafka、ClickHouse 或 Broker。`mcp/trading_server.py` 只能调用交易中台 `precheck` 与 `submit_intent` 接口；它不拥有 Broker Adapter。

## 9. `frontend/`：独立前端工作区与专属目录树

前端从 `backend/apps/web` 和 `backend/platforms/frontend_interaction` 完全移出，固定写入仓库根目录的 `frontend/`。它拥有独立的 Node 依赖、锁文件、构建、测试、容器和 README；后端 Python 工作区不安装或构建前端依赖。

```text
frontend/
├── src/
│   ├── main.tsx                            # React 启动入口
│   ├── App.tsx                             # 应用根、路由与全局 Provider
│   ├── app/
│   │   ├── router.tsx                      # 页面路由
│   │   ├── providers.tsx                   # Query、主题、鉴权、事件流 Provider
│   │   ├── config.ts                       # 仅公开 API/SSE 地址与功能开关
│   │   └── routes.ts                       # 统一路由常量
│   ├── api/
│   │   ├── http-client.ts                  # REST 客户端；只调用 backend/apps/api
│   │   ├── sse-client.ts                   # last_event_id 重连、心跳、事件排序
│   │   ├── workspace-api.ts
│   │   ├── market-api.ts
│   │   ├── run-api.ts
│   │   ├── factor-api.ts
│   │   ├── trading-api.ts
│   │   └── capability-api.ts
│   ├── contracts/
│   │   ├── generated/                      # 从 OpenAPI/Protobuf 生成；禁止手改
│   │   ├── run-events.ts                   # 由 generated 类型组装的 SSE 事件联合体
│   │   ├── market-view.ts                  # K线、指标、质量 UI DTO
│   │   ├── decision-tree.ts                # 节点、证据、分支 UI DTO
│   │   ├── factor-view.ts
│   │   └── trade-view.ts                   # 意图、风险、订单、成交 UI DTO
│   ├── pages/
│   │   ├── WorkspacePage.tsx
│   │   ├── MarketCanvasPage.tsx
│   │   ├── AgentRunPage.tsx
│   │   ├── FactorBacktestPage.tsx
│   │   ├── PaperTradingPage.tsx
│   │   └── NotFoundPage.tsx
│   ├── features/
│   │   ├── workspace/
│   │   │   ├── WorkspaceSidebar.tsx
│   │   │   ├── ThreadList.tsx
│   │   │   └── workspace-store.ts
│   │   ├── market-canvas/
│   │   │   ├── KlineChart.tsx
│   │   │   ├── FeatureOverlay.tsx
│   │   │   ├── SnapshotQualityCard.tsx
│   │   │   └── market-canvas-vm.ts
│   │   ├── agent-timeline/
│   │   │   ├── RunTimeline.tsx
│   │   │   ├── ToolInvocationCard.tsx
│   │   │   ├── RunStatusBadge.tsx
│   │   │   └── run-event-reducer.ts
│   │   ├── decision-tree/
│   │   │   ├── DecisionTree.tsx
│   │   │   ├── DecisionNodeDetail.tsx
│   │   │   └── decision-tree-vm.ts
│   │   ├── factor-report/
│   │   │   ├── SignalCard.tsx
│   │   │   ├── BacktestMetrics.tsx
│   │   │   └── EquityCurve.tsx
│   │   └── order-intent/
│   │       ├── OrderIntentCard.tsx         # 必填止损、可选止盈、快照/风险状态
│   │       ├── RiskCheckPanel.tsx
│   │       ├── PaperOrderTimeline.tsx
│   │       └── order-lifecycle-vm.ts
│   ├── components/
│   │   ├── layout/                         # 顶栏、侧栏、内容区
│   │   ├── ui/                             # Button、Card、Dialog、Table、Toast
│   │   ├── charts/                         # 通用图表容器、注释层
│   │   └── feedback/                       # Loading、Error、Empty、ConnectionState
│   ├── hooks/
│   │   ├── useSseRunEvents.ts
│   │   ├── useMarketSnapshot.ts
│   │   ├── useOrderLifecycle.ts
│   │   ├── useCapabilities.ts
│   │   └── useNetworkStatus.ts
│   ├── stores/
│   │   ├── auth-store.ts
│   │   ├── preferences-store.ts
│   │   └── event-cursor-store.ts
│   ├── design-system/
│   │   ├── tokens.ts                       # 颜色、间距、字体、动效 token
│   │   ├── trading-states.ts               # 状态/方向不只使用颜色表示
│   │   ├── accessibility.ts
│   │   └── chart-annotations.ts
│   ├── styles/
│   │   ├── globals.css
│   │   └── themes.css
│   └── assets/
│       ├── icons/
│       └── images/
├── public/
├── tests/
│   ├── unit/
│   ├── component/
│   ├── integration/
│   └── e2e/
├── scripts/
│   ├── generate-contracts.ts               # 从 OpenAPI/Protobuf 生成 types
│   └── verify-contracts.ts                 # 阻止手工改 generated 文件
├── package.json                            # 前端唯一 Node 配置
├── package-lock.json                       # 或等价锁文件
├── tsconfig.json
├── vite.config.ts
├── eslint.config.js
├── Dockerfile
├── .env.example                            # 仅 VITE_* 公共配置，无密钥
└── README.md
```

前端只通过 `api/` 层访问 `backend/apps/api` 的 REST/SSE 接口；它不访问 PostgreSQL、ClickHouse、Kafka、Flink、Spark、MinIO、MCP、LLM 或 Broker。后端只在 `backend/platforms/shared/contracts/frontend.py` 和 OpenAPI/Protobuf 中定义前端可消费的契约，不再保留 `backend/platforms/frontend_interaction/` 目录。

## 10. `backend/jobs/`：实时与批处理作业

```text
jobs/
├── flink/
│   ├── pom.xml                             # Flink 多模块 Java 构建入口
│   ├── common/
│   │   ├── src/main/java/.../proto/        # Protobuf 生成物封装
│   │   ├── src/main/java/.../watermark/
│   │   ├── src/main/java/.../serde/
│   │   ├── src/main/java/.../quality/
│   │   └── src/test/
│   ├── normalize-bars/
│   │   ├── src/main/java/.../NormalizeBarsJob.java
│   │   ├── src/main/java/.../NormalizeBarFunction.java
│   │   ├── src/main/java/.../BarDeduplicator.java
│   │   ├── src/main/java/.../ClickHouseBarSink.java
│   │   └── src/test/
│   └── feature-snapshot/
│       ├── src/main/java/.../FeatureSnapshotJob.java
│       ├── src/main/java/.../FeatureWindowFunction.java
│       ├── src/main/java/.../SnapshotHasher.java
│       ├── src/main/java/.../ClickHouseFeatureSink.java
│       └── src/test/
│
└── spark/
    ├── common/
    │   ├── clickhouse_reader.py
    │   ├── postgres_reader.py
    │   ├── artifact_io.py
    │   └── report_writer.py
    ├── verify_market_data.py
    ├── verify_factor_replay.py
    ├── verify_order_intents.py
    ├── tests/
    └── requirements.txt
```

Flink 只消费/生产 Kafka，并写 ClickHouse/Parquet；不写 PostgreSQL 业务表。Spark 只读 ClickHouse、PG 导出和对象存储，并将验证报告写对象存储/PG 摘要，不直接修改订单状态。

## 11. `backend/proto/`：事件契约

```text
proto/
├── common/
│   ├── event_meta.proto                    # EventMeta；Topic wrapper 以 oneof 定义业务载荷
│   ├── decimal.proto                       # unscaled bytes + scale；禁止 float/double
│   └── identifiers.proto
├── market/
│   ├── raw_market.proto
│   ├── canonical_market.proto              # raw 引用、映射/Transformer 版本、CanonicalMarketBar
│   ├── market_bar.proto
│   ├── market_snapshot.proto
│   └── market_quality.proto
├── factor/
│   └── factor_signal.proto
├── agent/
│   └── agent_run.proto
├── trading/
│   ├── order_intent.proto
│   └── trade_execution.proto               # TradeLifecycleEvent.oneof
├── buf.yaml                                # 或等价 Protobuf 工具配置
└── README.md                               # schema 演进规则
```

所有 Topic 必须由 `backend/proto/` 定义。Python、Java/Fl​​ink 与 TypeScript 生成物写至构建目录或包目录，不手工编辑。`order.intent.v1` 是仅由交易中台消费的命令；`trade.execution.v1` 只发布生命周期事件。新字段只允许追加；破坏性变更新建 major schema/topic。

## 12. `backend/migrations/` 与 `infra/`

```text
migrations/
├── alembic.ini
├── env.py
└── versions/
    ├── 0001_workspace_and_runs.py
    ├── 0002_agent_history.py
    ├── 0003_order_intents_and_risk.py
    ├── 0004_orders_fills_positions.py
    ├── 0005_outbox_and_audit.py
    └── 0006_tenant_submit_policy_and_idempotency.py

infra/
├── compose/
│   ├── compose.yaml                        # 完整本地 MVP
│   ├── compose.observability.yaml
│   └── .env.example
├── kafka/
│   ├── topics.yaml                         # Topic、分区、保留期
│   ├── canonical-topic-policy.yaml          # raw/canonical 成对发布与 retention
│   ├── acl.example.yaml
│   └── schema-registry/
├── flink/
│   ├── flink-conf.yaml
│   ├── normalize-bars-job.yaml
│   └── feature-snapshot-job.yaml
├── spark/
│   ├── spark-defaults.conf
│   └── verification-job.yaml
├── clickhouse/
│   ├── init/
│   │   ├── 0001_market_bars.sql
│   │   ├── 0002_market_features.sql
│   │   ├── 0003_market_quality_events.sql
│   │   └── 0004_trade_execution_analytics.sql
│   ├── users.xml.example
│   └── retention-policies.sql
├── postgres/
│   ├── pg_hba.conf.example
│   └── pgbouncer.ini.example
├── minio/
│   └── buckets.yaml
└── observability/
    ├── otel-collector.yaml
    ├── prometheus.yaml
    ├── grafana-dashboards/
    └── alerts.yaml
```

ClickHouse DDL 固定存于 `infra/clickhouse/init/`，PostgreSQL 领域表固定通过 `backend/migrations/` 迁移，禁止反向混用。`market_features` DDL 必须包含 `event_id`、`snapshot_key` 和 revision，使用 `ReplacingMergeTree` 与 `argMax` 读模型；PG 必须落 `tenant_id='default'`、订单幂等键、审批策略和 Outbox 租约字段。任何本地数据库卷只位于 `infra/compose/.volumes/` 或 Docker volume，必须被 Git 忽略。

## 13. `backend/tests/`：测试分层

```text
tests/
├── contract/
│   ├── test_market_contracts.py
│   ├── test_trading_contracts.py
│   ├── test_factor_contracts.py
│   ├── test_agent_contracts.py
│   └── test_proto_compatibility.py
├── integration/
│   ├── test_mt5_to_kafka_to_clickhouse.py
│   ├── test_raw_to_canonical_to_closed_bar.py
│   ├── test_snapshot_to_factor_signal.py
│   ├── test_agent_to_paper_broker.py
│   ├── test_outbox_to_kafka.py
│   ├── test_paper_submit_policy.py
│   └── test_spark_verification_gate.py
├── e2e/
│   ├── test_research_run_ui.py
│   ├── test_paper_order_lifecycle_ui.py
│   └── test_sse_reconnect.py
├── fixtures/
│   ├── market/
│   ├── factor/
│   ├── agent/
│   └── trading/
└── performance/
    ├── kafka_flink_latency.py
    ├── clickhouse_query_benchmark.py
    ├── paper_order_latency.py
    └── benchmark_profile.yaml
```

关键契约测试：无止损订单意图必须拒绝；止盈允许为空；`snapshot_key` 重放必须收敛到相同 `snapshot_id/hash`；重复 Kafka 事件不得生成重复快照、订单或成交；因子回测必须验证 as-of/下一可交易价格；`require_human_approval` 不得绕过审批；Spark 失败的策略不得被标记 `approved`。所有性能结果必须引用同目录的 `benchmark_profile.yaml`。

## 14. `docs/`、`backend/scripts/` 与忽略文件

```text
scripts/
├── dev_up.ps1                              # 启动本地依赖
├── dev_down.ps1
├── create_kafka_topics.py
├── seed_parquet_replay.py
├── run_flink_jobs.ps1
├── run_spark_verification.py
├── migrate_postgres.py
├── init_clickhouse.py
└── verify_third_party_notices.py

docs/
├── architecture/
├── api/
├── operations/
├── development/
└── licenses/

不上传git文档/
├── 参考项目文件简介/
└── 设计文档/                                # 本文及本地设计资料；已被 .gitignore 忽略
```

`.gitignore` 至少涵盖：`.env`、`.venv/`、`node_modules/`、`__pycache__/`、`dist/`、`target/`、`.flink/`、`data/`、`artifacts/`、`checkpoints/`、`*.parquet`、`*.pt`、`*.pth`、日志、本地数据库卷、Kafka/ClickHouse/MinIO 挂载目录和所有真实凭据。

## 15. 依赖方向检查表

| 调用方 | 可依赖 | 禁止依赖 |
| --- | --- | --- |
| `backend/apps/api` | 各后端中台 `application`、`backend/platforms/shared/contracts/frontend.py` | 任意 `adapters` 内部实现 |
| 数据中台 `application` | 自身 domain/ports、shared | 交易/Agent/因子 Adapter |
| 交易中台 `application` | 自身 domain/ports、shared、数据中台 `MarketSnapshot` Port | Agent 内部、Flink/ClickHouse 直连（分析投影除外） |
| 因子中台 `application` | 自身 domain/ports、shared、数据中台 FeatureStore Port | Broker、交易 Adapter |
| Agent 中台 `application` | 自身 domain/ports、shared、数据/因子/交易的公开 Port | Broker、ClickHouse/PG 直连 Adapter |
| Flink/Spark | `backend/proto`、`backend/jobs/common`、基础配置 | Web、Agent、交易应用服务 |
| `frontend/` React 工作区 | OpenAPI/Protobuf 生成 DTO、API/SSE 客户端 | 数据库、Kafka、Broker、MCP/LLM 密钥、Python 后端源码 |

上述规则须由静态导入检查和 CI 验证。若一个新功能无法放入当前树，先新增 Port/Contract 并更新冻结规范，不可在根目录或错误中台临时落地。

## 16. 实施顺序对应的目录启用范围

| 里程碑 | 首批启用目录 |
| --- | --- |
| M0 基础设施与契约 | `backend/platforms/shared/`、`backend/proto/`、`infra/`、`backend/migrations/`、`backend/jobs/flink/common`、`backend/tests/contract` |
| M1 数据与因子 | `backend/platforms/data_hub/`、`backend/jobs/flink/*`、`backend/platforms/factor_hub/`、`backend/jobs/spark/verify_market_data.py`、`backend/jobs/spark/verify_factor_replay.py` |
| M2 Agent 与模拟交易 | `backend/platforms/agent_trading_hub/`、`backend/platforms/trading_hub/adapters/brokers/paper`、`backend/apps/api`、`frontend/`、`backend/tests/integration`、`backend/tests/e2e` |
| M3 稳定性 | `backend/tests/performance`、`infra/observability`、`backend/platforms/trading_hub/adapters/brokers/mt5_stub`、故障演练脚本 |

MVP 完成前，不创建 `live_broker`、`guarded_auto_live`、GPU 集群训练、团队协作、外部消息渠道或多券商生产 Adapter 目录；需求进入后续版本设计，不污染 MVP 目录边界。
