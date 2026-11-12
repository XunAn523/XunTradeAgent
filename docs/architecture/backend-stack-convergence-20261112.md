# 后端技术栈核对与统一实施方案

日期：2026-11-12。依据用户要求，统一使用 Kafka 承担异步消息与任务分发，PostgreSQL 保存业务关系、复杂结构和事务状态，ClickHouse 保存时序事实及分析序列，Redis 承担缓存与短期协调。

当前研究环境已切换至统一栈，固定应用版本为 `484e0ef`，七类 worker、时序历史回填、备份恢复和实际回退通过；旧前端保留。结果和边界见[部署交接](../development/unified-stack-deployment-20261112.md)及[逐步验收](../development/stack-unification-acceptance-20261112.md)。独立旧合成 Paper 保持暂停，容量/高可用和多实际日期长跑仍单独待验收。

下文保留实施前只读审计快照：当时源码 `7ab99d7`、实际发布 `c688d681084c`，结论为部分符合。该历史盘点没有改动原数据；随后按用户指定五步实施，不应将下列旧配置误认为当前正式研究配置。

## 实施前实际符合程度

| 范围 | 已有能力 | 偏差与结论 |
| --- | --- | --- |
| Kafka 消息 | 已有 PG Outbox 发布器、幂等 Kafka producer、Flink 行情处理和 Paper Kafka consumer，已有版本化事件 envelope | 常驻研究关闭事件发布与持久采集；采集使用进程内优先队列，Agent 使用 API 内后台任务，因子/回测/恢复使用 PG 轮询领取。未满足所有异步任务由 Kafka 分发 |
| PG 业务状态 | 目录、自选、策略与修订、研究任务、快照元数据、幂等、审批、消费收据及 Paper 账本已有 PG 实现 | 常驻研究的交易状态仍为 memory；Agent 旧兼容表仍写完整 bars JSON，部分报告将整段序列保存在 JSON/产物。需要统一正式持久化配置、减少在线序列在 PG 的副本 |
| ClickHouse 时序 | K 线修订事实与按来源/租户/修订读取已实现；行情、因子、回测、交易分析表已有 DDL | 研究实例 K 线表元数据物理行数 217170；其余九张行情/研究/交易分析事实表均为 0。运行代码中未找到因子值、回测曲线等表的完整生产投影链路，建表不等于已接入 |
| Redis 缓存 | 常驻研究行情缓存、来源限流和 singleflight 使用 Redis | 标的搜索、Agent 快照、运行状态仍有本地缓存；策略指标计算存在本地 memoization；独立 Paper 固定配置为 memory 行情缓存。未满足全部缓存统一 Redis |
| 部署约束 | 固定发布、归属检查、模式就绪、独立 worker 和数据保留已有实现 | 正式配置仍允许混合 memory、直写 ClickHouse 和关闭 Kafka。需要增加强制检查，区分生产模式与测试替身 |

上面的行数来自 `system.tables.total_rows`，用于判断当前物理存储，不代表按业务键去重后的样本数。空表也不能证明历史上从未写入过；判断依据同时包括当前表元数据与代码链路。

审计时常驻研究的配置为：

```text
CATALOG_BACKEND=postgres
WATCHLIST_BACKEND=postgres
MARKET_CACHE_BACKEND=redis
MARKET_FACT_STORE=clickhouse
MARKET_INGESTION_BACKEND=disabled
AGENT_RUN_BACKEND=postgres
MVP_RESEARCH_BACKEND=postgres
STRATEGY_STATE_BACKEND=postgres
TRADING_STATE_BACKEND=memory
EVENT_PUBLISHING_ENABLED=0
CONSUMER_REPLAY_ENABLED=0
PAPER_STRATEGY_ROUTING_ENABLED=0
```

该配置下 `/readyz` 为 RESEARCH / ready，Kafka 和 Flink 为 NOT_REQUIRED，只有因子与版本回测两个必要 worker。这个结果证明旧研究配置就绪，不代表符合本次全栈目标。独立合成 Paper 的固定配置启用了 Kafka/Flink 与 PG 账本，但行情缓存为 memory，API/界面/供数和 worker 仍关闭；本次没有恢复其持续试运行。

研究 Redis 实测 `maxmemory=0`、`maxmemory_policy=noeviction`，未设置数据集内存上限，需要在统一部署时补齐容量配置；本次没有执行 `CONFIG SET`。

## 四类组件的责任边界

| 组件 | 应当承担的数据和职责 | 实现约束 |
| --- | --- | --- |
| Kafka | 行情采集请求、Agent 分析、因子计算、回测、恢复请求、状态通知、可重试消息与死信 | 所有跨请求/进程的异步业务分发走 Kafka；正式流程禁止用进程内队列、PG 扫描或 Redis List/Stream 另建任务队列 |
| PostgreSQL | 标的/日历/数据授权、用户与工作区、策略/因子固定修订、任务状态/租约、幂等、审批、快照 manifest、预算、Outbox/Inbox 和消费收据 | 业务命令及对应 Outbox 在同一事务提交；任务表保留状态与执行所有权，调度改由 Kafka 消息触发 |
| ClickHouse | K 线修订、报价/逐笔/盘口历史、质量事实、因子逐时点值、策略信号序列、净值/回撤/交易分析序列、运行与订单生命周期分析投影 | 按租户、来源、标的、修订、事件时间分层，固定事件身份与版本；支持延迟、重复、乱序和重放；不能以入库时间代替 PIT 可见时间 |
| Redis | 热行情、目录搜索、读取摘要、Agent 快照读取、运行状态等可重建缓存；分布式限流、singleflight 与短期锁 | 键有租户/来源/版本/范围及 TTL；Redis 失效后的恢复来源明确；不能独占账本、任务或冻结研究证据 |

订单、成交、现金、持仓和审批的事务主账继续放在 PG，其统计分析副本进入 ClickHouse。时间戳本身不能决定存储归属。现有 `trading.paper_market_bars` 同时承担 Paper 处理水位、输入冲突判断和事务证据，必须先拆分成 PG 的处理收据/必要锚点与 ClickHouse 的历史事实，才能迁出完整行情副本，不能直接删表破坏账本重放。

PG Outbox/Inbox 是事务一致性记录，不另充当业务任务分发器。统一 Kafka 后仍需保留它们：Kafka 的事务不能自动覆盖外部 PG/ClickHouse 写入，消费位置与外部结果需要显式协调。[Kafka 3.8 设计说明](https://kafka.apache.org/38/design/design/)

不可变快照、完整报告、模型检查点和 Parquet 保留文件/对象制品能力；PG 保存 manifest、SHA、位置和固定修订，ClickHouse 承担在线时序读取。制品是重现实验和灾难恢复的冻结归档，不作为另一套可变在线数据库。读取旧研究不能偷偷替换为 ClickHouse 当前最新版本。

## 目标链路

```mermaid
flowchart LR
    API[API 与调度入口] --> PG[(PG 业务状态与 Outbox)]
    PG --> PUB[Outbox 发布器]
    PUB --> K[Kafka]
    K --> COL[采集与规范化 worker]
    K --> JOB[Agent 因子 回测 恢复 worker]
    K --> PROJ[时序投影 worker]
    COL --> PG
    JOB --> PG
    JOB --> ART[不可变快照与计算制品]
    PROJ --> CH[(ClickHouse 时序事实)]
    API --> R[(Redis 缓存)]
    API --> PG
    API --> CH
```

快照的 PG manifest、冻结制品、ClickHouse 数据版本及 Redis 缓存键应指向相同的输入身份。PG、ClickHouse 和 Redis 之间不建立“谁更新得晚就覆盖谁”的隐式规则。

## 需要修改的代码与部署

1. **采集任务分发**：`market_data_collector.py` 的 `asyncio.PriorityQueue` 改为 Kafka 请求与独立采集 worker；`query_bars.py` 的后台刷新也统一发请求。当前交互优先、来源限流、去重与单源并发限制要保留。Kafka 按分区有序，不提供原 Python 优先队列的相同语义，需要按优先级 topic/消费配额实现公平调度，再验证前台响应。
2. **Agent 任务**：`RunAnalysis.enqueue()` 改为事务内创建运行和 Outbox，独立 worker 消费；阶段检查点、取消和未知模型结果必须明确处理，不用自动重试掩盖潜在重复费用。
3. **因子、回测与恢复**：保留现有 PG 状态、租约、检查点和账本校验，替换 `.lease()`/`.claim()` 全队列扫描的分发入口。消费者只能领取当前 Kafka 消息指向的任务。延迟重试/人工恢复也经 Outbox 发布 Kafka，不能在修复扫描里直接执行任务。保留预算、指定修订、holdout 和幂等断言。
4. **所有缓存**：新增统一 Redis 缓存接口，迁移标的搜索字典、Agent `_snapshots`、RuntimeOperations `_cached` 与 Paper memory cache。策略 `ReadOnlyContext._cache` 纳入改造：完整指标向量/可复用计算结果使用带 snapshot/formula/engine hash 的 Redis 键，批量取回；一次计算使用的局部输入和临时数组仍属于工作内存，避免逐根 K 线访问 Redis。
5. **时序投影**：补齐报价、逐笔、盘口、质量、因子值、回测净值/回撤和交易分析的事件与消费者；现有九张空表中没有逐笔历史专表，需要新增版本化 DDL。PG 报告摘要保留，长序列改用固定版本的 ClickHouse 分页读取，完整下载仍支持从冻结制品重建。
6. **一致性与故障处理**：保留 PG 事务 Outbox，补齐各域 consumer 收据、重试和死信 topic。对 ClickHouse 插入成功但确认丢失的情况验证去重查询，不把 Kafka producer 幂等或 ClickHouse 后台合并当作跨系统端到端一次执行保证。现有普通 MergeTree 不会按 event_id 自动唯一；若引入 ReplacingMergeTree，也必须显式设计查询去重。[ClickHouse 官方说明](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replacingmergetree)
7. **配置与依赖检查**：正式研究与 Paper 都使用四组件；以显式执行开关区分交易启用状态，不能把存储选 postgres 自动等同于启用 Paper。目前 RuntimeOperations 将 `TRADING_STATE_BACKEND=postgres` 推导为 Paper，迁移前须先解耦。正式模式禁止隐式 memory 回退、行情直写 ClickHouse 和静默跳过消息分发；依赖故障应可读地降级/拒绝新任务，不丢失已接收任务。
8. **Redis 容量与隔离**：制定内存、TTL、序列化体积与连接上限；建议缓存实例与限流/锁实例分开，前者可淘汰可重建值，后者不能随缓存压力任意丢锁。仅更换 key 前缀或 DB 编号不能提供实例级淘汰隔离。容量不足和故障必须纳入限流/锁行为测试。[Redis 内存与淘汰文档](https://redis.io/docs/latest/develop/reference/eviction/)

API 的 SSE 是客户端传输接口，Kafka 是后端消息总线；可以继续用 SSE 展示 Agent 进度。进程内连接池、HTTP 客户端、不可变配置和一次请求的工作变量属于运行资源，不存成 Redis 缓存。测试替身与受控夹具可以使用内存，但必须在独立测试配置中明确声明，正式配置检查要拒绝泄漏。

## 分批实施与验收标准

每批在本机隔离服务中验收后单独提交并 push，GitHub CI 保持关闭。状态按本轮实际研究部署与证据更新；完整扩展标准中的容量、磁盘压力、高可用和持续 Paper 不由短时故障测试替代。

| 批次 | 实施内容 | 必需验收标准 | 状态 |
| --- | --- | --- | --- |
| K0 架构审计 | 核对当前源码、实际 profile、PG/CH 元数据与 Redis 参数，确定责任边界 | 代码与实际部署分开记录，区分已建表与真实落地，不暴露密钥，不写原业务数据 | 已完成，只读收据在本机忽略目录 |
| K1 合同和正式配置 | 统一四组件配置、消息契约/大小/版本/分区键、缓存键、存储归属清单；解耦交易模式和存储；建立隔离全栈入口 | 正式模式拒绝任一组件的错误替代；缺依赖不能伪装 READY；测试配置独立；所有异步入口有 topic、幂等键、重试/DLQ 和消费归属定义 | 已实施并部署 |
| K2 Redis 全缓存 | 统一缓存与短期协调，迁移各进程字典和独立 Paper 配置；补容量/TTL/淘汰隔离 | 两个 API 实例读取一致；TTL/旧版本失效正确；冷启动和淘汰后能重建；Redis 故障不丢 PG/CH 业务事实；正式入口不存在独立内存业务缓存 | 当前研究已部署；旧独立 Paper 暂停保留，未接管 |
| K3 Kafka 采集 | 请求入 Kafka，独立采集/规范化与持久化；替换进程队列和直写兼容路径 | API 受理后被杀不丢任务；交互优先和来源并发预算保留；重复/乱序/断网/确认丢失通过；明确缓存已可读与时序事实已落盘的区别 | 已实施并部署，历史采集积压排空 |
| K4 Kafka Agent | 独立 Agent consumer、PG 状态/租约、检查点、取消、费用未知处理 | 模型前/模型中/两阶段之间/API 停机和 worker 停机均可解释恢复；不重复信号、不自动重复付费；SSE 断线重连仍正确；使用确定性服务验收 | 已实施并部署；本轮付费调用 0 |
| K5 Kafka 计算与恢复 | 因子/回测/恢复使用 Kafka 驱动，保留原 PG 所有权与计算隔离 | 停用旧 PG 领取轮询后仍能完成全生命周期；长任务消费活性、offset 提交、重复投递、再均衡、租约过期、取消、预算和人工恢复通过；一条任务只有有效执行所有者 | 统一模式已实施并验收；研究部署不启用 Paper 执行 |
| K6 ClickHouse 时序 | 补事件、批量投影、版本化查询和逐笔表；拆分 PG 在线长序列；保存冻结制品 | 行情/因子/曲线/分析明细均有受控非零样本；同事件重投结果不变；修订、乱序、时区/PIT、租户/来源隔离正确；PG 与 CH/冻结制品行数、时间边界、精度、hash 对照通过 | 已实施、历史回填并校验；旧兼容证据保留 |
| K7 固定发布切换 | 新一致性备份与隔离恢复，分批回填、影子对照，同版 API/worker，关闭旧分发和直写路径 | 每批回填有 manifest/进度/校验收据，重跑不重复；旧记录与账本保留；逐域切换，无双执行；四组件及新增 worker READY；实际重启和回退验证通过；旧前端 API/十路由继续兼容 | 研究环境已部署并实际演练回退 |
| K8 全链路长跑 | 在隔离环境运行故障、容量、积压和持续 Paper 验收 | 覆盖各组件断连/磁盘与容量预算/毒消息/重试耗尽/恢复；记录本机 p95/p99、lag 和投影水位；业务效果无重复、缓存内存有界；持续 Paper 多实际日期与自身缺数恢复有真实证据 | 本轮断连/重复/重启/积压/一致性通过；容量、磁盘、高可用及多日 Paper 待独立验收 |

K7 不直接修改独立旧 Paper 的消费组或 offset，不让新 worker 接管未核账订单。先在独立合成环境验证，再保留原版本、原 profile 和回退证据切换。旧 PG 的序列副本只在回填、固定输入重现及回退兼容验收后进入后续清理计划，本轮审计没有删除它们。

## 源码证据

- [市场服务装配](../../backend/apps/market_gateway/bootstrap.py)：已有 Redis/CH/PG，也允许 memory、disabled 和直写路径。
- [采集队列](../../backend/platforms/data_hub/application/market_data_collector.py)：进程内 PriorityQueue 与采集任务。
- [Agent 任务](../../backend/platforms/agent_trading_hub/application/run_analysis.py)：API 进程内 create_task。
- [因子 worker](../../backend/apps/factor_mining_service/worker.py)、[回测 worker](../../backend/apps/backtest_service/worker.py)、[恢复 worker](../../backend/platforms/trading_hub/application/consumer_replay_worker.py)：PG 任务领取。
- [Outbox 发布器](../../backend/apps/outbox_publisher/main.py)：已有 Kafka producer 的幂等发布与租约。
- [时序 DDL](../../infra/clickhouse/init/001_market_and_research.sql)、[K 线事实存储](../../backend/platforms/data_hub/adapters/clickhouse/market_fact_store.py)：表设计覆盖面大于目前生产投影范围。
- [Agent 快照](../../backend/platforms/agent_trading_hub/application/resolve_analysis_input.py)、[标的搜索](../../backend/platforms/data_hub/adapters/providers/eastmoney_public/instrument_search.py)、[运行状态](../../backend/apps/operations_service/bootstrap.py)、[策略计算上下文](../../backend/platforms/strategy_hub/domain/evaluator.py)：本地缓存清单。
- [Paper 撮合](../../backend/platforms/trading_hub/application/paper_matching_service.py)、[Agent 快照兼容存储](../../backend/platforms/agent_trading_hub/adapters/repositories/pg_run_repository.py)：PG 时序副本与事务证据拆分时必须保护的语义。

本机元数据收据位于忽略目录 `backend/var/deployments/stack-audit-20261112/`，没有提交连接凭据或具体业务记录。独立 Paper 的原剩余条件见[持续试运行](../development/paper-continuous-acceptance.md)，当前界面回退状态见[恢复旧版](../development/frontend-rollback-20261112.md)。
