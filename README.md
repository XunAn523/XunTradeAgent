# XunTradeAgent

面向交易研究、因子挖掘与模拟交易的可扩展智能体平台。

`backend/` 与 `frontend/` 是并列的两个工作区。当前代码包含多来源行情、自选、两阶段 Agent 分析、基础因子搜索、策略编写、回测及 Paper 订单与撮合实现，并按配置使用 PostgreSQL、Redis、ClickHouse、Kafka 和产物存储。各模块的实现范围与端到端验证状态见开发文档。

MVP 仅支持 `research` 与 `paper` 模式，不包含实盘下单。

## 双工作流的目标与验收

优先阅读[双工作流终态与验收标准](docs/architecture/dual-workflows-target.md)。文档从数据中台开始，按步骤列出量化策略 A、PA 分析 B 的交付物、归因回流和联合检查方法。以下按日期留存的项目记录对应各自部署，当前运行进度以本机证据为准。

打开[本机总览](http://127.0.0.1:5177/workspace)可分别查看两条流程的阶段和下一步。参阅[双流程受控验收记录](docs/operations/dual-controlled-acceptance.md)了解合成数据测试、状态判定和真实模型等待项。

[运行与验收中心](docs/operations/p0-acceptance-center.md)单列两条隔离 Paper 记录，可通过本机只读预览核对自然收盘、进程状态和费用上限。关联改动包括[交易日历](docs/operations/p0-calendar.md)、[公开行情治理及迁移 0081](docs/operations/p0-public-collection.md)和[PA 到期顺序](docs/operations/p0-pa-close-ordering.md)。

Agent 问答由配置的模型生成。[研究手册与混合检索](docs/architecture/agent-rag.md)提供通用依据。普通会话保留最近 8 轮及早期问题摘要，右上角“记忆”可管理自愿启用的偏好和笔记。“运行复盘”单独核查指定运行。首次部署迁移至 0081 并发布手册索引。可选本地 BGE、pgvector 和精排的配置、严格验收及回退步骤见[运维说明](docs/operations/chat-rag-memory.md)。

## 历史实施记录

已接通并验证策略保存、独立环境、数据用途/快照、自定义 DSL、F1 模板挖掘、独立评价、指定修订发布和版本回测。受控 CN 普通主板日频 Paper 已通过真实五 worker、Kafka/Flink/ClickHouse/PG 无故障及十七种完整故障场景，包含共享记账、固定策略绑定、差额委托和恢复；逐项结果见[联合验收](docs/development/optimization/acceptance/joint-acceptance.md)。公共行情来源允许观察和冻结后的研究计算，Paper 与订单使用单独授权来源，见[数据用途和预检](docs/development/data-use-and-preflight.md)。

2026-11-09 按用户要求停用 GitHub CI，后续采用[本地验收后逐步 push](docs/development/local-acceptance-policy.md)。2026-11-14 的[五步可靠性与研究迭代](docs/development/reliability-research-plan-20261114.md)已交付采集治理、运行观测、主机保障、独立合成 Paper 部署及研究预登记；实际跨日、未来留出和数据前提继续据实等待。

2026-11-15 的[整体反馈工作流方案](docs/architecture/research-trading-feedback-workflow-20261115.md)增加研究回测与运行收盘两条归因闭环，可分别返回单因子挖掘、多因子合成或策略规则调整；包含后续 W01–W09 实施与验收标准，当前为待实施方案。

2026-11-20 已按[量化研究与 PA 双工作流架构](docs/architecture/dual-decision-workflows-20261116.md)接通两条 Paper 工程链路：A 为量化研究与固定策略运行，B 为 PA 分析后的自动政策或人工确认；共用风控、执行与对账，使用不同专属账户。B 已完成真实模型两阶段与 NO_TRADE 对账，人工/自动正向执行另有受控合成验收，实盘未启用。见 [B 完整验收](docs/operations/workflow-b-acceptance-20261120.md)与[操作说明](docs/operations/workflow-b-console.md)。

[第一工作流重构](docs/architecture/workflow-a-implementation-plan-20261116.md)已完成数据交付、LLM 因子、角色评价、合成、策略回测、资格与专属 Paper 部署的工程验收，反馈后继仍受独立留出与实际日期门槛约束。见 [A 部署验收](docs/operations/workflow-a-acceptance-20261120.md)；多个实际交易日和真实收益资格仍须独立取得，不能用历史种子代替。

[数据中台 D0 流程](docs/architecture/data-hub-workflow-20261118.md)现已供两条链路消费：需求→Kafka 采集→现有 HTTP 爬虫/受控来源→标准化与持久落库→质量/用途→冻结交付，再进入 A/B。当前部署使用明确标识的自有合成行情，数据故障回 D0 修复；公共来源的观察/研究许可不会自动扩大为执行许可。

安装、研究/Paper 模式、必要 worker 与就绪检查见[运行手册](docs/development/runtime.md)，本机研究当前 45 项迁移、七类 worker READY。统一栈由 Kafka 分发业务、PG 保存事务和复杂状态、ClickHouse 保存时序事实、Redis 承担缓存及独立协调；原前端源码保留。研究入口 <http://127.0.0.1:5173/research>；新增[独立合成 Paper](docs/development/paper-unified-trial-20261114.md)入口 <http://127.0.0.1:5175/paper>，九类 worker READY、模拟横幅明确，旧 Paper 数据保留。

全部十路由按需加载，页面请求具备取消、失效保护和串行轮询；性能与最终回归证据见 [S08](docs/development/optimization/acceptance/08-module-and-frontend-refactoring.md)。默认研究/自动 Paper 开关仍关闭，实际部署使用明确 profile；[合格 Alpha 子集](docs/development/qualified-alphamaster.md)与 [F3 固定组合](docs/development/f3-factor-combination.md)已有受控资格和复算验证，[前瞻设计](docs/development/prospective-research-20261114.md)保护下一轮独立留出。[F2](docs/development/f2-panel-contract.md)目前只认面板合同与合成验证，真实 PIT 尚无。LIVE 未启用。

主要目录：

- `backend/`：后端总目录，包含 API、中台、计算作业、契约、迁移、测试和脚本。
- `backend/platforms/`：数据、因子、策略、Agent、交易中台及共享契约。
- `backend/apps/api/`：FastAPI API 与 SSE 服务。
- `backend/apps/market_gateway/`：数据中台运行装配；业务代码位于 `backend/platforms/data_hub/`。
- `frontend/`：独立 React/TypeScript 前端工作区。
- `backend/jobs/`：Flink 实时作业与 Spark 验证作业。
- `backend/proto/`：Kafka 事件协议。
- `infra/`：本地与生产基础设施配置。
- `backend/tests/`：契约、集成、端到端和性能测试。

## 因子挖掘

`/factors` 提供完整配置预检、五类有限模板搜索、训练/选择验证/最终留出、去重、因子库、明确修订发布、原公式重算和策略引用。任务由独立 worker 领取，具备持久化预算、取消、租约、硬退出恢复和 SHA 产物证明；指定修订可由 DSL 与版本回测复用。入口与操作见 [F1 合同](docs/development/factor-mining-contract.md)，逐项证据见 [F1 矩阵](docs/development/optimization/acceptance/05-f1-matrix.md)。

默认研究开关关闭；启用 PostgreSQL、完整迁移、合格快照和独立 worker 后使用。旧三个固定公式只保留 LEGACY 计算/历史，不能经旧接口正式发布。AlphaMaster 仅开放已合格子集，原完整上游不自动开放；F3 要求更早的固定正式组件，F2 真实 PIT 继续等待。研究发布不会自动创建 Paper 订单。

- [功能设计](docs/architecture/factor-mining.md)：范围、数据、搜索、评价、存储、接口和工作台。
- [实施方案](docs/development/optimization/05-factor-runtime-consistency.md)：FM01 至 FM10 十项任务及依赖。
- [验收清单](docs/development/factor-mining-acceptance.md)：固定样例、数据泄漏、发布、取消和恢复验证。

详细的本机设计文档位于 `不上传git文档/`，该目录不会提交到 Git。

当前优化以 [完整优化实施与验收文档](docs/development/optimization/complete-optimization-plan.md)为统一入口，包含每一步及子任务的实施内容、依赖、通过条件、故障场景和完成记录；[分阶段优化路线图](docs/development/optimization/README.md)提供阶段导航。
