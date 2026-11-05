# XunTradeAgent

面向交易研究、因子挖掘与模拟交易的可扩展智能体平台。

`backend/` 与 `frontend/` 是并列的两个工作区。当前代码包含多来源行情、自选、两阶段 Agent 分析、基础因子搜索、策略编写、回测及 Paper 订单与撮合实现，并按配置使用 PostgreSQL、Redis、ClickHouse、Kafka 和产物存储。各模块的实现范围与端到端验证状态见开发文档。

MVP 仅支持 `research` 与 `paper` 模式，不包含实盘下单。

已验收策略保存、独立环境和 CI；数据用途及快照边界正在分批验收。因子独立评价、自定义策略执行和完整 Paper 恢复仍按优化文档推进。公共行情来源允许观察和冻结后的研究计算，Paper 与订单使用单独授权来源，见[数据用途和预检](docs/development/data-use-and-preflight.md)。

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

现有 `/factors` 页面已接入三个固定公式的基线搜索，以及可选 AlphaMaster 强化学习工作进程。完整功能在此基础上增加数据预检、模板参数搜索、独立验证、候选去重、因子库、指定版本发布和策略复用。现有计算成功与候选状态不代表已经完成新标准的独立评价。

- [功能设计](docs/architecture/factor-mining.md)：范围、数据、搜索、评价、存储、接口和工作台。
- [实施方案](docs/development/optimization/05-factor-runtime-consistency.md)：FM01 至 FM10 十项任务及依赖。
- [验收清单](docs/development/factor-mining-acceptance.md)：固定样例、数据泄漏、发布、取消和恢复验证。

详细的本机设计文档位于 `不上传git文档/`，该目录不会提交到 Git。

当前优化以 [完整优化实施与验收文档](docs/development/optimization/complete-optimization-plan.md)为统一入口，包含每一步及子任务的实施内容、依赖、通过条件、故障场景和完成记录；[分阶段优化路线图](docs/development/optimization/README.md)提供阶段导航。
