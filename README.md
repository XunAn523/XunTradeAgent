# XunTradeAgent

面向交易研究与模拟交易的可扩展智能体平台。

当前仓库已建立 MVP 骨架，按数据中台、交易中台、因子挖掘中台、Agent 自动交易中台和独立前端工作区划分。实时事件通过 Kafka 传输、Flink 计算；市场时序数据存入 ClickHouse；Agent 与交易审计历史存入 PostgreSQL；Spark 负责离线验证。

MVP 仅支持 `research` 与 `paper` 模式，不包含实盘下单。

主要目录：

- `platforms/`：四个后端中台与共享契约。
- `apps/api/`：FastAPI API 与 SSE 服务。
- `frontend/`：独立 React/TypeScript 前端工作区。
- `jobs/`：Flink 实时作业与 Spark 验证作业。
- `proto/`：Kafka 事件协议。
- `infra/`：本地与生产基础设施配置。
- `tests/`：契约、集成、端到端和性能测试。

详细的本地设计文档位于 `不上传git文档/`，该目录不会提交到 Git。
