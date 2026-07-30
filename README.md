# XunTradeAgent

面向交易研究与模拟交易的可扩展智能体平台。

当前仓库已建立 MVP 骨架：`backend/` 与 `frontend/` 是并列的两个总工作区。后端按数据中台、交易中台、因子挖掘中台、Agent 自动交易中台划分；实时事件通过 Kafka 传输、Flink 计算；市场时序数据存入 ClickHouse；Agent 与交易审计历史存入 PostgreSQL；Spark 负责离线验证。

MVP 仅支持 `research` 与 `paper` 模式，不包含实盘下单。

主要目录：

- `backend/`：后端总目录，包含 API、四个中台、计算作业、契约、迁移、测试和脚本。
- `backend/platforms/`：四个后端中台与共享契约。
- `backend/apps/api/`：FastAPI API 与 SSE 服务。
- `frontend/`：独立 React/TypeScript 前端工作区。
- `backend/jobs/`：Flink 实时作业与 Spark 验证作业。
- `backend/proto/`：Kafka 事件协议。
- `infra/`：本地与生产基础设施配置。
- `backend/tests/`：契约、集成、端到端和性能测试。

三份 MVP 基线设计文档位于 `不上传git文档/设计文档/`，现已纳入版本管理；参考项目简介和其余本机研究资料仍保持忽略，不会提交到 Git。
