# XunTradeAgent

面向交易研究与模拟交易的可扩展智能体平台。

当前仓库已建立 MVP 骨架：`backend/` 与 `frontend/` 是并列的两个总工作区。第一个可运行后端切片是数据中台的 A 股按需行情：东方财富 Provider 经规范转换后只写入 Redis TTL 缓存，由 API 提供给市场行情页；K 线不会写入 PostgreSQL、ClickHouse、Kafka 或对象存储。Kafka、Flink、ClickHouse、MinIO 与 Spark 保留为获得数据授权后的持久化行情扩展。

MVP 仅支持 `research` 与 `paper` 模式，不包含实盘下单。

主要目录：

- `backend/`：后端总目录，包含 API、四个中台、计算作业、契约、迁移、测试和脚本。
- `backend/platforms/`：四个后端中台与共享契约。
- `backend/apps/api/`：FastAPI API 与 SSE 服务。
- `backend/apps/market_gateway/`：数据中台运行装配；业务代码位于 `backend/platforms/data_hub/`。
- `frontend/`：独立 React/TypeScript 前端工作区。
- `backend/jobs/`：Flink 实时作业与 Spark 验证作业。
- `backend/proto/`：Kafka 事件协议。
- `infra/`：本地与生产基础设施配置。
- `backend/tests/`：契约、集成、端到端和性能测试。

详细的本机设计文档位于 `不上传git文档/`，该目录不会提交到 Git。
