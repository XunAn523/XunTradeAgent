# 统一后端技术栈逐步实施验收

实施依据：[架构审计与迁移标准](../architecture/backend-stack-convergence-20261112.md)。依次完成配置、Redis 缓存、Kafka 分发、ClickHouse 投影及历史迁移、故障验收与固定部署。每批验收后单独 push；GitHub CI 保持关闭，保留原前端和业务记录，使用确定性模型与受控合成数据验收。

## 第一步 统一职责与正式配置

新增显式 `XUNTRADE_STACK_PROFILE=unified`，统一验证 PG、ClickHouse、Redis、Kafka 和持久化后端；缺失或使用 memory/disabled 替代时拒绝。`EXECUTION_MODE=disabled|paper` 与 PG 存储分离，选择 PG 不自动开启 Paper；不提供 LIVE 模式。原 legacy 配置用于既有独立测试及迁移前运行，最终切换使用 unified。

八类任务的 topic、消费组件、分区身份、消息大小上限、重试和死信名称集中登记。新增无连接无密钥的 `python -m scripts.check_stack` 和正式环境示例；worker 配置指纹包含新配置，避免变更配置后静默复用旧进程。API 服务装配改为逐个登记释放，初始化失败也会清理已创建资源。

专项测试 11 passed：拒绝缺失组件、PG 与执行模式解耦、任务契约覆盖与 topic 唯一性、启动失败清理。基础回归 513 passed，268 个浏览器/集成节点按该次范围排除，未作为通过。本批尚未启用新任务链路，也未部署 unified。

新隔离环境使用本轮随机标签和 Docker 资源 ID 登记，PG 55437、缓存 Redis 56387、协调 Redis 56388、Kafka 19196、ClickHouse 18127；不复用研究或合成 Paper 数据。后续实际服务、故障和迁移验收另行补记。
