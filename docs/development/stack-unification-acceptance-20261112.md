# 统一后端技术栈逐步实施验收

实施依据：[架构审计与迁移标准](../architecture/backend-stack-convergence-20261112.md)。依次完成配置、Redis 缓存、Kafka 分发、ClickHouse 投影及历史迁移、故障验收与固定部署。每批验收后单独 push；GitHub CI 保持关闭，保留原前端和业务记录，使用确定性模型与受控合成数据验收。

## 第一步 统一职责与正式配置

新增显式 `XUNTRADE_STACK_PROFILE=unified`，统一验证 PG、ClickHouse、Redis、Kafka 和持久化后端；缺失或使用 memory/disabled 替代时拒绝。`EXECUTION_MODE=disabled|paper` 与 PG 存储分离，选择 PG 不自动开启 Paper；不提供 LIVE 模式。原 legacy 配置用于既有独立测试及迁移前运行，最终切换使用 unified。

八类任务的 topic、消费组件、分区身份、消息大小上限、重试和死信名称集中登记。新增无连接无密钥的 `python -m scripts.check_stack` 和正式环境示例；worker 配置指纹包含新配置，避免变更配置后静默复用旧进程。API 服务装配改为逐个登记释放，初始化失败也会清理已创建资源。

专项测试 11 passed：拒绝缺失组件、PG 与执行模式解耦、任务契约覆盖与 topic 唯一性、启动失败清理。基础回归 513 passed，268 个浏览器/集成节点按该次范围排除，未作为通过。本批尚未启用新任务链路，也未部署 unified。

新隔离环境使用本轮随机标签和 Docker 资源 ID 登记，PG 55437、缓存 Redis 56387、协调 Redis 56388、Kafka 19196、ClickHouse 18127；不复用研究或合成 Paper 数据。后续实际服务、故障和迁移验收另行补记。

## 第二步 Redis 缓存

新增有范围键、TTL、体积与连接限制的 JSON Redis 缓存；不可用时返回明确错误，禁止伪装成本地命中。统一模式的 Agent 快照、自选报价、目录搜索和运行状态缓存改用 Redis；公共标的映射直接登记 PG，不再依赖进程字典。Agent 从缓存恢复后仍校验输入身份和 K 线 hash。

策略入口支持按完整输入和 evaluator 版本缓存指标向量，按向量取回而非逐根 K 线网络请求；纯计算隔离阶段保持无网络，单次任务的局部运算数组不作为跨请求缓存。缓存 Redis 与限流/锁 Redis 分开，新增独立 Compose：缓存 256 MB / allkeys-lfu，协调 64 MB / noeviction；没有修改原 6379 的参数或数据。

原基础回归 513 passed；首轮 Redis 4 项通过，补充真实 PG 运行状态场景后 5 项通过，覆盖双实例共享、TTL、租户/修订隔离、Redis 断连、快照篡改拒绝、搜索与报价共享及指标输入隔离。Compose 展开通过；当次 272 个范围外节点未计为通过。隔离测试必须验证本轮容器 ID/随机标签/端口，未使用原库或外部模型。

本批提交前尚未部署 unified；最终切换时使用独立 Redis 实例和统一正式配置。
