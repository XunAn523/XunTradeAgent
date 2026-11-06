# 运行状态、就绪与人工恢复

## 接口与模式

迁移 `0037` 后，`GET /healthz` 只证明 API 进程能响应，继续返回 200。`GET /readyz` 根据当前配置检查必要依赖及独立 worker，满足条件返回 200，否则返回 503。`GET /v1/runtime/status` 始终以 200 返回同一份状态，便于界面展示阻塞位置；读取失败仍遵守 HTTP 错误协议。

当前应用还读取 `0038/0039` 的固定绑定、命令、信号和 worker 能力字段，就绪检查要求当前表存在；升级应执行全部迁移，不能只建心跳表便报告就绪。

| 配置 | 必要依赖 / worker |
| --- | --- |
| 默认内存演示，无 DATABASE_URL | 外部依赖不需要，不发起探测 |
| 配置 DATABASE_URL 或任一 PostgreSQL 状态后端 | PostgreSQL、当前迁移、产物目录或 S3 bucket |
| MARKET_CACHE_BACKEND=redis | Redis PING |
| MARKET_FACT_STORE=clickhouse | ClickHouse SELECT 1 |
| MARKET_INGESTION_BACKEND=postgres | PostgreSQL、Kafka、ClickHouse、事件发布 worker |
| TRADING_STATE_BACKEND=postgres | 上述持久化依赖、事件发布和当前消费者组的 Paper 撮合 worker |
| MVP_RESEARCH_BACKEND=postgres | 版本回测 worker |
| 上项加 FACTOR_MINING_ENABLED=1 | 因子挖掘 worker |
| EVENT_PUBLISHING_ENABLED=1 | Kafka、PostgreSQL、事件发布 worker，可显式声明其他生产者 |
| CONSUMER_REPLAY_ENABLED=1 且 Paper 模式，或已有 QUEUED/RUNNING 恢复请求 | 当前消费者组的独立恢复 worker |
| PAPER_STRATEGY_ROUTING_ENABLED=1 | PostgreSQL 策略/研究/交易后端、Kafka、ClickHouse、发布与撮合 worker；后端配置不全不报告就绪 |

存在数据库 URL 时，快照服务会使用持久化，因此不能仅凭其他后端为 memory 而忽略数据库依赖。模式名为 LOCAL_DEMO、PERSISTENT、RESEARCH 或 PAPER。PAPER 仍只指模拟账户。

探测并发执行，每项最多 2.5 秒；数据库统计另有 2.5 秒预算。相同进程内状态读取串行合并，缓存两秒。异常只公开类名，不公开连接地址、凭据或原始异常消息。连接超时和查询超时也在适配器内约束。产物探测检查目录读写权限或 S3 bucket 可访问性，不创建研究产物，不替代最终上传校验。

## 独立 worker

五个入口各自写 `core.worker_heartbeats`，默认五秒一次；数据库记录时点，二十秒无新心跳即 STALE。状态包括 STARTING、READY、DEGRADED、STOPPED；未启动为 MISSING，数据库不可用时为 UNKNOWN。有至少一个新鲜 READY 实例才确认该组件可用。心跳证明进程仍运行，依赖探测和业务队列另行判断，不将其当作业务租约续期。

`0039` 增加只含布尔声明的路由能力。所有新鲜 READY 的 Paper/恢复实例均须与 API 路由开关相同；任一不一致报告 CONFIGURATION_MISMATCH，必要组件不就绪。旧未声明实例按未启用路由处理，不能以一个新实例遮盖仍在消费的旧配置进程。

```powershell
python -m apps.outbox_publisher.main
python -m apps.trading_service.paper_matching_worker
python -m apps.backtest_service.worker
python -m apps.factor_mining_service.worker
python -m apps.trading_service.replay_market_worker
```

按配置分别启动需要的进程；研究 worker 要求 PostgreSQL，挖掘还要求显式开关。恢复 worker 不由 API 隐式启动。各入口先解析同一份明确允许的本地配置，并使用相同 DATABASE_URL、PAPER_MATCHING_GROUP_ID 与行情依赖。一次性验收支持后三个入口的 `--once`；空队列退出后状态为 STOPPED，不误报为持续运行。

## 页面与恢复接口

前端 `/runtime` 展示依赖、worker、最老待发布年龄、死信、过期租约、等待行情及最近处理时点。数据库不可用时队列显示未知，不能把无法查询显示成零。队列已知为空时才显示零。

- `GET /v1/runtime/consumer-deliveries?limit=20&offset=0`：当前消费者作用域的原始隔离记录及最近恢复状态，不返回原始字节。
- `POST /v1/runtime/consumer-deliveries/{delivery_id}/replays`：请求体 `{"reason":"已核对的修复说明"}`，必须携带稳定 `Idempotency-Key`；202 只表示请求已入库。
- `GET /v1/runtime/consumer-replays/{replay_id}`：读取该作用域的请求、尝试次数与终态，不返回租约 token。

同键同参数返回原收据，同键异参为 409。客户端中断、超时后重试沿用原键；成功后可刷新页面并通过 URL 中的 replay ID 继续观察。列表每页二十条，隐藏页面暂停请求；终态停止结果轮询，切换或离开页面取消旧请求。恢复由原[消费恢复合同](market-consumption.md)执行：不回退 Kafka offset，不更换业务身份，不放宽当前用途检查；损坏、截断、未验证和身份冲突证据不能强行重放。恢复成功也保留原隔离记录。

## 指标与剩余联合验收

`/metrics` 保留原业务指标，并增加 `xuntrade_runtime_dependency_up`、`xuntrade_runtime_worker_ready`、各类队列 count 和两项等待年龄。标签只含固定依赖、组件和状态。数据库未知时省略队列指标，不产生假的零。就绪失败可用于部署状态检查，队列死信与等待应配置独立告警，不能只看 HTTP 200。

此批通过的是 API/独立进程健康与隔离恢复入口；Kafka 实际 offset 滞后、自动策略评估失败和撮合延迟仍需在自动路由及完整 Kafka/Flink/ClickHouse/Paper 故障矩阵中联合补齐。Flink 的存活和 checkpoint 不由这五类心跳代表。回退可保留新增表和索引并关闭恢复入口；`0036` 的消费写入兼容边界继续生效，不与旧消费程序混跑。
