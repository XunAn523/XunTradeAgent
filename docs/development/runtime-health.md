# 运行状态、就绪与人工恢复

## 接口与模式

迁移 `0037` 后，`GET /healthz` 只证明 API 进程能响应，继续返回 200。`GET /readyz` 根据当前配置检查必要依赖及独立 worker，满足条件返回 200，否则返回 503。`GET /v1/runtime/status` 始终以 200 返回同一份状态，便于界面展示阻塞位置；读取失败仍遵守 HTTP 错误协议。

当前应用还读取 `0038/0039/0040` 的固定绑定、命令、信号、worker 能力及成交观测，就绪检查要求当前表存在；升级应执行全部迁移，不能只建心跳表便报告就绪。

| 配置 | 必要依赖 / worker |
| --- | --- |
| 默认内存演示，无 DATABASE_URL | 外部依赖不需要，不发起探测 |
| 配置 DATABASE_URL 或任一 PostgreSQL 状态后端 | PostgreSQL、当前迁移、产物目录或 S3 bucket |
| MARKET_CACHE_BACKEND=redis | Redis PING |
| MARKET_FACT_STORE=clickhouse | ClickHouse SELECT 1 |
| MARKET_INGESTION_BACKEND=postgres | PostgreSQL、Kafka、ClickHouse、Flink 作业及检查点、事件发布 worker |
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

可通过[模式启动器](worker-startup.md)统一启动必要组件，Windows 的 `start_local_workers.ps1 -Check` 显示同一份无凭据计划。研究模式包含版本回测；Paper 模式另保留独立恢复，以便已批准的队列在重启后继续运行。启动器的 STARTED 不替代此处实际依赖和心跳就绪。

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

`streams` 读取真实 Kafka 分区 beginning/end offset 与该组已提交位置，不创建消费者、不加入组、不提交或回退 offset。每个主题最多 64 分区，metadata 请求明确禁止自动创建主题。全部分区位置有效时为 KNOWN；无提交为 UNINITIALIZED，越过保留区间为 OUT_OF_RANGE，后两者 lag 为 null。连接或 ACL 错误使探测不可用；不能显示假的零。Paper 使用 `PAPER_MATCHING_GROUP_ID`；采集模式同时观察 `FLINK_NORMALIZER_GROUP_ID`（默认 `xuntrade-flink-normalize-bars-v2`）。后者须与 Flink 实际 `--group-id` 相同，该环境变量不会代替 Java 启动参数。

策略观测统计最近 24 小时的信号、受阻、不可用、失败及新增委托数量；订单 ID 仍只出现在记录中。消费延迟为最近 1000 份业务效果的 PG 提交观测时间减行情闭合时间；成交延迟为最近 1000 份 `0040` 观测的数据库记录时间减闭合时间。均返回 p95 秒数，缺测为 null。这些是行情闭合至处理的总延迟，历史回放会包含历史时间差，不能解释为网络耗时或撮合 CPU 性能。旧成交不补造时间，新增观测与成交同事务。指标增加固定 component 的 Kafka lag/lag_known 和上述 p95，缺测时省略数值。

健康、恢复、实际积压、信号与成交观测已通过组件测试；完整 Kafka/Flink/ClickHouse/Paper 十七种场景及冻结业务比较已通过 [S07 联合矩阵](optimization/acceptance/07-paper-loop-and-recovery.md)。Flink 的存活和 checkpoint 不由这五类心跳代表。回退可保留新增表和索引并暂停自动绑定；`0036` 的消费写入兼容边界继续生效，不与旧消费程序混跑。

## Flink 作业与检查点

采集模式额外读取 `FLINK_REST_URL`（默认 `http://localhost:8082`，对应开发 compose 端口）。只读 `/jobs/overview` 及目标作业的 `/checkpoints`，不提交、取消或重启作业。URL 不接受嵌入凭据、query 或 fragment；本地配置文件只读取明确允许的这个键。演示/纯研究模式不探测 Flink。

必须恰有一个非终态的 `xuntradeagent-market-bar-normalizer-v1`，且为 RUNNING；同名作业重复运行、RESTARTING、缺失或已失败均未就绪。历史已停止/失败的作业不冒充当前实例。当前作业至少有一次 COMPLETED 检查点，完成时间距今不超过 120 秒，未来偏移不超过 5 秒；无检查点和陈旧检查点分别报告明确的异常类。首次启动等待第一份成功检查点后才可能 ready。

完成时点读取原生 `latest.completed.latest_ack_timestamp`（epoch 毫秒），不能使用触发时点或不存在的 `end_timestamp`。定义见 [Flink 1.20 REST 检查点协议](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/#jobs-jobid-checkpoints)；回归固定保留隔离 CI 的脱敏真实响应投影，历史一次 checkpoint 失败不抹去随后已完成的检查点。

每个 REST 请求限制一秒和 1 MiB，逐段读取按绝对期限约束，持续慢速返回字节也不能无限续期；全部探测仍有原 2.5 秒总预算。公开 job 摘要只含作业身份、运行状态、成功次数及最后完成时点/年龄，不含 savepoint/checkpoint 文件路径。状态页展示已确认的检查点，失败后不保留旧摘要冒充当前状态。指标增加 `xuntrade_runtime_flink_checkpoint_age_seconds` 和 `xuntrade_runtime_flink_checkpoints_completed`，不可用时省略数值；原 dependency_up 的 flink 项为零。

Kafka 探测同时要求 `market.raw.rejected.v1` 存在且分区 leader 可读；缺失时只报告不可用，metadata 明确禁止自动创建，也不会用新消费者组产生偏移。详细输入隔离与部署顺序见[原始输入合同](normalizer-input.md)。此处没有把隔离主题的保留条数称为未处理积压，也没有把健康失败当作自动撤销既有订单的指令。
