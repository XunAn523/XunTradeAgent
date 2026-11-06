# Outbox 归属租约与恢复合同

对应 S07.1，完整 Paper 故障矩阵仍由[第七步](optimization/07-paper-loop-and-recovery.md)联合验收。发布语义为至少一次；Broker 已确认但数据库尚未记账时允许重发同一个事件，业务效果由下游稳定身份去重。

## 领取、续租与提交

`0029` 扩展 `core.outbox_events` 的租约 token、owner、累计 lease_count 和失败类型，并新增 `core.outbox_delivery_attempts`。每次领取使用新 token；所有成功、失败和续租更新同时匹配事件、租户、LEASED 状态、token 和未过期期限。失效返回 false/空集合，不能改写新归属。token 不进入发送载荷。

数据库时钟决定期限，避免发布者机器时钟偏差。领取事务先回收有期限已过期或旧无期限的 LEASED，再领取到期的 PENDING/FAILED；使用行锁与 SKIP LOCKED 防止并发重复领取。普通失败和过期崩溃都计入重试预算。累计 lease_count 不因人工重放清零，旧尝试保留。

发布者续租整个未处理批次，并在每次发送前再次确认归属。发送等待有上限；确认后只有数据库接受当前 token，才计入成功发布数量。晚到确认或失败不能覆盖新租约。API/业务代码仍在原事务内 append 事件，不在事务内调用 Kafka。

## 重试与死信

默认最多 10 次失败，包含发送异常/超时和已过期租约。发送异常按 5 秒起步指数退避，最高 300 秒；租约超时可立即重新领取。达到限制时事件进入 DEAD，死信与状态在同一事务保存，失败只保存类型，不复制异常中的秘密配置。

人工重放沿用原事件 ID、dedup_key 和载荷，只重置当前重试预算；保留累计尝试、死信与审计。脚本默认限定本地租户，可显式选定其他租户。操作前应检查失败原因及下游幂等状态：

```powershell
python -m scripts.replay_outbox_dead_letters --event-id <event_uuid> --limit 1 --reason "依赖已恢复"
```

重放仅选择该租户当前 DEAD 且尚未重放的事件，重复调用不重复操作。`core.audit_events` 保存原因、原事件关联和重放前计数。

## 运行与升级

先执行当前全部迁移，再使用项目解释器和锁定的 `events` 依赖运行 `python -m apps.outbox_publisher.main`；`--once` 只处理一批。升级时停止旧发布者后启动新版本，避免不带 token 或不支持流顺序的旧二进制与新版本混用。原事件、死信及已发布状态保留，迁移不自动重发。

| 配置 | 默认值与范围 |
| --- | --- |
| OUTBOX_BATCH_SIZE | 100，1–1000 |
| OUTBOX_POLL_SECONDS | 1，0.01–60 秒 |
| OUTBOX_LEASE_SECONDS | 30，1–300 秒 |
| OUTBOX_MAX_RETRIES | 10，1–100 |
| OUTBOX_SEND_TIMEOUT_SECONDS | 10，必须大于 0 且不超过 60 秒 |

本批真实 PG 验收包括过期回收、晚到更新、并发领取、租户隔离、有限重试/死信、批次续租、发送超时和人工重放。传输确认使用测试替身；尚不能据此宣称真实 Kafka 与下游 Paper 效果的联合幂等已经通过。证据见[第七步记录](optimization/acceptance/07-paper-loop-and-recovery.md)。

## 行情流的顺序与分区

迁移 `0035` 为 Outbox 增加 `stream_key` 和不可空的全局 `publication_sequence`。行情流身份是租户、来源、标的和周期的规范 JSON 数组，前缀为 `market-series-v1:`；不包含开盘时点、修订或单次事件 ID。`market.raw.normalized.v1` 与 `market.bar.closed.v1` 使用同一身份算法，Kafka 消息键与事件的逐根 `dedup_key` 分开。后者保留原值和业务去重含义。

数据库 BEFORE INSERT 触发器在对应主题/行情流的事务锁之后分配序号，兼容没有新增列的旧生产者 INSERT。不能在等待事务锁之前取序号，否则后提交的行可能先获得较小序号并错误通过领取。多流采集批次先按流身份顺序取锁，单个批次按实际行情时点排序；同内容逆序重试仍返回原批次。

同一主题和行情流只有最前面的未确认事件可以领取。前一项 LEASED、退避 FAILED 或 DEAD 时，后续项不越过；其他流仍可发布。ACK 但尚未标记成功时重发原事件，确认并落库后才放行后续项。死信重放保留原序号、载荷和尝试记录。DEAD 不会被自动跳过，需查因后用现有审核重放入口恢复。

旧事件根据有效的实际行情时间补记初始顺序；无法解析的时间保留载荷并回退到原创建时间排序，不使升级失败。迁移使用 PostgreSQL 16 的 [输入有效性检查](https://www.postgresql.org/docs/16/functions-info.html)。既有 PUBLISHED、租约计数和载荷不被改写，已有消费者效果不由迁移撤销。升级需要停止发布者，完成迁移及配套发布/标准化程序部署后恢复；不与采用旧分区键的发布程序混跑。

本批验证了 PG/Python 分区身份一致、并发提交可见性、头部租约/退避/死信及审核重放、旧数据重复升级、逆序采集去重，以及两个真实 Kafka 发布进程发送相邻三根行情时的单分区顺序。Flink 的来源隔离、处理键和闭合事件分区继续在下一批切换，当前证据不能替代完整 Flink/事实投影/Paper 故障矩阵。
