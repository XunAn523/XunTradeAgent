# Flink 原始行情输入与隔离合同

适用作业为 `xuntradeagent-market-bar-normalizer-v1`，当前消费组默认 `xuntrade-flink-normalize-bars-v2`。输入为 `market.raw.normalized.v1`，闭合事实写入 ClickHouse 后通知 `market.bar.closed.v1`。这是受控存储入口；不支持的输入不能反复重启作业并阻塞后续有效记录。

## 输入和错误分类

Kafka 原始字节先形成有界证据，再严格解码 UTF-8 和校验 Canonical DTO。单条输入上限为 256 KiB。空值、无效 UTF-8/JSON、缺失或未知字段、错误类型、非法 OHLC、无法表示的存储值进入 `market.raw.rejected.v1`；同一行情业务身份和修订内容冲突也进入该主题，已有修订不被覆盖。形成中的 bar 不成为闭合事实。

当前物理存储接受 UTC 毫秒精度、1900 年至 2299 年时间，三位大写币种；价格为 Decimal(24,10)，成交量/成交额为 Decimal(28,10)。多余尾零可精确消去，超精度不舍入。缺失量额保留 null；负成交量拒绝，负价格不因符号被拒绝。四位币种和更高时间/小数精度记为 `UNSUPPORTED_STORAGE_VALUE`，不能据此宣称已支持对应市场。

原因代码为 `TOMBSTONE`、`INPUT_TOO_LARGE`、`INVALID_UTF8`、`INVALID_EVENT`、`UNSUPPORTED_STORAGE_VALUE`、`REVISION_CONFLICT`。下游 ClickHouse/Kafka 写入、Flink 状态和 collector 异常仍使作业失败及重试，不归类为输入错误。禁止吞掉基础设施故障后推进为成功。

## 隔离证据和重试

隔离事件继承不可变 v1 envelope，包含原始字节 SHA-256、长度、来源主题及 BASE64_RAW 编码。小于等于上限的非空原文完整保留；超限只保存摘要和长度，原文为 null，没有截断后冒充完整证据。未知租户和 causation 不推测填写；只有已验证的修订冲突引用原事件身份。该主题包含原始运维证据，应使用与原始主题一致的私有访问和保留策略，不公开暴露原文。

输出为至少一次，稳定键为 `normalizer-rejection-v1:<原因>:<原文摘要>`，相同输入因重试可能产生多份 envelope。它没有声称提供原始分区/offset 定位，也不是 Paper 消费隔离表或其人工恢复入口。当前没有原始隔离的自动重放 API；原文未保留时不能宣称可恢复。

## 部署、检查点和回退

1. 部署前创建 `market.raw.rejected.v1`（开发 compose 与其余行情主题相同，三分区），注册新 JSON Schema；禁止依赖自动创建主题。旧原始 Schema 只兼容增加 DTO 已输出的 `derived_from_timeframe` 可空字段。
2. 使用当前运行环境停止旧 v2 作业并形成可恢复 savepoint，记录路径、组及输入/业务状态；禁止两个版本并行处理同一业务链路。
3. 新代码保留 v2 的 keyed revision 状态及 source/writer/committer 身份。默认检查点间隔仍为 30 秒、最小间隔 5 秒；隔离验证可通过 `--checkpoint-interval-ms` 设置 200–300000 毫秒，`--retain-checkpoints true` 保留取消后的外部检查点。
4. 使用 savepoint 恢复，禁止 `allowNonRestoredState` 丢弃未知财务相关状态。确认作业 RUNNING、检查点持续成功、输入和输出主题可写后再开放依赖链路。
5. 发生错误先暂停新的自动委托，保留原始主题、隔离主题和状态证据。应用回退需停新作业并使用经过验收的旧版本状态路径；不重置现有消费组、不删除主题或库表修复计数。旧版本不认识隔离语义，不能将新检查点直接回退视为已验证能力。

保留的 v2 operator ID：source `cbc357ccb763df2852fee8c4fc7d55f2`，revision `358f7c1698d8f1d150c0de80c6f26ef2`，closed writer `b8b3fcd71e6de6106d4dfc79b5f242da`，committer `ff82e2e15040454bb46a44b2f9184b80`。新增分支会改变自动生成的 sink ID，代码显式固定旧 sink hash，并检查最终 JobGraph。原理参见 [Flink 1.20 savepoint operator ID 文档](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/#assigning-operator-ids)。

当前已有真实 keyed state 快照恢复和拓扑身份测试；真实集群旧作业到新作业的 savepoint 升级、Kafka 隔离输出及完整 ClickHouse/Paper 故障基线仍须独立联合验收，不能以单元测试替代。
