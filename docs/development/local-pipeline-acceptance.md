# 本机隔离完整链路入口与验收

2026-11-09 五步工作中的第 1 步。GitHub CI 保持关闭，使用 `backend/scripts/local_pipeline.py` 新建一次性本机实验环境，复用原升级、拒绝事件和 17 个完整 Paper 财务场景，不设置假的 `GITHUB_ACTIONS`。

## 逐步标准与结果

| 步骤 | 验收标准 | 实际结果 |
| --- | --- | --- |
| 1 工具及占用检查 | Java 17、Maven 3.10.0；所有实验端口空闲才创建资源 | `--check` 通过，Java normalizer `verify` 通过 |
| 2 独立资源 | 新随机 run 标签、独立 bridge 网络、全新 PG/Kafka/ClickHouse/Flink；不得使用研究或持续 Paper 端口 | PG 55832、Kafka 19194、CH 18223、Flink 18081；逐故障 Kafka 19196 / CH 18224；均仅绑定 loopback |
| 3 归属和故障边界 | manifest 路径、随机 token、容器 ID/标签、网络、DB 名称及端口匹配；不匹配时不得暂停或删除 | 原 24 项保护及新增 8 项本机归属合同共 32 项通过；生产 PG 5432 / Paper PG 55434 和 Paper Kafka 19094 不在允许目标内 |
| 4 升级及事件 | 真实旧 v2 jar、savepoint 恢复、重复输入无重复通知，非法输入进入原拒绝合同 | 实际通过；没有 `allowNonRestoredState` 放宽或伪造 Flink 请求 |
| 5 正常财务及故障 | 全部 17 场景使用原经济输入与 `paper-normal-baseline-v1.json` 比较；不改资金/费用/订单基线 | 全部场景分别通过，正常路径、进程硬中断、迟到事实、重复派发、暂停/撤权/新修订，以及 Kafka/CH/PG 故障恢复均有真实执行 |
| 6 收据与清理 | 跳过/失败不能通过；保存 JUnit、过程日志、财务比较；只回收当前随机 run 的资源 | 成功及失败收据保留；实际各次均清理自有容器及网络，持续研究/Paper 资源保留 |

本轮完整执行得到 **17 passed、1 error**，唯一错误在 `stale-publisher` 的 F1 夹具准备时发生，原因为新建权限在生效边界被拒，尚未进入该故障场景。受控历史夹具随后明确设置固定许可开始时间；生产授权时钟和到期检查保持原行为。该场景单独复验 **1 passed**，原财务比较通过。因此验收证据覆盖升级及全部 17 个财务场景；不把首轮写成一次无错误的 18 项运行。后续默认入口仍要求完整 18 项、零跳过/失败；`--case` 收据明确为单项诊断，不能单独冒充完整验收。

前期本机适配失败也保留：ClickHouse 就绪探针补齐明确用户名；Kafka 改为 host loopback 与私有 bridge 的双监听，避免容器收到不可达的主机元数据；Windows 的 pytest 产物改用本轮新建的短临时目录，避免长路径创建失败。这些修正未修改经济输入或财务门槛。

## 命令与产物

先按锁文件安装 dev/storage/events 依赖，并把 Java 17、Maven 3.10.0 放到 PATH。在 `backend` 执行：

```powershell
.\.venv\Scripts\python.exe -m scripts.local_pipeline --check
.\.venv\Scripts\python.exe -m scripts.local_pipeline
# 定位失败时只执行一个场景；该结果不是完整通过
.\.venv\Scripts\python.exe -m scripts.local_pipeline --case stale-publisher
```

已有 Maven 离线缓存时可显式设置 `MAVEN_OPTS=-Dmaven.repo.local=<缓存目录>`、`MAVEN_ARGS=-o`。普通新环境需先准备锁定的 Maven 依赖，不通过修改仓库地址或忽略校验解决下载问题。

每次证据位于忽略的 `backend/var/validation/local-pipeline/<32 hex>/`。manifest 绑定该次基础容器/网络/端口，JUnit 保留实际用例结果，`receipt.json` 区分完整与单项诊断及清理失败。原逐场景财务/边界材料仍位于 `backend/var/validation/flink-pipeline/<id>/`。Windows 短 pytest 临时目录由该次新建，其位置写入私有收据并保留，不递归删除用户指定路径。

执行超时会核对并回收本次 pytest 进程树，再按标签/网络核对遗留的子实验容器；归属变化时保留资源并报清理失败。该入口与持续合成 Paper 的真实多日观察分开，不能以一次性夹具证明多交易日稳定性。
