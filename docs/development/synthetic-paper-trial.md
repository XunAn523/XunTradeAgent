# N04 自有合成行情 Paper 稳定性试运行

2026-11-07 用户选择先用自有合成行情验证稳定性，明确标注模拟数据；继续 Paper，不接实盘。本批完成隔离链路和观察工具，**多交易日及恢复验收仍在观察中**。

2026-11-09 更新：第一实际观察日已有信号，固定版本的真实重启恢复通过，原批准及账本保留；第二实际日期和持续运行自身的缺数恢复仍待具备。最新逐步标准、结果和不可覆盖观察命令见[持续试运行验收](paper-continuous-acceptance.md)。本文后续“0 观察日”和 CI 账户阻塞为 11 月 7 日历史记录；GitHub CI 现已按用户要求关闭。

## 输入和隔离边界

发布器不读取第三方价格，以版本固定的趋势及正弦公式生成日线，来源 `parquet_replay/SYNTHETIC_PAPER_V1`。官方上证日历只决定何时产生合成会话，不能使合成价格变成真实行情。输入价格、策略名称、种子快照来源及前端横幅均保留模拟标识；研究阶段真实东财数据没有被重标记或用于 Paper。

使用 `infra/paper-synthetic/compose.yaml` 的独立 Compose 项目、网络及持久卷。端口仅绑定本机：PG 55434、ClickHouse 18125、Kafka 19094、Flink 8084；单独 API 8001、前端 5174。原研究 API 8000、前端 5173、原数据库/订单/Outbox 保留，不与试运行混用。密码、数据库唯一后缀、Kafka cluster ID、进程身份和运行收据只保存于本机忽略目录。

界面入口：[Paper](http://127.0.0.1:5174/paper)、[运行状态](http://127.0.0.1:5174/runtime)。该前端构建必须同时设置 `VITE_API_BASE_URL=http://127.0.0.1:8001` 及 `VITE_PAPER_SYNTHETIC_DATA=1`。

## 每步操作与验收

| 步骤 | 操作 | 必需标准 | 本批状态 |
| --- | --- | --- | --- |
| 1 | 创建独立服务/数据库，执行全部迁移及 ClickHouse DDL | 新数据库名为 `xuntradeagent_paper_synthetic_<12 hex>`；原库不写入；密码不进 Git；卷保留 | 通过，迁移至 0040 |
| 2 | 初始化来源和官方日历，播种 300 根合成闭合日线 | 原始事件进入真实 Outbox/Kafka/Flink/ClickHouse；重复播种不新增事件；标记明确 | 通过，实际事实存储 300 根 |
| 3 | 冻结种子、发布固定策略并显式批准独立 Paper 账户 | 来源 FACTOR/PAPER/ORDER_INTENT 权限核对；真实数据库时钟批准，不回填时间；不接管原订单 | 通过；仅该隔离库的 `paper_local/paper_default` |
| 4 | 启动五个独立 worker、API/前端和行情跟随器 | 依赖 UP、worker READY、真实 Flink RUNNING 且有新鲜 checkpoint；两个界面可见模拟横幅、无 JS 错误 | 通过，本机实际 PAPER ready |
| 5 | 实际经过多个交易日，按日保存状态 | 至少两个真实日历交易日的批准后闭合信号；订单、成交、现金流水、持仓批次一致；无重复效果 | 观察中；开始于周六，当前观察交易日为 0 |
| 6 | 核对重启、缺数、恢复、告警 | 同一固定发布恢复、不改批准时点；异常必须可见且不扩大执行；重放不重复委托/成交 | 持续试运行证据待补，之前故障测试不能替代本次实际观察 |
| 7 | 汇总实际日期和财务证据，判定验收 | 不能只按信号数量自动宣布通过；明确未完成条件，逐步提交并 push | 待步骤 5–6 |

本次策略采用固定 EMA 规则、20% 现金长仓目标及 GTC，验证共享撮合/目标差额链路。没有引用 N03 中未通过的因子候选；合成收益不作为因子有效性或真实市场收益证明。

实际种子快照 `01a1b3bc-9392-7894-9b37-82c7c32641fa`，绑定 `01a1b3bc-f02a-7dc5-aa5e-f2e2b96fd321`，批准时点使用数据库实际时间。初始观察：0 信号、0 委托、0 成交，现金/批次核对差异均为 0。历史种子产生的处理延迟包含历史时间差，不用于声称实时延迟达标。

准备批次 `40569cb35a3e` 已单独 push，随后从该提交制作独立冻结发布、离线冻结安装后切换所有试运行 Python worker/API/发布器及前端。切换时逐一核实旧进程归属；五个 worker 重启后 READY、API 重新 PAPER ready，绑定整行（含批准游标）完全相同，两个实际页面和模拟横幅复验通过。此项只证明本次固定版本切换，缺数恢复及多日观察仍待完成。原研究发布 `1fb22dea6634` 保持运行。

## 可重现命令和停止

先在进程环境注入私有 `PAPER_TRIAL_PASSWORD`、`PAPER_TRIAL_DATABASE`、`PAPER_TRIAL_KAFKA_CLUSTER`，通过 `docker compose -f infra/paper-synthetic/compose.yaml config --quiet` 后启动。使用独立数据库连接执行迁移，创建事件 schema 对应的 topics，再向本试运行 Flink 提交当前 Java17 normalizer jar；固定镜像 digest 见 Compose。不得启动原项目停止中的旧 Flink/Kafka 消费任务替代它。

以固定发布 backend 为 cwd，注入同一隔离 profile，并设置 `XUNTRADE_LOAD_LOCAL_CONFIG=0`，避免读取本机原数据库配置：

```text
<release-python> -m scripts.synthetic_paper_feed --initialize
<release-python> -m scripts.synthetic_paper_feed --seed
<release-python> -m scripts.worker_runtime
<release-python> -m scripts.synthetic_paper_feed --follow
<release-python> -m scripts.paper_trial_status
```

初始化只允许空白试运行，已有订单或采集批次时拒绝首次初始化；重复初始化读取原时点。播种的稳定批次按内容去重。跟随器每 30 秒检查数据库实际时钟，只逐根发布已收盘的新官方会话；断线退出并输出错误类别，不输出凭据。日历至 2026 年底到期后拒绝继续，须审阅新版本。历史补齐不伪造实际经过的运行时间。

按日将状态命令输出留在私有证据目录。它从信号的真实 processed_at、批准时间、官方会话及试运行开始时间共同核对观察日期，并检查现金流水与持仓批次；即使已有两个日期，输出也保持待人工审阅恢复证据。当前计划最早观察日期为 2026-11-09、11-10 收盘后，实际是否完成以届时记录为准，不能预先通过。

停止前先暂停绑定，保存状态和运行收据；以对应发布执行 `scripts.worker_runtime --stop`，其余进程按已保存的 PID、创建时刻、完整命令和 cwd 核实归属后停止。仅对本 Compose 项目执行 `stop`，保留卷、消费组、checkpoint、快照及账本；恢复不能删除卷、回退 offset 或重新回填批准时间。机器关机/休眠造成的间隔必须记录，不能算连续运行。

## 本批验证

发布时点/节假日/原库拒绝等合同及真实 PG 播种、幂等、等待、元数据变化拒绝、现金差异检测共 6 项通过。完整基础回归 432 passed、236 skipped、26 deselected；Java normalizer verify 通过；前端类型/构建及原有冷路由体积预算通过。实际 `/paper` 与 `/runtime` 浏览器检查通过，截图已查看。完整多日运行尚未验收；GitHub CI 继续受账户条件阻塞。
