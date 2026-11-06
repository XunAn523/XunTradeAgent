# 独立 worker 启动与归属

先完成锁定安装、全部数据库迁移和所需外部服务。在 `backend` 下运行 Windows 入口：

```powershell
uv sync --locked --extra dev --extra storage --extra events
.\scripts\start_local_workers.ps1 -Check
.\scripts\start_local_workers.ps1
```

两平台均可直接使用项目解释器：

```text
python -m scripts.worker_runtime --check
python -m scripts.worker_runtime
python -m scripts.worker_runtime --stop
```

Windows 的 Python 必须为项目 `.venv/Scripts/python.exe`，Linux 为 `.venv/bin/python` 或 `uv run --no-sync python`。保留 venv 入口的符号链接，不将它解析成基础解释器。`--check` 只读取同 API 一致的白名单配置并检查所需依赖包，输出模式、组件、依赖和路由布尔开关；不探测数据库、不启动进程、不创建进程登记，也不输出地址或凭据。`--check` 与 `--stop` 互斥。

| 当前模式/条件 | 独立 worker |
| --- | --- |
| 默认内存演示 | 无 |
| MVP_RESEARCH_BACKEND=postgres | 版本回测 |
| 上项加 FACTOR_MINING_ENABLED=1 | 再启动 F1 挖掘 |
| 明确事件发布、持久化行情采集或 Paper 模式 | Outbox 发布 |
| TRADING_STATE_BACKEND=postgres | Paper 撮合、独立恢复；再按研究开关加入研究 worker |
| PAPER_STRATEGY_ROUTING_ENABLED=1 | 策略/研究/交易均须持久化，启动前检查；不自动打开因子搜索开关 |

Paper 模式保留空闲恢复 worker，使已经明确受理的恢复请求在重启后继续处理；空队列不会自行创建恢复动作。默认演示不再无条件启动需要 PG/Kafka 的进程。启动器也不再强制覆盖 Kafka/ClickHouse 地址，API 与 worker 从同一配置解析。进程启动返回 STARTED 仅表示已创建进程，最终仍需核对 `/readyz` 和 `/runtime`；外部依赖、迁移、真实心跳及能力一致性由原就绪合同检查。

进程登记与追加日志位于忽略目录 `backend/var/runtime/workers/`。每个组件的跨进程锁串行化启动，登记 PID、创建时刻、检出目录、解释器、模块和设置/源码摘要。相同目录、模块和摘要重复启动返回 ALREADY_RUNNING。其他检出的相同模块独立运行；当前目录已有未登记 worker 时拒绝重复启动，不据全局模糊模块名接管。

设置、后端源码或迁移文件变化时，旧进程不能被当作当前版本继续复用；按部署流程停止旧 worker，再迁移及启动新版本。摘要不保存明文设置。PID 重用、创建时间不符、目录/模块/解释器不符或损坏登记都会保留证据并拒绝停止不明进程。

`--stop` 只停止本启动器明确登记且逐项验证归属的进程树，不停止用户从其他入口启动的服务；配置无效或已关闭模式时仍可停止原登记进程。停止不删除任务、Outbox、偏移或业务账本，未完成事务和租约按原恢复规则继续处理。旧脚本启动且没有登记的进程应先核对并由原管理方式停止，再使用新启动器。部署仍遵守 [Paper 升级顺序](paper-strategy-routing.md)及写入兼容边界。

已验证本机去重、不同检出、创建时刻篡改拒绝、源码变更拒绝复用、项目解释器保留，以及新测试库中真实版本回测/F1 独立循环达到 RESEARCH 就绪。Paper 的完整 Kafka/Flink/ClickHouse 与真实五 worker 无故障/十七种故障链路已在隔离 CI 通过，见 [S07](optimization/acceptance/07-paper-loop-and-recovery.md)。部署命令及可选组件见[运行手册](runtime.md)，空闲研究进程的就绪仍不能替代完整 Paper 就绪。
