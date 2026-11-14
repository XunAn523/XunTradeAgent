# 本地主机运行保障

对应 [R3 计划](reliability-research-plan-20261114.md)。此入口负责宿主生命周期；业务采集、Agent、因子、回测、投影及恢复任务仍经 Kafka 分发。

## 启动与归属

1. 使用 `scripts/install_host_guardian.ps1 -Configuration <本机私有 guardian-config.json> -Python <项目 python.exe>` 注册当前用户登录入口。配置位于 `backend/var/deployments/reliability-20261114/guardian-config.json`，不含模型密钥，不提交 Git。
2. 入口运行 `python -m scripts.host_guardian --config <该配置>`。操作系统文件锁排除重复控制器；健康的固定版本直接保留。部分当前启动实例先检查在途业务，再只停止有 PID、创建时间、参数和工作目录共同证明的进程。
3. 只启动登记 ID 且 Compose 项目/服务标签同时匹配的原容器，不创建空卷替换原数据。原生 PostgreSQL 服务已核对为 Auto/Running。Docker Desktop 需要在该用户登录后可用；不可用时每 30 秒有界重试并留下本地告警。
4. 前次系统启动之前的 worker 收据按内容哈希归档到该版本 `var/runtime/workers/previous-boots`，不接管当前复用同 PID 的进程。本次启动的归属冲突仍拒绝操作。

验收：重复入口不新增 API/页面/supervisor/worker；配置和归属冲突不杀无关进程；依赖不可用不报告 READY；旧启动 PID 回归与当前 PID 冲突两种情况均覆盖。实际 OS 重启需真正发生后复核，当前登录入口手动触发不代替该证据。

## Flink 检查点

Guardian 定期读取登记作业的 COMPLETED 检查点，只保存作业 ID、JAR 哈希、检查点 ID 和持久化路径。JobManager 重启丢失作业图时，仅在登记 JAR 与已确认路径匹配后恢复，`allowNonRestoredState=false`。无检查点、未知作业、JAR 改变或创建结果未知时停止自动接管并告警，不从 earliest 静默重放。

验收命令 `python -m scripts.local_pipeline --host-recovery`：新建随机标签的 PG/Kafka/CH/Flink，实际重启该 JobManager，从已保存路径恢复，核对 Flink REST 的 restored.external_path，并再次调用确认不重复提交；不修改研究/Paper 服务。此专项只证明主控和检查点恢复，原 18 项财务矩阵的范围不被替换或扩大。

## 告警和备份

本机状态在 `backend/var/deployments/reliability-20261114/guardian/status.json`，状态变化写入 `events.jsonl`，单文件超过 1 MiB 轮转一次；只有固定原因码，不保存异常原文、URL、凭据或行情正文。覆盖磁盘余量、依赖启动、版本恢复、检查点恢复、就绪、未恢复采集失败、投影延迟和备份恢复失败。当前使用本地状态文件，不发送外部消息。

每日调用配置中固定哈希的本机备份钩子。钩子使用 PG repeatable-read 导出快照、备份不可变归档并校验 tar 内每个文件哈希；恢复到原已登记的隔离 PG 随机数据库，逐表行数/有序内容 SHA256 比较；CH 物理表导出 Native 后恢复到同样登记隔离 CH 的随机库并比较内容哈希。仅隔离新库会在核对归属后删除。备份失败不更新成功时间，保留失败产物与旧成功备份。

各存储的快照分别验证，不声称跨 PG/CH 原子事务快照；恢复后仍需运行既有投影/事实一致性校验。Redis 缓存不备份，协调状态使用自身 AOF；Kafka 和 Flink 使用原持久卷，不以恢复缓存冒充业务恢复。备份不包含 `.env` 或模型密钥。启动最低空闲 2 GiB，备份另外预留 1 GiB；低于预算拒绝启动新工作/备份并告警，历史备份不自动删除。

2026-11-14 实测：PG 131 张表恢复一致、244 个归档文件逐一哈希一致；CH 12 张物理表、494432 行隔离恢复一致。备份磁盘仍在本机，本机整盘损坏的异地恢复能力不因此成立。

## 容量与磁盘故障

`tests/integration/test_host_capacity.py` 只使用本机已有 Redis 镜像创建随机标签、96 MiB 限制的一次性容器。8 MiB 缓存写入触发 LFU 淘汰；改为 noeviction 后实际 OOM 拒写、首个协调键仍在；1 MiB tmpfs 触发 ENOSPC 后服务仍可用。记录 400 次、每值 32 KiB 的延迟 p95，属于本机有界探测，不作为生产并发或吞吐承诺。结束先核对随机标签再移除唯一容器。

初测镜像标签与本机不符时在创建前失败，修正为原已有 `redis:7-alpine`，未临时拉取替代依赖。最终容量专项 1 passed；启动/归属/检查点与隔离实验室合同 18 passed；基础回归先行 533 passed。真实 Flink 专项首次因未引入 broker 夹具失败，在隔离环境完整清理后修正重跑：1 passed（60.43 秒），JobManager 实际重启、按同一检查点恢复并未重复提交，随机实验室已移除。所有 skips/未选择节点均不计通过。

Guardian 自身一次完整入口实际触发了备份并报告 READY，成功时间只在三个存储校验全部完成后更新；反复调用没有改动当前部署进程元数据。当前用户登录启动入口安装与固定版本部署随后记录。实际整机重启仍未执行。

研究固定发布 `de12529` 已部署 READY，当前用户登录入口安装且控制器常驻 READY；再次触发入口返回 ALREADY_RUNNING。后续独立 Paper 使用第二个有明确名称的登录入口。安装器根据指定 `.venv/Scripts/python.exe` 推导对应固定发布目录，名称只允许研究或 Paper 两种，每项分别验证自己的启动文件哈希，不能覆盖无归属入口。发布切换前须停止经归属验证的本部署 Guardian，完成后重启；本轮没有重启整台主机。
