# 01 备份调度与恢复核对

## 行为

`scripts.host_guardian` 继续使用原主机单例锁和登记的备份辅助程序。定时备份默认间隔 86400 秒。历史行情死信只产生 `COLLECTION_REQUIRES_REVIEW` 时，系统继续显示降级，已到期备份仍可执行。磁盘预留不足、依赖归属异常、服务未就绪、行情状态未知和投影积压等仍会阻止到期备份。显式 `--no-backup` 继续生效。

`status.json` 的 `backup` 给出策略、上次有效备份年龄、间隔和状态。状态包括未启用、未到期、已完成、阻断、失败、等待重试。到期且未完成时记录 `BACKUP_OVERDUE`，辅助程序失败后本进程等待五分钟再试。失败不会覆盖最近成功回执。时间倒退、辅助程序指纹或严格模式下的部署版本改变时，旧回执不能延迟新备份。清单内容改变也会使回执失效。

## 迁移步骤

1. 保留原有私有配置和上一份可恢复备份。旧配置默认沿用 `backup_policy=helper-v1`，只依据原有受信任工具的恢复检查退出状态。不会将旧回执升级为四类清单验证通过。
2. 为已登记的辅助程序增加 `scripts.backup_manifest.write_from_env` 调用。守护器传入 `XUNTRADE_BACKUP_ID`、`XUNTRADE_BACKUP_RELEASE` 和 `XUNTRADE_BACKUP_MANIFEST`，分别绑定本轮标识、活动部署 source_sha 和专用清单路径。不要在配置、清单或日志中记录口令、连接串、提示词或账户明细。
3. 按一致的快照版本导出 PostgreSQL、ClickHouse、pgvector 和研究产物。使用受控目录下独立的备份文件。在独立实例恢复后分别查询原始快照和恢复副本，按同一主键顺序、字段编码和时间口径传入 `summarize_rows`。必须覆盖预先确定的关键表、向量条目和产物索引。恢复实例标识和查询结果由受信任工具提供，禁止把源端结果复制到恢复端。
4. 将四组文件传入 `files`，源端及恢复端摘要传入 `source` 与 `restored`，另传不同的 `source_id`、`restore_id`，以 control_root 为根。可运行示例见 [辅助程序夹具](../../backend/tests/contract/test_guardian_backup.py)。确认辅助程序可导入本版本模块，更新登记的程序 SHA-256，并将私有配置的 `backup_policy` 改为 `manifest-v1`。
5. 核对 `manifests/<backup_id>.json` 与 `last-backup.json`。严格模式要求清单校验、版本匹配、恢复数据一致且进程成功。重新检查归档可调用 `verify_manifest(path, root, release)`，验证文件与清单摘要。定时检查只核对回执及清单，避免反复读取大文件。

## 离线验收

在 backend 运行 `python -m pytest tests/contract/test_guardian_backup.py tests/contract/test_backup_manifest.py tests/contract/test_host_guardian.py`。检查历史告警下按时执行、磁盘或归属异常时阻断、版本切换、备份损坏、清单缺失、恢复核对不一致以及原回执保留。

本次使用临时目录、独立子进程和样本文件演练文件导出、恢复与损坏检测。未操作日常数据、替换主机守护程序、创建生产备份或在真实数据库做恢复演练。
