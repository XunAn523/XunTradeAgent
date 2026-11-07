# 已验证产物的存储位置迁移

`python -m scripts.relocate_artifacts` 用于项目目录搬迁或从已备份对象存储迁至文件存储。它不重新计算报告、不创建因子修订、不改变 artifact ID/SHA/字节数，也不删除来源对象。只处理当前 READY 元数据。

## 前置与操作

先停止业务写入，完成数据库和原产物存储备份，并在独立数据库恢复验证。数据库备份可使用 PostgreSQL 16 的 [pg_dump 一致性快照](https://www.postgresql.org/docs/16/app-pgdump.html)，恢复到独立目标按 [pg_restore](https://www.postgresql.org/docs/16/app-pgrestore.html) 的明确连接与权限选项执行；不要把验证恢复指向原库。

来源目录必须是已经验证的内容寻址备份：`<source-root>/<tenant UUID>/sha256/<SHA 前两位>/<完整 SHA>`。S3 的 bucket/key 不能直接当作本机文件路径；本工具不下载对象。先按原 URI 从真实存储取得内容并核对 SHA/大小，再提供该备份目录。单对象最大 64 MiB、最多一万个登记对象，超过预算明确拒绝。

在 backend 中执行，连接凭据通过本机环境注入，不写进命令或收据：

```powershell
uv run --no-sync python -m scripts.relocate_artifacts --source-root '<verified-backup>' --target-root '<new-artifact-root>' --receipt 'var/deployments/relocation-plan.json'
uv run --no-sync python -m scripts.relocate_artifacts --source-root '<verified-backup>' --target-root '<new-artifact-root>' --receipt 'var/deployments/relocation-applied.json' --apply
```

默认只读预检，不创建目标文件或修改 DB。`--apply` 先按 SHA 发布完整不可变文件，再开启一个事务锁定并复核原元数据，仅更新 URI。任何元数据变化或后续 SQL 失败都会回滚全部 URI；提前写出的未引用内容保留，不能留下指向半文件的登记。重复迁移到同一目标返回零处变更，仍验证内容。

收据路径必须不存在，避免覆盖历史审计。先 fsync PREPARED 意图，再执行，最终结果通过临时文件/fsync/原子替换发布。只看到 PREPARED 时应核对数据库当前 URI，不能据客户端中断假设事务已回滚。报告包含本机路径及原 URI，保存在 Git 忽略的私有部署目录。工具使用 MIGRATION_DATABASE_URL（回退 DATABASE_URL）及可选 MIGRATION_DATABASE_OWNER_ROLE，不自行提高数据库权限。

迁移后 API/worker 的 `ARTIFACT_LOCAL_DIR` 指向同一目标。历史 JSON/manifest 字节和内部原引用不改写；原对象存储备份继续保留。完成后逐个验证新元数据的内容 SHA，并读取原报告，再启动业务进程。

## 2026 年 11 月 7 日验收

三项真实 PG/文件测试通过（最终 3.03 秒）：只读计划无写入、全字段仅 URI 变化、内容不变、重复无操作；同大小的损坏备份拒绝；第二项 URI 写入发生 SQL 故障时第一项也整体回滚。恢复原数据的隔离库中另验证 126 项产物的一次迁移和重复零变更。未执行原库迁移，不据此将实际部署标为完成。

实际部署准备已完成数据库一致性备份、100 张表恢复内容逐项相同、恢复库 0024→0040、126 项登记产物内容核对，以及 MinIO 停止期间的只读全卷备份（包含版本及元数据）。备份及含私有路径的收据只在本机忽略目录，不提交 Git。实际部署状态见[下一阶段计划](next-stage-plan.md)。
