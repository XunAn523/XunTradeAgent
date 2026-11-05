# 第三步数据用途与快照验收记录

日期：2026 年 11 月 5 日。主步骤实施中。分批交付和推送，不以局部测试代替主步骤完成。

## S03.4 来源和修订隔离

历史查询必须传入 provider，查询追加事实表，在选取最新修订前过滤租户、来源、标的、周期与时间范围。事件消费者同时传入事件 revision，缺少该修订返回空结果，不回退其他版本。完整行排序保留 null 字段，避免聚合不同物理行。快照的事实和缓存路径均校验来源、标的、周期、闭合、排序与范围，缓存结果按请求范围截取。

本机：后端 89 passed、1 skipped、1 deselected，3.05 秒；新增 7 个快照范围场景通过。跳过项是独立 ClickHouse 集成，浏览器被本命令排除。本机 Docker daemon 未启动，因此增加独立 CI 服务，使用 18123 端口和测试密码；真实 ClickHouse 验收待本次推送后记录。

集成入口 `backend/tests/integration/test_history_source_isolation.py` 在同标的同时间写入两个来源、多修订及重复投递，核对指定来源、精确旧修订、缺失修订、null 数值和水位。数据只写显式指定的本机隔离测试服务。

实施提交 `17d9788` 的 [Actions 42058589353](https://github.com/XunAn523/XunTradeAgent/actions/runs/42058589353) 全部五个任务成功，包括真实 ClickHouse 的上述用例。S03.4 通过。

## S03.1、S03.2、S03.3、S03.5、S03.6

补录日期：2026 年 11 月 6 日。本机及远端 CI 通过，S03.1 至 S03.6 通过。实现提交 `cfbcd6a`。

| 条目 | 操作和实际结果 |
| --- | --- |
| S03.1 状态与说明 | README、用途说明和迁移说明区分代码、已验收与未交付能力；F2/PIT 面板仍未启用 |
| S03.2 统一用途 | 25 项来源/用途矩阵、当前与冻结权限、过期及旧 profile、API 拒绝通过；Agent、研究、回测、订单、Paper 调用统一入口 |
| S03.3 来源证明 | 新建快照写 v2 manifest 与 PG provenance，追溯 profile、时区、复权、单位、日历、转换、修订和哈希；关闭服务重建后身份不变，产物可校验读取 |
| S03.5 F1 预检 | 固定开盘价计算 0.25 标签；预热、尾部不完整、跨段标签、缺口、有效样本和留出改变场景通过；没有逐日交易会话时拒绝正式评价 |
| S03.6 兼容及收敛 | 重复 profile 创建逻辑收敛；全新数据库执行全部迁移，旧 profile 升级保留限制，未知权限仍待审核；8 并发创建返回同一 profile |
| 权限收紧 | 收紧研究权限后新因子、新回测被拒绝，已有描述仍可读；旧无证明快照可读但不可新执行；退休后仍可读取 |
| 界面 | 两种默认来源的真实浏览器复验通过，研究页显示用途说明，终端禁止未授权 BUY/SELL；生产构建通过 |

本机汇总：126 passed、1 skipped、1 deselected，5.78 秒；浏览器 1 passed、9.45 秒；前端 TypeScript 与 Vite 构建成功。跳过项为仅在 CI 单独启用的 ClickHouse，排除项为另行执行的浏览器。新增 PostgreSQL 用例每次建立全新 `xuntradeagent_test_<uuid>` 数据库并清理，仅连接显式指定的隔离测试集群。升级测试保留旧权限和引用；0025 重复执行无权限扩大。

验证还修复了文件产物 URI 在 Linux 丢失根目录的问题；包含中文和空格的路径在跨平台 CI 复验。新的来源证明不将旧基线或 AlphaMaster 验证结果升级为第五步的新独立评价。F1 预检可供后续搜索和独立评价共用，完整发布门槛仍由第五步验收。

复验入口见[数据用途与预检](../../data-use-and-preflight.md)、`backend/tests/contract/test_data_use_policy.py`、`test_research_input_preflight.py` 和 `backend/tests/integration/test_snapshot_provenance.py`。本机运行日志、截图和产物保存在忽略的 `backend/var/validation/`。基础 CI、PG 及浏览器、ClickHouse 分别核对结果，未执行可选 AlphaMaster 训练。

提交 `cfbcd6a` 的 [Actions 42061056795](https://github.com/XunAn523/XunTradeAgent/actions/runs/42061056795) 全部五个任务成功：Linux/Windows 基础测试、前端构建、PG/浏览器及 ClickHouse；PG 任务从空库迁移并完成来源证明、旧记录、权限收紧、并发 profile 和重启复验。

## 数据库授权时钟补强

后续消费验收发现跨时钟比较缺陷。本机连续 250 次从数据库读取时钟后比较应用时钟，246 次应用时钟落后，范围最低 -1.435 ms；新 profile 在数据库已生效，却可能被 Python 3.11 的时钟误判尚未生效。相反，落后的应用时钟也可能允许数据库已经过期的权限。

新增真实 PG 用例先在原代码复现两项失败：事务回滚后重建 profile 因模拟应用时钟落后而隔离，已过期 profile 被错误允许。改为使用解析时的数据库检查时点后，两项均通过；没有扩大允许用途或增加时间宽限。连同用途合同、持久消费及真实 Kafka 故障场景共 45 项通过，16.75 秒。无迁移、无冻结证明哈希变化，差异检查通过。本批提交身份为本记录所在提交，远端结果后续补录。
