# 第二步运行环境与 CI 验收记录

日期：2026 年 11 月 5 日。状态：S02.1 至 S02.6 通过。实现提交 `7652e35`；验收状态补录在随后提交。

| 条目 | 证据及结果 |
| --- | --- |
| S02.1 | 系统默认 Python 为 3.10，API 与 worker 的 `-Check` 均选择项目 `.venv/Scripts/python.exe`，版本为 3.11.0；不存在环境时明确报错 |
| S02.2 | uv 0.13.7 生成 `backend/uv.lock`，全新 `.venv` 独立安装 dev、browser 依赖成功；storage、events、alphamaster 为独立可选组，后者未启用 |
| S02.3 | 声明 httpx 和 Windows 时区依赖 tzdata；测试启动时禁用本地文件、注册表和真实服务配置，显式空值不再触发回退；禁止读取的回归测试通过 |
| S02.4 | Node 24.14.1、pnpm 10.33.0，冻结安装和生产构建通过；后端依赖声明变化而锁未更新时 `uv lock --check --offline` 返回 1 |
| S02.5 | 本机后端 82 passed、1 deselected，2.81 秒；Windows 启动入口检查通过。远端 Linux/Windows、前端和 PostgreSQL 浏览器任务全部成功 |
| S02.6 | 基础 CI 不要求真实服务或密钥；PostgreSQL 浏览器任务单独启动测试数据库，事件和 AlphaMaster 未声明已经真实验收 |

全新环境第一次收集测试暴露缺少 tzdata，补齐后复验通过。浏览器在实际默认 5173 端口通过两种来源、保存、错误、发布、API 重启持久化场景：1 passed，11.17 秒。使用本机独立 PostgreSQL 16.14 集群的 `xuntradeagent_test_s01`，没有操作原研究库。Starlette/httpx 有一条上游弃用提醒，不影响本次结果。

复验入口见[环境说明](../../runtime.md)。测试及产物位于 `backend/tests/contract/test_runtime_configuration.py`、`backend/tests/e2e/test_strategy_authoring_browser.py` 和忽略目录 `backend/var/validation/`。`uv.lock` 中使用 HTTPS PyPI 镜像和包哈希；未关闭证书校验。

## 远端验收

提交 `7652e35` 的 [Actions 运行 42057109044](https://github.com/XunAn523/XunTradeAgent/actions/runs/42057109044) 四个任务均成功：Backend (ubuntu-latest)、Backend (windows-latest)、frontend、browser-postgres。独立 runner 从检出安装锁定依赖并完成检查；浏览器任务从空 PostgreSQL 数据库迁移后运行 Chromium。基础 Linux 测试跳过 Windows 专用启动检查；该检查在 Windows 任务通过。

另外在忽略的临时目录修改前端依赖版本并保持旧锁文件，冻结安装因 `ERR_PNPM_OUTDATED_LOCKFILE` 返回非零，证明声明偏移不会被静默安装。
## Maven 安装网络恢复补强

自动 Paper 路由提交 `3993e2f` 的 [Actions 42159560053](https://github.com/XunAn523/XunTradeAgent/actions/runs/42159560053) 在 Flink Linux 的安装步骤报 `Network is unreachable`，尚未进入编译；矩阵默认联动取消了 Windows。不是 Java 业务测试失败，不能据此标为全绿。

已将固定 Maven 3.10.0 安装提取为独立脚本，依次使用官方 Maven Central、Apache CDN 和归档站，最多六次请求、每次网络超时十秒，CI 安装步骤三分钟上限。原 SHA-512 保持不变，完成但摘要错误的响应立即拒绝；有大小上限和解压路径边界。矩阵关闭 fail-fast，让两平台分别提供结果，不降低失败标准。

Central/CDN 当前公布摘要与原固定值相同，真实 Central ZIP 下载、校验、解压成功；原已验证 ZIP 的独立重装同样成功，`mvn --version` 为 3.10.0。新四项测试覆盖网络回退、摘要错误拒绝、有限请求及越界归档拒绝，0.04 秒；用新下载的 Maven 执行真实 Flink `verify`，三项测试及打包通过（10.322 秒）。本批仅修复安装，不变更依赖版本和已有应用数据；远端结果推送后另记。

安装修复 `50987c2` 的 [Actions 42161627999](https://github.com/XunAn523/XunTradeAgent/actions/runs/42161627999) 整体成功，包含 Linux/Windows 的 Flink 安装、三项状态测试及打包；其余六项任务同样通过。

## PyPI 镜像 403 与锁定来源修复

图表提交 `77ff0e0` 的 [Actions 42166790673](https://github.com/XunAn523/XunTradeAgent/actions/runs/42166790673) 七个任务成功（包含完整八项浏览器及性能），Kafka 任务在 `uv sync --locked` 下载 `referencing==0.37.0` 时遭镜像 403，尚未执行业务测试。该运行不能记录为整体通过。

改为官方 PyPI registry 和官方文件分发 URL，未升级或降级包，全部 97 个名称/版本、依赖、1630 项分发哈希和大小均保持原值；用每个固定版本的官方 JSON 元数据逐项核对 URL、SHA-256 与大小，原报错 wheel 另行真实下载并复核哈希。没有关闭 TLS 或哈希检查，也没有改用忽略锁的安装。

uv 0.13.7 的 `lock --check --offline` 通过；全新隔离环境按 dev、browser、storage、events 组冻结安装 57 个包成功（准备 14.39 秒、安装 3.34 秒，跳过根项目 editable 安装），从实际仓库使用该解释器执行基础测试 `320 passed, 193 deselected`（21.32 秒）。原项目 `.venv` 未被重新安装或替换。此批仅提交配置、锁定来源及记录，图表和请求层源代码不在本提交中改变；远端恢复结果推送后登记。

来源修复 `0453d7a` 的 [Actions 42168288298](https://github.com/XunAn523/XunTradeAgent/actions/runs/42168288298) 八项任务全部成功，包含实际 Kafka 用例及原图表性能。后续图表负载超标独立记录在 S08，不将其归为依赖安装失败。

## G01 模式启动与进程归属补强

原 Windows 脚本无条件启动发布/撮合，漏了版本回测与恢复，并可能按全局模块名误认另一份检出。新跨平台 `scripts.worker_runtime` 与 API 共用模式配置，补齐五类组件及依赖组，清除对 Kafka/ClickHouse 地址的额外强制覆盖。`--check` 不连库、不创建登记或进程、不输出凭据。真实启动按检出/模块串行，登记 PID、创建时刻、解释器及配置/源码摘要，重复启动复用同一进程；源码或配置变动要求先停止旧版本，PID 复用和未登记进程不能被接管或停止。POSIX venv 符号链接保留，避免误启动基础解释器。

| 检查 | 证据 |
| --- | --- |
| 演示/研究/F1/Paper | 计划分别为零、一、二及按条件五个 worker；Paper 路由后端不全明确失败 |
| 新依赖缺失 | 指明所需组，不以进程已创建冒称可运行 |
| 本机 PowerShell | API 和 worker 均使用项目 Python，Check 输出计划，不改变服务 |
| 真实独立子进程 | 同模块两份检出互不混淆；重复调用一份进程；保留项目 sys.executable/sys.prefix；创建时间不符拒绝停止；代码/设置改变拒绝复用；测试只停止自己创建的空闲进程 |
| 真实 PG 研究就绪 | 新测试库通过新启动器运行版本回测和 F1 的实际持续循环，由真实心跳达到 RESEARCH ready；重复启动仍是原进程，最后按归属清理 |

最初八项通过（1.54 秒），跨检出/解释器补强九项通过（2.21 秒），基础回归 `325 passed, 193 deselected`（18.33 秒）。增加源码摘要与实际持续 worker 后，最终配置/启动/健康相关 `17 passed`（20.01 秒）。未启动或停止原应用服务，也未改原数据库。本批为本记录所在提交，远端结果随后登记；G01 的完整 Paper/Flink/ClickHouse 部署仍在 S07 联合链路验收，未据研究模式将整体 G01 标为通过。操作方式见[启动合同](../../worker-startup.md)。

启动器提交 `6faf29c` 的 [Actions 42171389065](https://github.com/XunAn523/XunTradeAgent/actions/runs/42171389065) 八任务全部成功。后续新增第九项真实 Flink/Paper 必需任务，其验收记录在 [S07](07-paper-loop-and-recovery.md)，未完成之前不以单独组件替代联合结果。
