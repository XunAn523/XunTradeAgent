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
