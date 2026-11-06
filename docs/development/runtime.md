# 开发环境与验证入口

后端统一由 uv 0.13.7 和 `backend/uv.lock` 管理，项目 Python 基线为 3.11。前端使用 Node 24.14.1、pnpm 10.33.0 和现有锁文件，版本同时记录在根目录 `.tool-versions`。Windows 启动脚本只调用项目 `.venv`。

锁文件使用官方 `https://pypi.org/simple` 及 `files.pythonhosted.org` 分发地址，保留包版本和 SHA-256。原镜像在 CI 下载单个 wheel 时返回 403，已核对全部分发元数据后切换来源；不要以忽略锁或关闭哈希/TLS 检查解决下载问题。

## 后端安装和运行

安装所需版本的 uv 后，在 `backend` 执行：

```powershell
uv sync --locked --extra dev
.\.venv\Scripts\python.exe -m pytest -q -m "not browser"
.\scripts\start_local_api.ps1 -Check
.\scripts\start_local_api.ps1
```

Linux 使用 `.venv/bin/python` 或 `uv run --no-sync python`。`--locked` 检查声明与锁文件一致；修改依赖后执行 `uv lock`，同时提交声明和锁文件。

依赖锁包含可选组，基础安装不会安装 Torch、存储或事件依赖。按任务启用：

```powershell
uv sync --locked --extra dev --extra storage --extra events
.\scripts\start_local_workers.ps1 -Check
.\scripts\start_local_workers.ps1
```

启动脚本按当前模式启动实际需要的发布、撮合、回测、F1 和恢复 worker，`-Check` 展示无凭据清单；进程归属、两平台命令及停止方式见[独立 worker 启动](worker-startup.md)。AlphaMaster 新搜索仍为 NOT_ENABLED，安装 `alphamaster` 可选依赖不代表启用或正式支持；F1 当前使用模板引擎。锁文件使用官方 HTTPS PyPI 分发及制品摘要。

## 配置来源

开发默认允许读取白名单内的 `backend/.env.local` 和 Windows 用户环境；进程显式配置优先，显式空值可禁用用户环境回退。

设置 `XUNTRADE_LOAD_LOCAL_CONFIG=0` 后，不读取本地文件及注册表。测试公共配置在导入应用之前禁用回退，并切到内存后端、关闭行情事实写入和真实模型配置。专用集成测试通过 `XUNTRADE_TEST_DATABASE_URL` 显式注入数据库，不沿用用户 `DATABASE_URL`。

开关支持 `0`、`1`、`false` 和 `true`，拼写错误直接报错。部署应禁用开发回退，只注入该部署需要的配置。

## 前端

在 `frontend` 执行：

```powershell
pnpm install --frozen-lockfile
pnpm build
pnpm dev
```

API 地址由 `VITE_API_BASE_URL` 配置。后端运行日志位于被 Git 忽略的 `backend/var/runtime/`。

## 浏览器与数据库验收

先为本机 `xuntradeagent_test_*` 数据库执行项目迁移并安装前端依赖，再在 `backend` 执行：

```powershell
uv sync --locked --extra dev --extra storage --extra browser
uv run --no-sync python -m playwright install chromium
$env:XUNTRADE_TEST_DATABASE_URL = 'postgresql://<test-role>:<test-password>@127.0.0.1:<port>/xuntradeagent_test_browser'
$env:XUNTRADE_BROWSER_CHANNEL = 'chromium'
$env:XUNTRADE_BROWSER_PORT = '5173'
uv run --no-sync python -m pytest -q tests/e2e/test_strategy_authoring_browser.py
```

测试只启动和关闭自己的服务。Windows 可使用已安装的 Edge，即默认 `msedge` 通道。5173 模式验证默认来源白名单；未指定端口时使用空闲测试端口及显式白名单。

## CI

`.github/workflows/ci.yml` 包含 Ubuntu 与 Windows 后端、前端构建、独立 PostgreSQL/浏览器和 ClickHouse 来源隔离任务。基础任务不连接真实行情、模型或研究库。第三方 Action 固定提交，uv、Node 与 pnpm 固定版本；PostgreSQL 任务执行空库迁移、快照与策略求值集成以及浏览器保存和评估验收。

[完整优化与验收](optimization/complete-optimization-plan.md) · [第二步方案](optimization/02-runtime-dependencies-and-ci.md)
