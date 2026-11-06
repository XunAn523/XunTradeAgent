# 第二步 统一运行环境与持续集成

目标是让 API、工作进程、测试和前端构建使用明确的环境，并能在没有本机注册表、历史依赖和真实账户配置的机器上重复验证。

## 初始现状与影响

`backend/pyproject.toml` 要求 Python ≥3.11，本机默认 `python` 实际为 3.10，而已有测试在显式指定 Python 3.11 时通过。`start_local_api.ps1` 和 `start_local_workers.ps1` 直接调用 `python`，可能选到不满足项目要求的解释器。

前端已有 `pnpm-lock.yaml`。本次首次构建因本地 TypeScript 入口缺失而失败，按锁文件重建 `node_modules` 后恢复。后端目前没有依赖锁文件，`dev` 依赖也没有显式声明 API 测试使用的 `httpx`。`.github/workflows` 目前只有占位文件。

配置加载会读取 `backend/.env.local` 以及 Windows 用户环境。测试如果没有显式隔离，就可能继承 PostgreSQL、ClickHouse 或外部模型配置。

当前环境已使用 `uv.lock`、统一解释器、隔离配置和强制真实服务 CI；详见本步验收。G08 模型传输使用可取消的异步 HTTP 后，`httpx` 从 dev 组移至运行依赖，锁定版本仍为 0.28.1，其他解析包版本不变。基础安装就包含模型客户端，不再依赖安装测试 extras 才能运行该适配；运行时仍默认使用 deterministic，安装依赖不会启用或调用远程模型。

## 涉及代码

- `backend/pyproject.toml` 与拟新增的后端锁文件。
- `backend/scripts/start_local_api.ps1`、`backend/scripts/start_local_workers.ps1`。
- `backend/apps/market_gateway/config.py`、`backend/platforms/shared/runtime/database.py`。
- `backend/apps/strategy_service/bootstrap.py`。
- `frontend/package.json`、`frontend/pnpm-lock.yaml`。
- `.github/workflows/` 与后端测试公共配置。

## 实施顺序

1. 在 `backend/.venv` 创建满足项目要求的解释器环境。启动脚本解析该环境中的 Python，启动前检查版本并输出解释器路径；API 和全部 worker 共用同一选择逻辑。
2. 选择一种后端锁定方案，并固定锁定工具版本。锁文件覆盖基础开发环境，以及存储、事件和 AlphaMaster 各可选依赖组；开发安装和 CI 必须使用同一解析结果。
3. 将 `httpx` 加入测试依赖，检查全新安装能否独立收集并执行测试。
4. 为本地配置加载增加显式开关，例如拟新增的 `XUNTRADE_LOAD_LOCAL_CONFIG=0`。测试与 CI 禁用 `.env.local` 和注册表回退，避免靠逐个覆盖变量维持隔离。
5. 在前端声明所采用的包管理器版本，并在项目说明和 CI 中固定 Node 与 pnpm 基线。继续使用 `pnpm install --frozen-lockfile`。
6. 增加后端测试和前端生产构建 CI。最初使用一个主平台作为合并检查，再补 Windows 启动脚本冒烟检查。
7. 对需要数据库的测试增加明确标记和独立任务。PR 的基础检查不依赖真实模型密钥、GPU、用户数据库或外部行情在线响应。

本机现有数据和配置保持原位置。项目环境重建应只操作项目虚拟环境及构建依赖。

## 环境分层

| 环境 | 用途 | 依赖 |
| --- | --- | --- |
| 基础开发与单元测试 | 编辑器、API 契约、确定性逻辑 | Python 基础及开发依赖，前端依赖 |
| 持久化集成 | 快照、策略、订单、事务 | 独立 PostgreSQL、Redis，按场景启用存储依赖 |
| 事件集成 | Outbox、闭合行情事件、撮合 | Kafka、事实投影及独立测试数据 |
| AlphaMaster | 公式求值和训练 | 单独启用的重型依赖与参考引擎版本 |

## 基础测试配置

在配置隔离开关落地前，运行现有测试时至少显式设置下列环境。开关落地后仍保留业务模式声明，避免测试行为随默认值改变。

```powershell
$env:CATALOG_BACKEND = 'seeded'
$env:WATCHLIST_BACKEND = 'memory'
$env:MARKET_CACHE_BACKEND = 'memory'
$env:MARKET_FACT_STORE = 'disabled'
$env:MARKET_INGESTION_BACKEND = 'disabled'
$env:AGENT_RUN_BACKEND = 'memory'
$env:AGENT_ANALYSIS_ENGINE = 'deterministic'
$env:TRADING_STATE_BACKEND = 'memory'
$env:MVP_RESEARCH_BACKEND = 'memory'
$env:STRATEGY_STATE_BACKEND = 'memory'
.\.venv\Scripts\python.exe -m pytest -q
```

这里的策略配置名为已有的 `STRATEGY_STATE_BACKEND`。拟新增的本地配置开关在实现前不能作为现有命令使用。

## 验证与验收

- [ ] 全新检出能按文档创建环境并执行测试，不借用全局已安装包。
- [ ] 默认 `python` 为 3.10 时，启动脚本仍选择项目解释器；项目环境缺失时明确报告准备步骤。
- [ ] 在预先配置真实数据库和模型变量的 Windows 机器上，隔离测试仍不连接这些服务。
- [ ] 后端现有 75 项基线测试及新增回归场景通过；数量变化时报告实际数量。
- [ ] 前端冻结锁文件安装、类型检查和生产构建通过。
- [ ] 修改依赖声明但未更新锁文件时 CI 失败。
- [ ] 必需 CI 任务失败时不能把该提交认定为完成对应优化。

## 交付与回退

按“解释器入口”“依赖锁定”“配置隔离”“CI”分批交付。锁文件与依赖声明同批更新；新增配置开关保留本地开发兼容默认值。回退时恢复上一套依赖声明、锁文件和入口脚本，避免混用新旧解析结果。

[返回路线图](README.md) · [上一步](01-strategy-save-and-cors.md) · [下一步](03-documentation-and-data-policy.md)
