# XunTradeAgent Backend

当前实现是数据中台 M0–M1：A 股 `eastmoney_public` Provider、严格格式转换、Catalog、Redis TTL 缓存、4 小时派生和 FastAPI 市场接口。

EastMoney 的公开行情 CDN 可能对个别编号节点（如 `82.push2`）直接断连。Provider 使用经验证的 `push2delay` 镜像优先、固定备用镜像回退、低并发与一次退避重试；不会修改系统 DNS、关闭防火墙或规避访问控制。

## 本地运行

```powershell
cd backend
python -m pip install -e ".[dev]"
uvicorn apps.api.src.main:app --app-dir . --reload
```

默认 `MARKET_CACHE_BACKEND=memory`，方便无基础设施调试。启动 Redis 后设定：

```powershell
$env:MARKET_CACHE_BACKEND='redis'
$env:REDIS_URL='redis://localhost:6379/0'
uvicorn apps.api.src.main:app --app-dir . --reload
```

`InstrumentCatalog` 默认使用两个本地种子标的，便于无基础设施调试。启动 PostgreSQL 后可切换为权威参考数据，并同步东财公开清单中的沪深北 A 股标的：

```powershell
cd ..
docker compose -f infra/compose/compose.yaml up -d postgres redis
cd backend
python -m scripts.migrate
python -m scripts.sync_cn_equity_catalog
$env:CATALOG_BACKEND='postgres'
$env:MARKET_CACHE_BACKEND='redis'
uvicorn apps.api.src.main:app --app-dir . --reload
```

PostgreSQL 只包含标的、映射、日历、交易规格、Provider 能力与查询审计摘要；迁移中没有 K 线事实表。

目录同步先完整拉取并校验 A 股快照，再在一个事务中写入 `instruments`、`symbol_mappings` 与 `instrument_trading_specs`。若有效标的少于 3,000 条会拒绝写入；可先运行 `python -m scripts.sync_cn_equity_catalog --dry-run` 验证上游响应。同步会关闭旧的东财映射有效期而不删除历史标的，以保留映射审计轨迹。

若在 WSL 中执行且只安装了 PostgreSQL 客户端，可使用 `python3 -m scripts.sync_cn_equity_catalog --psql`。该模式通过本机 `psql` 的 `COPY` 协议执行相同的原子同步，不需要在 WSL 额外安装 Python 数据库驱动。

开发前端默认可从 `http://127.0.0.1:5173` 或 `http://localhost:5173` 调用只读市场接口；部署环境必须通过 `CORS_ALLOWED_ORIGINS` 显式配置允许的来源。`MARKET_CACHE_BACKEND=redis` 时，缓存、单飞锁、令牌桶和熔断状态均由 Redis 在多实例之间协调；内存模式只用于本地开发与单元测试。

接口：

- `GET /healthz`
- `GET /readyz`
- `GET /v1/market/providers`
- `GET /v1/market/instruments?provider_id=eastmoney_public&query=600519`
- `GET /v1/market/bars?provider_id=eastmoney_public&instrument_id=EQUITY:CN.SSE:600519&timeframe=5m&limit=120`

## 自选接口

自选标的以统一 `instrument_id` 保存，报价读取时由标的关联的 Provider 刷新；收藏记录不会随页面刷新而丢失。

- `GET /v1/watchlist/items`
- `POST /v1/watchlist/items`，请求体：`{"instrument_id":"EQUITY:CN.SSE:600519","provider_id":"eastmoney_public"}`
- `PATCH /v1/watchlist/items/{instrument_id}`，请求体：`{"group_id":"<uuid>"}`；传 `null` 归入未分类
- `DELETE /v1/watchlist/items/{instrument_id}`
- `GET /v1/watchlist/groups`
- `POST /v1/watchlist/groups`、`PATCH /v1/watchlist/groups/{group_id}`，请求体：`{"name":"成长科技"}`
- `DELETE /v1/watchlist/groups/{group_id}`；删除板块仅清空归类，不删除其中标的

执行 `python -m scripts.migrate` 后，`CATALOG_BACKEND=postgres` 会默认启用 `WATCHLIST_BACKEND=postgres`，将自选写入 PostgreSQL。无 PostgreSQL 的本地启动仍使用进程内存回退，方便前端开发但重启后不保留收藏。

东财数据仅用于展示；它不会写入 K 线数据库，也不能用于回测、Agent 信号或 Paper 交易。

## Agent 两阶段分析与审计

执行 `python -m scripts.migrate` 时必须包含 `0006_agent_analysis_artifacts.sql`。该迁移会持久化每份 Agent 输入快照的完整规范化 K 线，并以追加方式保存 Stage 1、Stage 2、策略路由、语义校验和模型审计记录。运行时也会在本地 `backend/var/agent_audit/` 生成 JSON 审计副本；该目录被 Git 忽略。

默认 `AGENT_ANALYSIS_ENGINE=deterministic`，使用 PA 风格确定性回退引擎，但仍按独立 Stage 1/Stage 2 编排、校验和审计。接入任一 OpenAI 兼容模型服务时设置：

```powershell
$env:AGENT_ANALYSIS_ENGINE='openai_compatible'
$env:AGENT_LLM_BASE_URL='https://<provider>/v1'
$env:AGENT_LLM_API_KEY='<local-secret>'
$env:AGENT_LLM_MODEL='<model-name>'
# Optional: 45 seconds and two retries are defaults.
$env:AGENT_LLM_TIMEOUT_SECONDS='45'
$env:AGENT_LLM_MAX_RETRIES='2'
# auto is the default; PA_Agent's Tencent DeepSeek Flash route uses prompt_only.
$env:AGENT_LLM_JSON_MODE='auto'
```

多个模型通过注册表接入和切换；注册表只引用密钥环境变量，不能包含明文 `api_key`。例如：

```powershell
$env:AGENT_LLM_PROVIDERS_JSON='[
  {"provider_id":"pa_deepseek_flash","adapter":"openai_compatible","base_url":"https://copilot.tencent.com/v2","model":"openclaw_wb/deepseek-v4-flash","api_key_env":"PA_DEEPSEEK_FLASH_API_KEY","json_mode":"auto"},
  {"provider_id":"another_openai_model","adapter":"openai_compatible","base_url":"https://example.com/v1","model":"model-id","api_key_env":"ANOTHER_LLM_API_KEY"}
]'
$env:AGENT_LLM_ACTIVE_PROVIDER='pa_deepseek_flash'
```

运行创建接口可传 `model_provider_id` 覆盖默认模型；省略时使用 `AGENT_LLM_ACTIVE_PROVIDER`。`GET /v1/capabilities` 仅返回可用模型的非敏感元数据和密钥是否已配置。新协议适配器可通过 `ModelProviderEngineFactory.register_adapter()` 注册，不影响 Agent 的两阶段、校验和审计契约。

LLM 路径严格执行“市场诊断 → 策略文件路由与历史经验 → 交易决策”。所有输入均为数据中台的规范化闭合 K 线；Stage 2 的 JSON 会校验来源权限、K 线引用、止损字段（字段必须存在且可为 `null`）、可选止盈、方向价格关系与首个止盈的风险收益比。`POST /v1/workspaces/{workspace_id}/incremental-runs` 是数据中台在产生新闭合 K 线后调用的增量入口；未传 `parent_run_id` 时会自动绑定同数据源、同标的、同周期的最近完成运行。
