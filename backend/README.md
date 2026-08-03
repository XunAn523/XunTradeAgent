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

东财数据仅用于展示；它不会写入 K 线数据库，也不能用于回测、Agent 信号或 Paper 交易。
