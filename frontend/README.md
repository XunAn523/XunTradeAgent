# XunTradeAgent Frontend

此前端工作区提供 XunTradeAgent 的产品界面。除市场行情页外，其余页面仍为纯前端演示；它们不会调用 Agent、MCP、SSE、WebSocket 或交易服务。

`/market` 已接入只读数据中台 API：页面先读取已启用的 Provider，再搜索后端 Catalog 中已审核的标的，最后按 Provider 支持的规范周期读取 K 线。它不会向浏览器暴露或拼接 Provider 私有参数，也不会使用 `REFRESH` 绕过后端缓存策略。

市场图表直接渲染 `CanonicalMarketBar` 的开高低收、成交量和成交额：滚轮可按鼠标位置缩放，左键拖拽可平移，工具栏可绘制趋势线或水平价格线。图形标注只保留在当前浏览器页面，不会写入后端或影响交易信号。

## 启动

先启动后端：

```powershell
cd ..\backend
python -m pip install -e ".[dev]"
uvicorn apps.api.src.main:app --app-dir . --reload
```

在本目录启动前端：

```powershell
Copy-Item .env.example .env
pnpm install
pnpm dev
```

默认 API 地址为 `http://127.0.0.1:8000`，可在 `.env` 中设置：

```text
VITE_API_BASE_URL=http://127.0.0.1:8000
```

打开 Vite 输出的地址后，可访问：

- `/workspace`：产品总览与功能导航
- `/market`：真实 Provider、Catalog 标的与规范 K 线；当前 MVP 可搜索 `600519`、`000001`
- `/watchlist`：跨市场自选资产演示
- `/research`：Agent 研究过程演示
- `/strategies`：自动化策略登记与 TradeSignal 演示
- `/factors`：因子与回测报告演示
- `/terminal`：MT5 风格的 Paper 交易终端演示
- `/paper`：Paper 订单审计阅读器演示

当前东财 Provider 的质量等级为 `DISPLAY_ONLY`：只可用于市场页面展示，不能作为回测、Agent 决策或交易输入。

## 授权复用

第三方授权复用登记见仓库根目录的 [THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md)。
