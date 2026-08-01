# XunTradeAgent Frontend

当前目录提供 XunTradeAgent 的纯前端产品原型。所有页面使用本地 fixture，不调用后端、行情、Agent、MCP、SSE、WebSocket 或交易服务。

## 启动

```powershell
pnpm install
pnpm dev
```

打开 Vite 输出的本地地址后，可访问：

- `/workspace`：产品总览与功能导航
- `/market`：多市场行情与数据来源选择（数据中台投影预览）
- `/watchlist`：跨市场自选资产
- `/research`：Agent 研究过程演示
- `/strategies`：自动化策略登记与 TradeSignal 记录
- `/factors`：按已登记策略选择的因子与回测报告
- `/terminal`：MT5 风格的 Paper 交易终端
- `/paper`：Paper 订单审计阅读器

`/workspace` 是默认路由。页面上的“播放”“批准”和“提交”相关控件只改变内存中的演示状态，不会产生订单。

## 授权复用

第三方授权复用登记见仓库根目录的 [THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md)。
