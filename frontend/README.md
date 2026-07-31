# XunTradeAgent Frontend

当前目录提供 LangAlpha 风格的纯前端视觉基线。所有页面使用本地 fixture，不调用后端、行情、Agent、MCP、SSE、WebSocket 或交易服务。

## 启动

```powershell
pnpm install
pnpm dev
```

打开 Vite 输出的本地地址后，可访问：

- `/workspace`：工作区与线程
- `/research`：Agent 研究过程演示
- `/market`：静态市场画布
- `/factors`：因子和回测报告
- `/terminal`：MT5 风格的 Paper 交易终端
- `/paper`：Paper 订单审计阅读器

`/research` 是默认路由。页面上的“播放”“批准”和“提交”相关控件只改变内存中的演示状态，不会产生订单。

## 授权复用

LangAlpha 的视觉与结构复用登记见仓库根目录的 [THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md)。阶段一保留经授权的 LangAlpha 视觉基线；阶段二替换为 XunTradeAgent 品牌与交易研究语义。
