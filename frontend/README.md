# XunTradeAgent Frontend

此前端工作区提供 XunTradeAgent 的行情、自选、Agent 研究、因子、策略、回测和 Paper 界面。F1 模板研究、独立报告、指定修订发布、因子引用及版本回测已接通；可用性取决于后端配置与数据。自动 Paper 闭环和全量前端性能继续按优化文档实施。

策略页提供单次研究评估，输入指定发布修订、快照和模拟持仓后显示实际结果、固定因子上下文或不可计算原因；支持按运行 ID 读取历史。

因子页展示来源的研究能力，终端按用途能力禁用未获授权的订单操作；服务端在创建时再次校验当前权限。规则及输入预检见[数据用途说明](../docs/development/data-use-and-preflight.md)。

`/market` 已接入只读数据中台 API：页面先读取已启用的 Provider，再搜索后端 Catalog 中已审核的标的，最后按 Provider 支持的规范周期读取 K 线。它不会向浏览器暴露或拼接 Provider 私有参数，也不会使用 `REFRESH` 绕过后端缓存策略。

市场图表直接渲染 `CanonicalMarketBar` 的开高低收、成交量和成交额：滚轮可按鼠标位置缩放，左键拖拽可平移，工具栏可绘制趋势线或水平价格线。图形标注只保留在当前浏览器页面，不会写入后端或影响交易信号。

## 启动

先启动后端：

```powershell
cd ..\backend
uv sync --locked --extra dev
uv run --no-sync uvicorn apps.api.src.main:app --app-dir . --reload
```

在本目录启动前端：

```powershell
Copy-Item .env.example .env
pnpm install --frozen-lockfile
pnpm dev
```

默认 API 地址为 `http://127.0.0.1:8000`，可在 `.env` 中设置：

```text
VITE_API_BASE_URL=http://127.0.0.1:8000
```

打开 Vite 输出的地址后，可访问：

- `/workspace`：产品总览与功能导航
- `/market`：真实 Provider、Catalog 标的与规范 K 线；当前 MVP 可搜索 `600519`、`000001`
- `/watchlist`：自选、分组与关联行情。
- `/research`：两阶段 Agent 分析与运行事件。
- `/strategies`：用户策略草稿、校验、修订发布及路由绑定。
- `/factors`：F1 配置预检、持久任务、候选比较、独立报告、因子修订及引用。
- `/backtests`：版本化独立任务、原留出复现/探索、费用账本及原始报告下载。
- `/terminal`：Paper 下单与订单读取界面。
- `/paper`：Paper 订单记录。

当前东财 Provider 的质量等级为 `DISPLAY_ONLY`，Agent 另有观察分析模式。来源用途及研究、Paper 的允许范围由服务端检查，统一规则仍见[第三步方案](../docs/development/optimization/03-documentation-and-data-policy.md)。

## 因子挖掘工作台

`/factors` 分为完整配置与预检、任务历史、候选比较和因子修订库，显示冻结样本、实际阶段、已登记资源和取消结果。报告区分训练、选择验证、最终留出和成本曲线，发布服从服务端对明确修订及独立报告的检查。策略引用及值序列按需读取，归档引用保留。任务在慢响应下不重叠轮询，终态停止，切换任务拒绝迟到响应。

首版以单标的时序因子为验收范围；截面因子和多因子组合列为扩展阶段。接口中的缺失指标应显示不可计算原因，不能格式化为 0。任务刷新恢复、取消、分页和轮询遵循服务端合同。

详细范围见[因子挖掘功能设计](../docs/architecture/factor-mining.md)，实施见[FM01 至 FM10](../docs/development/optimization/05-factor-runtime-consistency.md)，交互验收见[专项清单](../docs/development/factor-mining-acceptance.md)。

## 授权复用

第三方授权复用登记见仓库根目录的 [THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md)。
