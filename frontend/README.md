# XunTradeAgent Frontend

此前端工作区提供 XunTradeAgent 的行情、自选、Agent 研究、因子、策略、回测和 Paper 界面，各主要页面已有相应后端 API 调用。功能是否可用取决于后端配置、数据和引擎能力；因子修订引用、完整因子挖掘及自动 Paper 闭环仍按优化文档实施。

策略页已增加单次研究评估表单，输入指定发布修订、快照和模拟持仓后显示真实结果或不可计算原因；支持按运行 ID 读取历史。因子修订引用与完整因子挖掘继续按实施文档推进。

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
- `/factors`：基础因子搜索、可选 AlphaMaster 进度及候选管理。
- `/backtests`：因子或策略回放与结果。
- `/terminal`：Paper 下单与订单读取界面。
- `/paper`：Paper 订单记录。

当前东财 Provider 的质量等级为 `DISPLAY_ONLY`，Agent 另有观察分析模式。来源用途及研究、Paper 的允许范围由服务端检查，统一规则仍见[第三步方案](../docs/development/optimization/03-documentation-and-data-policy.md)。

## 因子挖掘工作台

继续扩展现有 `/factors` 页面，形成任务配置、历史、候选评价和因子库。目标新增数据预检、时间分段、模板与预算选择、独立报告、去重关系及指定修订发布。训练、选择验证、最终留出和组合回测分别展示，不用进度 100% 表示因子有效。

首版以单标的时序因子为验收范围；截面因子和多因子组合列为扩展阶段。接口中的缺失指标应显示不可计算原因，不能格式化为 0。任务刷新恢复、取消、分页和轮询遵循服务端合同。

详细范围见[因子挖掘功能设计](../docs/architecture/factor-mining.md)，实施见[FM01 至 FM10](../docs/development/optimization/05-factor-runtime-consistency.md)，交互验收见[专项清单](../docs/development/factor-mining-acceptance.md)。

## 授权复用

第三方授权复用登记见仓库根目录的 [THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md)。
