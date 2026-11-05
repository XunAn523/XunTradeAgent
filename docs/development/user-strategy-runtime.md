# 用户策略研究求值合同

第四步按两批交付。当前实现基础 DSL 的单次研究求值与持久化；指定因子修订的引用与重算在第五步联合验收，主步骤暂不标为全部通过。

## 版本及输入

源语言仍为 `schema_version="python_strategy.v1"`，新静态编译器为 `python_strategy.v2`，标准表达式为 `strategy-expression-v1`，求值器为 `user-strategy-evaluator-v1`，规则语义为 `exit-first-target-exposure-v1`。旧 v1 发布修订保持原文和哈希，可在运行时按明确记录的求值器解释；不支持的旧表达式返回失败，不改写历史修订。

只接受已发布修订和当前获授权、带来源证明的固定快照。策略 scope 的标的、资产、周期和 `data_profile_id` 必须与快照一致。决策时间过滤掉尚未闭合的行情；持仓数量、现金、上下文版本及待成交订单来自显式输入。持仓上下文不能来自决策时点之后。第一版遇到待成交订单返回 `PENDING_ORDERS_REQUIRE_RECONCILIATION`，不猜测成交结果。

研究评估输出目标敞口，`order_quantity=null`。不创建订单，`ACTIVE` 和策略通道绑定不扩大来源用途。Paper 自动路由由第七步验收。

## 表达式及指标

白名单 AST 编译为有类型的内部表达式，解释器不导入或执行源程序。支持有限数值常量、算术、比较、布尔短路、负号、直接 `ctx` 方法；未知节点、动态参数、私有属性、容器和外部调用明确拒绝。每个表达式最多 128 个 AST 节点、深度 16、源码 6000 字符，回看参数最大 1000；运行最多 50000 根行情与 500000 次计费操作。幂运算只接受受限的字面量指数，数值非有限或除零返回不可计算。

| 方法 | 参数与首版语义 |
| --- | --- |
| `ctx.open/high/low/close/volume` | 当前闭合值；也可调用并传 0 至 1000 的历史偏移，不能用负数读取未来；volume 缺失不能补成零 |
| `ctx.position` 或 `ctx.position()` | 本次输入的持仓数量，不读取 Broker |
| `ctx.sma(n)` | n 个闭合收盘价的算术平均，至少 n 根 |
| `ctx.ema(n)` | 第 n 根用 SMA(n) 初始化，再按 alpha=2/(n+1) 递推，至少 n 根 |
| `ctx.atr(n)` | 真实波幅采用高低价及前收盘的最大距离，n 个波幅均值初始化，再按 Wilder 递推，至少 n+1 根 |
| `ctx.rsi(n)` | n 个收益变化的平均上涨/下跌初始化，再按 Wilder 递推；全平为 50、无下跌为 100，至少 n+1 根 |
| `ctx.crosses_above(a,b)` | 前一根 a≤b 且本根 a>b；需要两个时点都可计算 |
| `ctx.crosses_below(a,b)` | 前一根 a≥b 且本根 a<b；不能用当前单次大小比较代替交叉 |

规则结果必须是布尔值，保护价格必须是数值或 null。四条规则共同完成预热后才产生有效决策。`LIMIT` 要求明确的 `limit_price` 表达式。止损、止盈价格必须为正，并与目标方向和决策价相符。无敞口时保护字段为空；`stop_loss_price` 始终存在。

## 冲突与持仓

1. 已持多且退出多头成立时目标为零；已持空且退出空头成立时目标为零。这两种退出优先于新增敞口和反向入场。
2. 同时满足两个入场条件时为 `ENTRY_CONFLICT`，目标为零。
3. 单一入场条件产生正或负目标敞口，幅度来自 portfolio；允许从另一方向直接给出反向目标。
4. `allow_short=false` 不产生新增空头，结果标识 `SHORT_DISABLED`；已有空头仍可退出。
5. 无触发时标识 HOLD，从持仓市值/权益计算现有敞口并限制到策略上限。此处是目标，不代表该目标已经成交。

预热不足、数值不可计算、保护价格错误、超出预算分别带稳定原因返回 `UNAVAILABLE`。不支持的已发布旧表达式记为 `FAILED/COMPILE_REJECTED`，不能显示为成功。

## API 与界面

- `POST /v1/user-strategies/{id}/revisions/{revision}/evaluate`：必传 `Idempotency-Key`，请求含 `snapshot_id`、可空 `as_of`、`position`（version、quantity、cash，可选 context_id、as_of 和 pending_orders）。
- `GET /v1/user-strategies/evaluation-runs/{run_id}`：读取持久化输入引用及结果，权限收紧后历史记录仍可读。

运行记录绑定发布修订哈希、快照哈希、决策 K 线、用途证明、持仓上下文、执行器、表达式摘要和业务结果。同输入及并发重复请求返回同一运行；相同幂等键配不同输入明确拒绝。

策略页选择具体修订、快照、时间和模拟持仓，显示状态、目标及不能计算的原因，并可通过运行 ID 读取历史。切换策略时取消原页面请求。表单不会替用户挑选行情或授权 profile；可从快照 API 返回的 provenance 获取匹配的 profile ID 后编写策略。

持久化求值需要 PostgreSQL、storage 依赖组与最新迁移 `0026`。`USER_STRATEGY_EVALUATION_ENABLED` 默认为 1，置 0 可停止新求值，历史结果继续读取。独立测试与浏览器安装使用 `uv sync --locked --extra dev --extra storage --extra browser`。

验收与剩余工作见[第四步记录](optimization/acceptance/04-user-strategy-runtime.md)。
