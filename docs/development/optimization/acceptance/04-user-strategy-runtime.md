# 第四步自定义策略执行验收记录

日期：2026 年 11 月 6 日。主步骤实施中。当前批覆盖 S04.1 至 S04.5 及 S04.6 单次评估界面；因子修订引用依赖第五步，未认定通过。

| 条目 | 实际证据 |
| --- | --- |
| 语义与编译 | 退出优先、冲突、反向和禁用空头固定样例通过；字符串规则同样受类型、方法、参数、节点和深度限制 |
| 指标与数值 | EMA/SMA 初始化、ATR/RSI Wilder、交叉、偏移、预热、除零、保护方向和预算场景通过；非支持输入明确失败 |
| 时间隔离 | 修改未来行情后历史规则、动作、目标和表达式摘要不变；决策时点之前只有 5 根时仍要求预热，不借用快照后续数据 |
| 发布修订 | 保存、校验、发布后执行固定 revision；随后将草稿改成错误文本不影响已发布运行，未发布修订不能执行 |
| 持久化 | PostgreSQL 建库和 26 条迁移后保存输入、输出和版本引用；服务重建仍读到同一结果；重复及并发新请求只有一个业务运行 |
| 数据用途 | 当前权限收紧后阻止新增求值，历史运行继续读取；研究结果不扩大 Paper 通道 |
| 浏览器 | 两种默认 5173 来源完成发布、评估和结果读取，包含 API 重启后历史结果读取；截图在忽略的本机验收目录 |

本批实现身份为本记录所在代码提交。本机后端 160 passed、1 skipped、1 deselected，6.91 秒；浏览器 1 passed，13.35 秒，内部覆盖两种默认来源与四次 API 重启；前端 TypeScript 和生产构建通过。ClickHouse 已在第三步独立 CI 验证，本命令未启用；浏览器另行执行。新批次远端 CI 待推送后补录。研究信号始终带可空 `stop_loss_price`，不把原始数值或目标敞口当成订单数量。

未完成：S04.6 的指定因子修订引用与第五步重算联合验收；S04 主步骤待该项完成后再判定。可选 AlphaMaster、F2/F3 和自动 Paper 不在本批通过范围。

基础求值实施提交 `380cd85` 的 [Actions 42064269981](https://github.com/XunAn523/XunTradeAgent/actions/runs/42064269981) 五个任务全部成功，包括 Linux/Windows 基础、前端、PG/浏览器和 ClickHouse；S04.1 至 S04.5 及单次评估界面通过。主步骤继续等待因子修订引用。

复验入口：`backend/tests/contract/test_user_strategy_evaluator.py`、`backend/tests/integration/test_user_strategy_runtime.py` 和 `backend/tests/e2e/test_strategy_authoring_browser.py`。输入、版本和规则清单见[研究求值合同](../../user-strategy-runtime.md)。
