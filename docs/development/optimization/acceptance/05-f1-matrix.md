# F1 逐项验收矩阵

日期：2026-11-06。状态：通过，范围限定于下述 F1 模板协议。主记录见 [S05](05-factor-mining.md)；本矩阵用于集中定位实际证据，历史批次中的“未完成”按其提交时点解释。

## 范围、环境与通过边界

F1 首版范围为单标的、普通沪市主板日频现金模型，使用已授权、已冻结且有匹配交易日历、RAW/CNY/LAST/SHARE 证明的输入。模板为 MOMENTUM、EMA_SPREAD、MEAN_REVERSION、VOLATILITY、PRICE_VOLUME，默认有限组合 18 次。训练/选择验证/最终留出分开，成本采用 `cash-equity-execution-v1`，重放为 `cash-equity-backtest-v2`，运行证明为 `owned-process-db-clock-admission-v3`。

技术样例为 300 根 `CONTROLLED_F1_FIXTURE` 日线和显式测试会话，包含真实计算、前向标签、费用和成交约束；测试会话由工作日构造，不当作实际交易所节假日或市场收益证据。基础数值样例使用 TECHNICAL_TEST，正式发布另要求 FORMAL_RESEARCH 和完整独立报告。

验证环境为锁定的 Python 3.11、Node 24.14.1、pnpm 10.33.0；专用 PG 16、文件产物、原生隔离 Kafka 3.8、Edge/Playwright。CI 另覆盖 Linux、Windows、真实 PG/浏览器、ClickHouse 和 Kafka 六个任务。测试均禁用本机凭据及配置回退，原有研究库未执行迁移或故障注入。

AlphaMaster 为 NOT_ENABLED，只保留旧报告读取；依赖安装或 runtime READY 不升级其协议状态。F2 截面/PIT 和 F3 组合/增量仍未启用。Paper 自动路由和全量前端性能属于 S07/S08，不据本矩阵判为完成。

## 证据入口

以下文件均位于 `backend/tests/`，pytest 的具体函数名保留在用例行中。

| 缩写 | 文件 |
| --- | --- |
| S | `contract/test_snapshot_history_scope.py`、`integration/test_snapshot_provenance.py`、`integration/test_history_source_isolation.py` |
| P | `contract/test_research_input_preflight.py`、`integration/test_factor_preflight.py` |
| T | `contract/test_factor_template_contracts.py` |
| E | `contract/test_factor_independent_evaluation.py` |
| Q | `integration/test_mining_queue_api.py`、`integration/test_mining_lifecycle.py` |
| R | `contract/test_mining_process.py`、`integration/test_mining_compute_evidence.py`、`integration/test_mining_hard_crash.py`、`integration/test_mining_budget_clock.py` |
| W | `integration/test_mining_worker.py`、`integration/test_mining_checkpoint_failures.py` |
| L | `integration/test_factor_library.py`、`integration/test_legacy_revision_read.py`、`contract/test_legacy_factor_boundary.py` |
| B | `integration/test_versioned_backtest_worker.py`、`integration/test_backtest_browser.py` |
| U | `integration/test_mining_workbench_browser.py`、L 中的真实浏览器场景 |
| N | `contract/test_factor_event_contracts.py`、`integration/test_factor_events_transport.py`、`contract/test_outbox_topics.py` |

## FM01 至 FM10

| 项目 | 验收结果及证据 |
| --- | --- |
| FM01 合同 | 版本、状态、分页、指定发布和错误合同由 T/Q/L 验证；N 验证真实 Kafka 事件、Schema 及主题清单 |
| FM02 输入 | S/P 验证来源隔离、单位/物理 SHA、用途、日历、前向标签、预热、purge 和分段；W 使用实际准备子进程 |
| FM03 注册表 | T 验证有序特征、实现内容摘要、身份与兼容检查及五类手算样例 |
| FM04 搜索/求值 | T/R 验证 `[2,3]`、失败/重复预算、独立进程及原公式重算；W 的默认配置完成五类 18 次尝试 |
| FM05 独立评价 | E/W 验证训练拟合、冻结、独立拒绝、费用、全尝试和留出访问；L 验证发布证明 |
| FM06 去重/库 | E 验证共同掩码及正负相关；L 验证稳定身份、新修订、分页、按需值和引用保护 |
| FM07 运行/恢复 | Q/R/W 验证幂等、等待、归属、硬退出、数据库时钟预算、取消、checkpoint 与事务恢复 |
| FM08 发布/复用 | L/B 验证固定修订/报告、幂等并发、原引擎、DSL 及原留出成本逐项复现；研究发布无订单 |
| FM09 工作台 | U 验证预检、候选比较、独立报告、发布、重算、资源、引用、分页、取消、空结果、迟到及 3 秒慢响应 |
| FM10 联合场景 | W/L/B/U/N 贯穿固定样例、拒绝候选、零候选、重启读取、策略和回测；可选引擎边界独立列示 |

## FM-A01 至 FM-A36

| ID | 通过条件与实际证据 |
| --- | --- |
| A01 | S `test_cache_and_fact_reads_preserve_the_same_content_and_quality` 对比规范内容、质量及水位；真实事实库来源隔离由独立 ClickHouse CI 验证 |
| A02 | S 的 incompatible_history / invalid_canonical_numeric_input 参数组，拒绝错来源、重复、forming、异常 OHLC、非有限值及非法修订；缓存乱序按固定时序归一 |
| A03 | P `test_running_minimum_is_not_formal_research_sufficiency`；U 的 60 根快照预检失败，不能创建正式任务 |
| A04 | P `test_warmup_and_horizon_change_protocol_identity_and_samples`；完整配置预检实际 horizon 改变摘要和有效样本 |
| A05 | T `test_formula_replay_and_future_change_do_not_retrain_or_change_past`；L 固定因子策略改变未来输入仍保留同一历史决策 |
| A06 | P `test_next_open_label_matches_fixed_quarter_return_and_purges_boundaries`，固定结果 0.25，尾部无退出标签不评分 |
| A07 | P `test_missing_session_is_not_substituted_with_next_array_row`、preliminary_warmup；W 日历缺失明确失败 |
| A08 | S 的历史证明/用途收紧；L `test_current_rights_block_new_publish_and_evaluation_but_keep_history`；API 未知用途 403 |
| A09 | T `test_order_and_implementation_proof_define_registry_compatibility`，引擎/执行器/特征顺序/算子摘要改变不能混用 |
| A10 | T 两窗口搜索；W `test_default_five_templates_complete_all_eighteen_attempts` 实际完成默认有限组合 |
| A11 | T 的非法参数、节点预算、缺失和非有限输入；E 常数/少配对返回原因，未知引擎请求 422 |
| A12 | R 实际搜索与独立求值进程；L 重新加载原公式及指定 as_of 前缀，与冻结值一致且不训练 |
| A13 | P/W 冻结三段、日历、有效样本及摘要；U 显示三段真实边界与有效样本 |
| A14 | P 固定标签 purge、边界跨段和缺口样例，排除清单可复算 |
| A15 | E `test_selection_never_accepts_holdout_labels_and_freezes_train_only_fit`；改变验证分布不改变训练拟合 |
| A16 | P 最终留出变化不影响搜索分段；R 搜索 packet 拒绝完整留出/来源能力，E 冻结后不重选方向或映射 |
| A17 | Q `test_holdout_history_cannot_be_reset_by_a_new_run_or_series`；W 完成首轮后新系列同区间明确拒绝，无新正式修订 |
| A18 | E 固定 Pearson/Spearman 与时序 IC；U 分开标记训练、选择验证和留出，不标为截面 RankIC |
| A19 | E `test_fixed_correlations_and_unavailable_values_are_explicit`；常数和样本不足值为 null 并有原因 |
| A20 | E `test_duplicate_comparison_uses_common_mask_and_signed_correlation`；U 真实候选包含数值重复且保留归属 |
| A21 | E 共同有效掩码、配对数和最小阈值；选择证据保存索引及摘要 |
| A22 | T 失败/结构重复预算；R 硬退出准入、INTERRUPTED 和余量；U 三次尝试含非法公式及重复 |
| A23 | E `test_fee_and_slippage_change_trading_scores_without_changing_raw_values_or_training_fit`；B 复现原冻结成本与成交 |
| A24 | E 常数零结果；W 不可能选择门槛得到成功零候选且不访问留出；U 零通过页不带历史候选 |
| A25 | Q 同键请求稳定 ID，等待数据保留运行，API/服务重启读取一致 |
| A26 | Q 同键改变种子/配置/快照返回 409，不能复用旧任务 |
| A27 | E 独立报告可拒绝成功搜索，不重拟合；W 已见留出拒绝且零通过，L 失败报告禁止发布 |
| A28 | L 并发幂等发布与新研究修订；产生修订 2 后，旧请求仍只发布修订 1 |
| A29 | L 缺失/损坏报告、错误协议/执行器及范围拒绝；R 缺少当前运行证明不能新发布，历史收据仍可读 |
| A30 | L 同公式新快照保持 ID、新增修订；未引用修订明确撤销，活动/归档引用及撤销竞态均受保护 |
| A31 | R 真实父进程直接退出、整树停止、PG 准入前/后/计算后恢复；锁等待到期拒绝写入和续租，旧 token 拒绝 |
| A32 | Q/L/U API 重启、刷新和历史读取均来自 PG 与产物；已有发布和固定策略上下文保留 |
| A33 | R 实际时间/内存/取消/租约丢失/慢 DB 看门狗；数据库期限不受本机时钟偏差影响，过期零入选结果也不能成功 |
| A34 | W finalizer 故障在因子写入后整体回滚，无因子/报告/outbox 半成品；R 物理损坏与错误作用域拒绝 |
| A35 | R 验证 scope/hash/role；W 的四项实际恢复故障覆盖物理缺失/损坏、配置变化及零入选配置变化，拒绝续算且保留原次数/引用；已完成配置损坏同样禁止新发布 |
| A36 | L/B 指定原修订、原求值器、冻结映射、DSL 实际持仓和回测逐笔复算；旧引擎未知时明确拒绝基线替代 |

## 界面与交付判定

U 覆盖预检、完整配置、创建、查询、取消、候选比较和指定修订发布；L/U 覆盖旧来源、分页摘要、按需序列、策略固定引用及归档保护。运行阶段、试验预算、冻结样本、资源和失败均读取持久化状态。训练、选择验证、留出和成本曲线独立标注；缺失值保留空隙，原序号不压缩。

U 另验证 3 秒慢进度请求最大在途为 1，终态等待 3.1 秒无新请求；延迟旧任务响应不能覆盖新任务。缺少引擎、样本不足、零候选、取消与权限错误保持各自状态。研究发布没有生成交易订单，后续 Paper 必须有独立绑定及当前用途授权。

最终全量 `380 passed, 1 skipped`，255.75 秒，包含四项实际浏览器、真实 PG 与 Kafka。随后 A35 补验发现请求摘要校验过晚；修复后四项恢复故障、已完成配置损坏，以及原发布兼容/默认搜索合计 `13 passed, 1 deselected`，47.71 秒。跳过的 ClickHouse 项由独立 CI 执行，不是遗漏 F1 必需用例。TypeScript/构建通过，JS gzip 134.24 kB；S08 原 132.75 kB 的预算尚待模块按需加载实现。

本矩阵和最后的请求完整性修复对应本记录所在提交，远端结果随后写入 S05。前置 `e5cd528` 的 [Actions 42122816955](https://github.com/XunAn523/XunTradeAgent/actions/runs/42122816955) 六个任务全部成功。`capabilities` 的模板协议为 PASSED，实际 `formal_mining_enabled` 仍依赖显式研究开关和 PG 持久化；结构校验本身不授予执行或数据资格。

本矩阵关闭 S05/F1；S06 的 Paper 共用记账、S07 完整自动路由及故障矩阵、S08 整体前端性能和 G01 至 G10 联合验收继续按主计划实施。
