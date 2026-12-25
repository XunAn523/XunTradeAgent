# PostgreSQL migrations

`0078_chat_context.sql` 保存会话摘要和版本校验信息，`0079_chat_memories.sql` 保存浏览器开关、偏好和研究笔记，`0080_chat_note_vectors.sql` 为研究笔记增加可空的 1024 维单位向量及内容变更失效触发器。以上均兼容普通 PostgreSQL 16。独立手册库中的 pgvector 表由维护命令显式发布。参见[升级和回退步骤](../../docs/operations/chat-rag-memory.md)。

`0077_chat_knowledge.sql` 增加研究手册的版本和稀疏向量表。迁移后用 `python -m scripts.index_chat_knowledge` 发布并核对当前索引。兼容普通 PostgreSQL 16，回退时保留各版本索引及问答历史。见[问答检索说明](../../docs/architecture/agent-rag.md)。

`0076_chat_folders.sql` 在 0075 后增加会话文件夹和可空的 `folder_id`。PostgreSQL 16 使用组合外键限制浏览器归属。删除文件夹仅清空归类字段，保留会话、问答和最后交谈时间。旧版应用回滚可保留新增表和列。

`0046_quant_workflows.sql` 增加量化工作流、阶段与尝试记录及幂等/不可变约束，并允许可选 quant-workflow 心跳。旧研究/Paper 表、结果与资格不变；默认不开启 `WORKFLOW_A_ENABLED`，应用回退保留新增表和已接纳记录，不反向删除。实际交付范围见[第一工作流验收](../../docs/development/workflow-a-delivery-20261119.md)。

`0047_backtest_attributions.sql` 追加固定回测来源的归因任务及不可变结果；来源通过既有报告/投影核对。旧探索和留出复现不因生成归因报告获得 LLM 反馈或新独立验证资格。

`0048_workflow_data_requirements.sql` 保存工作流数据需求、稳定采集任务和冻结交付引用；不复制行情序列或改写原快照。就绪结果仍不授予交易或样本独立验证权限。

`0049_workflow_study_designs.sql` 固定整套策略研究的样本边界、来源和预算，并冻结已开启的留出 bundle；受控合成技术范围不能升级为真实金融研究资格。

`0050_workflow_model_calls.sql` 追加不可重置的模型预算授权、固定提案请求/结果与调用状态，允许独立 factor-proposal worker 心跳。未知费用占用原预留，未知请求不自动重复调用。回退先停模型 worker，保留授权和调用账本，不能通过删除/重建活动清空费用。

`0051_workflow_research_results.sql` 保存不可变研究清单与 ClickHouse 投影引用。序列和逐笔回放进入不可变归档及 CH，PG 保存摘要/版本/哈希；未完成投影核对时不能推进。应用回退保留新清单和归档。

`0052_workflow_combinations.sql` 冻结候选组合集合和角色结果引用。它与正式 F3 发布独立，不生成正式组件资格；旧正式发布和报告保留。

`0053_workflow_strategy_bundles.sql` 固定整套候选策略包、累计回测开工账本和最终选择引用。失败/恢复不删除已开工数量，研究预留一次独立验证额度；策略选择只允许后续服务器归因处理器写入，不提供 HTTP 直接通过入口。

`0054_workflow_refinements.sql` 追加不可变归因优化计划、有限代际转换和两类优化尝试状态。旧父活动、结果、消耗和组合保留；只有绑定同活动/代际/阶段及计划哈希的服务器结果可以创建后继。回退停新增迭代，不删除计划或降低累计预算。

`0055_workflow_bundle_qualifications.sql` 保存固定策略包的技术独立资格与追加式撤销；资格默认 7 个自然日，仅 SYNTHETIC_PAPER_ONLY，数据库约束禁止真实 alpha/实盘资格。旧结果和原资格保留，过期或撤销后不通过重写旧行延长。

`0056_workflow_paper_accounts.sql` 增加独立合成 Paper 账户绑定、目标/执行/收盘收据及独立内部 broker，原账户和 GTC 撮合入口保留。`0057_workflow_order_ownership.sql` 前向补强新增/更新委托的账户归属和已接纳目标引用；不回写已执行的 0056。新 broker 仅声明存储身份，目标意图撮合需后续适配与验收后启用。

`0058_workflow_paper_target_timeline.sql` 增加目标物理记录时间和接纳/决策快照边界校验。不能把迟到或包含未来行情的目标补作原执行日交易；新交易入口和原 GTC broker 保持隔离。

迁移按文件名顺序幂等执行：

```powershell
cd backend
uv run --no-sync python -m scripts.migrate
```

PostgreSQL 保存参考数据、用户状态、任务、因子与策略版本、报告索引、订单及审计。行情事实与研究快照按配置使用事实库和产物存储；后续 Agent 迁移也支持保存完整规范输入快照，不能继续按早期“只存摘要”的描述推断当前存储范围。

`0003_local_watchlist.sql` 新增本地 MVP 自选表 `local_watchlist_items`。表以 `owner_id + instrument_id` 为主键；当前未接入认证时固定使用 `local`，后续接入用户或账户身份时无需改变收藏接口的数据模型。

`0004_local_watchlist_groups.sql` 新增用户可命名的自选板块，并将 `group_id` 作为自选记录的可空外键。删除板块会将其中标的恢复为未分类，不会删除收藏记录。

`0005_agent_research_mvp.sql` 新增工作区、Agent 研究回合、消息、工具调用、两阶段决策、非可执行交易信号与 SSE 重放事件。迁移只保存快照 hash、来源、质量和结论摘要，不保存 OHLCV/K 线数组。

`0006_agent_analysis_artifacts.sql` 在早期摘要基础上扩展 Agent 输入与分析产物；`0010_persistence_core.sql` 引入共享持久化与产物、Outbox 等基础；`0012_factor_strategy_backtest.sql` 定义特征及算子注册表、搜索配置、因子任务、定义、修订、验证报告、发布和回测模型。之后的迁移继续扩展账户、交易和策略能力，实际状态以迁移文件及数据库记录为准。

## 因子挖掘扩展

`0025_data_use_and_provenance.sql` 增加用途审核及快照来源证明，保留旧 profile 标志和所有历史引用。未知来源不自动授权，缺少新证明的旧快照继续可读；新增执行需重新冻结输入。详见[用途、兼容迁移和预检](../../docs/development/data-use-and-preflight.md)。

`0026_user_strategy_evaluations.sql` 保存指定发布修订的研究运行；`0027_factor_mining_lifecycle.sql` 增加挖掘任务、租约尝试、事件、候选记录、留出访问账本和兼容来源字段，旧记录默认标为 LEGACY，不能自动升级为新协议通过。新表和字段保留，应用回退时停止新增执行而不反向删除用户证据。

完整功能复用 `0012` 的因子模型，按[功能设计](../../docs/architecture/factor-mining.md)增量补充请求摘要、运行尝试、租约归属、评价协议、候选尝试和留出访问记录。迁移编号从实施时最新版本继续，不回写已执行文件。

历史自动标记 `VALIDATED/PASSED` 的候选按原验证来源兼容读取，不能批量升级为新协议通过。新增版本身份、报告和发布约束前，检查现有因子、策略引用与产物，采用新增字段、兼容读取和补验证的迁移顺序。

`0032_paper_order_request_identity.sql` 为订单意图增加成对的可空摘要/版本，旧数据原值保留。匹配的显式重试可补记当前身份摘要，异参返回冲突；应用回退保留列和收据，不删除已受理订单。详见 [Paper 请求身份合同](../../docs/development/paper-order-identity.md)。

`0033_paper_execution_ledger.sql` 增加 Paper 冻结执行参数、账户规则修订、累计成交/费用进度、逐行情决策收据及持仓会话。新版本订单使用独立的内部 Broker 身份 `paper_cash_equity_v1`，旧撮合程序不会选择这些订单。迁移不自动改造旧订单或持仓批次，不改变账户现金；按已有余额减已有流水补记唯一期初核对项，重复执行不重复记账。已有现金或持仓无法核对时，新账本明确拒绝执行。回退保留新增字段和收据，停止新版本撮合，不将其重新交给旧撮合器。组件验收见 [S06](../../docs/development/optimization/acceptance/06-backtest-correctness.md)。

`0034_paper_execution_scope.sql` 固定账户/标的的来源、日频和日历范围，保存已处理日线的完整身份与前收盘依据。保护退出使用明确的 PROTECTION 来源及 V1_ACTIVE 状态，旧程序按 ACTIVE 查询时看不到新版保护；新程序保留旧规则读取，但不以新规则继续撮合旧订单。原状态、原批次和新收据均保留。迁移由校验和工具按序一次应用；后续重跑跳过已登记版本，不倒序执行历史 SQL。回退先停新版撮合与自动下单，保留新增表；恢复新版后继续原订单进度。

`0035_ordered_market_publication.sql` 增加行情流身份和持久发布序号，以插入触发器在流锁后分配序号，防止并发生产者的提交顺序倒置。旧载荷、状态和尝试保留，仅补记顺序元数据；未解析的旧时间不使迁移失败。发布者只领取每条行情流的首个未确认事件，失败/死信不被后续项越过。升级先停发布进程，再执行迁移并部署匹配程序；应用回退保留新增元数据，旧分区键发布程序不可并行运行。详见 [Outbox 顺序合同](../../docs/development/outbox-recovery.md)。

`0036_consumer_replay_requests.sql` 保留原隔离记录，新增请求、归属、代次及父记录关联；物理消费位置唯一性增加 replay_generation，正常消费固定为 0。请求与代次通过延迟外键同事务创建，租户/消费者范围外的引用不可写入。新的待执行恢复代次允许零次计数，原始代次继续要求正接收/尝试计数。升级先停旧消费程序，部署匹配的七字段 ON CONFLICT 写入；保留旧 Kafka 组/offset、消费效果及全部失败历史。回退不删除代次或恢复请求，恢复继续依靠原业务身份。详见[人工恢复合同](../../docs/development/market-consumption.md)。
