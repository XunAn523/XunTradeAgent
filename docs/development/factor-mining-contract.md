# F1 挖掘合同与模板求值 v1

已接通合同、注册表、持久化任务、独立计算进程、评价、因子登记、指定修订发布与公式重算。策略/回测复用及工作台仍在实施，`formal_mining_enabled=false`；环境 READY 只说明组件可调用。

## 请求与身份

`factor-mining.v1` 仅接受 `TIMESERIES_SINGLE` 和 `template_search_v1`。输入为一个固定 snapshot ID，或一个待准备的来源请求，两者不能同时使用。请求显式包含研究系列 ID、种子、模板、预热和标签分段、独立评价门槛、资源预算以及费用和市场参数。未知版本、F2、未知引擎或字段拒绝，不静默采用默认兼容模式。

默认配置包含 18 次模板组合，最大尝试 64、公式节点 32、时间 30 秒、内存 512 MiB、并发 1。重复和失败同样占用尝试数；取消与预算耗尽分开。worker 已通过真实资源故障、四阶段中断恢复及登记事务验收，完整交付仍需工作台、策略及回测联合验收。

默认正式研究分段至少需要训练 120、选择验证 40、最终留出 40 个有效样本；较小固定样例使用显式 `TECHNICAL_TEST`，不能伪装正式评价。模板要求的最大回看不能超过配置预热。请求哈希绑定实际费用、滑点、分段、门槛、预算与种子，不能只使用几个引擎标签。

## 注册表及模板

实际注册表按 OPEN、HIGH、LOW、CLOSE、VOLUME 顺序登记字段、类型、量纲和缺失规则，算子登记实际名称、参数约束、回看、公式、数值规则及求值实现的 SHA-256。摘要从内容计算，LF/CRLF 归一化后各平台一致。

| 模板 | v1 数值语义 | 所需历史 |
| --- | --- | --- |
| MOMENTUM | close[t]/close[t-n]-1 | n+1 根 |
| EMA_SPREAD | (EMA_fast-EMA_slow)/EMA_slow，SMA 初始化 | max(fast,slow) 根，fast<slow |
| MEAN_REVERSION | -(close/SMA_n-1) | n 根 |
| VOLATILITY | n 个简单收益的总体标准差 | n+1 根 |
| PRICE_VOLUME | MOMENTUM_n × (volume/SMA_volume_n-1) | n+1 根 |

窗口为 2 至 250 的字面量整数。预热、缺失、除零和超出数值范围使用有效掩码，不补成假分数。EMA 遇到缺失价格后不自动重新播种。常数因子可以被求值，是否可评价由独立评价阶段判定。

冻结公式的身份包含引擎、求值器、参数、特征和算子摘要，独立于某个数据快照。重算只解释该公式；注册表或版本不兼容时拒绝。三个旧固定公式保留兼容语义，不与新模板引擎自动合并。AlphaMaster 未通过此协议的真实独立验收，当前标记 NOT_ENABLED，不以安装依赖宣称正式支持。

## API 预览和状态

- `GET /v1/factor-mining/capabilities`：返回版本、实际注册表、引擎协议状态和指定修订发布合同。
- `POST /v1/factor-mining/validate-request`：校验配置并返回规范请求、摘要和组合数量，不启动任务。

已接通的持久化队列接口包括 `POST/GET /v1/factor-mining/runs`、`GET /runs/{id}`、`POST /runs/{id}/cancel` 及 `GET /runs/{id}/events`，均在该前缀下。创建需要 Idempotency-Key；分页 limit 最大 100，列表仅返回摘要，不带大序列。默认 `FACTOR_MINING_ENABLED=0`，显式启用且 PostgreSQL 已迁移至 0027 后可排队，关闭开关仍可读取和取消已有任务。worker 全链路验收前正式挖掘标志保持 false。

新任务合同的终态为 SUCCEEDED、FAILED、CANCELLED、BUDGET_EXHAUSTED；PENDING、WAITING_FOR_DATA、RUNNING、VALIDATING 为非终态。旧 API 的 COMPLETED 对应其数据库 SUCCEEDED，只在兼容入口保留。阶段、候选评价状态和发布状态分别表达。新候选为 CANDIDATE/NOT_RUN，搜索完成不能代替独立报告。

正式发布请求固定 factor ID、revision、validation report ID 与 RESEARCH 通道，不能在并发新修订到达时改为发布最新修订。指定修订发布已接通，需 Idempotency-Key；同键异参返回 409，同键同参返回同一发布记录。研究发布不创建 Paper 绑定或订单。

新接口均在 `/v1/factor-mining` 下：

| 方法与路径 | 行为 |
| --- | --- |
| `GET /factors?offset=0&limit=20` | F1 修订库分页，仅返回摘要；旧记录仍由既有兼容接口读取 |
| `GET /factors/{id}/revisions/{revision}` | 指定修订、报告、不可变证明及服务端可发布检查 |
| `POST /publications` | 接收 PublishRevision 和 Idempotency-Key，只发布指定修订/报告 |
| `POST /factors/{id}/revisions/{revision}/evaluate` | 对指定快照及可选 as_of 重算已研究发布公式，不重训；返回原始值、有效掩码和冻结映射 |
| `POST /factors/{id}/revisions/{revision}/revoke` | 必传幂等键和 reason；只撤销未被策略引用的明确修订，保留报告及审计 |
| `GET /runs/{id}/trials?offset=0&limit=20` | 尝试摘要分页，包含训练/选择验证摘要、重复关系、淘汰及登记结果 |
| `GET /runs/{id}/trials/{sequence}` | 按需候选详情；显式 `include_series=true` 才返回搜索值序列 |

发布检查必须通过正式独立协议、当前研究用途、原求值器与注册表、完整运行、选择冻结、报告和数值产物校验。TECHNICAL_TEST、LEGACY、失败报告、缺失/损坏证据或未知版本不能由新入口正式发布。重算匹配原标的、日频、来源 profile、复权、价格及数量单位，最多 10000 根 AVAILABLE 闭合行情；as_of 之后的行不交给求值器。原始因子值与冻结映射分别返回，不把因子值当作订单数量。

DSL 引用见[用户策略合同](user-strategy-runtime.md)，需执行 `0028`。发布策略时冻结指定因子的报告与求值器证明并同事务登记引用；已被策略引用（含归档策略）的修订不可撤销。旧只带因子 ID 的删除入口不能撤销新 F1 修订。暂停新挖掘时仍允许撤销未被引用的修订和读取历史，新增求值按各运行服务开关控制。

## 独立评价组件

选择阶段仅接收训练和选择验证的行情、标签与日历。训练段拟合均值、标准差和方向，映射为截取非负方向的 tanh 目标敞口并保留 12 位小数；后续阶段不能重拟合。选择阶段按时序 IC、分折方向稳定性、费用后收益、换手和最少成交数筛选，门槛随协议冻结。比较重复时仅使用共同有效样本，保存配对数、索引与掩码摘要。

最终评价校验冻结内容以及对应的协议、成本和选择输入，读取最终留出后只决定通过或拒绝，不重新排序选优。时序 IC 与 Spearman 时序相关不称为截面 RankIC；常数和样本不足返回 null 及原因。前置失败时留出状态为 NOT_ACCESSED。纯函数不能替代访问隔离的持久化和独立进程验收。

访问账本现已与 PostgreSQL 任务生命周期接通：先登记授权再允许独立评价，冻结与范围不能变；已授权访问的时间区间不因新任务或新系列名而重置。搜索和最终验证已分别通过真实计算进程验收。搜索的配置投影不包含来源或快照，其行情、日历和标签严格截止于最终留出之前。计算环境不继承服务密钥；已登记模板的普通文件及网络 API 受输入能力约束，此入口不接受任意 Python。

资源监控覆盖整个所属进程树，包含 Windows 虚拟环境启动器的实际解释器子进程。墙钟、内存、输出超限、取消或租约丢失会停止该树并等待退出；慢心跳 IO 不阻塞监控。OS 峰值也参与完成时的预算检查。尝试开始先刷盘记录，入库后即占用全任务预算；worker 丢失不清零。数据准备、阶段恢复及最终登记已由独立任务 worker 接通，发布和工作台仍在实施。

## 任务 worker

在项目声明的 Python 环境中安装锁定的 `dev`、`storage` 依赖，执行至迁移 0027。显式配置 PostgreSQL 和产物存储、设置 `MVP_RESEARCH_BACKEND=postgres`、`FACTOR_MINING_ENABLED=1` 后，在 `backend` 运行 `python -m apps.factor_mining_service.worker`；`--once` 处理至多一个可领取任务。Windows `scripts/start_local_workers.ps1` 仅在进程环境显式启用该开关时增加挖掘 worker。API 不隐式启动 worker。

准备阶段单独接收数据库和存储配置，不能把这些配置传入搜索或验证阶段。准备结果包含实际请求分段参数的预检和已登记交易时段；缺少日历会失败。源数据不足时任务保留 ID 进入有独立截止时间的 WAITING_FOR_DATA。准备本次执行上限 30 秒；搜索、验证及重启共用原计算起点和总墙钟预算。

SEARCHING 中断后显式重新搜索，保留已消费次数、快照和计算起点；FREEZING/VALIDATING 恢复同一个冻结，不能重选；FINALIZING 从已验证产物重试登记。无法验证冻结产物时失败，不自动重搜。留出授权先落库，真正交给验证前登记 READ。最终产物、因子修订、报告和 outbox 持久化成功后才写 SUCCEEDED；数据库阶段失败整体回滚，保留对象证据用于排查。

## 共享成交参数

`cash-equity-execution-v1` 为研究、回测和 Paper 冻结费用、滑点、数量、价格、乘数、结算和保护政策。CN_MAIN_BOARD_DAILY 首批限定普通主板日频模拟规则；单笔最大数量、零股、涨跌停、停牌和实际交易会话由后续成交组件及数据合同共同校验。费率和滑点是显式研究参数，报告保存原值，不当作所有账户的统一费率。

主板模型中的买入数量单位、价格单位和交收约束依据[上交所现行交易规则及附件](https://www.sse.com.cn/lawandrules/sselawsrules2025/trade/universal/c/c_20260424_10816492.shtml)核对；该版自 2026 年 7 月 6 日施行，暂缓实施附件也已核对。首批不据此声明已实现其他板块、融资融券或真实券商成交。

逐项结果和未完成项见[第五步验收记录](optimization/acceptance/05-factor-mining.md)。

## 工作台的完整配置预检

`POST /v1/factor-mining/preflight` 接受完整 `MiningRequest`，复用任务准备阶段的精确来源授权、冻结读取、交易日历、标签跨度、预热和分段协议。由独立准备子进程执行，上限 15 秒和整棵进程树 512 MiB；每个 API 进程只允许一个预检，忙时返回 `PREFLIGHT_BUSY`，不积压后台预检。

返回快照证明、真实分段边界、有效样本、覆盖率、排除原因和配置摘要，不返回标签值或样本标签数组，不搜索、不登记试验、不标记留出已读。成功时 `frozen_request` 指向本次已冻结快照；从来源准备的任务也应使用这份请求创建，避免预检之后再次选择变化中的最新数据。

数据暂未齐全时可创建持久化等待任务；预检不合格时 `can_create=false`。已经授权或读取过的重叠留出区间返回 `HOLDOUT_PREVIOUSLY_SEEN`，不能通过更换系列名或任务 ID 恢复为未知数据。预检不替代任务执行及发布时的再次校验。准备文件只存在于已检查位于专用根目录内的临时目录，子进程退出后清理，不留下无限增长的预检副本。
