# 2026-11-09 实际研究界面部署与逐步验收

按用户要求，将当前源码和已填写的新模型配置部署到实际研究界面。本轮验收通过；每项标准、操作和结果如下。仅部署 RESEARCH，合成 Paper 继续使用自己的固定版本；不接实盘。GitHub CI 按用户要求保持关闭，采用[本地验收政策](local-acceptance-policy.md)。

## 实际入口与版本

- 研究界面：<http://127.0.0.1:5173/research>；API：<http://127.0.0.1:8000>。
- 发布源码：`e9fb2628a81f987c3876cff55f1a62a05b4e620e`。本次验收文档提交不会替换该固定发布。
- 模型：`research_new / deepseek-flash`，实际界面默认选中；两阶段采用非思考模式，每次最多 1536 输出 tokens，关闭自动重试。
- 同版 API、前端、F1 挖掘和版本回测 worker；进程使用发布目录及独立依赖，不从开发目录热更新。
- 合成 Paper 仍为 `40569cb35a3e`，使用 API 8001 / 界面 5174；本轮未重启或更换它的 API、界面及供数进程。

使用时选择支持搜索的研究来源、标的及 K 线数量，点击“获取/验证”，核对快照后再“开始分析”。每次分析可能产生模型费用；本轮原 ¥10 是约定验收预算，不是产品自动实现的人民币账户消费闸门。

## 每一步与验收标准

| 步骤 | 操作与验收标准 | 实际结果 |
| --- | --- | --- |
| 1 原状态盘点 | 核对固定版本、迁移登记、研究任务、原报告、进程身份及 Paper 边界；不接管旧订单或历史队列 | 原研究任务无运行中项；保留旧 ACCEPTED 订单和积压。迁移登记为 40 项；Paper 独立资源不切换 |
| 2 一致性备份 | 原库导出一致性快照及 custom dump；登记产物按真实仓库/store 校验；备份和凭据只留忽略目录 | 125 张表记录与 SHA 已登记；141 个 READY 产物全部通过真实读取/SHA 校验；文件产物归档约 18.1 MB，dump/tar 均登记 SHA-256 |
| 3 隔离恢复 | 只恢复到本轮随机新建库，逐表核对；不得覆盖原库；结束后清理自有恢复资源 | 125/125 张表内容一致；仅删除本轮新建恢复库；为本轮启动的验证 PG 55432 已停止，原 PG 5432 保留 |
| 4 固定构建 | 从指定提交 Git archive 发布；独立后端锁定安装、前端冻结安装和生产构建；原冷路由预算不放宽 | 后端 `uv sync --locked --offline --extra storage --extra events`、前端 `pnpm install --offline --frozen-lockfile`、`pnpm build`、`pnpm check:bundle` 全部通过；冷路由上限仍为 132750 字节 |
| 5 迁移与预启动 | 只读核对全部已登记 checksum；新发布先在隔离端口就绪并确认配置 | `scripts.migrate --plan` 40 项校验一致、无 pending；本轮无生产 DDL；预启动 API 8002 READY、模型凭据已配置 |
| 6 正式切换 | 先核对 PID、创建时刻、完整命令及 cwd，再停止原研究进程；同版 API/前端及两个 worker 真实 READY | 正式端口 8000/5173 切换完成；真实能力接口启用 research_new/deepseek-flash；必要依赖 UP，两个 worker 心跳 READY；预启动 8002 已退出 |
| 7 原数据保留 | 新研究写入之前比较原业务表及历史 API 报告；心跳变化单独解释，不要求运行态字节不变 | 125 表中 124 张业务表逐项相同，仅 `core.worker_heartbeats` 按运行更新；六份旧回测、十二份旧因子、一份正式 F1、一份原模型报告共 20 份 API 返回逐字段相同 |
| 8 真实页面 | Chromium 连接实际服务，不拦截/伪造请求；十路由语义、按需资源、模型选择、桌面/手机截图通过 | 十路由均载入各自预期 chunk、未载入其他页面 chunk；无页面 JS 错误或资源失败；research 默认显示新模型；桌面 1440、手机 390 宽度截图已查看 |
| 9 界面真实模型 | 预算内仅点击一次开始，以真实冻结行情完成两阶段，输出及引用语义通过；不得生成交易 | 东财真实 14 根已闭合日线；两阶段各一次请求、均通过语义校验，界面 COMPLETED / VALIDATED；NO_TRADE；原订单/意图/成交仍为 1/1/0，未增加 |
| 10 重启与隔离 | 实际重启 API/前端，复查模型、旧报告和新 run；worker 不重复；Paper 不受影响 | API/前端新 PID 就绪；两个 worker 均 ALREADY_RUNNING，必要心跳各只有一个新鲜实例；20 份旧报告及新 run 仍逐字段相同；Paper 原 API/界面/供数进程身份不变且 READY |
| 11 配置与秘密 | 原 `.env` 只在受控启动时读取；实际密钥只注入 API 进程，不能进入发布归档、前端包、profile 或审计 | 密钥扫描通过；模型 profile 仅保留凭据环境变量名；worker 使用 deterministic 且不注入模型密钥；`.env`、备份、原始行情/余额和私有收据均不提交 |

步骤 7 是切换后、步骤 9 有意新增研究记录前的比较。新的研究快照、分析事件及产物允许按实际操作增加，不能在步骤 9 之后再宣称全部业务表仍与部署前完全相同。旧报告和交易计数在重启后再次核对通过。

## 真实界面分析与费用证据

- run：`01a1bf33-79b3-7fef-b5d8-3f60c4d6a2af`。
- 输入：`eastmoney_public / EQUITY:CN.SSE:600000 / 1d`，仅 RESEARCH；快照 `e55d5b04-9723-57ea-9adf-c87ea36368b6`。
- 快照 SHA-256：`a2ba837a63c58f28c48188d392499b57b06d1963ea06bca1e154bea473f3fb01`。
- 两次请求累计输入 7229、输出 582 tokens；包含缓存命中明细后，按已有官方峰值费率记录计算上界为 **¥0.019114**，小于本轮部署测试预约 ¥0.20。
- 加上此前新服务三次生成，新服务已知累计峰值费率估算上界 **¥0.042204**，沿用原 ¥10 总预算。旧 PA 401 的未知账单仍保留，估算不冒充精确扣费账单。详细预算合同见[实际模型验收](real-model-acceptance.md)。

首次尝试选择内置回放源时，当前生产标的目录不支持该源的标的搜索，界面未进入创建快照或模型调用。没有强行解除禁用或补造响应；本次改用受支持的东财真实研究来源完成验收。回放源搜索/选择的界面兼容性仍需后续单独优化，本次未宣称所有来源均可完成交互。

## 本机运维与回退

发布和进程归属记录位于忽略的 `backend/var/deployments/active-release.json`，非秘密研究配置位于 `research-profile.json`。本轮固定发布位于 `backend/var/releases/e9fb2628a81f-research/`；私有操作器、备份、截图与收据位于 `backend/var/deployments/research-20261109/`。操作器属于本机部署记录，不能假定新克隆自带私有配置和数据。

在原检出的 `backend` 目录执行：

```powershell
$env:PYTHONPATH = (Get-Location).Path
$env:PYTHONUTF8 = '1'
.\.venv\Scripts\python.exe var/deployments/research-20261109/operate.py status
.\.venv\Scripts\python.exe var/deployments/research-20261109/operate.py restart
```

`restart` 已实际验收。操作器先验证登记身份，读取本机安全配置，核对固定模型路由，把密钥仅注入 API，再等待就绪。旧 `start_research_release.py` 已改为委托该操作器，避免重新覆盖为旧 deterministic 配置。修改 `.env` 中密钥后需要重启；若修改 provider、endpoint、模型或预算限制导致路由摘要不同，必须重新准备和验收该部署，不能跳过摘要核对。

上一版 `1fb22dea6634` 的发布、profile 和进程描述保留在本轮 `previous-*` 收据。确需应用回退时，操作器 `rollback` 只切换研究进程和原 profile；不反向删除 schema、覆盖数据库或接管 Paper。回退入口已准备，本轮未实际执行一次往返回退；不能把准备好的操作器描述为本轮回退演练已通过。

本部署按需触发模型分析，没有增加开机自启、无人值守持续模型调用或实盘执行。F1 既有真实研究仍为 18 次试验、0 个可发布候选；AlphaMaster 正式接入、F2 真实 PIT 和 F3 组合评价继续按[后续计划](next-stage-plan.md)各自验收。
