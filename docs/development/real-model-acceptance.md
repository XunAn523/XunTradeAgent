# N05 真实模型有界验收

最新状态（2026-11-09）：用户在 `.env` 配置的新服务 `research_new / deepseek-flash` 已通过独立真实验收，并已部署到实际研究界面、完成界面两阶段分析及重启核对。11 月 7 日旧 `pa_deepseek_flash` 的 401 失败记录保留，用户授权的本轮 ¥10 总预算不重置。研究固定版本随后更新至 c688d68，默认模型保留；[五步交付](five-steps-delivery-20261109.md)使用 deterministic 验证新增模拟回放，未新增付费模型请求。合成 Paper 继续使用独立固定发布。

## 2026-11-09 实际研究界面部署复验

新模型现已接入常驻研究界面，不再仅限独立验收脚本。真实浏览器选择 `research_new/deepseek-flash`、获取 14 根东财闭合日线并开始一次分析，run `01a1bf33-79b3-7fef-b5d8-3f60c4d6a2af` 两阶段均完成、语义验证通过且 NO_TRADE。API/前端实际重启后，模型配置和该 run 仍可准确读取；原订单、意图、成交未增加。

本次两次请求累计输入 7229、输出 582 tokens，含缓存命中明细的峰值费率估算上界 ¥0.019114。新服务累计已知上界更新为 **¥0.042204**；原 ¥10 总预算和旧 PA 未知账单继续保留。逐步标准、原数据保留、真实页面及重启证据见[研究界面部署验收](research-deployment-20261109.md)。下文 ¥0.023090 是本次界面部署前的历史验收小计。

## 2026-11-09 新配置逐步验收

| 步骤 | 标准 | 实际结果 |
| --- | --- | --- |
| 1 | 读取用户 `.env`，不输出密钥；使用真实认证查询模型目录 | HTTP 200；原填写的 `deepseek-v4.1-falsh-1017` 不在目录，已仅将模型字段修正为 `deepseek-flash` |
| 2 | 按服务合同固定生成模式、输出及用量记录 | 显式 `thinking=disabled`，流式 `include_usage=true`；每次最多 1536 输出 tokens、14000 UTF-8 输入字节；每个 run 最多两次物理请求、max_retries=0 |
| 3 | 复用既有冻结历史输入，不将当前行情混入 | 原 12 根闭合日线，snapshot hash 仍为 `099e20bdf92326665f212b518c20c595b6cef85f8fc3ea31e4e1272637edcb91` |
| 4 | 不合法响应必须阻断，保留真实用量和失败 | 首次新服务返回了多余根对象闭括号，严格 JSON 解析拒绝；未拼补、裁切或放宽校验；原失败 run 保留 |
| 5 | 明确单阶段 JSON 约束后，以新有界 run 复验 | COMPLETED；Stage 1 八项、Stage 2 十项语义校验通过；NO_TRADE，无新订单；两阶段各一次生成 |
| 6 | 新进程、真实 API 及幂等读取不再调用模型 | PG 新进程逐字段相同；实际 API GET 完全相同；原 action key 重用返回原结果，模型调用哨兵未触发；32 项事件及两份阶段审计可读取 |
| 7 | 令牌和人民币预算有依据；配置及审计不泄露密钥 | 3 次生成累计输入 9361、输出 546 tokens；按官方最高费率估算本次新服务上界 ¥0.023090；密钥扫描通过，`.env` 继续被忽略 |

成功 run：`01a1bedc-a01f-7164-8396-1477b6cfe4aa`。首次格式失败 run：`01a1bedb-1d63-7fe0-a48e-17eafb88aba0`。成功 run 的两阶段请求 SHA 分别为 `e94e02e5ef78d70328c28785645c3ef4bdf7c73476b2925c0306aadac4a9ca76`、`f297af27cf6dbdbdec25519f1ddca83c3e289ba099d922a0346e49f3f1d69015`。

本次新服务三次生成共 9907 tokens，其中首次格式失败的用量也计入。各 run 关闭自动重试；修正提示后的复验是单独登记的新 run，未删除失败或重置总预算。新服务余额查询前后均成功，但接口显示的差额为 0.00，不能据此认定免费；本页保留的是按实际用量和最高费率计算的上界，不冒充精确扣费账单。旧 PA 401 未返回用量/账单，仍单独保留未知状态。

截至本次验收，[官方模型与价格](https://api-docs.deepseek.com/zh-cn/quick_start/pricing/)将 `deepseek-flash` 对应到 V4.1-Flash-1017；输入未命中缓存最高 ¥2/百万、输出最高 ¥8/百万。三个响应均未命中缓存，因此上界为 `(9361×2+546×8)/1000000=0.023090` 元。[思考模式](https://api-docs.deepseek.com/zh-cn/guides/thinking_mode/)支持显式 disabled；[余额接口](https://api-docs.deepseek.com/zh-cn/api/get-user-balance/)仅用于只读核对，不执行账户变更。

本批新增 `AGENT_LLM_THINKING_MODE` / provider JSON `thinking_mode`，支持 `provider_default`、`enabled`、`disabled`。默认不注入该服务特定参数；用户当前 DeepSeek `.env` 已显式设置 disabled。仅精确主机 `api.deepseek.com` 的流式请求自动申请 usage，其他兼容网关不强行加入。提示明确要求只输出当前阶段的一个根对象；输出仍必须通过原严格 JSON 与语义校验，不能保证未来每次生成都合法。

专项 40 项通过，完整基础回归 463 passed、236 skipped、26 deselected；外部集成跳过不能算作通过。实际调用、余额正文、输入、阶段审计及验收收据只保存于忽略目录 `backend/var/deployments/model-acceptance-20261109*/`。没有把密钥、行情正文或账户余额提交到仓库。

## 2026-11-07 原始验收（保留）

| 步骤 | 操作 | 必需标准 | 实际结果 |
| --- | --- | --- | --- |
| 1 | 从本机安全配置读取 provider 元数据和密钥引用 | 不输出/提交凭据；明确实际 provider/model | `pa_deepseek_flash`、`openclaw_wb/deepseek-v4-flash`，网关实际 model 为 `deepseek-v4-flash` |
| 2 | 增加每次请求的输出上限和失败用量审计 | 上限在真实 payload 及审计中固定；非法配置拒绝；错误输出已消耗用量不丢失；不退回无限输出 | 本批实现并专项通过 |
| 3 | 冻结真实闭合行情，先检查请求预算 | 固定 hash、输入大小和物理请求次数；本地拒绝不发送网络请求 | 最初 20 根输入超过本次 14000 UTF-8 字节上限，本地拒绝，0 次模型 HTTP；保留失败收据后改为 12 根 |
| 4 | 真实两阶段调用 | 本次尝试最多 2 次物理请求、每次 1536 输出 tokens、max_retries=0；阶段一合法后才进入阶段二 | 实际发送 1 次、10303 字节，HTTP 401；阶段二未发送，停止调用 |
| 5 | 独立检查引用、保护语义、审计和持久化 | 两阶段均完成且合法；PG 重新读取相同；密钥不在快照/输出审计内 | 失败 run 已持久化且重新读取完全一致、密钥扫描通过；两阶段语义验收未完成 |
| 6 | 核对真实费用并给出结论 | 服务端 token/积分/账单有依据；累计不超过 ¥10；不把估计写成账单 | 401 未返回可用 usage/费用，实际人民币费用未知，不能记成 ¥0；待凭据及账单依据 |

实际 run `01a1b3c5-7399-7fa9-826f-6aa16f630335`，输入为 `eastmoney_public/EQUITY:CN.SSE:600000/1d` 的 12 根闭合真实日线，仅 RESEARCH。输入 SHA-256：

```text
099e20bdf92326665f212b518c20c595b6cef85f8fc3ea31e4e1272637edcb91
```

请求 SHA-256：`94b031e6de0d6d5c93731d8700a56ea797b7e896f73a439295c7897497d5463b`。私有预算预约、物理发送次数、失败和完整本地审计在忽略目录 `backend/var/deployments/model-acceptance/`，不提交行情正文、密钥或账号账单。

## 配置合同

`AGENT_LLM_PROVIDERS_JSON` 的每个 provider 可指定整数 `max_output_tokens`，范围 128–8192，默认 4096。工厂传递给两阶段引擎，每个实际请求携带 `max_tokens`，审计记录该限制及 max_attempts。布尔、浮点、字符串或越界值拒绝，不静默取整。旧配置未填写时也使用默认限制。

该字段限制单次模型输出，不代表账户人民币消费限额。两阶段、重试及其他并发任务可能分别产生费用；本轮验收独立限定请求次数、输入字节、输出及重试，未开启自动调用服务。服务拒绝参数时应保留失败，不能移除上限后自动重发。

无效结构化响应和不能解析的 JSON，同样保留已返回的 usage；其格式错误不能导致审计中漏掉已发生的模型用量。没有收到 usage 时保持未知，不能编造 token 数或金额。

## 费用依据及后续恢复

官方 [CodeBuddy/WorkBuddy 定价](https://www.codebuddy.cn/docs/ide/Account/pricing)说明共享账号积分及订阅/加量包；[积分说明](https://www.codebuddy.cn/docs/ide/Account/credits)说明消耗与模型和任务有关。这些公开页不足以唯一确定本账号该网关模型的人民币单价，不能套用其他腾讯云产品或 DeepSeek 直连费率。

HTTP 401 后停止调用，等待用户在本机检查/更新 `PA_DEEPSEEK_FLASH_API_KEY`，无需向聊天发送密钥。恢复前先读取原预算及 run 收据，保留本次失败，不删除记录或自动重复扣费。用户原 ¥10 总预算不因更换密钥重置。凭据恢复后仍须完成真实两阶段合法输出、持久化审计和实际费用核对，才能将 N05 改为通过。

用户随后选择另配新服务并要求直接编辑 `.env`，已生成本机 `backend/.env`，使用通用 `AGENT_LLM_API_KEY` 和 `research_new`，不再要求修改旧 PA 变量。[配置位置、读取优先级及逐步验收](local-model-env.md)已补充；新服务尚未填写/验收，旧失败记录及本轮 ¥10 总预算继续保留。

本批有界输出、失败 usage、原生 HTTP 与 provider 工厂共 29 项通过；完整基础回归 440 passed、236 skipped、26 deselected。当前固定 RESEARCH 与合成 Paper 发布保持原版本和 deterministic，不随源码修改自动改变。
