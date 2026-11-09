# 本机 .env 模型配置

2026-11-07 已按用户要求生成本机 `backend/.env`。该文件被 Git 忽略，不提交实际配置；可分享的空白模板为 `backend/.env.example`。后续无需使用旧 `PA_DEEPSEEK_FLASH_API_KEY`。

只需编辑 `.env` 前三项：

```dotenv
AGENT_LLM_BASE_URL=https://your-service.example/v1
AGENT_LLM_MODEL=your-model-name
AGENT_LLM_API_KEY=your-new-key
```

地址填写 API 根地址或完整 `/chat/completions` 地址，不能填写聊天网页地址。上述值是示意，不是可用凭据。不要向聊天发送密钥。

模板已设置 `AGENT_LLM_ACTIVE_PROVIDER=research_new`，并显式留空 `AGENT_LLM_PROVIDERS_JSON`，以单服务配置替代旧 PA 多服务注册。输出上限 `AGENT_LLM_MAX_OUTPUT_TOKENS=1536`、自动重试 0、超时 60 秒；人民币预算仍需按实际服务计费核对，token 上限不等于账户消费上限。

## 读取顺序和空值

在 `XUNTRADE_LOAD_LOCAL_CONFIG` 默认开启的本地模式下：

1. 显式 `backend/.env` 中白名单字段覆盖继承的旧进程值。
2. 其他进程字段保留，原 `.env.local` 只补缺失字段。
3. Windows 用户环境只补仍不存在的字段。

显式空值也具有优先级；空密钥会明确视为未配置，不继续退回注册表中的旧密钥。支持记事本 UTF-8 BOM、整行注释及成对引号，值内 `#` 保留，不执行变量展开或 shell 代码。没有登记的字段不会任意注入进程环境。

固定部署、测试和 CI 设置 `XUNTRADE_LOAD_LOCAL_CONFIG=0`，不会读取 `.env`、`.env.local` 或用户注册表。当前已运行的研究和合成 Paper 发布使用该隔离设置，编辑此文件不会切换或重启它们。普通本地进程需要重新读取设置/重启才能采用新的配置。

2026-11-09 已将 `research_new/deepseek-flash` 部署到实际研究界面。私有部署操作器在原检出中受控读取 `.env`、核对固定路由，再仅向 API 进程注入模型密钥；发布进程自身仍关闭本机回退。修改密钥后使用[部署记录中的 restart 命令](research-deployment-20261109.md)；修改模型路由需要重新准备验收。合成 Paper 的配置和进程继续独立保留。

## 本批逐步验收

| 步骤 | 标准 | 结果 |
| --- | --- | --- |
| 生成本机文件 | 原有文件不覆盖；仅空白新模型字段，不复制旧密钥 | 通过 |
| 配置读取 | 显式新文件替换旧 provider；空密钥不回落；再次读取采用编辑值 | 通过 |
| 部署隔离 | 关闭本机配置时，文件和注册表不改变注入设置 | 通过 |
| 输出限制 | 单服务环境字段传递至实际请求 max_tokens | 合同通过 |
| 仓库保护 | `.env` 被忽略且不在索引；`.env.example` 可跟踪且无密钥 | 通过 |
| 回归 | 本机配置、输出预算、HTTP 及 provider 工厂专项；基础回归 | 31 项专项通过；442 passed、236 skipped、26 deselected |
| 真实新服务 | 用户填写新服务后三项，再执行原预算内实际验收 | 待填写；本批不发起模型 HTTP |

2026-11-09 用户填写后已完成真实验收：目录认证 200；模型名已修正为官方 `deepseek-flash`。当前文件额外显式设置 `AGENT_LLM_THINKING_MODE=disabled`，适用于本次 DeepSeek 结构化研究；其他服务可保持模板的 `provider_default`。真实两阶段、严格语义、PG/API 持久读取及原键复用均通过，实际次数和费用上界见[模型验收](real-model-acceptance.md)。原 `.env` 始终被忽略；不会将用户密钥复制到模板或固定部署配置。
