# Agent 问答、记忆与本地混合检索

[打开问答](http://127.0.0.1:5177/chat) · [手册原理](../architecture/agent-rag.md) · [双工作流](../architecture/dual-workflows-target.md)

## 使用方式

同一会话直接追问。点击右上角“记忆”查看较早问题摘要，或添加“回答偏好”和“研究笔记”。跨会话记忆默认关闭。只有手动打开后，普通问答才会把选中的记忆发给配置的回答模型。选择“知识库”会限定业务工具，但仍可能带上已启用的记忆。要避免发送个人笔记，应先关闭开关。清空会删除保存项及其向量并关闭开关。原有聊天记录和曾经发给模型的内容不会随之撤回。

| 信息 | 隔离与存储 | 使用规则 |
| --- | --- | --- |
| 近期问答 | PostgreSQL 校验浏览器、会话、复盘边界、最新轮次和缓存摘要。Redis 缓存 180 秒 | 最多 8 轮已完成的普通问答。命中私人记忆的轮次只继承安全提问，避免复制答案中的笔记 |
| 早期问题 | PostgreSQL 按需更新摘要，可从旧会话重建 | 取当前段首问和近期较早的提问，最多 1200 字。不把模型答案变成已验证事实 |
| 回答偏好 | 用户手动保存，与研究笔记共用每浏览器 50 条的上限，每条最多 400 字 | 启用后按更新时间选至多 3 条，无需生成向量 |
| 研究笔记 | 仅当前浏览器的业务表，向量可空，编辑清旧，删除随行 | 启用时为缺失或版本过期的笔记补算向量。按词项或本地语义匹配选至多 2 条。模型缺失时仍可按词项召回 |
| 手册和复盘 | 手册仅含 13 章通用资料。复盘从 A 或 PA 的指定运行只读查询 | 复盘按可见时间、运行和权限核验。复盘隔断上下文，不使用普通历史、偏好或笔记，也不把运行数据写入手册 |

浏览器标识适用于可信单机环境，不能代替用户认证。清理浏览器数据可能导致原来的记忆无法访问。账户、订单、口令等敏感数据不得作为记忆保存。问答无法修改策略、批准执行或下单。行情和回测原值以业务查询为准。

## 部署和验收顺序

从仓库根目录进入 `backend`，使用现有虚拟环境并加载当前部署的数据库配置。以下命令不调用外部问答模型。模型下载步骤访问公开模型仓库。

### 1. 迁移和词项基线

```powershell
python -m scripts.migrate --plan
python -m scripts.migrate
python -m scripts.index_chat_knowledge
python -m scripts.index_chat_knowledge
$env:CHAT_RAG_MODE = 'lexical'
python -m scripts.check_chat_retrieval
```

验收要求为迁移到 0080，手册重复发布保持一致，基础索引不完整时标记不可用。核查两组各 100 题的报告，Recall@3 各自至少 90%，无答案误召率各自至多 5%。运行合成会话确认第 9 轮后可取较早提问，关闭 Redis 后仍能按归属从 PostgreSQL 读取。检查跨浏览器读写、清空、复盘边界、编辑失效和旧历史兼容性。

### 2. 准备推理和独立向量库

```powershell
uv pip install -r requirements-rag.txt
python -m scripts.install_chat_models
```

固定 ONNX 版本与 SHA-256 见 [local_bge.py](../../backend/platforms/agent_trading_hub/adapters/local_bge.py)。权重和分词器保存在 `backend/var/models/xun-rag-v1`。重建虚拟环境后重新安装可选依赖。BGE-M3 的首词元输出经过 L2 归一化，维度为 1024。精排模型为 BGE reranker v2 M3。均使用本机 CPU，查询时无下载和远程推理。

[独立镜像](../../infra/postgres/Dockerfile.vector)基于 PostgreSQL 16 和 pgvector 0.8.1。在 Docker 主机上构建并使用专属数据卷，仅向本机开放 `127.0.0.1:26548`。不得复用业务数据卷。示例使用预先写入的本机密码文件，文件只允许管理员读取。已部署的实例跳过创建步骤。

```sh
docker build -f infra/postgres/Dockerfile.vector -t xun-local/rag-vector:16 .
docker run -d --name xun-rag-vector --restart unless-stopped --memory=512m --cpus=1 \
  -p 127.0.0.1:26548:5432 -e POSTGRES_DB=chat_vectors \
  -v xun-rag-vector-data:/var/lib/postgresql/data \
  -v "$HOME/.config/xun-rag/pg-password:/run/secrets/pg-password:ro" \
  -e POSTGRES_PASSWORD_FILE=/run/secrets/pg-password xun-local/rag-vector:16
docker exec -it xun-rag-vector psql -U postgres -d chat_vectors
```

在该独立库的 psql 控制台执行以下初始化，使用交互输入设置读者密码。

```sql
CREATE EXTENSION IF NOT EXISTS vector;
CREATE ROLE rag_reader LOGIN;
ALTER ROLE rag_reader SET default_transaction_read_only = on;
\password rag_reader
```

数据库若位于本机虚拟机，使用固定 SSH 主机密钥校验，将本机 26548 转发至虚拟机回环地址的 26548。本机手动启动器调用 [guard_chat_link.ensure](../../backend/scripts/guard_chat_link.py) 维护此转发。它只在读者配置存在且本机端口不可达时请求建立新连接。未修改 Windows 自启动项。

### 3. 发布和启用语义索引

在仅限本机维护者访问的 `backend/var/local/rag-maintenance.json` 填写两个字段 `password` 和 `reader`，分别对应独立库管理密码和只读角色密码。维护文件、生成的读者配置及模型均不进入 Git。服务代码只读取 `rag-reader.json`，维护凭据可在发布后另行保管。

```powershell
python -m scripts.index_chat_vectors
python -m scripts.index_chat_vectors --activate
$env:CHAT_RAG_MODE = 'hybrid'
python -m scripts.check_chat_retrieval --require-hybrid
```

将同一个模式写入正式 API 进程的启动环境，在无进行中问答时重载 API。若启动器显式关闭自动加载本机配置，必须显式设置模式。验收要求为两次发布结果都含 13 个有效向量且读者只具备查询权限，回读余弦至少 0.9999。两组评测必须分别达标，所有问题走混合检索且每组实际发生过精排。来源编号与当前版本的审核原文必须一致。

### 4. 实际运行和回退

- 词项召回与 BM25 的排名通过 RRF 合并。启用语义检索后，精确扫描独立库对应版本的向量，余弦至少 0.65 且具备标题概念或三个重合特征时可进入语义候选。取前 3 条，有两条以上才调用精排。
- 来源卡显示“混合检索”“混合精排”“词项检索”或“词项回退”。索引不全、推理异常或语义超时均回到词项路径。检查端口、版本、文件摘要和 `pipelines` 计数。若要主动退回词项模式，设置 `CHAT_RAG_MODE=lexical` 后重载 API。无需删库或清空记忆。
- 关闭个人记忆后不再召回。已经写入聊天记录的回答仍可能包含先前引用的内容。开启记忆时新增或编辑的研究笔记会更新向量。若安装模型前就已保存研究笔记，关闭后重新启用即可补算。
- 生成端按原有配置使用兼容接口，真实发问可能收费。验收用替身完成流式响应和来源核对。仅检索指标达标无法证明生成回答的引用准确率。

## 本机验收记录

手册版本 `f139dfb8c0`，稀疏空间 `handbook-tfidf-v2`，语义空间 `bge-m3-int8-cls-v1-a206e10e995a`。两套题集的内容保持不变，作为回归集复用。每组有 80 道可回答题、20 道无答案题。P95 包含查询、检索和排序时间，不含回答生成。

| 题集及路径 | 首条命中 | 前三命中 | 误召 | 检索 P95 |
| --- | ---: | ---: | ---: | ---: |
| 开发集，原版 TF-IDF | 77/80 | 80/80 | 0/20 | 6.48 ms |
| 开发集，BM25 与词项融合 | 80/80 | 80/80 | 0/20 | 4.95 ms |
| 开发集，完整混合检索 | 80/80 | 80/80 | 0/20 | 489.55 ms |
| 留出集，原版 TF-IDF | 76/80 | 78/80 | 0/20 | 6.60 ms |
| 留出集，BM25 与词项融合 | 78/80 | 78/80 | 0/20 | 4.29 ms |
| 留出集，完整混合检索 | 78/80 | 78/80 | 0/20 | 473.08 ms |

严格模式中 200 题都调用本地稠密检索，其中开发集 51 题、留出集 48 题触发精排。没有降级。相对原版，首条命中增加 5 题，前三命中总量保持 158/160。留出集仍漏 2 题。增强词项路径在这批题中取得了同样的命中结果，稠密检索的额外耗时可见。下一轮应用新编的同义改写和歧义问题独立评估增益。

| 验收对象 | 实测结果 |
| --- | --- |
| 后端与界面 | 104 项后端、13 项 Edge 浏览器回归通过。记忆弹窗覆盖桌面与窄屏。前端打包及体积预算检查通过 |
| 会话 | 12 轮合成问答，最近 8 轮和早期摘要可用。真实 Redis 复读命中并核对 TTL，其他浏览器标识无法读取 |
| 手册 | 同一版本重复发布、向量维度、只读角色和回读校验通过。15 道冒烟题全部首条命中，4 道无关或空问题未召回 |
| 记忆管理 | 运行中 API 使用随机测试浏览器，关闭时不推理，开启后写入 1024 维向量，编辑后向量变化，清空后测试记录为零 |
| 整体问答 | 隔离业务库、本地模型、真实 Redis、独立 pgvector 和替身回答流联合验证。一次请求同时返回手册、会话摘要和笔记来源 |
| 部署 | 运行进程模式为 `hybrid`，API 为 `ready / PAPER`。未启用实盘，未调用付费大模型，未执行 Windows 重启。连接维护钩子将在下一次项目手动启动时随守护进程加载 |

本机报告位于 `backend/var/validation/rag-memory-3/` 下的 `all-final.xml`、`browser-final.xml` 和 `hybrid.json`。测试数据库为独立临时实例。浏览器测试通过可配置的本机预览地址运行，生成环节使用替身。真实模型的引用支持率仍待单独授权验收，不能从检索分数推断。
