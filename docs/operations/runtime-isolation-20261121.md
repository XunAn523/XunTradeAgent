# 持续运行隔离与登录恢复

范围：合成行情 Paper，保留原 A/PA 活动、已记录收盘、模型预算/调用和原界面，GitHub CI 关闭。每批代码验收后单独提交并 push。本轮不增加模型调用或实盘权限。

为保留数据、Kafka cluster ID/偏移和确认的 Flink 恢复点，采用原地登记运行资源、迁出测试的方案：运行资源进入专用 Docker 网络，测试使用全新网络、容器和卷，停止时保留各自证据。不复制第二套带预算的运行 worker。

| 步骤 | 验收标准 |
| --- | --- |
| 1. 运行身份与防串用 | 运行清单固定容器 ID、镜像 ID、网络、端口、挂载和重启策略；测试在连接/建库前拒绝运行端点，拒绝旧测试清单指向运行资源 |
| 2. 网络与数据保留 | Kafka/PG/CH/双 Redis/Flink 全部只接入运行网络；测试网络和卷无交集；切换前后金融/模型/已有收盘、Kafka 偏移与 CH 内容保持 |
| 3. 登录启动 | 当前用户登录后自动启动 Docker Desktop，等待 Linux 引擎并启动单一守护/固定版本；命令和快捷方式不包含模型密钥 |
| 4. 恢复演练 | 真正停止/启动运行依赖，确认 Flink 从已核验 savepoint 恢复；API/worker/feed 恢复，无重复调用、订单或账务 |
| 5. 实际整机重启 | 备份和回退已准备，再安排重启窗口；只有 OS boot time 真实变化、自动启动、就绪与数据核对全部通过才记为通过 |

Windows Docker Desktop 在此机器使用当前用户会话。实现的是当前用户登录启动，不声称登录前的无人值守 Windows 服务。当前会话恢复、依赖重启和 OS 重启分别记录，不能互相代替。

## 第 1 批：隔离合同和启动控制

新增运行清单校验、测试端点拒绝和登录引导器。运行清单不存模型密钥，固定真实 Docker ID、镜像 ID、全部挂载、唯一网络、回环端口和 `unless-stopped`。测试启动、PG 管理连接之前、Flink 与旧本地测试入口均校验运行资源保留登记；即使数据库名含 test，也不能作为测试目标。独立测试栈按需启动，默认不随系统启动，不复用运行卷。

登录引导先有界等待 Docker Desktop 的 Linux 引擎，再进入原单实例守护，保留原持久命令和 Flink 确认恢复点。配置错误、Docker 启动超时和重复控制器均明确记录；当前 OS boot time 未变化时不会输出整机重启通过。只有真实新启动、固定源码与重启后审计助手通过，才登记 `host_reboot_verified=true`。

合同与既有守护/检查点恢复联合 **24 passed、0 skipped、0.63 秒**。包括旧测试清单/端点/卷拒绝、额外网络、换镜像/端口/挂载/重启策略拒绝、Docker 启动有界和单实例/旧 PID 等原控制。实际网络切换、启动项和系统重启另行记录，不能由这批合同测试替代。

## 第 2 批：部署与实际恢复验收

2026-11-21 已完成以下现场操作；固定应用版本为 `64a1632eee4e`，继续使用 API `http://127.0.0.1:8004` 和界面 `http://127.0.0.1:5177`。界面保持原样。

| 操作 | 实际结果与验收标准 | 状态 |
| --- | --- | --- |
| 切换运行网络 | PG、CH、缓存 Redis、协调 Redis、Kafka、Flink JM/TM 共 7 个容器均仅加入专用运行网络，镜像、挂载、回环端口和重启策略通过登记校验 | 通过 |
| 隔离测试 | 新建 5 个测试容器及独立网络/卷；旧测试清单因包含运行容器被拒绝，6 个运行端口均被测试入口拒绝；测试空闲时全部停止 | 通过 |
| Kafka 数据落盘 | 发现真实日志在 `/tmp/kafka-logs`，原镜像声明卷并未覆盖该目录；停机导出后迁入具名持久卷，所有文件 SHA-256 完全匹配，保留原 cluster/node 和消费身份 | 通过 |
| Flink 状态迁移 | 从确认的 canonical savepoint 复制至运行目录，逐文件核对；原 URI 保持可访问，严格恢复状态且不允许丢弃未映射状态，运行集群仅 1 个作业 | 通过 |
| PG 和文件备份 | 191 张表、61 个文件、6,352,719 字节；恢复到独立测试 PG，逐表/逐文件核对，无恢复副本 worker；测试 PG 原本停止时，校验按需启动并在结束后停止 | 通过 |
| PG/文件/CH 一致性 | 8 份研究报告、37,761 个序列点和 300 条 D0 数据核对；2 类 CH 数据导出至独立测试 CH 恢复，行数和内容哈希一致 | 通过 |
| 当前用户启动项 | 安装 `XunTradeAgent Runtime Bootstrap`，固定解释器和配置路径；等待 Docker Linux 引擎，READY 后登记启动回执；重复启动实际验证只保留 1 个守护实例 | 通过 |
| 依赖停机恢复 | 实际停止全部 7 个运行容器，由守护自动启动；Flink 从保存点恢复为新作业并确认新的保存点；API 就绪，金融、模型及 Paper 会话逐行保持 | 通过 |
| API 崩溃恢复 | 终止已核验归属的 API 进程树；守护自动恢复固定版本 API/前端/监督器/feed 和 worker；恢复后金融、模型及 Paper 会话逐行保持 | 通过 |
| 真实整机重启 | 检查计划、基线和审计助手已准备；必须实际重启且 OS boot time 变化，登录自动启动、就绪、单作业和数据核对全部通过 | **待安排重启窗口** |

部署中出现 Docker 网络切换后的 Windows 端口转发暂未刷新，重启对应已登记容器后恢复连接，随后完成全部数据与恢复验收。Windows PowerShell 5 的模块搜索环境还可能导致 `Get-FileHash` 不可用，安装器已改用 .NET SHA-256；在该环境实际安装和重复登记通过，快捷方式哈希和固定目标已核对。

验证结果：隔离/守护/恢复合同复验 **24 passed、0 skipped、0.76 秒**；新独立 PG/Kafka/CH 上的分发与 PA 闭环集成验证 **11 passed、0 skipped、86.27 秒**。这 11 项是受控合成数据验证，不计作自然交易日或真实成交。

本轮 **新增模型调用 0**，未修改原预算、调用回执或实盘权限。A 已观察到 1 个 Paper 会话，要求的 3 个交易日窗口仍为 `WAIT`；PA 自然开平仓证据也仍为 `WAIT`。部署恢复通过不代表这两个业务观察门槛已通过。

## 本机运维与重启验收

以下路径相对仓库的 `backend` 目录；均在忽略提交的 `var` 下保存，本机凭据不会进入 Git。

| 文件 | 用途 |
| --- | --- |
| `var/deployments/runtime-20261121/runtime-manifest.json` | 运行身份登记，禁止作为测试清单 |
| `var/validation/isolated-20261121/manifest.json` | 新独立测试清单，测试按需启停 |
| `var/deployments/runtime-20261121/bootstrap-config.json` | 当前用户登录启动配置 |
| `var/deployments/workflow-a-20261120/guardian/status.json` | 最新守护就绪状态与原因码 |
| `var/deployments/runtime-20261121/recovery-drill.json` | 容器停机和 API 崩溃恢复验收 |
| `var/deployments/runtime-20261121/isolation-acceptance.json` | 网络/卷隔离、旧清单拒绝和空闲测试停止验收 |
| `var/deployments/runtime-20261121/reboot-plan.json` | 固定版本、旧 boot time、运行清单和审计助手哈希 |
| `var/deployments/runtime-20261121/reboot-acceptance.json` | 重启后审计结果；当前为 `WAIT/ACTUAL_HOST_REBOOT_REQUIRED` |
| `var/deployments/runtime-20261121/startup-runtime-receipt.json` | 启动来源、版本与 `host_reboot_verified`，当前为 false |

独立测试环境操作（在 `backend` 执行）：

```powershell
.venv/Scripts/python.exe -m scripts.validation_stack start --manifest var/validation/isolated-20261121/manifest.json
.venv/Scripts/python.exe var/validation/isolated-20261121/run_tests.py tests/integration/test_kafka_dispatch.py tests/integration/test_pa_closed_loop.py -q
.venv/Scripts/python.exe -m scripts.validation_stack stop --manifest var/validation/isolated-20261121/manifest.json
```

首次新建测试栈可使用 `scripts.validation_stack create --manifest <backend/var/validation/新目录/manifest.json>`，随后应用 CH DDL；现有清单不能重复 create。旧测试运行器指向保留运行数据，现已被防串用合同拒绝，后续不能继续使用。

安排整机重启前先保存用户其他应用的未保存工作。重启并登录当前用户后，启动项自动等待 Docker、恢复运行依赖及固定版本，再由校验了 SHA-256 的只读助手审计真实 boot time、版本、进程、单一 Flink 作业、API/界面和金融/模型/Paper 基线。只有助手成功才记录 `host_reboot_verified=true`；容器重启或当前会话手动启动无法产生整机重启通过记录。如果改变固定版本或延后到有合法业务进展的日期，需要重新读取基线制定计划，不能修改旧审计结果冒充通过。

回退资料保存在运行目录的 `previous-operators`、`previous-release.json`、迁移前备份和原停止容器中。故障时先核对归属并停止新控制器/发布者，确认当前 Kafka/Flink 最新状态后制定回退；不可同时运行两套带预算 worker，不可将迁移前 Kafka 数据覆盖到已有新消息的数据卷。PG、CH 和 Redis 原数据卷均保留，未删除历史证据。
