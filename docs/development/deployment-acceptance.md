# 2026-11-07 本机研究部署验收

本文保留 11 月 7 日的历史部署记录。**当前研究版本与模型已于 11 月 9 日更新**，入口、逐步标准和实际结果见[五步交付与当前部署](five-steps-delivery-20261109.md)，当日首次模型切换记录另见[研究界面部署验收](research-deployment-20261109.md)。GitHub CI 已按用户要求关闭。

以下为当时对应[下一阶段 N02](next-stage-plan.md)的通过范围：实际研究部署，Paper 独立账户/来源/持续运行由 N04 后续验收；不接入实盘。当时 N01 的 GitHub 账户阻塞独立存在，不能把本地验收称为远端 CI 已通过。

## 实际版本及入口

- 固定代码：`1fb22dea6634dee0bab15e54445870cc26f81902`。
- 前端：`http://127.0.0.1:5173`；API：`http://127.0.0.1:8000`。
- 部署类型：RESEARCH；必要独立 worker 为 F1 挖掘和版本回测。
- 后端从该提交的 Git archive 发布，使用独立 `.venv` 及锁定 storage/events 依赖；前端独立冻结安装、生产构建及十路由预算通过。
- 实际进程不使用开发目录热更新；后续代码修改不会替换正在运行的固定版本。

本机发布位置与来源 archive SHA、进程 PID/创建时刻/命令/cwd、配置位置记录在忽略的 `backend/var/deployments/active-release.json`。研究配置覆盖记录在 `research-profile.json`，没有把数据库或模型密钥写入该文件。备份、日志和实际截图在同一忽略目录，仅供本机审阅，不提交 Git。

## 数据保护和迁移

1. 原 PostgreSQL 保留原实例，使用原 DDL 连接及 owner role。一致性备份恢复到随机隔离库，100 张表原内容逐项一致，再执行至 0040。
2. 校验全部 126 个登记产物的大小/SHA，其中 123 个来自原 MinIO S3 对象。存储位置不能由 URI 的路径部分猜测，必须按 scheme/bucket/key 读取。
3. MinIO 和 ClickHouse 分别在停止期间进行只读全卷备份，包含原 MinIO 版本/元数据；备份完成后恢复服务。MinIO、ClickHouse、原 PG 备份及校验收据只在本机私有目录。
4. 原库前向迁移至 0040。另从原备份恢复 0024 基线，按原列比较当前原库全部 100 张表，原记录无一缺失。
5. 使用[产物位置迁移工具](artifact-relocation.md)，先在恢复库演练，再原子更新原库的 126 处 URI 至当前文件存储。artifact ID、内容 SHA/大小和原报告内容保留，原 S3 对象没有删除。
6. 通过实际产物仓库重新打开并验证全部 126 个内容；原六份回测、十二份旧因子运行通过真实 API 读取，未在读取时重算或提升 LEGACY 验证。

Docker 初始因旧 IPC socket 无法启动。修复仅隔离本轮启动进程使用的 socket-only 运行目录，保留原条目，再创建空运行目录；没有重置 Docker、删除数据卷或清空密钥存储。修复记录在本机私有部署目录。

## 就绪、重启及前端

| 操作 | 标准及实际结果 |
| --- | --- |
| `/healthz` / `/readyz` | 实际进程可响应；RESEARCH ready |
| 必要依赖 | 原 PostgreSQL、Redis、ClickHouse 与当前产物目录全部 UP |
| 必要 worker | F1、版本回测均有真实新鲜 READY 心跳 |
| 重复启动 worker | 均返回 ALREADY_RUNNING，原进程继续使用 |
| 重启 API | 先验证实际 PID、创建时刻、完整命令和 cwd，只停止本部署进程；重启后六份原报告逐字段相同 |
| 真实前端 | 十个路由连接当前 API，预期语义标题可见、没有页面 JS 错误；总览/运行状态截图已查看 |
| 构建 | 独立 Node/pnpm 冻结安装、TypeScript、生产构建及原 132750 字节冷路由预算通过 |

第一次部署 UI 探针错误地要求标题必须为 h1，而实际页面语义标题使用其他 heading 层级。探针改为原生产路由测试相同的可访问 heading/name 条件后十项通过；没有修改页面来适配该探针。

历史 Outbox 积压与死信保留，当前没有启用发布/采集或自动 Paper 来消耗历史队列。旧 ACCEPTED 委托仍保留，未被新 worker 接管。N04 需先完成独立账户、来源资格及历史队列边界核对。当前 Agent 先使用 deterministic，真实模型验收按用户已确认的服务及 ¥10 本轮预算在 N05 执行。

## 启动、停止与回退

已启动的服务由本机 active-release 记录定位。重新启动前先从原安全配置注入数据库/Redis/ClickHouse 凭据，再加载私有研究 profile 覆盖；不得把凭据写进公开文档。以记录中的发布 backend 为 cwd，使用该发布的项目解释器：

```text
<release-python> -m scripts.worker_runtime --check
<release-python> -m scripts.worker_runtime
<release-python> -m uvicorn apps.api.src.main:app --host 127.0.0.1 --port 8000
```

前端在同一发布的 frontend 使用 `pnpm preview --host 127.0.0.1 --port 5173 --strictPort`。检查端口占用，不能结束不属于本部署的进程。后台启动记录应包含创建时刻、解释器/模块、完整命令及 cwd；Windows 使用隐藏窗口及私有日志。

worker 停止使用同发布 backend 中的 `<release-python> -m scripts.worker_runtime --stop`。API/前端先逐项核对 active-release 的进程身份，再由原启动方式停止。回退保持新增 schema、当前产物与原备份，不能反向删列或让旧消费程序处理新版账本。原版本仅限已验证只读兼容范围。

N02 本批实际验收通过；记录所在提交单独 push。当前固定部署版本不随随后纯文档提交改变。
