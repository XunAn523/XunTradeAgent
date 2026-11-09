# AlphaMaster 实际搜索与独立复算试验

2026-11-09 已另行接入[已验证子集正式引擎](qualified-alphamaster.md)。本文保留完整上游探索试验范围，其 65 特征/62 算子及旧候选仍不可直接发布；两个引擎 ID、求值语义和通过范围独立。

2026-11-07 本批新增独立研究 CLI `alpha-discovery.v1`，实际执行外部 AlphaMaster 的 AlphaGPT、受约束采样、LoRD、REINFORCE 更新、StackVM 及其内部 walk-forward 评分。没有将模板搜索重新命名为强化学习。该合同为 **EXPLORATORY_ENGINE_EXECUTION_ONLY**，正式 F1 主链路仍保持 AlphaMaster NOT_ENABLED。

## 每步及验收标准

| 步骤 | 标准 | 实际结果 |
| --- | --- | --- |
| 1 | 按 uv.lock 安装独立可选环境，固定真实上游源码及许可证；不读取上游 .env/config.py | 可选环境 PyTorch 2.15.0+cpu；仅冻结 14 个指定源码/许可证文件，排除上游配置、行情和 broker 模块 |
| 2 | 通过现有快照服务验证 READY、物理内容和 FACTOR 权限，只向子进程传递指定前缀 | 真实东财快照 446 根中只导出最早 236 根；其余行情不进入计算进程 |
| 3 | 固定 adapter/上游/词表/依赖身份、种子、试验次数、公式长度、时间/内存 | adapter 本体也冻结并校验；实际 65 特征、62 算子；seed 7、4 步×8、公式长 6；120 秒、2048 MiB |
| 4 | 实际训练，重复/无效提案同样占次数，登记 START 日志；记录真实参数变化 | 完成 4 步、32 次评估，初末模型参数 SHA 不同；8 个候选通过本次明确截点的因果性探针 |
| 5 | 原 token、原特征、原 VM 和输入摘要可复算；新进程不再次训练 | 新进程从冻结 adapter/源码重建特征，8/8 向量精确一致；没有数据库或模型凭据 |
| 6 | 相同输入新工作目录重跑，结果稳定；预算耗尽不能导入部分结果 | 完整 result.json 逐字节相同；1 秒试验在约 1.078 秒 WALL_TIME_LIMIT，结果 SHA 为空，不导入候选 |
| 7 | 正式独立验证、预热/无效掩码、发布及策略执行 | 尚未资格验证；全部 publication_eligible=false，不能进入正式因子库或 Paper |

最终运行约 5.171 秒，实测进程树峰值 385216512 字节。试验原快照为 N03 的 `01a1b3a6-0df5-7f63-850d-0338a44c39e1`。授权前缀的内容 hash：

```text
91dedd011a95292bd497891b3a314324e9dbe07342185771a0aa4bfd160b1dab
```

最终输入包 SHA `bcd9fc19612b3e4a4dcd4c9e4bc5b92cd39b8ea7f8423b7d3ae8fa8509bf2aa1`；最终结果 SHA `65a04fbc8c4df17f199b9c3a28da1ecc7a703b6037272ce1ebf248d588e88c68`；实际 registry hash `1ff4445205d6c5ad76c7bb7bf4d9fe4c9f4be9137f6b9bd98e15d2062e790df4`。

## 运行和恢复

在 backend 使用已配置的研究数据库、产物目录及获准快照；模型服务配置不会用于该 CLI。可选依赖安装在独立虚拟环境，不改变当前固定部署：

```text
uv sync --locked --extra alphamaster --extra storage --extra dev
<project-python> -m scripts.alpha_discovery --snapshot-id <uuid> --prefix-bars 236 --reference-root <authorized-checkout> --python <optional-python> --output var/research/alpha-001 --steps 4 --batch-size 8 --seed 7
<project-python> -m scripts.verify_alpha_discovery --directory var/research/alpha-001 --python <same-optional-python>
```

如果使用 `UV_PROJECT_ENVIRONMENT`，应指向独立环境。此次本机实际使用 `backend/var/validation/alpha-runtime`。输出目录必须新建，不能覆盖原记录；恢复时读取原收据和日志，若需重新试验创建新 attempt 目录并记录其预算，不从上游旧 checkpoint 或策略文件自动接管。

最大 32 步、每步 32 个样本且乘积不超过 256；前缀 128–2000 根，公式长度 4–8，时间不超过 300 秒、内存不超过 4096 MiB。资源监督复用已有 guardian/进程树回收。计算进程使用白名单环境，`XUNTRADE_LOAD_LOCAL_CONFIG=0`；没有行情源、数据库、LLM 或对象存储凭据。上游根配置用本次研究所需的固定非秘密配置替代，不导入 MT5DataManager。

上游目标采用下一开盘到再下一开盘的 log return；本适配只保留其价格完全位于授权前缀内的决策，末两项不填成零标签。上游内部评分保持其原算法及 standard reward，不能解释为现有含市场规则回测已经通过。

冻结目录中的 `adapter.py` 和上游文件均与输入包摘要绑定；复算直接使用已冻结 adapter，不受后续工作区修改影响。实际源文件增减、字节变化、输入/结果 hash 或词表/依赖不一致均拒绝。原始输入、START 日志、上游训练产物、最终 result、资源收据及独立验证收据留在本机忽略目录，不自动登记数据库候选或从历史 GET 收尾。

## 尚未通过的正式条件

上游特征会清理非有限值，预热及有效掩码尚未映射到正式 F1 合同；本批明确保存 `formal_valid_mask=null`，不把清理后的零认作正式有效样本。抽样截点的前缀探针也不能代替完整算子因果性资格验证。必须先完成这些语义以及受控发布、独立验证/留出、固定修订策略和恢复矩阵，才能另行启用正式搜索接口。

4 项源码/输入/adapter 边界合同通过；实际训练、独立进程复算、完整确定性重跑及墙钟预算验收如上。基础回归 454 passed、236 skipped、26 deselected。本批为真实引擎技术试验通过，不宣称发现有效盈利因子。
