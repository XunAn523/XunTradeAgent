# AlphaMaster 已验证子集：正式研究接入

2026-11-09 五步中的第 3 步。新增独立引擎 **`alpha_master_rl_qualified_v1`**，接入现有持久任务、独立评价、指定修订发布、策略复用及恢复合同。旧 `alpha_master_rl_v1` 和[完整上游探索 CLI](alpha-discovery-experiment.md)不被提升为已验证引擎。

## 每步与验收标准

| 步骤 | 标准 | 实际结果 |
| --- | --- | --- |
| 1 明确计算语义 | 每个开放特征/算子均有版本、源码身份、预热、缺失和因果性合同；未验证部分不得自动开放 | 开放 RET、HL_RANGE 及 ADD/SUB/MUL/NEG；float32 每步运算；首根无效，缺数不填有效零；所有开放程序逐前缀验证；不使用上游全局常数判断或自动输出归一化 |
| 2 真实强化学习 | 使用固定真实 AlphaGPT、约束采样、LoRD 与 REINFORCE；不得把模板枚举冒充 RL | 实际 4 步 × 8 = 32 次提案，模型初末参数 SHA 不同；失败/重复提案同样消耗持久预算 |
| 3 隔离与身份 | 固定 14 个上游源码/许可证文件，排除 .env、config.py 和行情/券商模块；只给训练/验证前缀 | 实际独立可选解释器执行，计算进程无服务凭据、禁止网络；输入不包含最终留出；最后两项上游收益标签不跨越授权前缀 |
| 4 独立评价 | 训练映射、验证选择、最终留出分离；固定候选后才打开共享持久留出授权 | 真实 PG worker 完成，F1 原独立语义/费用门槛保留；重复研究不能借新名称重用已暴露留出 |
| 5 修订发布和复用 | 只有通过正式报告的指定修订可发布；复算及策略运行使用同一公式，不依赖 Torch 重算 | 受控夹具的指定修订发布、300 根原公式复算、固定修订 DSL 发布与研究执行通过；原因子 SHA 和有效掩码一致 |
| 6 恢复和预算 | 已完成报告可重读；重试稳定键不再训练；已消耗提案不能因重启清零；超时不能导入部分候选 | PG 关闭/重开及稳定键读取通过；重复留出拒绝；真实 0.1 秒限制进入 BUDGET_EXHAUSTED，因子修订数 0；采样中断后必须保留原次数并终止该 run，不自动从零重训 |
| 7 实际界面与回归 | 工作台可选正确引擎并固定参数；不破坏模板流程、旧身份或原包预算 | 真实浏览器切换已验证子集预设并复验完整模板工作台流程通过；前端 build/原冷路由预算通过；基础回归 493 passed、238 skipped、26 deselected；专门实际 PG/库/策略回归 9 passed、1 browser deselected |

专项还验证 32 次训练及原生 StackVM 的每个有效输出与独立 float32 求值器精确相同。新增求值分发模块保留原 `formula_evaluator.py` 的物理字节和 template 请求的默认规范形状，避免仅因新增引擎使原 F1 公式身份、报告或请求 hash 失效。

本次上游在“没有冠军”分支存在训练结束后最后一行打印引用未定义 `save_path` 的缺陷。适配器仅对固定源文件/固定行、无冠军、完整步数、完整提案及全部持久 DONE 同时满足的该项打印异常登记诊断；任何不完整训练或其他错误仍失败。没有生成或冒充上游冠军文件，正式候选使用自己的独立评价。该诊断和实际 Torch/Python/训练适配器 SHA 均写入不可变搜索产物。

## 配置与使用

先用已锁定的 alphamaster 可选环境及已授权参考检出准备源码；不要让 API 导入参考根配置：

```text
<project-python> -m scripts.prepare_qualified_alpha --reference-root <authorized-checkout> --output <new-bundle-directory>
```

向部署的 API/worker 配置 `XUNTRADE_ALPHA_PYTHON=<optional-python>`、`XUNTRADE_ALPHA_BUNDLE=<new-bundle-directory>/upstream`。能力接口只有在解释器及全部源码身份匹配时显示 READY；未配置或发生变更时拒绝新任务。实际验证使用 Python 3.11、PyTorch 2.15.0+cpu，原锁文件不变。

工作台选择“AlphaMaster 已验证子集”，通过原数据预检后创建。API 使用原 `/v1/factor-mining/*`，示例引擎参数：

```json
{
  "engine_id": "alpha_master_rl_qualified_v1",
  "alpha": {"steps": 4, "batch_size": 8, "formula_length": 6},
  "budget": {"max_attempts": 32, "max_seconds": 120, "max_memory_mb": 1024}
}
```

还需指定快照或来源及研究系列；正式数据/日历/来源用途、样本数和费用要求沿用 F1。模板字段仅用于模板引擎，不能通过填写更大的模板空间扩展本引擎的已验证语法。

本批是注册引擎和受控技术验收，不宣称真实市场存在可发布盈利因子。既有真实 F1 研究仍为 18 次试验、0 个可发布候选。固定因子组合的 schema/纯求值基础已预留但创建仍被拒绝，须第 4 步另行验收；本批也不切换持续合成 Paper 的策略。
