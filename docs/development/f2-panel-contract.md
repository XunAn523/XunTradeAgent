# F2 面板合同与合成 PIT 验收

2026-11-07 用户确认暂无历史成员/退市/PIT 真实数据，先完成面板合同和合成验证。本批提供独立研究 CLI，范围为 `SYNTHETIC_TECHNICAL_TEST`；不接收 REAL，不授予因子发布或 Paper 资格，原 `factor-mining.v1` 不改变语义。

## 逐步标准与结果

| 步骤 | 实现及验收标准 | 本批结果 |
| --- | --- | --- |
| 1 | 固定 `factor-panel.v1`、股票池版本、明确会话/决策时间和原 F1 公式摘要；未知字段/真实标签/无时区或重复修订拒绝 | 通过；最大 32 标的、300 会话、5000 面板点、10000 价格记录 |
| 2 | 成员与行业/流通市值同时包含 economic effective_at 和 known_at；仅选择当时已生效且已知的修订 | 通过；未来修订不能改写旧视图；IPO 前及退市后成员按历史记录变化 |
| 3 | 逐根价格包含 available_at；未来价格修订不进入历史窗口；缺数保留行及无效掩码 | 通过；缺失当前价格、预热及所需窗口缺数保持不可计算，不填零或删除成员 |
| 4 | 复用冻结 F1 原求值器；逐日处理行业与 log 流通市值 | 通过；采用行业固定效应的 FWL 残差化，残差与行业及 log 市值正交；组内市值常数有明确状态 |
| 5 | 逐日截面 Pearson/Rank IC，保留缺失标签及末日 | 通过；next-session close return 为研究标签，不称可成交净收益；无法计算时保留状态 |
| 6 | 真实运行合成 fixture，保存不可覆盖且可验证的产物 | 通过；60 会话、450 成员行、56 个可计算日期；原始输入、面板、评价和最后发布的 receipt 全部留存 |
| 7 | 核对真实 PIT 来源、历史覆盖及主链路接入 | 用户暂无数据；仍待后续，不能称真实截面选股验收通过 |

合成输入 SHA-256 为 `4a1741bc0de01dc631ec592c48b772206e060434e980d6fd733761596d61c26c`。fixture 有 8 个合成标的、IPO、退市及“经济日期较早、获知日期较晚”的行业/市值修订，均明确标记模拟数据。它不能证明真实历史股票池完备或没有存活偏差。

## 使用和产物

在 backend 执行，不会连接数据库、行情服务或模型：

```text
.venv/Scripts/python.exe -m scripts.panel_research --synthetic --output var/research/f2-synthetic-run-001
.venv/Scripts/python.exe -m scripts.panel_research --input var/research/f2-synthetic-run-001/input.json --output var/research/f2-synthetic-run-002
```

输出目录必须不存在，防止覆盖证据。输入文件最多 4 MiB，产物合计最多 16 MiB；各文件 flush/fsync 后最后写 receipt，缺少 COMMITTED receipt 的目录不可当作完整结果。receipt 绑定输入及每个 JSON 的物理 SHA/大小；相同输入的全部输出逐字节一致。

`panel.json` 保存每日期的完整可见成员、价格/分类缺失、获知时点、原因子和中性化因子；`evaluation.json` 保留每日期的配对标的、缺失标签数量及 IC。面板与评价输入 hash/公式不一致时拒绝混用。标签在独立评价函数中计算，不用于成员选择或行业市值拟合。

本批是面板技术验证，没有搜索参数选择或独立未暴露 holdout 的声明；所有结果 `publication_eligible=false`。真实多标的执行、费用、组合净值及固定组合评价另属 F3/回测，不从这里的 IC 推断。

## 验证

8 项合同通过：未来基础数据/价格修订前缀不变，IPO/退市，缺数与末日标签保留，中性化正交性，重复/浮点财务输入/REAL/无时区拒绝，确定性产物及覆盖拒绝。基础回归 450 passed、236 skipped、26 deselected。运行证据保存在本机忽略目录 `backend/var/deployments/f2-synthetic-20261107/`。当前固定研究和 Paper 服务保持原发布。
