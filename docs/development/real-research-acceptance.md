# N03 真实行情 F1 研究验收

日期：2026-11-07。实际 RESEARCH 发布版本为 `1fb22dea6634`；本批为研究补充固定日历及登记工具。真实行情只用于当前已允许的观察/研究。Paper 另使用自有合成行情，不把本次研究用途扩展为执行用途。

## 操作与逐步验收

| 步骤 | 操作 | 验收标准 | 本次结果 |
| --- | --- | --- | --- |
| 1 | 查询来源、标的及实际日线 | 明确来源、规格、时区、复权及物理内容；缺口必须预检 | `eastmoney_public`，`EQUITY:CN.SSE:600000`，1d、RAW；首次 202 后完成实际采集 |
| 2 | 核对官方交易日历，先 plan 再登记新版本 | 节假日和周末明确关闭；不覆盖旧日历/规格；重复执行不改变有效时间；内容冲突拒绝 | 2025/2026 共 730 日、485 个交易日；仅为所选普通上证标的追加规格 |
| 3 | 冻结有界快照并预检 | 300–500 根上限内，完整日历/规格引用、SHA 和用途固定；预检必须 READY | 2025-01-02 至 2026-11-06，446 根；READY、无阻塞原因 |
| 4 | 提交默认有限 F1 搜索 | 固定输入和请求；训练、验证、holdout 分离；worker 实际运行完成 | 18 个模板，训练 236、验证 87、holdout 88；单次 attempt、SUCCEEDED |
| 5 | 读取并独立复算搜索产物 | 原公式、原有效掩码和原搜索前缀全部精确一致；不利用 holdout 重新挑选 | 18/18 精确相同；`template-evaluator-v1` |
| 6 | 检查独立报告及发布保护 | 不降低阈值；失败候选不能发布 | 登记 2 个 revision 1，均因 holdout 方向及净收益不达标失败；两次发布均 409 |
| 7 | 重启 API 并重用原请求键 | GET 结果重启前后完全相同；原 action key 返回同一 run、相同业务字段，不再搜索 | 通过；POST 原记录不带 GET 聚合的 `resources` 诊断投影，两者业务字段完全相同 |

输入快照 `01a1b3a6-0df5-7f63-850d-0338a44c39e1`，内容 SHA-256：

```text
942029c5bd0d16a0907ab90bdbbd8c3d13debe7c0f86c66047b8246518a1d43e
```

搜索 run：`01a1b3a6-9e1b-7ae3-874e-44eab0f74cbe`。本次没有可发布候选，不宣称盈利或交易有效，也未因此创建订单。已使用的 holdout 必须继续服从暴露登记，不能通过换 research series 重置其独立性。

## 日历登记与版本边界

公开审阅文件为 `backend/reference_data/sse-calendar-2025-2026.json`。依据上交所 [2025 年休市通知](https://www.sse.com.cn/disclosure/dealinstruc/closed/c/c_20241223_10767110.shtml)及 [2026 年休市通知](https://www.sse.com.cn/disclosure/announcement/general/c/c_20251222_10802507.shtml)，节假日按通知关闭，调休工作日中的周末仍休市。该版本只覆盖 2025/2026，不自动外推未来年份或其他交易所。

登记版本为 `sse-official-2025-2026-v1:c3bd4607f0f1764a1d44ff45e913e8501509285345ba095556879e810f00d75e`。审阅日期不影响内容版本；来源、休市范围等语义变化产生新 SHA。普通主板默认每手/最低 100 股、价格步长 0.01；脚本拒绝 ST、缺失标的及非适用代码，不能据此支持所有证券类型。

在 backend 使用已配置的 DDL 连接及 owner role；先检查只读计划，再显式应用：

```text
.venv/Scripts/python.exe -m scripts.register_sse_calendar --instrument-id EQUITY:CN.SSE:600000
.venv/Scripts/python.exe -m scripts.register_sse_calendar --instrument-id EQUITY:CN.SSE:600000 --apply
```

登记在一个事务中完成，使用版本锁；已有版本的模板、全部日历行或规格不一致时拒绝，已终止规格不重新激活。修订须追加版本，不能修改已被快照引用的历史。该操作不修改数据来源授权。

## 代码验证与证据保存

本批日历合同、真实 PostgreSQL 登记、快照溯源及输入预检共 13 项通过；基础离线回归 427 passed、235 skipped、26 deselected（跳过的是未在该命令启用的外部集成，相关 PG 用例已单独执行）。日历登记包含重复执行、篡改拒绝、缺失标的整笔回滚、已终止规格拒绝案例。

实际输入、报告、重算和重启收据保存在本机忽略目录 `backend/var/deployments/real-research-*.json`，不提交行情正文或私有配置。N03 在上述真实研究范围内通过；GitHub CI 仍受 N01 账户条件阻塞，不能把本机通过写成当前 CI 通过。
