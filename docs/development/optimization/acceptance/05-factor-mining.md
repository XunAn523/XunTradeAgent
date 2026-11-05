# 第五步因子挖掘验收记录

日期：2026 年 11 月 6 日。主步骤实施中。每批验收后推送，不将组件通过等同于完整 F1 交付。

## 合同、注册表与模板组件

本批覆盖 FM01 合同预览、FM03 注册表、FM04 有限枚举和独立求值，以及 FM02 的输入补强。新增窗口 [2,3] 得到两个不同标准公式且状态均为 NOT_RUN；失败和结构重复占用尝试；取消、尝试数和内存限制回调分别返回明确终态。五类模板通过手算、未来行情改变、重算、缺失、非有限值和不兼容注册表场景。

来源预检补强：非法 OHLC、负成交量、无效修订被拒绝；预热区内 PRELIMINARY 数据被排除。缓存和事实读取以实际质量状态计数，读取通道另记 manifest，真实 PG 验证两条路径复用同一快照。内容重复时新幂等键同样登记；复用该键提交不同参数被拒绝，避免快照去重绕过请求检查。

本机后端目前 189 passed、1 skipped、1 deselected，7.18 秒；跳过独立 ClickHouse，浏览器另行执行。本批纯模板与合同 22 项、快照边界 13 项，新增预热质量场景 1 项。浏览器 1 passed、14.03 秒，覆盖两种默认来源、保存及研究评估/读取和 API 重启。新批次 CI 待推送后补录。源码身份以本记录所在提交为准。

尚未完成：FM01 的完整任务/发布/分页端点；FM02/FM05 的独立评价访问隔离；FM06 库及数值去重；FM07 的真实 worker 预算、租约、取消、恢复及产物一致性；FM08 指定修订发布；FM09 完整工作台；FM10 全部联合验收。当前 API 显式返回 `formal_mining_enabled=false`。AlphaMaster、F2、F3 未启用。

本批模板组件实施提交 `d3d2380` 的 [Actions 42068881130](https://github.com/XunAn523/XunTradeAgent/actions/runs/42068881130) 五个任务全部成功，包含新合同/求值、快照兼容、浏览器及真实 ClickHouse。持久化任务与独立评价仍待下一批，不按该 CI 结果自动标为完成。

合同和复验入口见[F1 合同](../../factor-mining-contract.md)、`backend/tests/contract/test_factor_template_contracts.py`、`test_snapshot_history_scope.py`、`test_research_input_preflight.py`、`backend/tests/integration/test_snapshot_provenance.py`。所有 PG 测试使用隔离数据库，原研究库未变更。
