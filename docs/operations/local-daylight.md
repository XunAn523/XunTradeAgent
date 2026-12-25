# 本机 Paper 部署与日间主题验收

## 访问与启动

本机代码位于 `H:\CodeX\XunTradeAgent`。使用当前 Windows 用户的 SSH 身份从 `git@github.com:XunAn523/XunTradeAgent.git` 拉取 `main`。前端使用 Vite 构建产物的本地预览服务。仅在本机访问，未配置公网入口和开机自启。

- [交易终端](http://127.0.0.1:5177/terminal)保留原有交易连接和账户选择。选中左侧品种后查看图表。公共行情首次采集走队列，等待提示期间没有价格时应保持订单禁用。
- [Agent 研究](http://127.0.0.1:5177/research)可以直接验证配色。在顶部选择 `parquet_replay · 内置模拟数据`，搜索并选择 `600519`，点“获取/验证”。收起 PA 面板即可查看日线和成交量，无需开始分析。
- [运行与恢复](http://127.0.0.1:5177/runtime)显示运行状态。[就绪接口](http://127.0.0.1:8004/readyz)应返回 HTTP 200、`ready` 和 `PAPER`。

重新登录 Windows 后双击 `H:\CodeX\Start-XunTradeAgent.cmd`。仅检查和拉起服务时可在 PowerShell 执行以下命令。

```powershell
& 'H:\CodeX\Start-XunTradeAgent.cmd' --no-open
```

此启动器、虚拟机及其专用 SSH 身份、私有数据库配置只在本机保存。重新克隆仓库不会生成它们。不要删除 `H:\CodeX\.xun-tools` 或 `backend\var\local`。启动器会检查 VMware、容器、回环转发和 Flink，再按需拉起后台进程和前端。它不会重复初始化模拟数据。等待启动失败时查看 `backend\var\local` 下的 `supervisor.log`、`api.log`、`checkpoints.log` 和 `ui.log`。Flink 恢复依赖已确认的保存点和匹配的作业包，缺少凭据或保存点时先排查原因。

## 部署步骤与验收

| 步骤 | 本机实施 | 验收标准 |
| --- | --- | --- |
| 1. 获取代码 | GitHub SSH 拉取主分支，使用锁文件安装前后端依赖，打包 Flink 作业 | 远端是 SSH 地址，前端生产构建和作业编译通过，私钥和本机配置不进入 Git |
| 2. 运行基础服务 | VMware Ubuntu 虚拟机分配 4 个虚拟 CPU 和 8 GiB 内存，使用仓库的 Paper Compose 配置 | PostgreSQL、ClickHouse、Kafka、两套 Redis、Flink JobManager 与 TaskManager 共 7 个容器运行，主机只用回环端口连接 |
| 3. 初始化存储与队列 | PostgreSQL 迁移到 0073，应用 4 份 ClickHouse 脚本，校验 38 个事件结构和 Kafka 主题 | 重跑迁移计划无待执行项，主题核验通过，Flink 只有一个运行中的行情规范化作业且保存点已确认 |
| 4. 启动 Paper | Uvicorn 监听 8004，前端监听 5177，监督进程运行所需 worker | 就绪接口 6 类依赖均为 UP，11 个必需 worker 为 READY，未启用的因子提案 worker 为 NOT_REQUIRED |
| 5. 核对数据 | 向空白环境初始化两个标的的合成日线，随后按注册交易日历跟随 | 初始 `parquet_replay` 数据中 600519 和 600036 各有 300 个不同的日线开盘时间，页面显示模拟数据提示。后续数量可随交易日增加 |
| 6. 检查界面 | 构建后执行 `pnpm check:bundle`，用浏览器检查主题与图表 | 11 个主页面在 1440 和 390 像素宽度下都能切换日夜，页面无整体横向溢出。图表重绘、标的保留、刷新记忆和存储受限时的切换通过 |
| 7. 重复启动 | 在服务运行时再次调用本机启动器 | 复用已有 API、worker、模拟行情和前端进程，就绪检查仍通过。此项不覆盖 Windows 整机重启 |

这是独立的本机 Paper 环境。东财公共行情仅供行情观察和研究。Paper 稳定性验证采用合成行情，不将观察数据自动用作订单输入。未迁入旧机器的历史账本和模型密钥，未启用付费模型、自动策略路由或实盘券商下单。

## 日间主题与回归检查

首次访问使用日间主题。桌面在左侧 XT 下方切换，移动端在底栏右侧切换。偏好保存在当前站点的 `xuntrade.theme`，清除站点数据后恢复日间。禁止浏览器存储时，仅当前页面的选择有效。

当前日间主题按照项目第三方声明中的 [LangAlpha Web 浅色 CSS](https://github.com/ginlix-ai/LangAlpha/blob/main/web/src/styles/tokens.css) 与[设计说明](https://github.com/ginlix-ai/LangAlpha/blob/main/DESIGN.md) 调整，使用现有组件与本地数据。夜间配色保持原样。

| 界面元素 | 日间色值与验收要求 |
| --- | --- |
| 工作区与面板 | 背景 `#F4F4F4`、白色面板、`#E6E6E6` 分隔线。搜索建议使用白底，悬停行有清晰标记 |
| 文字与主按钮 | 正文 `#1F1F1E`、次要文字 `#5F5E5A`，主按钮为 `#1F1D1A` 底和 `#FAF9F7` 字 |
| 导航与提示 | 选中项用中性灰底，位置标记为 `#FFAA21`，模拟数据提示左边线为 `#D07D33` |
| 行情 | 涨跌蜡烛和买卖操作使用 `#1A7F37`、`#CF222E`，EMA 指标线使用 `#2A78D6`。切换主题后当前图表和选中标的保留 |

股票目录已按[公开来源增补](public-equity-catalog.md)。可在[市场行情](http://127.0.0.1:5177/market)输入“万科A”或“920000.BJ”检查选项。目录支持检索，行情仍由所选来源按需获取。顶部提示只说明 Paper 稳定性验证使用合成行情。

修改配色时先检查 `frontend/src/design-system/tokens.css`、`frontend/src/styles/daylight.css` 和 `CandlestickPaint.tsx`。Canvas 需要在主题变化时重新绘制，SVG 使用 CSS 变量。以下测试需要运行中的本地服务、后端 browser 依赖和 Microsoft Edge。测试仅验证内置模拟快照，不提交订单或请求模型。

```powershell
Set-Location 'H:\CodeX\XunTradeAgent\backend'
$env:XUNTRADE_THEME_TEST_URL = 'http://127.0.0.1:5177'
.\.venv\Scripts\python.exe -m pytest -q tests/e2e/test_terminal_theme_browser.py
```
