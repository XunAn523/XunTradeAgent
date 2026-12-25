# 本机 Paper 部署与暖色主题验收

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
| 6. 检查界面 | 构建后执行 `pnpm check:bundle`，用浏览器检查主题与图表 | 12 个主页面在 1440 和 390 像素宽度下都能切换日夜，页面无整体横向溢出。图表重绘、标的保留、刷新记忆和存储受限时的切换通过 |
| 7. 重复启动 | 在服务运行时再次调用本机启动器 | 复用已有 API、worker、模拟行情和前端进程，就绪检查仍通过。此项不覆盖 Windows 整机重启 |

这是独立的本机 Paper 环境。东财公共行情仅供行情观察和研究。Paper 稳定性验证采用合成行情，不将观察数据自动用作订单输入。未迁入旧机器的历史账本和模型密钥，未启用付费模型、自动策略路由或实盘券商下单。

## LangAlpha 暖色主题与回归检查

首次访问使用日间主题。桌面在左侧 XT 下方切换，移动端在底栏右侧切换。偏好保存在当前站点的 `xuntrade.theme`，清除站点数据后恢复日间。禁止浏览器存储时，仅当前页面的选择有效。

配色固定到 LangAlpha Web [`45b3a8c` 的设计说明](https://github.com/ginlix-ai/LangAlpha/blob/45b3a8c54147c8ed6797bc42be672419d6066714/DESIGN.md)。后续[灰色主题改动](https://github.com/ginlix-ai/LangAlpha/commit/afe365ad2e5a32895f5f779c5d5bc2ea9aff17e8)改变了画布底色。复核时使用同一版本的 [CSS 变量](https://github.com/ginlix-ai/LangAlpha/blob/45b3a8c54147c8ed6797bc42be672419d6066714/web/src/styles/tokens.css)和 [MarketView 图表常量](https://github.com/ginlix-ai/LangAlpha/blob/45b3a8c54147c8ed6797bc42be672419d6066714/web/src/pages/MarketView/utils/chartConstants.ts)。授权说明和许可证见[第三方声明](../../THIRD_PARTY_NOTICES.md#langalpha-web)。

| 界面元素 | 日间暖纸色 | 夜间炭灰色 |
| --- | --- | --- |
| 画布、卡片、分隔线 | `#F5F4F1`、`#FFFFFF`、`#E8E8E6` | `hsl(0 0% 9.8%)`、`hsl(220 4% 14.5%)`、`#2E3033` |
| 侧栏、选中指示条 | `hsl(60 9% 96.5%)`、`hsl(28 63% 51%)` | `hsl(0 0% 12.5%)`、`hsl(28 78% 60%)` |
| 正文、次要文字 | `#1F1F1E`、`#5F5E5A` | `#E6E6E4`、`#9B9FA6` |
| 主按钮底色、文字 | `#1F1D1A`、`#FAF9F7` | `#ECECEA`、`#1A1B1D` |
| 选中标的边线、提示圆点、RSI | `#D07D33` | `#E9954A` |
| 上涨、下跌、成交量透明度 | `#1A7F37`、`#CF222E`、25% 不透明度 | `#3FB950`、`#F85149`、30% 不透明度 |

均线沿用本项目的周期。MA5、MA10、MA20 取上游同周期色值，MA30 和 MA60 依次使用上游 MA50 的蓝色 `#3B82F6` 和 MA100 的紫色 `#A78BFA`。本次只调整显示颜色。

### 配色验收步骤

| 步骤 | 验收标准 |
| --- | --- |
| 1. 比对来源 | [本地调色板](../../frontend/src/design-system/langalpha-colors.css)中的变量可逐条对应固定版本的 CSS 或图表常量。前端组件引用这些变量，首屏在加载前按保存的主题设置底色 |
| 2. 构建 | 在 `frontend` 执行 `pnpm build` 和 `pnpm check:bundle`，类型检查、构建和入口体积检查均通过 |
| 3. 检查布局 | 在 1440 和 390 像素宽度分别访问总览、行情、自选、Agent 问答、研究、工作流、策略、因子、回测、终端、Paper、运行与恢复。每页切换日夜，无整页横向溢出，展开面板的文字、输入框和按钮可辨识 |
| 4. 验证交互 | 搜索结果背景不透出下层内容，悬停、焦点和选中行有区分。选中标的后切换主题，K 线、网格和成交量同步重绘。标的保持不变，刷新后主题保留 |
| 5. 验证服务 | 本机预览可访问，`/readyz` 返回 `ready` 和 `PAPER`，不触发模型调用或下单 |

股票目录已按[公开来源增补](public-equity-catalog.md)。可在[市场行情](http://127.0.0.1:5177/market)输入“万科A”或“920000.BJ”检查选项。目录支持检索，行情仍由所选来源按需获取。顶部提示只说明 Paper 稳定性验证使用合成行情。

修改配色时先检查 `frontend/src/design-system/tokens.css`、`frontend/src/styles/theme.css` 和 `CandlestickPaint.tsx`。Canvas 需要在主题变化时重新绘制，SVG 使用 CSS 变量。以下测试需要运行中的本地服务、后端 browser 依赖和 Microsoft Edge。测试仅验证内置模拟快照，不提交订单或请求模型。

```powershell
Set-Location 'H:\CodeX\XunTradeAgent\backend'
$env:XUNTRADE_THEME_TEST_URL = 'http://127.0.0.1:5177'
.\.venv\Scripts\python.exe -m pytest -q tests/e2e/test_terminal_theme_browser.py
```
