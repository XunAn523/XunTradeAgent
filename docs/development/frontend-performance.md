# 前端路由与图表性能复验

使用项目声明的 Node 24.14.1、pnpm 10.33.0、Playwright 1.64.1。基准是实际生产构建的 `InteractiveCandlestickChart`，不是另写的简化图。受控一万根规范分钟线、1440×1100 和 390×844、默认 DPR 1；全部区间后放大两次，再执行四十次滚轮和四十次真实鼠标捕获平移。每个样本等待两个动画帧，平移还包含自动化往返耗时；这是事件至绘制完成的保守观察，不是 CPU 耗时或行情延迟。

在前端目录执行：

```powershell
pnpm install --frozen-lockfile
pnpm build
pnpm check:bundle
node scripts/build-chart-benchmark.mjs
```

随后在后端目录执行：

```powershell
.venv/Scripts/python.exe -m pytest -q tests/integration/test_chart_performance_browser.py
```

完整浏览器回归另需按运行文档配置独立测试数据库与浏览器。Linux CI 使用 Chromium，Windows 本机使用 Edge；版本及指标不能跨工具链冒称同一次测量。

基准产物、原始四十个样本、输入 SHA-256 和截图保存在忽略目录 `backend/var/validation/s08-chart/`。默认验收要求两种窗口的滚轮和平移 p95 均不超过 100 ms，同时检查价格/成交量确有绘制、原输入完整摘要不变、坐标读取与原始指定点相符、指标及标注操作可用。CI 上传报告和截图七天；阈值不因新增功能放宽。

需要复现改动前计量时，前端运行 `node scripts/build-chart-benchmark.mjs --baseline`，从 Git 的固定 `8b700e4` 原图表代码生成独立包，其他夹具和样式相同；后端显式设置 `XUNTRADE_CHART_MEASUREMENT_LABEL=baseline` 后执行同一测试。这个模式只记录计量，不代表达到预算。完成后清除该环境变量并重新构建当前基准包，默认验收仍强制检查预算。旧代码仅写入忽略的构建目录，不覆盖当前源码或生产构建入口；需要本地存在该 Git 提交。

画布逐根、依次绘制全部可见原始 OHLC、成交量、MACD 柱及 SAR 点；SVG 保留原坐标、指标曲线、十字线、标注与鼠标捕获。没有合并或删除行情，也没有更改因子、策略、回测或订单输入。画布放在 SVG 坐标系内，跟随 viewBox、滚动和像素密度，避免窄屏或带副图时出现坐标偏移。指针与累计滚轮动作在动画帧合并，结束手势时提交最后动作，切换数据和卸载取消旧动作。

该机制不改变服务器原始报告和下载文件；图表输入摘要是显示边界证据，不能替代后端报告复算。实际财务及报告校验继续使用原回测与浏览器验收。
