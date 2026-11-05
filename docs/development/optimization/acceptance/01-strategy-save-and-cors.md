# 第一步策略保存与跨域验收记录

验收日期：2026 年 11 月 5 日。结果：通过 S01.1 至 S01.5。实施代码和本记录位于同一提交，具体身份以 Git 历史为准。

## 修改

CORS 显式允许已有草稿保存 API 使用的 `PUT`，保留来源白名单。增加两种默认来源及不允许来源的预检回归，补齐两次保存后读取最新完整草稿的场景，并新增真实浏览器及 PostgreSQL 重启持久化验收。

## 验收结果

| 条目 | 实际结果 |
| --- | --- |
| S01.1 缺陷复现 | 修复前两个默认来源均返回 400，回归测试为 2 failed、1 passed |
| S01.2 来源及预检 | 修复后 `localhost:5173` 和 `127.0.0.1:5173` 预检通过，未配置来源仍被拒绝 |
| S01.3 保存读取 | API 与浏览器均连续保存两次并读取最新完整内容；无效语法可保存后由校验接口拒绝 |
| S01.4 浏览器和持久化 | Edge 在 `127.0.0.1` 和 `localhost` 两种实际来源均完成保存、刷新、发布和 API 重启后读取 |
| S01.5 错误处理 | 中断保存请求后保留未保存编辑，重新读取仍为上次已保存内容；恢复后可校验并发布 revision 1 |
| 后端回归 | 78 项通过，4.34 秒 |
| 浏览器 PostgreSQL 集成 | 1 项通过，12.89 秒，内部覆盖两种来源及两次 API 重启 |
| 前端构建 | TypeScript 与 Vite 构建通过 |

## 环境与复验

Windows，Python 3.11.0、pytest 8.4.2、FastAPI 0.136.0、httpx 0.28.1、asyncpg 0.31.0、Playwright 1.64.1、Edge 156.0.4314.50、PostgreSQL 16.14。

数据库使用单独初始化的本机 PostgreSQL 集群，监听 `127.0.0.1:55432`，数据库名 `xuntradeagent_test_s01`，24 条迁移在空库执行通过。没有变更已有 PostgreSQL 服务或研究库。浏览器使用空闲测试端口及显式来源配置，默认 5173 端口白名单由预检回归单独验证。

测试入口为 `backend/apps/api/tests/test_user_strategy_authoring_api.py` 和 `backend/tests/e2e/test_strategy_authoring_browser.py`。浏览器测试要求已迁移的本机 `xuntradeagent_test_*` 数据库、前端依赖及 Playwright，设置 `XUNTRADE_TEST_DATABASE_URL` 后执行：

```powershell
python -m pytest -q tests/e2e/test_strategy_authoring_browser.py
```

数据库身份与来源约束由测试检查。测试仅启动和停止自己的 API、Vite 与无头浏览器。实际操作结果、服务日志及截图保存在被 Git 忽略的 `backend/var/validation/s01/`，该目录属于本机验收产物，不是源码运行依赖。

第二步补充复验：锁定环境下使用实际 5173 端口和默认 CORS 配置，再次在两种来源完成上述流程，1 passed，11.17 秒。测试支持 `XUNTRADE_BROWSER_PORT=5173`，本次未覆盖自定义 CORS 白名单。

[完整优化文档](../complete-optimization-plan.md) · [第一步方案](../01-strategy-save-and-cors.md)
