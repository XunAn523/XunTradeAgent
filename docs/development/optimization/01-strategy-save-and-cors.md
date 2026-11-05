# 第一步 修复策略保存与跨域请求

目标是让开发环境中的策略编辑器完成创建、保存、校验、发布和重新读取。先解决已复现的草稿保存失败，再补充能防止该问题再次出现的验证。

当前状态：已实施并通过，[验收记录](acceptance/01-strategy-save-and-cors.md)包含浏览器、持久化、错误及回归证据。下文现状描述保留修复前的问题。

## 现状与影响

`frontend/src/services/userStrategyApi.ts` 的 `saveUserStrategyDraft()` 使用 `PUT /v1/user-strategies/{strategy_id}/draft`。后端存在对应路由，但 `backend/apps/api/src/main.py` 的 CORS 方法列表只有 `GET`、`POST`、`PATCH`、`DELETE` 和 `OPTIONS`。

前端默认来自 5173 端口，API 默认位于 8000 端口。浏览器会先发跨域预检，而该预检返回 `400 Disallowed CORS method`，实际保存请求因而无法发出。直接调用 API 的测试客户端不会自动执行浏览器预检，所以现有草稿保存测试通过也无法覆盖该缺陷。

## 涉及代码

| 文件 | 修改目的 |
| --- | --- |
| `backend/apps/api/src/main.py` | 允许草稿保存实际使用的 HTTP 方法 |
| `backend/apps/api/src/config.py` | 核对开发与部署来源配置 |
| `backend/apps/api/src/routers/strategy_authoring.py` | 保留已有草稿路由契约 |
| `backend/apps/api/tests/test_user_strategy_authoring_api.py` | 添加跨域预检与保存读取场景 |
| `frontend/src/services/userStrategyApi.ts` | 核对请求与错误呈现 |
| `frontend/src/pages/StrategyPage.tsx` | 从界面验收保存结果 |

## 实施顺序

1. 在测试中复现来自 `http://localhost:5173` 的 `PUT` 预检失败，确认失败原因是方法限制。
2. 在 CORS 显式方法列表中加入 `PUT`，继续使用来源白名单。
3. 对同一个草稿执行保存和读取，检查返回的 `source_text` 与编辑内容一致。
4. 在真实浏览器里验证一次完整流程，检查保存失败时编辑内容仍保留，且界面不会显示成功。
5. 核对 `127.0.0.1:5173` 与 `localhost:5173` 两个默认来源；部署来源仍由 `CORS_ALLOWED_ORIGINS` 指定。

本次修复保持现有 `PUT` API，不需要更换方法、增加代理或重构请求层。共享请求层留到第八步。

## 最小复现

在项目后端环境中执行以下 Python 片段。修复前基线返回 400，当前应返回 2xx，并在允许的方法中包含 `PUT`。

```python
from fastapi.testclient import TestClient
from apps.api.src.main import create_app

client = TestClient(create_app())
response = client.options(
    "/v1/user-strategies/example/draft",
    headers={
        "Origin": "http://localhost:5173",
        "Access-Control-Request-Method": "PUT",
        "Access-Control-Request-Headers": "content-type",
    },
)
print(response.status_code)
print(response.headers.get("access-control-allow-methods"))
```

该请求只检查中间件，不创建策略。业务测试应使用内存策略服务，浏览器验收另建带测试名称的策略。

## 验证场景

| 场景 | 预期结果 |
| --- | --- |
| 允许来源预检 `PUT` | 2xx，响应允许 `PUT` 与 `Content-Type` |
| 未配置的来源预检 | 不返回允许该来源的 CORS 响应 |
| 创建策略后保存两次 | 读取结果为最后一次保存的完整源代码 |
| 保存后刷新页面 | 在 PostgreSQL 模式下草稿仍可读取 |
| 源代码语法错误 | 草稿可以保存，校验接口返回明确错误 |
| 网络失败 | 界面呈现失败原因，编辑内容仍保留 |

运行针对性 API 测试后运行现有后端测试；前端业务代码发生变化时执行 `pnpm build`。预检修复应有一条覆盖真实方法的回归测试，不需要建立重复覆盖所有方法的测试矩阵。

## 验收标准

- [x] 两个默认开发来源都能通过草稿 `PUT` 预检。
- [x] 浏览器能完成创建、保存、重新打开和校验。
- [x] PostgreSQL 模式下重启 API 后草稿仍存在。
- [x] 未授权来源没有因修复而被放开。
- [x] 既有策略 API 测试继续通过。

## 交付与回退

交付一个聚焦于 CORS 与回归场景的提交，并记录浏览器使用的来源、接口地址和结果。该步骤不涉及数据库迁移；回退代码即可恢复原行为，但原有浏览器保存问题也会恢复。

[返回路线图](README.md) · [下一步](02-runtime-dependencies-and-ci.md)
