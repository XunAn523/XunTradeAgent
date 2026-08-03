# PostgreSQL migrations

迁移按文件名顺序幂等执行：

```powershell
cd backend
python -m scripts.migrate
```

MVP 的 PostgreSQL 仅保存参考数据与用户侧历史数据，不保存 K 线事实。实时 K 线仍由 Provider 按需获取并使用 Redis TTL 缓存。

`0003_local_watchlist.sql` 新增本地 MVP 自选表 `local_watchlist_items`。表以 `owner_id + instrument_id` 为主键；当前未接入认证时固定使用 `local`，后续接入用户或账户身份时无需改变收藏接口的数据模型。
