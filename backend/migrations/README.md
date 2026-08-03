# PostgreSQL migrations

迁移按文件名顺序幂等执行：

```powershell
cd backend
python -m scripts.migrate
```

MVP 的 PostgreSQL 仅保存参考数据与用户侧历史数据，不保存 K 线事实。实时 K 线仍由 Provider 按需获取并使用 Redis TTL 缓存。

`0003_local_watchlist.sql` 新增本地 MVP 自选表 `local_watchlist_items`。表以 `owner_id + instrument_id` 为主键；当前未接入认证时固定使用 `local`，后续接入用户或账户身份时无需改变收藏接口的数据模型。

`0004_local_watchlist_groups.sql` 新增用户可命名的自选板块，并将 `group_id` 作为自选记录的可空外键。删除板块会将其中标的恢复为未分类，不会删除收藏记录。
