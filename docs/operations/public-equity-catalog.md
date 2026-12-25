# 公开 A 股标的目录增补

本机旧库暂不可用。此次只增补当前标的、行情代码映射和项目既有的基础规格，没有恢复私人自选、成交、策略或历史行情。目录只说明本次收录情况，不能当作回测时点的历史成分，也不改变数据授权或下单开关。

## 来源与本机验收

| 来源 | 筛选规则 | 入库数量 |
| --- | --- | ---: |
| [上交所](https://www.sse.com.cn/assortment/stock/list/share/) | 核对主板 A 股与科创板两份列表的返回总数和上市日期，排除 689009 存托凭证 | 2,318 |
| [深交所](https://www.szse.cn/market/product/stock/list/index.html) | 读取 A 股列表的代码、简称与上市日期，保留代码前导零 | 2,906 |
| [巨潮资讯](https://www.cninfo.com.cn/new/snapshot/companyListCn) 和[腾讯证券](https://gu.qq.com/) | 从巨潮 920 号段筛选 A 股，与腾讯返回的证券代码、名称和日期交叉核对。排除 920305、920680 和当次未取得对应行情的 920316 | 360 |

本机核验过的 CSV 在 `backend/var/local/listings/catalog.csv`，SHA-256 为 `6490047a026615a2f8e1513d4cbab7b3a933210517a67f3872559c7bc19a62e5`。来源快照、校验清单和数据库备份保存在本机，未提交仓库。东财是原系统查询行情时使用的代码映射目标，并非本次清单的来源。

1. 在虚拟机中将原 PostgreSQL 库备份至 `~/backups/pre-public-catalog.dump`，用 `pg_restore -l` 校验目录可读。
2. 先试写并回滚。确认 `public.instruments` 与 `market.instruments` 分别仍为 2 和 3 行，再允许提交。
3. 事务提交新增 5,582 和 5,581 行。两个目录和两套映射各 5,584 条。各市场代码唯一，两个已有自选和两条合成行情名称标记保持原样。再次试写两个目录均新增 0 行。
4. 目录相关 20 项测试通过。API 按代码和名称核对沪深北 5 个样本。浏览器在市场行情页验证 `万科A`、`920000.BJ`、`300750`、`招商银行` 和 `银行` 的联想结果。

## 复用方法

在已配置数据库的后端环境中运行。输入为经核验的 UTF-8 CSV，列名依次为 `venue_id,symbol,display_name,source`。市场与来源依次配对为 `CN.SSE/SSE`、`CN.SZSE/SZSE`、`CN.BSE/CNINFO_QQ`。脚本只读取 CSV，不联网更新行情。每次导入前都要自行核实快照日期、来源与完整性。

```powershell
python -m scripts.add_cn_equity_catalog var/local/listings/catalog.csv
python -m scripts.add_cn_equity_catalog var/local/listings/catalog.csv --apply
```

默认执行完整事务并回滚。只在加上 `--apply` 后提交。少于 3,000 行、缺少任何市场、重复代码、来源与市场不符或存量代码映射冲突时会中止。此命令仅增补缺项，已有名称、规格和历史映射保持原值。若需更名或退市维护，应单独复核。搜索缓存最多保留 30 秒。
