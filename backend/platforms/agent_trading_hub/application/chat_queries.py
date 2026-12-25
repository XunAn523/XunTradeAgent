"""Small read-only tool set. Model text never becomes a database query or command."""
from datetime import date, datetime, timedelta, timezone
import re

from platforms.data_hub.application.tick_history import tick_history

TOOLS = {"market": ("行情快照", "/market"), "ticks": ("Tick 明细", "/market"),
         "watchlist": ("我的自选", "/watchlist"), "factors": ("因子库", "/factors"),
         "backtests": ("策略回测", "/backtests")}
PROVIDERS = {"eastmoney_public": "东方财富", "tencent_cn_public": "腾讯财经 A 股",
             "tencent_us_public": "腾讯财经美股", "sina_public": "新浪财经"}
SIDES = {"SELL": "卖", "BUY": "买", "NEUTRAL": "中性", "UNKNOWN": "未知"}
CN = timezone(timedelta(hours=8))
GUIDE_TOPIC = re.compile(
    r"知识库|手册|工作流|条流程|双流程|闭环|收盘|对账|回测|回撤|因子|行情|选股|风险|准入|诊断|策略|归因|消融|"
    r"成交|报价|逐笔|样本外|留出|过拟合|未来函数|泄漏|时点|数据中台|数据质量|采集|爬虫|投递|"
    r"积压|重启|断连|幂等|权重|模拟|实盘|止盈|止损|开仓|平仓|人工确认|自动政策|"
    r"\b(?:pa|no_trade|paper|pit|f2|tick[s]?|kafka|backtest|factor)\b", re.I | re.ASCII)
EXPLAIN = re.compile(r"解释|说明|介绍|概念|区别|什么|为何|为什么|如何|怎么|原则|要求|规则|标准|流程|分流|方法|知识库|手册")
CURRENT = re.compile(r"自选|最近|最新|我的|今天|昨日|上次|这次|本次|当前|列出|查询|查看|[0-9]{6}")


def plan(question, selected, history, symbol=""):
    if selected != "auto":
        return [selected]
    if guide_followup(question, history):
        return ["knowledge"]
    if not GUIDE_TOPIC.search(question):
        return _structured_plan(question, history)
    structured = _structured_plan(question, history)
    if EXPLAIN.search(question):
        # Methodology questions must not pull a user's recent records without a data intent.
        if not (symbol or CURRENT.search(question)):
            return ["knowledge"]
        return [*structured, "knowledge"]
    if not structured or (not CURRENT.search(question) and re.search(
            r"\b(?:PA|PIT|NO_TRADE|Paper|Kafka)\b|归因|消融|合成|工作流|因子挖掘|收盘对账|回测流程",
            question, re.I | re.ASCII)):
        return ["knowledge"]
    return structured


def guide_followup(question, history):
    if not history or not re.fullmatch(r"(?:它呢|然后呢|为什么|继续|展开|具体|详细|再详细)(?:说说|解释|讲讲|一点|呢)?[？?。]?", question):
        return False
    return any(s["tool"] == "knowledge" and s.get("status") == "ok" for s in history[-1]["sources"])


SYMBOL = re.compile(r"(?<![A-Za-z0-9])(?:\d{6}|[A-Z]{1,3}\d{1,4}|[A-Za-z]{1,6})(?![A-Za-z0-9])")
DATE = re.compile(r"\b(20\d\d-\d\d-\d\d)\b", re.ASCII)


def _structured_plan(question, history):
    intents = {"watchlist": r"自选|关注列表|watchlist", "factors": r"因子|factor",
               "backtests": r"回测|backtest", "ticks": r"tick|逐笔|报价|盘口|买一|卖一|成交明细",
               "market": r"行情|价格|股价|走势|收盘|开盘|日线|K线|涨跌|最新价"}
    found = [key for key, regex in intents.items() if re.search(regex, question, re.I)]
    if not found and re.search(r"\d{6}|\b[A-Z]{2,6}\d{0,4}\b", question, re.ASCII):
        found = ["market"]
    if not found and history and re.search("它|这只|继续|那只|再看|上一个|呢", question):
        found = [s["tool"] for s in history[-1]["sources"] if s["tool"] in TOOLS]
    return found


async def resolve(history_store, question, focus, previous, watchlist):
    if focus:
        return await history_store.instrument(focus.strip().upper().split(".")[0])
    terms = [s for s in SYMBOL.findall(question) if s.lower() not in {"tick", "ticks", "a", "k", "sh", "sz", "bj", "us", "ma"}]
    for term in terms[:4]:
        match = await history_store.instrument(term)
        if match:
            return match
    for item in watchlist:
        if item['display_name'] and item['display_name'] in question:
            return {"instrument_id": item["instrument_id"], "display_name": item["display_name"]}
    if re.search(r"\d{6}|\b[A-Z]{2,6}\b", re.sub("TICKS?", "", question), re.ASCII):
        return None
    for turn in reversed(previous):
        for source in turn['sources']:
            if source.get('instrument_id'):
                return {"instrument_id": source["instrument_id"], "display_name": source["name"]}
    return None


def at(ms):
    return datetime.fromtimestamp(ms/1000, CN).strftime("%Y-%m-%d %H:%M:%S")


def provider_for(instrument, question):
    if instrument.startswith("EQUITY:CN."):
        return "eastmoney_public" if re.search("东财|东方财富", question) else "tencent_cn_public"
    return "tencent_us_public" if instrument.startswith("EQUITY:US.") else "sina_public"


async def query(tool, state, question, target):
    name, path = TOOLS[tool]
    result = {"tool": tool, "label": name, "path": path, "status": "ok",
              "checked": datetime.now(CN).isoformat(timespec="seconds")}
    if tool == "watchlist":
        rows = await state.market_services.watchlist.list_items()
        lines = []
        for row in rows[:20]:
            quote = row.get("quote") or {}
            lines.append(f"{row['symbol']} {row['display_name']}　{quote.get('last') or '暂无报价'}"
                         + (f" · {PROVIDERS.get(quote.get('provider_id'), '公开行情')}" if quote else ""))
        result.update(source="本机自选 · 报价缓存", summary=f"自选共 {len(rows)} 个，最多列出 20 个。\n" + "\n".join(lines))
    elif tool in ("factors", "backtests"):
        is_factor = tool == "factors"
        repo = state.factor_mining_services.library if is_factor else state.backtest_repository
        data = await repo.list(offset=0, limit=5)
        lines = []
        for item in data["items"]:
            if is_factor:
                verdict = {True: "通过", False: "未通过"}.get(item.get("passed"), "暂无结论")
                lines.append(f"{str(item.get('canonical_name') or '未命名')[:80]} · 版本 {item.get('revision')} · {verdict}")
            else:
                request = item.get("request") or {}
                line = f"{str(item['created_at'])[:10]} · {request.get('mode','回测')} · {item.get('state')}"
                if item.get("state") == "SUCCEEDED":
                    run = await repo.get(item["run_id"])
                    metrics = ((run or {}).get("report") or {}).get("metrics") or {}
                    for field, label in (("total_return", "总收益"), ("max_drawdown", "最大回撤")):
                        if isinstance(metrics.get(field), (float, int)):
                            line += f" · {label} {metrics[field]:.2%}"
                lines.append(line)
        result.update(source="本机 PostgreSQL · " + name,
                      summary=f"{name}共 {data['total']} 条，最多列出最近 5 条。\n" + "\n".join(lines))
    elif not target:
        result.update(status="empty", source="本机标的目录", summary="请提供已登记的标的代码，例如 600519、AU0、AAPL 或 EURUSD。")
    else:
        instrument = target["instrument_id"]
        provider = provider_for(instrument, question)
        caption = f"{target['display_name']} {instrument.split(':')[-1]} · {PROVIDERS[provider]}"
        result.update(instrument_id=instrument, name=target["display_name"], source=caption)
        if tool == "market":
            bars = await state.market_services.history_reader.latest_closed_bars(
                provider_id=provider, instrument_id=instrument, timeframe="1d", limit=3)
            rows = await tick_history(state.market_services, provider, instrument, "quote", 1)
            lines = [f"{bar.close_time.astimezone(CN):%Y-%m-%d} 日线收盘 {bar.close.normalize():f}" for bar in bars]
            if rows["rows"]:
                row = rows["rows"][0]
                lines.append(f"{at(row['time_ms'])} 观测，最新 {row['last'] or '—'}，买一 {row['bid'] or '—'}，卖一 {row['ask'] or '—'}")
        else:
            found = DATE.search(question)
            day = date.fromisoformat(found[1]) if found else None
            kind = "quote" if re.search("盘口|报价|买一|卖一|quote", question, re.I) else "trade"
            data = await tick_history(state.market_services, provider, instrument, kind, 5, day)
            lines = []
            if data["state"] == "UNSUPPORTED":
                lines.append("该来源不提供此标的成交明细，以下仅查询报价。")
                kind = "quote"
                data = await tick_history(state.market_services, provider, instrument, kind, 5, day)
            if kind == "trade":
                if data["rows"]:
                    lines.append("公开成交明细，可能聚合或缺失。" + ("日期按采集日推算，数量为源单位。" if provider == "eastmoney_public" else "数量单位为股。"))
                for row in data["rows"]:
                    lines.append(f"{at(row['time_ms'])}　{row['px']} × {row['qty'] or '—'}　{SIDES.get(row['side'], '未知')}")
            else:
                for row in data["rows"]:
                    lines.append(f"{at(row['time_ms'])} 观测　买一 {row['bid'] or '—'}　卖一 {row['ask'] or '—'}　最新 {row['last'] or '—'}")
            if not data["rows"]:
                lines.append("指定时段没有相应入库记录。")
                result["status"] = "empty"
        if not lines:
            result["status"] = "empty"
            lines.append("暂无入库数据，可在行情页选择标的后再查询。")
        result["summary"] = caption + "（北京时间）\n" + "\n".join(lines)
    return result
