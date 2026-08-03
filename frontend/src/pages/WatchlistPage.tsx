import {
  ArrowDownRight,
  ArrowUpRight,
  CandlestickChart,
  ChevronRight,
  CirclePlus,
  Clock3,
  RefreshCw,
  Search,
  Star,
} from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  type AssetClass,
  type WatchlistItem,
  listWatchlistItems,
  removeWatchlistItem,
} from '../services/marketApi';
import './pages.css';

type WatchlistCategory = '全部' | AssetClass;

const categories: { id: WatchlistCategory; label: string }[] = [
  { id: '全部', label: '全部' },
  { id: 'EQUITY', label: '股票' },
  { id: 'FX_SPOT', label: '外汇' },
  { id: 'FUTURE', label: '期货' },
  { id: 'CRYPTO', label: '加密资产' },
];

const assetLabels: Record<AssetClass, string> = {
  EQUITY: '股票',
  FUND: '基金',
  INDEX: '指数',
  BOND: '债券',
  FX_SPOT: '外汇',
  FX_FORWARD: '外汇远期',
  FUTURE: '期货',
  OPTION: '期权',
  CRYPTO: '加密资产',
  CFD: '差价合约',
  COMMODITY: '现货商品',
};

function formatNumber(value: string | null | undefined, digits = 2) {
  const number = Number(value);
  return Number.isFinite(number)
    ? number.toLocaleString('zh-CN', { minimumFractionDigits: digits, maximumFractionDigits: digits })
    : '—';
}

function formatCompact(value: string | null | undefined) {
  const number = Number(value);
  if (!Number.isFinite(number)) return '—';
  if (Math.abs(number) >= 100_000_000) return `${(number / 100_000_000).toFixed(2)}亿`;
  if (Math.abs(number) >= 10_000) return `${(number / 10_000).toFixed(2)}万`;
  return number.toLocaleString('zh-CN', { maximumFractionDigits: 0 });
}

export default function WatchlistPage() {
  const [category, setCategory] = useState<WatchlistCategory>('全部');
  const [query, setQuery] = useState('');
  const [items, setItems] = useState<WatchlistItem[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [removingId, setRemovingId] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const navigate = useNavigate();

  const loadItems = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const response = await listWatchlistItems();
      setItems(response.items);
      setSelectedId((current) => (
        current && response.items.some((item) => item.instrument_id === current)
          ? current
          : response.items[0]?.instrument_id ?? null
      ));
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '读取自选列表失败。');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadItems();
  }, [loadItems]);

  const filtered = useMemo(() => items.filter((item) => {
    const searchable = `${item.instrument_id} ${item.symbol} ${item.display_name} ${item.venue_id}`.toLowerCase();
    return (category === '全部' || item.asset_class === category)
      && searchable.includes(query.trim().toLowerCase());
  }), [category, items, query]);
  const selected = items.find((item) => item.instrument_id === selectedId) ?? filtered[0] ?? null;
  const marketCount = new Set(items.map((item) => item.venue_id)).size;

  const removeItem = async (item: WatchlistItem) => {
    setRemovingId(item.instrument_id);
    setError(null);
    try {
      const response = await removeWatchlistItem(item.instrument_id);
      setItems(response.items);
      setSelectedId((current) => (
        current && response.items.some((entry) => entry.instrument_id === current)
          ? current
          : response.items[0]?.instrument_id ?? null
      ));
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '移除自选失败。');
    } finally {
      setRemovingId(null);
    }
  };

  return <section className="watchlist-page">
    <header className="watchlist-header">
      <div>
        <span className="eyebrow">MY WATCHLIST · SERVER BACKED</span>
        <h2>自选</h2>
        <p>按统一 <code>instrument_id</code> 保存标的；行情页点击收藏后会立即同步到这里。报价由对应 Provider 在读取时刷新。</p>
      </div>
      <div className="watchlist-header__actions">
        <button type="button" className="secondary-button" onClick={() => void loadItems()} disabled={loading}>
          <RefreshCw size={15} className={loading ? 'is-spinning' : ''} /> 刷新
        </button>
        <button type="button" className="primary-button" onClick={() => navigate('/market')}>
          <CirclePlus size={16} /> 添加品种
        </button>
      </div>
    </header>

    <div className="watchlist-summary" aria-label="自选摘要">
      <div><span>自选标的</span><strong>{items.length}</strong><small>后端持久化列表</small></div>
      <div><span>覆盖市场</span><strong>{marketCount}</strong><small>按交易场所自动汇总</small></div>
      <div><span>行情状态</span><strong className="watchlist-summary__live"><i className="status-dot status-dot--success" /> 已接入</strong><small>读取时按 Provider 拉取</small></div>
    </div>

    <div className="watchlist-toolbar">
      <div className="watchlist-filters" aria-label="资产类别筛选">
        {categories.map((item) => <button key={item.id} type="button" className={category === item.id ? 'is-active' : ''} onClick={() => setCategory(item.id)}>{item.label}</button>)}
      </div>
      <label className="watchlist-search"><Search size={16} /><input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="搜索代码、名称或 instrument_id" aria-label="搜索自选资产" /></label>
    </div>

    {error && <p className="market-request-error">{error}</p>}

    <div className="watchlist-layout">
      <section className="watchlist-table-card">
        <div className="watchlist-table-card__header"><span>我的自选</span><small>{loading ? '正在同步…' : `${filtered.length} 个标的`}</small></div>
        <div className="watchlist-table-wrap"><table className="watchlist-table"><thead><tr><th>标的</th><th>市场 / 类型</th><th>最新价</th><th>涨跌幅</th><th>成交量</th><th>成交额</th><th>状态</th><th aria-label="操作" /></tr></thead><tbody>{filtered.map((item) => {
          const change = Number(item.quote?.change_percent);
          const positive = Number.isFinite(change) && change >= 0;
          const priceDigits = item.quote_currency === 'CNY' ? 2 : 4;
          return <tr key={item.instrument_id} className={selected?.instrument_id === item.instrument_id ? 'is-selected' : ''} onClick={() => setSelectedId(item.instrument_id)}>
            <td><strong>{item.symbol}</strong><small>{item.display_name}</small></td>
            <td><span className="watchlist-market-tag">{item.venue_id}</span><small>{assetLabels[item.asset_class]}</small></td>
            <td>{formatNumber(item.quote?.last, priceDigits)} <small>{item.quote_currency}</small></td>
            <td className={positive ? 'is-positive' : 'is-negative'}>{Number.isFinite(change) ? <>{positive ? <ArrowUpRight size={14} /> : <ArrowDownRight size={14} />}{positive ? '+' : ''}{formatNumber(item.quote?.change_percent)}%</> : '—'}</td>
            <td>{formatCompact(item.quote?.volume)}</td>
            <td>{formatCompact(item.quote?.turnover)}</td>
            <td><span className={`watchlist-session${item.quote ? ' is-live' : ''}`}><i />{item.quote ? '已刷新' : '待获取'}</span></td>
            <td><button type="button" className="watchlist-star is-starred" aria-label={`移除 ${item.symbol} 自选`} disabled={removingId === item.instrument_id} onClick={(event) => { event.stopPropagation(); void removeItem(item); }}><Star size={16} fill="currentColor" /></button></td>
          </tr>;
        })}</tbody></table>{!loading && filtered.length === 0 && <div className="watchlist-empty"><p>暂无匹配的自选标的。</p><button type="button" className="secondary-button" onClick={() => navigate('/market')}>前往市场行情收藏 <CandlestickChart size={15} /></button></div>}</div>
      </section>

      {selected ? <aside className="watchlist-detail">
        <div className="watchlist-detail__title"><span>标的详情</span><span className="demo-tag">{selected.provider_id}</span></div>
        <div className="watchlist-detail__asset"><span className="watchlist-detail__asset-mark">{assetLabels[selected.asset_class].slice(0, 1)}</span><div><strong>{selected.symbol}</strong><span>{selected.display_name}</span></div></div>
        <dl className="watchlist-spec"><div><dt>instrument_id</dt><dd><code>{selected.instrument_id}</code></dd></div><div><dt>市场 / 交易所</dt><dd>{selected.venue_id}</dd></div><div><dt>资产类别</dt><dd>{assetLabels[selected.asset_class]}</dd></div><div><dt>报价货币</dt><dd>{selected.quote_currency}</dd></div><div><dt>数据源</dt><dd>{selected.provider_id}</dd></div><div><dt>加入时间</dt><dd>{new Date(selected.added_at).toLocaleString('zh-CN', { hour12: false })}</dd></div></dl>
        <div className="watchlist-detail__note"><Clock3 size={15} /><p>收藏记录由后端保存，页面刷新或切换后端不会丢失。未获取到报价时仍保留标的，以便数据源恢复后自动刷新。</p></div>
        <div className="watchlist-detail__actions"><button type="button" className="secondary-button" onClick={() => navigate('/market')}>查看行情 <CandlestickChart size={15} /></button><button type="button" className="primary-button" onClick={() => navigate('/terminal')}>打开交易终端 <ChevronRight size={15} /></button></div>
      </aside> : <aside className="watchlist-detail watchlist-detail--empty"><Star size={22} /><strong>从行情页添加自选</strong><span>选择标的后点击收藏按钮，列表会保存在后端。</span></aside>}
    </div>
  </section>;
}
