import { ArrowDownRight, ArrowUpRight, CandlestickChart, ChevronRight, CirclePlus, Clock3, Search, Star } from 'lucide-react';
import { useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import './pages.css';

type AssetClass = '全部' | 'A 股' | '外汇' | '期货' | '美股';

type WatchlistInstrument = {
  instrumentId: string;
  symbol: string;
  name: string;
  assetClass: Exclude<AssetClass, '全部'>;
  venue: string;
  quoteCurrency: string;
  last: number;
  change: number;
  precision: number;
  session: string;
  timezone: string;
};

const categories: AssetClass[] = ['全部', 'A 股', '外汇', '期货', '美股'];

const instruments: WatchlistInstrument[] = [
  { instrumentId: 'CN.SSE.600519', symbol: '600519.SH', name: '贵州茅台', assetClass: 'A 股', venue: 'SSE', quoteCurrency: 'CNY', last: 778.03, change: 0.78, precision: 2, session: '已收盘', timezone: 'Asia/Shanghai' },
  { instrumentId: 'CN.SZSE.000001', symbol: '000001.SZ', name: '平安银行', assetClass: 'A 股', venue: 'SZSE', quoteCurrency: 'CNY', last: 11.8, change: 0.34, precision: 2, session: '已收盘', timezone: 'Asia/Shanghai' },
  { instrumentId: 'FX.OTC.USD/CNH', symbol: 'USD/CNH', name: '美元 / 离岸人民币', assetClass: '外汇', venue: 'OTC', quoteCurrency: 'CNH', last: 7.1837, change: -0.06, precision: 4, session: '交易中', timezone: 'UTC' },
  { instrumentId: 'CN.CFFEX.IF2608', symbol: 'IF2608', name: '沪深 300 股指期货', assetClass: '期货', venue: 'CFFEX', quoteCurrency: 'CNY', last: 4062.6, change: -0.18, precision: 1, session: '已收盘', timezone: 'Asia/Shanghai' },
  { instrumentId: 'CN.SHFE.AU2608', symbol: 'AU2608', name: '沪金期货', assetClass: '期货', venue: 'SHFE', quoteCurrency: 'CNY', last: 1087.28, change: 0.42, precision: 2, session: '已收盘', timezone: 'Asia/Shanghai' },
  { instrumentId: 'US.NASDAQ.AAPL', symbol: 'AAPL', name: 'Apple Inc.', assetClass: '美股', venue: 'NASDAQ', quoteCurrency: 'USD', last: 213.15, change: 0.51, precision: 2, session: '盘后', timezone: 'America/New_York' },
];

function formatPrice(instrument: WatchlistInstrument) {
  return instrument.last.toLocaleString('en-US', { minimumFractionDigits: instrument.precision, maximumFractionDigits: instrument.precision });
}

export default function WatchlistPage() {
  const [category, setCategory] = useState<AssetClass>('全部');
  const [query, setQuery] = useState('');
  const [selectedId, setSelectedId] = useState(instruments[0].instrumentId);
  const [starred, setStarred] = useState(() => new Set(instruments.map((instrument) => instrument.instrumentId)));
  const navigate = useNavigate();
  const filtered = useMemo(() => instruments.filter((instrument) => {
    const searchable = `${instrument.instrumentId} ${instrument.symbol} ${instrument.name} ${instrument.venue}`.toLowerCase();
    return starred.has(instrument.instrumentId) && (category === '全部' || instrument.assetClass === category) && searchable.includes(query.trim().toLowerCase());
  }), [category, query, starred]);
  const selected = instruments.find((instrument) => instrument.instrumentId === selectedId) ?? filtered[0] ?? instruments[0];

  const toggleStar = (instrumentId: string) => {
    setStarred((current) => {
      const next = new Set(current);
      if (next.has(instrumentId) && next.size > 1) next.delete(instrumentId);
      else next.add(instrumentId);
      return next;
    });
  };

  return <section className="watchlist-page">
    <header className="watchlist-header">
      <div>
        <span className="eyebrow">UNIVERSAL INSTRUMENT WATCHLIST</span>
        <h2>自选资产</h2>
        <p>以统一 <code>instrument_id</code> 管理 A 股、外汇、期货与美股；当前为本地静态 fixture。</p>
      </div>
      <div className="watchlist-header__actions">
        <span className="demo-tag">本地演示</span>
        <button type="button" className="primary-button"><CirclePlus size={16} /> 添加品种</button>
      </div>
    </header>

    <div className="watchlist-summary" aria-label="自选资产摘要">
      <div><span>自选标的</span><strong>{starred.size}</strong><small>统一资产目录</small></div>
      <div><span>覆盖市场</span><strong>4</strong><small>A 股 · 外汇 · 期货 · 美股</small></div>
      <div><span>行情状态</span><strong className="watchlist-summary__live"><i className="status-dot status-dot--success" /> fixture</strong><small>未建立实时订阅</small></div>
    </div>

    <div className="watchlist-toolbar">
      <div className="watchlist-filters" aria-label="资产类别筛选">
        {categories.map((item) => <button key={item} type="button" className={category === item ? 'is-active' : ''} onClick={() => setCategory(item)}>{item}</button>)}
      </div>
      <label className="watchlist-search"><Search size={16} /><input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="搜索代码、名称或 instrument_id" aria-label="搜索自选资产" /></label>
    </div>

    <div className="watchlist-layout">
      <section className="watchlist-table-card">
        <div className="watchlist-table-card__header"><span>我的自选</span><small>{filtered.length} 个标的</small></div>
        <div className="watchlist-table-wrap"><table className="watchlist-table"><thead><tr><th>标的</th><th>统一资产标识</th><th>市场 / 类型</th><th>最新价</th><th>涨跌幅</th><th>状态</th><th aria-label="操作" /></tr></thead><tbody>{filtered.map((instrument) => {
          const positive = instrument.change >= 0;
          return <tr key={instrument.instrumentId} className={selected.instrumentId === instrument.instrumentId ? 'is-selected' : ''} onClick={() => setSelectedId(instrument.instrumentId)}>
            <td><strong>{instrument.symbol}</strong><small>{instrument.name}</small></td><td><code>{instrument.instrumentId}</code></td><td><span className="watchlist-market-tag">{instrument.venue}</span><small>{instrument.assetClass}</small></td><td>{formatPrice(instrument)} <small>{instrument.quoteCurrency}</small></td><td className={positive ? 'is-positive' : 'is-negative'}>{positive ? <ArrowUpRight size={14} /> : <ArrowDownRight size={14} />}{positive ? '+' : ''}{instrument.change.toFixed(2)}%</td><td><span className={`watchlist-session${instrument.session === '交易中' ? ' is-live' : ''}`}><i />{instrument.session}</span></td><td><button type="button" className={`watchlist-star${starred.has(instrument.instrumentId) ? ' is-starred' : ''}`} aria-label={`${starred.has(instrument.instrumentId) ? '移除' : '添加'} ${instrument.symbol} 自选`} onClick={(event) => { event.stopPropagation(); toggleStar(instrument.instrumentId); }}><Star size={16} fill="currentColor" /></button></td>
          </tr>;
        })}</tbody></table>{filtered.length === 0 && <div className="watchlist-empty">没有匹配的自选标的。</div>}</div>
      </section>

      <aside className="watchlist-detail">
        <div className="watchlist-detail__title"><span>资产详情</span><span className="demo-tag">fixture</span></div>
        <div className="watchlist-detail__asset"><span className="watchlist-detail__asset-mark">{selected.assetClass.slice(0, 1)}</span><div><strong>{selected.symbol}</strong><span>{selected.name}</span></div></div>
        <dl className="watchlist-spec"><div><dt>instrument_id</dt><dd><code>{selected.instrumentId}</code></dd></div><div><dt>市场 / 交易所</dt><dd>{selected.venue}</dd></div><div><dt>资产类别</dt><dd>{selected.assetClass}</dd></div><div><dt>报价货币</dt><dd>{selected.quoteCurrency}</dd></div><div><dt>会话状态</dt><dd>{selected.session}</dd></div><div><dt>市场时区</dt><dd>{selected.timezone}</dd></div></dl>
        <div className="watchlist-detail__note"><Clock3 size={15} /><p>后续将由 Instrument Catalog 与 Instrument Trading Spec 投影替换本地 fixture。</p></div>
        <div className="watchlist-detail__actions"><button type="button" className="secondary-button" onClick={() => navigate('/market')}>查看行情 <CandlestickChart size={15} /></button><button type="button" className="primary-button" onClick={() => navigate('/terminal')}>打开交易终端 <ChevronRight size={15} /></button></div>
      </aside>
    </div>
  </section>;
}
