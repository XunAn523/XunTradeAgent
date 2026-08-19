import {
  ArrowDownRight,
  ArrowUpRight,
  CandlestickChart,
  Check,
  ChevronRight,
  CirclePlus,
  Clock3,
  Database,
  FolderPlus,
  Pencil,
  RefreshCw,
  Search,
  Star,
  Trash2,
  X,
} from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  type AssetClass,
  type CatalogInstrument,
  type CanonicalTimeframe,
  type MarketBarsResult,
  type MarketProvider,
  type WatchlistGroup,
  type WatchlistItem,
  type WatchlistMarketScope,
  addWatchlistItem,
  createWatchlistGroup,
  deleteWatchlistGroup,
  getMarketBars,
  isMarketCollectionPending,
  listMarketProviders,
  listWatchlistGroups,
  listWatchlistItems,
  removeWatchlistItem,
  renameWatchlistGroup,
  setWatchlistItemGroup,
} from '../services/marketApi';
import { formatInstrumentSymbol } from '../features/market-canvas/instrumentDisplay';
import MarketInstrumentAutocomplete from '../components/market/MarketInstrumentAutocomplete';
import InteractiveCandlestickChart from '../components/charts/InteractiveCandlestickChart';
import {
  getRealtimePollingState,
  IDLE_MARKET_POLL_INTERVAL_MS,
  LIVE_MARKET_POLL_INTERVAL_MS,
} from '../features/market-canvas/tradingSession';
import './pages.css';

type WatchlistCategory = 'ALL' | WatchlistMarketScope;
type GroupFilter = 'all' | 'ungrouped' | string;
type DetailChartState = {
  result: MarketBarsResult | null;
  loading: boolean;
  error: string | null;
};

const WATCHLIST_DETAIL_BAR_LIMIT = 360;
const INITIAL_CHART_RETRY_LIMIT = 24;

const categories: { id: WatchlistCategory; label: string }[] = [
  { id: 'ALL', label: '全部' },
  { id: 'CN_A_SHARE', label: 'A 股' },
  { id: 'US_EQUITY', label: '美股' },
  { id: 'FX', label: '外汇' },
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

function marketScopeForItem(item: Pick<WatchlistItem, 'asset_class' | 'venue_id'>): WatchlistMarketScope {
  if (item.asset_class === 'EQUITY') {
    if (['CN.SSE', 'CN.SZSE', 'CN.BSE'].includes(item.venue_id)) return 'CN_A_SHARE';
    if (item.venue_id.startsWith('US.')) return 'US_EQUITY';
  }
  if (item.asset_class === 'FX_SPOT' || item.asset_class === 'FX_FORWARD') return 'FX';
  if (item.asset_class === 'FUTURE') return 'FUTURE';
  if (item.asset_class === 'CRYPTO') return 'CRYPTO';
  return 'OTHER';
}

function belongsToCategory(item: WatchlistItem, category: WatchlistCategory) {
  return category === 'ALL' || marketScopeForItem(item) === category;
}

function belongsToGroupCategory(
  group: WatchlistGroup,
  category: Exclude<WatchlistCategory, 'ALL'>,
  items: WatchlistItem[],
) {
  if (group.market_scope) return group.market_scope === category;
  return items.some((item) => item.group_id === group.group_id && belongsToCategory(item, category));
}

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

function DetailKlineCard({
  title,
  timeframe,
  item,
  state,
}: {
  title: string;
  timeframe: CanonicalTimeframe;
  item: WatchlistItem;
  state: DetailChartState;
}) {
  return <section className="watchlist-detail-chart" aria-label={`${item.symbol} ${title}`}>
    <header>
      <span><CandlestickChart size={14} /> {title}</span>
      <small>{state.loading ? '加载中' : state.result?.bars.length ? `${state.result.bars.length} 根` : '—'}</small>
    </header>
    {state.loading ? <div className="watchlist-detail-chart__state">正在读取真实行情 K 线…</div>
      : state.error ? <div className="watchlist-detail-chart__state is-error">{state.error}</div>
        : state.result?.bars.length ? <InteractiveCandlestickChart
          compact
          name={item.display_name}
          symbol={formatInstrumentSymbol(item.symbol, item.venue_id)}
          timeframe={timeframe}
          bars={state.result.bars}
          quoteCurrency={item.quote_currency}
        /> : <div className="watchlist-detail-chart__state">暂无可展示的 K 线</div>}
  </section>;
}

export default function WatchlistPage() {
  const [category, setCategory] = useState<WatchlistCategory>('CN_A_SHARE');
  const [groupFilter, setGroupFilter] = useState<GroupFilter>('all');
  const [query, setQuery] = useState('');
  const [items, setItems] = useState<WatchlistItem[]>([]);
  const [groups, setGroups] = useState<WatchlistGroup[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [removingId, setRemovingId] = useState<string | null>(null);
  const [movingId, setMovingId] = useState<string | null>(null);
  const [groupDraft, setGroupDraft] = useState('');
  const [creatingGroup, setCreatingGroup] = useState(false);
  const [editingGroupId, setEditingGroupId] = useState<string | null>(null);
  const [editingName, setEditingName] = useState('');
  const [savingGroup, setSavingGroup] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [liveRefreshActive, setLiveRefreshActive] = useState(false);
  const [refreshingQuotes, setRefreshingQuotes] = useState(false);
  const [providers, setProviders] = useState<MarketProvider[]>([]);
  const [catalogProviderId, setCatalogProviderId] = useState('');
  const [catalogQuery, setCatalogQuery] = useState('');
  const [minuteChart, setMinuteChart] = useState<DetailChartState>({ result: null, loading: false, error: null });
  const [dailyChart, setDailyChart] = useState<DetailChartState>({ result: null, loading: false, error: null });
  const navigate = useNavigate();

  const applyItems = useCallback((nextItems: WatchlistItem[]) => {
    setItems(nextItems);
    setSelectedId((current) => (
      current && nextItems.some((item) => item.instrument_id === current)
        ? current
        : nextItems[0]?.instrument_id ?? null
    ));
  }, []);

  const loadWatchlist = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [itemResponse, groupResponse] = await Promise.all([
        listWatchlistItems(),
        listWatchlistGroups(),
      ]);
      applyItems(itemResponse.items);
      setGroups(groupResponse.groups);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '读取自选列表失败。');
    } finally {
      setLoading(false);
    }
  }, [applyItems]);

  const reloadGroups = useCallback(async () => {
    const response = await listWatchlistGroups();
    setGroups(response.groups);
  }, []);

  useEffect(() => {
    void loadWatchlist();
  }, [loadWatchlist]);

  useEffect(() => {
    let active = true;
    void listMarketProviders().then((response) => {
      if (!active) return;
      const enabled = response.providers.filter((provider) => provider.status === 'ENABLED');
      setProviders(enabled);
      setCatalogProviderId((current) => (
        current && enabled.some((provider) => provider.provider_id === current)
          ? current
          : enabled.find((provider) => provider.supports_instrument_search)?.provider_id ?? ''
      ));
    }).catch(() => {
      if (active) setProviders([]);
    });
    return () => { active = false; };
  }, []);

  const refreshWatchlistQuotes = useCallback(async () => {
    setRefreshingQuotes(true);
    try {
      const response = await listWatchlistItems();
      applyItems(response.items);
    } catch {
      // Preserve the last valid quote snapshot while a public Provider recovers.
    } finally {
      setRefreshingQuotes(false);
    }
  }, [applyItems]);

  const groupNames = useMemo(() => new Map(groups.map((group) => [group.group_id, group.name])), [groups]);
  const categoryItems = useMemo(
    () => items.filter((item) => belongsToCategory(item, category)),
    [category, items],
  );
  const visibleGroups = useMemo(() => {
    if (category === 'ALL') return [];
    return groups.filter((group) => belongsToGroupCategory(group, category, items));
  }, [category, groups, items]);
  const groupCounts = useMemo(() => {
    const counts = new Map<string, number>();
    for (const item of categoryItems) {
      if (item.group_id) counts.set(item.group_id, (counts.get(item.group_id) ?? 0) + 1);
    }
    return counts;
  }, [categoryItems]);
  const ungroupedCount = useMemo(() => categoryItems.filter((item) => item.group_id === null).length, [categoryItems]);
  const filtered = useMemo(() => items.filter((item) => {
    const searchable = `${item.instrument_id} ${item.symbol} ${item.display_name} ${item.venue_id}`.toLowerCase();
    const matchesGroup = groupFilter === 'all'
      || (groupFilter === 'ungrouped' ? item.group_id === null : item.group_id === groupFilter);
    return matchesGroup
      && belongsToCategory(item, category)
      && searchable.includes(query.trim().toLowerCase());
  }), [category, groupFilter, items, query]);
  const selected = filtered.find((item) => item.instrument_id === selectedId) ?? filtered[0] ?? null;
  const marketCount = new Set(items.map((item) => item.venue_id)).size;
  const activeCustomGroup = visibleGroups.find((group) => group.group_id === groupFilter) ?? null;
  const categoryLabel = categories.find((item) => item.id === category)?.label ?? '全部';
  const activeGroupLabel = activeCustomGroup?.name ?? (groupFilter === 'ungrouped' ? '未归入板块' : '全部自选');
  const selectedItemGroups = useMemo(
    () => selected ? groups.filter((group) => belongsToGroupCategory(group, marketScopeForItem(selected), items)) : [],
    [groups, items, selected],
  );
  const selectedInstrumentId = selected?.instrument_id ?? null;
  const selectedProviderId = selected?.provider_id ?? null;
  const selectedProvider = useMemo(
    () => providers.find((provider) => provider.provider_id === selectedProviderId) ?? null,
    [providers, selectedProviderId],
  );
  const watchlistHasLiveSession = useMemo(() => items.some((item) => getRealtimePollingState({
    providerId: item.provider_id,
    assetClass: item.asset_class,
    venueId: item.venue_id,
  }).isTradingSession), [items]);

  useEffect(() => {
    let active = true;
    const update = (setter: (state: DetailChartState) => void, state: DetailChartState) => {
      if (active) setter(state);
    };
    const loadFrame = async (
      timeframe: CanonicalTimeframe,
      setter: (state: DetailChartState) => void,
      unavailableMessage: string,
    ) => {
      if (!selectedInstrumentId || !selectedProviderId || !selectedProvider) return;
      const supported = [...selectedProvider.native_timeframes, ...selectedProvider.derived_timeframes].includes(timeframe);
      if (!supported) {
        update(setter, { result: null, loading: false, error: unavailableMessage });
        return;
      }
      update(setter, { result: null, loading: true, error: null });
      try {
        for (let attempt = 0; attempt < INITIAL_CHART_RETRY_LIMIT; attempt += 1) {
          const result = await getMarketBars(selectedProviderId, selectedInstrumentId, timeframe, {
            limit: WATCHLIST_DETAIL_BAR_LIMIT,
          });
          if (!isMarketCollectionPending(result)) {
            update(setter, { result, loading: false, error: null });
            return;
          }
          update(setter, {
            result: null,
            loading: true,
            error: `${result.message} 正在自动重试（${attempt + 1}/${INITIAL_CHART_RETRY_LIMIT}）。`,
          });
          await new Promise<void>((resolve) => window.setTimeout(resolve, Math.max(500, result.retry_after_ms)));
          if (!active) return;
        }
        update(setter, {
          result: null,
          loading: false,
          error: 'K 线采集超时；保留当前自选标的，可稍后自动重新选择或切换数据源。',
        });
      } catch (reason) {
        update(setter, {
          result: null,
          loading: false,
          error: reason instanceof Error ? reason.message : '读取 K 线失败。',
        });
      }
    };

    if (!selectedInstrumentId || !selectedProviderId) {
      setMinuteChart({ result: null, loading: false, error: null });
      setDailyChart({ result: null, loading: false, error: null });
    } else if (!selectedProvider) {
      setMinuteChart({ result: null, loading: true, error: null });
      setDailyChart({ result: null, loading: true, error: null });
    } else {
      void loadFrame('1m', setMinuteChart, '当前数据源未提供 1m K 线。');
      void loadFrame('1d', setDailyChart, '当前数据源未提供日 K 线。');
    }
    return () => { active = false; };
  }, [selectedInstrumentId, selectedProvider, selectedProviderId]);

  useEffect(() => {
    if (!selected || !selectedInstrumentId || !selectedProviderId || !selectedProvider?.native_timeframes.includes('1m')) return undefined;
    const polling = getRealtimePollingState({
      providerId: selectedProviderId,
      assetClass: selected.asset_class,
      venueId: selected.venue_id,
    });
    if (!polling.isTradingSession) return undefined;

    let disposed = false;
    let timer: number | undefined;
    const refreshMinute = async () => {
      try {
        const result = await getMarketBars(selectedProviderId, selectedInstrumentId, '1m', {
          cachePolicy: 'REFRESH',
          limit: WATCHLIST_DETAIL_BAR_LIMIT,
        });
        if (!disposed && !isMarketCollectionPending(result)) {
          setMinuteChart({ result, loading: false, error: null });
        }
      } catch {
        // Retain the last good minute chart while a display-only public source recovers.
      }
    };
    const schedule = () => {
      timer = window.setTimeout(() => {
        if (document.visibilityState === 'visible') void refreshMinute();
        schedule();
      }, polling.pollIntervalMs);
    };
    schedule();
    return () => {
      disposed = true;
      if (timer !== undefined) window.clearTimeout(timer);
    };
  }, [selected?.asset_class, selected?.venue_id, selectedInstrumentId, selectedProvider, selectedProviderId]);

  useEffect(() => {
    let disposed = false;
    let timer: number | undefined;
    let refreshing = false;
    const schedule = async (refreshNow: boolean) => {
      if (!disposed) setLiveRefreshActive(watchlistHasLiveSession);
      if (refreshNow && watchlistHasLiveSession && document.visibilityState === 'visible' && !refreshing) {
        refreshing = true;
        try {
          await refreshWatchlistQuotes();
        } finally {
          refreshing = false;
        }
      }
      const waitMs = watchlistHasLiveSession ? LIVE_MARKET_POLL_INTERVAL_MS : IDLE_MARKET_POLL_INTERVAL_MS;
      if (!disposed) timer = window.setTimeout(() => { void schedule(true); }, waitMs);
    };
    const refreshOnFocus = () => {
      if (document.visibilityState !== 'visible') return;
      if (timer !== undefined) window.clearTimeout(timer);
      void schedule(true);
    };

    void schedule(false);
    document.addEventListener('visibilitychange', refreshOnFocus);
    return () => {
      disposed = true;
      if (timer !== undefined) window.clearTimeout(timer);
      document.removeEventListener('visibilitychange', refreshOnFocus);
    };
  }, [refreshWatchlistQuotes, watchlistHasLiveSession]);

  const removeItem = async (item: WatchlistItem) => {
    setRemovingId(item.instrument_id);
    setError(null);
    try {
      const response = await removeWatchlistItem(item.instrument_id);
      applyItems(response.items);
      await reloadGroups();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '移除自选失败。');
    } finally {
      setRemovingId(null);
    }
  };

  const addSelectedCatalogInstrument = async (instrument: CatalogInstrument) => {
    const provider = providers.find((item) => item.provider_id === catalogProviderId);
    if (!provider) return;
    setError(null);
    try {
      const response = await addWatchlistItem(instrument.instrument_id, provider.provider_id);
      applyItems(response.items);
      setCatalogQuery('');
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '添加自选失败。');
    }
  };

  const createGroup = async () => {
    if (!groupDraft.trim() || category === 'ALL') return;
    setSavingGroup(true);
    setError(null);
    try {
      const response = await createWatchlistGroup(groupDraft, category);
      setGroups(response.groups);
      setGroupFilter(response.group.group_id);
      setGroupDraft('');
      setCreatingGroup(false);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '新建板块失败。');
    } finally {
      setSavingGroup(false);
    }
  };

  const renameGroup = async () => {
    if (!editingGroupId || !editingName.trim()) return;
    setSavingGroup(true);
    setError(null);
    try {
      const response = await renameWatchlistGroup(editingGroupId, editingName);
      setGroups(response.groups);
      setEditingGroupId(null);
      setEditingName('');
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '重命名板块失败。');
    } finally {
      setSavingGroup(false);
    }
  };

  const removeGroup = async (group: WatchlistGroup) => {
    if (!window.confirm(`删除“${group.name}”板块？其中的自选标的会保留为未分类。`)) return;
    setSavingGroup(true);
    setError(null);
    try {
      const response = await deleteWatchlistGroup(group.group_id);
      setGroups(response.groups);
      setGroupFilter('all');
      await loadWatchlist();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '删除板块失败。');
    } finally {
      setSavingGroup(false);
    }
  };

  const moveSelectedItem = async (groupId: string | null) => {
    if (!selected) return;
    setMovingId(selected.instrument_id);
    setError(null);
    try {
      const response = await setWatchlistItemGroup(selected.instrument_id, groupId);
      applyItems(response.items);
      await reloadGroups();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '调整所属板块失败。');
    } finally {
      setMovingId(null);
    }
  };

  return <section className="watchlist-page">
    <header className="route-title"><h2>自选资产</h2></header>
    <div className="watchlist-command-strip" aria-label="自选操作">
      <span className={`status-chip${liveRefreshActive ? ' status-chip--success' : ''}`}>{refreshingQuotes ? '报价同步中' : liveRefreshActive ? '交易时段 · 实时 3 秒' : '非交易时段 · 60 秒'}</span>
      <div className="watchlist-header__button-group">
        <button type="button" className="toolbar-button watchlist-header__refresh" onClick={() => void loadWatchlist()} disabled={loading} title="刷新自选与报价">
          <RefreshCw size={15} className={loading ? 'is-spinning' : ''} /><span>刷新</span>
        </button>
        <button type="button" className="primary-button" onClick={() => navigate('/market')}>
          <CirclePlus size={16} /> 添加品种
        </button>
      </div>
    </div>

    <div className="watchlist-summary" aria-label="自选摘要">
      <div><span>自选标的</span><strong>{items.length}</strong><small>后端持久化列表</small></div>
      <div><span>{categoryLabel} 板块</span><strong>{visibleGroups.length}</strong><small>{category === 'ALL' ? '请先选择市场' : '仅显示当前市场下的板块'}</small></div>
      <div><span>行情状态</span><strong className="watchlist-summary__live"><i className={`status-dot${liveRefreshActive ? ' status-dot--success' : ''}`} /> {liveRefreshActive ? '实时更新' : '已降频'}</strong><small>{liveRefreshActive ? '交易时段按 Provider 批量刷新' : '非交易时段保留最近报价'}</small></div>
    </div>

    <section className="watchlist-groups watchlist-hierarchy" aria-label="市场与自选板块管理">
      <header><div><span className="eyebrow">WATCHLIST HIERARCHY</span><h3>市场 → 自选板块</h3><p>先选市场，再在该市场下创建和管理自选板块。</p></div><button type="button" className="toolbar-button" onClick={() => { setCreatingGroup((current) => !current); setEditingGroupId(null); }} disabled={category === 'ALL'} title={category === 'ALL' ? '请先选择一个市场' : `在${categoryLabel}下新建板块`}><FolderPlus size={15} /> 新建{category === 'ALL' ? '板块' : `${categoryLabel}板块`}</button></header>
      <div className="watchlist-market-level" aria-label="市场类型">
        <span>一级：市场</span>
        <div className="watchlist-filters">
          {categories.map((item) => <button key={item.id} type="button" className={category === item.id ? 'is-active' : ''} onClick={() => { setCategory(item.id); setGroupFilter('all'); setCreatingGroup(false); setEditingGroupId(null); }}>{item.label}<small>{items.filter((entry) => belongsToCategory(entry, item.id)).length}</small></button>)}
        </div>
      </div>
      {creatingGroup && <form className="watchlist-group-form" onSubmit={(event) => { event.preventDefault(); void createGroup(); }}><input autoFocus value={groupDraft} onChange={(event) => setGroupDraft(event.target.value)} maxLength={40} placeholder="例如：成长科技、红利低波、观察池" aria-label="新板块名称" /><button type="submit" className="primary-button" disabled={savingGroup || !groupDraft.trim()}><Check size={14} /> 保存</button><button type="button" className="toolbar-button" onClick={() => { setCreatingGroup(false); setGroupDraft(''); }}><X size={14} /> 取消</button></form>}
      {activeCustomGroup && editingGroupId === activeCustomGroup.group_id && <form className="watchlist-group-form" onSubmit={(event) => { event.preventDefault(); void renameGroup(); }}><input autoFocus value={editingName} onChange={(event) => setEditingName(event.target.value)} maxLength={40} aria-label="板块名称" /><button type="submit" className="primary-button" disabled={savingGroup || !editingName.trim()}><Check size={14} /> 保存</button><button type="button" className="toolbar-button" onClick={() => { setEditingGroupId(null); setEditingName(''); }}><X size={14} /> 取消</button></form>}
      {category === 'ALL' ? <p className="watchlist-hierarchy__hint">“全部”用于跨市场查看；请选择 A 股、美股、外汇、期货等市场后，查看其下的自选板块。</p> : <div className="watchlist-group-level"><span>二级：{categoryLabel} 自选板块</span><div className="watchlist-group-list">
          <div className={`watchlist-group-card${groupFilter === 'all' ? ' is-active' : ''}`}><button type="button" onClick={() => setGroupFilter('all')}><strong>全部 {categoryLabel}</strong><small>{categoryItems.length} 个标的</small></button></div>
          <div className={`watchlist-group-card${groupFilter === 'ungrouped' ? ' is-active' : ''}`}><button type="button" onClick={() => setGroupFilter('ungrouped')}><strong>未归入板块</strong><small>{ungroupedCount} 个标的</small></button></div>
          {visibleGroups.map((group) => <div key={group.group_id} className={`watchlist-group-card${groupFilter === group.group_id ? ' is-active' : ''}`}><button type="button" onClick={() => setGroupFilter(group.group_id)}><strong>{group.name}</strong><small>{groupCounts.get(group.group_id) ?? 0} 个标的</small></button>{groupFilter === group.group_id && editingGroupId !== group.group_id && <span className="watchlist-group-card__actions"><button type="button" aria-label={`重命名 ${group.name}`} onClick={() => { setEditingGroupId(group.group_id); setEditingName(group.name); setCreatingGroup(false); }}><Pencil size={13} /></button><button type="button" aria-label={`删除 ${group.name}`} onClick={() => void removeGroup(group)} disabled={savingGroup}><Trash2 size={13} /></button></span>}</div>)}
        </div></div>}
    </section>

    <div className="watchlist-toolbar">
      <label className="watchlist-catalog-source"><Database size={14} /><select value={catalogProviderId} onChange={(event) => setCatalogProviderId(event.target.value)} aria-label="选择自选标的的数据源">{providers.filter((provider) => provider.supports_instrument_search).map((provider) => <option key={provider.provider_id} value={provider.provider_id}>{provider.provider_id}</option>)}</select></label>
      <MarketInstrumentAutocomplete
        provider={providers.find((provider) => provider.provider_id === catalogProviderId) ?? null}
        value={catalogQuery}
        onChange={setCatalogQuery}
        onSelect={(instrument) => void addSelectedCatalogInstrument(instrument)}
        placeholder="搜索并添加标的"
        ariaLabel="搜索并添加自选标的"
        className="watchlist-catalog-search"
      />
      <span className="watchlist-toolbar__context">{category === 'ALL' ? '跨市场总览' : `${categoryLabel} / ${activeGroupLabel}`}</span>
      <label className="watchlist-search"><Search size={16} /><input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="搜索代码、名称或 instrument_id" aria-label="搜索自选资产" /></label>
    </div>

    {error && <p className="market-request-error">{error}</p>}

    <div className="watchlist-layout">
      <section className="watchlist-table-card">
        <div className="watchlist-table-card__header"><span>{category === 'ALL' ? '跨市场自选' : `${categoryLabel} · ${activeGroupLabel}`}</span><small>{loading ? '正在同步…' : `${filtered.length} 个标的 · 覆盖 ${marketCount} 个市场 · ${liveRefreshActive ? '实时 3 秒' : '降频 60 秒'}`}</small></div>
        <div className="watchlist-table-wrap"><table className="watchlist-table"><thead><tr><th>标的</th><th>板块</th><th>市场 / 类型</th><th>最新价</th><th>涨跌幅</th><th>成交量</th><th>成交额</th><th>状态</th><th aria-label="操作" /></tr></thead><tbody>{filtered.map((item) => {
          const change = Number(item.quote?.change_percent);
          const positive = Number.isFinite(change) && change >= 0;
          const priceDigits = item.quote_currency === 'CNY' ? 2 : 4;
          return <tr key={item.instrument_id} className={selected?.instrument_id === item.instrument_id ? 'is-selected' : ''} onClick={() => setSelectedId(item.instrument_id)}>
            <td><strong>{formatInstrumentSymbol(item.symbol, item.venue_id)}</strong><small>{item.display_name}</small></td>
            <td><span className="watchlist-group-tag">{item.group_id ? groupNames.get(item.group_id) ?? '已删除板块' : '未分类'}</span></td>
            <td><span className="watchlist-market-tag">{item.venue_id}</span><small>{assetLabels[item.asset_class]}</small></td>
            <td>{formatNumber(item.quote?.last, priceDigits)} <small>{item.quote_currency}</small></td>
            <td className={positive ? 'is-positive' : 'is-negative'}>{Number.isFinite(change) ? <>{positive ? <ArrowUpRight size={14} /> : <ArrowDownRight size={14} />}{positive ? '+' : ''}{formatNumber(item.quote?.change_percent)}%</> : '—'}</td>
            <td>{formatCompact(item.quote?.volume)}</td>
            <td>{formatCompact(item.quote?.turnover)}</td>
            <td><span className={`watchlist-session${item.quote ? ' is-live' : ''}`}><i />{item.quote ? '已刷新' : '待获取'}</span></td>
            <td><button type="button" className="watchlist-star is-starred" aria-label={`移除 ${formatInstrumentSymbol(item.symbol, item.venue_id)} 自选`} disabled={removingId === item.instrument_id} onClick={(event) => { event.stopPropagation(); void removeItem(item); }}><Star size={16} fill="currentColor" /></button></td>
          </tr>;
        })}</tbody></table>{!loading && filtered.length === 0 && <div className="watchlist-empty"><p>当前板块没有匹配的自选标的。</p><button type="button" className="secondary-button" onClick={() => navigate('/market')}>前往市场行情收藏 <CandlestickChart size={15} /></button></div>}</div>
      </section>

      {selected ? <aside className="watchlist-detail watchlist-detail--charts">
        <div className="watchlist-detail__title"><span>标的详情</span><span className="demo-tag">{selected.provider_id}</span></div>
        <div className="watchlist-detail__asset"><span className="watchlist-detail__asset-mark">{assetLabels[selected.asset_class].slice(0, 1)}</span><div><strong>{formatInstrumentSymbol(selected.symbol, selected.venue_id)}</strong><span>{selected.display_name}</span></div></div>
        <div className="watchlist-detail__chart-stack">
          <DetailKlineCard title="当前分钟 K 线" timeframe="1m" item={selected} state={minuteChart} />
          <DetailKlineCard title="日 K 线" timeframe="1d" item={selected} state={dailyChart} />
        </div>
        <label className="watchlist-group-select"><span>所属板块（{categories.find((item) => item.id === marketScopeForItem(selected))?.label ?? assetLabels[selected.asset_class]}）</span><select value={selected.group_id ?? ''} disabled={movingId === selected.instrument_id} onChange={(event) => void moveSelectedItem(event.target.value || null)}><option value="">未归入板块</option>{selectedItemGroups.map((group) => <option key={group.group_id} value={group.group_id}>{group.name}</option>)}</select></label>
        <dl className="watchlist-spec"><div><dt>instrument_id</dt><dd><code>{selected.instrument_id}</code></dd></div><div><dt>市场 / 交易所</dt><dd>{selected.venue_id}</dd></div><div><dt>资产类别</dt><dd>{assetLabels[selected.asset_class]}</dd></div><div><dt>报价货币</dt><dd>{selected.quote_currency}</dd></div><div><dt>数据源</dt><dd>{selected.provider_id}</dd></div><div><dt>加入时间</dt><dd>{new Date(selected.added_at).toLocaleString('zh-CN', { hour12: false })}</dd></div></dl>
        <div className="watchlist-detail__note"><Clock3 size={15} /><p>市场类型是一级归属，板块仅在同一市场内组织自选；不影响统一标的、Provider 映射、行情查询或后续交易信号。</p></div>
        <div className="watchlist-detail__actions"><button type="button" className="secondary-button" onClick={() => navigate(`/market?${new URLSearchParams({ instrument_id: selected.instrument_id, provider_id: selected.provider_id, symbol: selected.symbol })}`)}>查看行情 <CandlestickChart size={15} /></button><button type="button" className="primary-button" onClick={() => navigate('/terminal')}>打开交易终端 <ChevronRight size={15} /></button></div>
      </aside> : <aside className="watchlist-detail watchlist-detail--empty"><Star size={22} /><strong>从行情页添加自选</strong><span>选择标的后点击收藏按钮，再通过这里归入自定义板块。</span></aside>}
    </div>
  </section>;
}
