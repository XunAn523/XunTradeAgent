export type AssetClass =
  | 'EQUITY'
  | 'FUND'
  | 'INDEX'
  | 'BOND'
  | 'FUTURE'
  | 'OPTION'
  | 'CRYPTO'
  | 'FX_SPOT'
  | 'FX_FORWARD'
  | 'CFD'
  | 'COMMODITY';
export type WatchlistMarketScope = 'CN_A_SHARE' | 'US_EQUITY' | 'FX' | 'FUTURE' | 'CRYPTO' | 'OTHER';
export type CanonicalTimeframe = '1m' | '5m' | '15m' | '30m' | '1h' | '4h' | '1d' | '1month';
export type MarketDataKind = 'BAR' | 'QUOTE' | 'TICK' | 'ORDER_BOOK' | 'CORPORATE_ACTION' | 'FUNDAMENTAL' | 'TRADING_SPEC';

export type MarketProvider = {
  provider_id: string;
  status: 'ENABLED' | 'RESERVED' | 'DISABLED';
  source_kind: string;
  quality_tier: string;
  data_use?: { policy_version: string; allowed_uses: string[] };
  asset_classes: AssetClass[];
  native_timeframes: CanonicalTimeframe[];
  derived_timeframes: CanonicalTimeframe[];
  supported_data_kinds: MarketDataKind[];
  supports_instrument_search: boolean;
};

export type CatalogInstrument = {
  instrument_id: string;
  asset_class: AssetClass;
  venue_id: string;
  symbol: string;
  display_name: string;
  quote_currency: string;
  volume_unit: string;
  native_timeframes: CanonicalTimeframe[];
  derived_timeframes: CanonicalTimeframe[];
};

export type CanonicalMarketBar = {
  instrument_id: string;
  timeframe: CanonicalTimeframe;
  open_time: string;
  close_time: string;
  open: string;
  high: string;
  low: string;
  close: string;
  volume: string | null;
  turnover: string | null;
  price_currency: string;
  price_basis: string;
  volume_unit: string;
  is_closed: boolean;
  revision: number;
  quality_status: 'AVAILABLE' | 'PRELIMINARY' | 'STALE';
  derived_from_timeframe: CanonicalTimeframe | null;
  source: {
    provider_id: string;
    provider_schema_version: string;
    mapping_version: string;
    transformer_version: string;
  };
};

export type MarketBarsResult = {
  bars: CanonicalMarketBar[];
  provider_id: string | null;
  cache_status: 'FRESH' | 'STALE' | 'STALE_REVALIDATING' | 'MISS';
  freshness: 'FRESH' | 'STALE';
  fetched_at: string;
  observed_at: string;
  stale_age_ms: number;
  provider_latency_ms: number;
  history_complete: boolean;
  history_row_count: number;
};

export type MarketCollectionPending = {
  state: 'PENDING';
  retry_after_ms: number;
  message: string;
};

export function isMarketCollectionPending(
  value: MarketBarsResult | MarketOrderBook | MarketTradeTape | MarketCollectionPending,
): value is MarketCollectionPending {
  return 'state' in value && value.state === 'PENDING';
}

export type MarketBarsRequestOptions = {
  cachePolicy?: 'CACHE_FIRST' | 'REFRESH';
  /** Render a bounded current window first; complete history can be requested explicitly. */
  limit?: number;
  collectionPriority?: 'INTERACTIVE' | 'BACKGROUND';
};

// A market chart only draws its active viewport.  Requesting 50,000 public-web
// rows before drawing the first candle makes search and watchlist navigation
// appear broken, especially for paginated providers.  Callers that genuinely
// need the full bounded history can still pass `limit: 50_000`.
export const MARKET_RENDER_BAR_LIMIT = 1_200;

export type OrderBookLevel = {
  level: number;
  price: string;
  quantity: string | null;
};

export type MarketOrderBook = {
  instrument_id: string;
  provider_id: string;
  provider_schema_version: string;
  bids: OrderBookLevel[];
  asks: OrderBookLevel[];
  last_price: string | null;
  fetched_at: string;
  observed_at: string;
  provider_latency_ms: number;
  snapshot_status: 'LIVE' | 'LAST_VALID_SNAPSHOT';
};

export type MarketTradePrint = {
  sequence: number;
  observed_at: string;
  price: string;
  quantity: string | null;
  side: 'BUY' | 'SELL' | 'NEUTRAL' | 'UNKNOWN';
};

export type MarketTradeTape = {
  instrument_id: string;
  provider_id: string;
  provider_schema_version: string;
  trades: MarketTradePrint[];
  fetched_at: string;
  observed_at: string;
  provider_latency_ms: number;
  snapshot_status: 'LIVE' | 'LAST_VALID_SNAPSHOT';
};

export type WatchlistQuote = {
  instrument_id: string;
  provider_id: string;
  provider_symbol: string;
  venue_id: string;
  symbol: string;
  display_name: string;
  last: string | null;
  change: string | null;
  change_percent: string | null;
  volume: string | null;
  turnover: string | null;
  turnover_rate: string | null;
  previous_close: string | null;
  observed_at: string;
};

export type WatchlistItem = {
  instrument_id: string;
  provider_id: string;
  provider_symbol: string | null;
  asset_class: AssetClass;
  venue_id: string;
  symbol: string;
  display_name: string;
  quote_currency: string;
  volume_unit: string;
  sort_order: number;
  added_at: string;
  group_id: string | null;
  quote: WatchlistQuote | null;
};

export type WatchlistGroup = {
  group_id: string;
  name: string;
  asset_class: AssetClass | null;
  market_scope: WatchlistMarketScope | null;
  sort_order: number;
  created_at: string;
  updated_at: string;
  item_count: number;
};

type ApiErrorPayload = { error?: { code?: string; message?: string } };

export class MarketApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code?: string,
  ) {
    super(message);
    this.name = 'MarketApiError';
  }
}

const apiBaseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

async function request<T>(
  path: string,
  query: Record<string, string | number | undefined> = {},
  init: RequestInit = {},
): Promise<T> {
  const url = new URL(`${apiBaseUrl}${path}`);
  Object.entries(query).forEach(([key, value]) => {
    if (value !== undefined) url.searchParams.set(key, String(value));
  });

  let response: Response;
  try {
    response = await fetch(url, {
      ...init,
      headers: { Accept: 'application/json', ...init.headers },
    });
  } catch {
    throw new MarketApiError('无法连接市场 API。请确认后端已在 http://127.0.0.1:8000 启动。', 0);
  }

  const payload = await response.json().catch(() => ({})) as T & ApiErrorPayload;
  if (!response.ok) {
    throw new MarketApiError(
      payload.error?.message ?? `市场 API 请求失败（HTTP ${response.status}）`,
      response.status,
      payload.error?.code,
    );
  }
  return payload;
}

export function listMarketProviders(): Promise<{ providers: MarketProvider[] }> {
  return request('/v1/market/providers');
}

export function searchMarketInstruments(
  providerId: string,
  searchQuery: string,
  assetClass?: AssetClass,
): Promise<{ instruments: CatalogInstrument[] }> {
  return request('/v1/market/instruments', {
    provider_id: providerId,
    query: searchQuery,
    asset_class: assetClass,
  });
}

export function listWatchlistItems(): Promise<{ items: WatchlistItem[] }> {
  return request('/v1/watchlist/items');
}

export function addWatchlistItem(
  instrumentId: string,
  providerId: string,
): Promise<{ items: WatchlistItem[] }> {
  return request('/v1/watchlist/items', {}, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ instrument_id: instrumentId, provider_id: providerId }),
  });
}

export function removeWatchlistItem(instrumentId: string): Promise<{ items: WatchlistItem[] }> {
  return request(`/v1/watchlist/items/${encodeURIComponent(instrumentId)}`, {}, { method: 'DELETE' });
}

export function setWatchlistItemGroup(
  instrumentId: string,
  groupId: string | null,
): Promise<{ items: WatchlistItem[] }> {
  return request(`/v1/watchlist/items/${encodeURIComponent(instrumentId)}`, {}, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ group_id: groupId }),
  });
}

export function listWatchlistGroups(): Promise<{ groups: WatchlistGroup[] }> {
  return request('/v1/watchlist/groups');
}

export function createWatchlistGroup(
  name: string,
  marketScope: WatchlistMarketScope,
): Promise<{ group: WatchlistGroup; groups: WatchlistGroup[] }> {
  return request('/v1/watchlist/groups', {}, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name, market_scope: marketScope }),
  });
}

export function renameWatchlistGroup(
  groupId: string,
  name: string,
): Promise<{ group: WatchlistGroup; groups: WatchlistGroup[] }> {
  return request(`/v1/watchlist/groups/${encodeURIComponent(groupId)}`, {}, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name }),
  });
}

export function deleteWatchlistGroup(groupId: string): Promise<{ groups: WatchlistGroup[] }> {
  return request(`/v1/watchlist/groups/${encodeURIComponent(groupId)}`, {}, { method: 'DELETE' });
}

export function getMarketBars(
  providerId: string,
  instrumentId: string,
  timeframe: CanonicalTimeframe,
  options: MarketBarsRequestOptions = {},
): Promise<MarketBarsResult | MarketCollectionPending> {
  return request<MarketBarsResult | MarketCollectionPending>('/v1/market/bars', {
    provider_id: providerId,
    instrument_id: instrumentId,
    timeframe,
    adjustment: 'NONE',
    limit: options.limit ?? MARKET_RENDER_BAR_LIMIT,
    include_forming: 'true',
    cache_policy: options.cachePolicy ?? 'CACHE_FIRST',
    collection_priority: options.collectionPriority ?? 'INTERACTIVE',
  });
}

export function getMarketOrderBook(
  providerId: string,
  instrumentId: string,
): Promise<MarketOrderBook | MarketCollectionPending> {
  return request<MarketOrderBook | MarketCollectionPending>('/v1/market/order-book', {
    provider_id: providerId,
    instrument_id: instrumentId,
  });
}

export function getMarketTradeTape(
  providerId: string,
  instrumentId: string,
  limit = 10_000,
): Promise<MarketTradeTape | MarketCollectionPending> {
  return request<MarketTradeTape | MarketCollectionPending>('/v1/market/trade-tape', {
    provider_id: providerId,
    instrument_id: instrumentId,
    limit,
  });
}
