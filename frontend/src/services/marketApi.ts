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
  signal?: AbortSignal;
  cachePolicy?: 'CACHE_FIRST' | 'REFRESH' | 'CACHE_ONLY';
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

import { requestJson } from './http';
export { ApiError as MarketApiError } from './http';

async function request<T>(
  path: string,
  query: Record<string, string | number | undefined> = {},
  init: RequestInit = {},
): Promise<T> {
  const params = new URLSearchParams();
  Object.entries(query).forEach(([key, value]) => {
    if (value !== undefined) params.set(key, String(value));
  });
  return requestJson<T>(path + (params.size ? '?' + params.toString() : ''), init);
}

export function listMarketProviders(signal?: AbortSignal): Promise<{ providers: MarketProvider[] }> {
  return request('/v1/market/providers', {}, { signal });
}

export function searchMarketInstruments(
  providerId: string,
  searchQuery: string,
  assetClass?: AssetClass,
  signal?: AbortSignal,
): Promise<{ instruments: CatalogInstrument[] }> {
  return request('/v1/market/instruments', {
    provider_id: providerId,
    query: searchQuery,
    asset_class: assetClass,
  }, { signal });
}

export function listWatchlistItems(signal?: AbortSignal, cacheOnly = false): Promise<{ items: WatchlistItem[] }> {
  return request('/v1/watchlist/items', cacheOnly ? { cache_only: 'true' } : {}, { signal });
}

export function addWatchlistItem(
  instrumentId: string,
  providerId: string,
  signal?: AbortSignal,
): Promise<{ items: WatchlistItem[] }> {
  return request('/v1/watchlist/items', {}, {
    method: 'POST',
    signal,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ instrument_id: instrumentId, provider_id: providerId }),
  });
}

export function removeWatchlistItem(instrumentId: string, signal?: AbortSignal): Promise<{ items: WatchlistItem[] }> {
  return request(`/v1/watchlist/items/${encodeURIComponent(instrumentId)}`, {}, { method: 'DELETE', signal });
}

export function setWatchlistItemGroup(
  instrumentId: string,
  groupId: string | null,
  signal?: AbortSignal,
): Promise<{ items: WatchlistItem[] }> {
  return request(`/v1/watchlist/items/${encodeURIComponent(instrumentId)}`, {}, {
    method: 'PATCH', signal,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ group_id: groupId }),
  });
}

export function listWatchlistGroups(signal?: AbortSignal): Promise<{ groups: WatchlistGroup[] }> {
  return request('/v1/watchlist/groups', {}, { signal });
}

export function createWatchlistGroup(
  name: string,
  marketScope: WatchlistMarketScope,
  signal?: AbortSignal,
): Promise<{ group: WatchlistGroup; groups: WatchlistGroup[] }> {
  return request('/v1/watchlist/groups', {}, {
    method: 'POST', signal,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name, market_scope: marketScope }),
  });
}

export function renameWatchlistGroup(
  groupId: string,
  name: string,
  signal?: AbortSignal,
): Promise<{ group: WatchlistGroup; groups: WatchlistGroup[] }> {
  return request(`/v1/watchlist/groups/${encodeURIComponent(groupId)}`, {}, {
    method: 'PATCH', signal,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name }),
  });
}

export function deleteWatchlistGroup(groupId: string, signal?: AbortSignal): Promise<{ groups: WatchlistGroup[] }> {
  return request(`/v1/watchlist/groups/${encodeURIComponent(groupId)}`, {}, { method: 'DELETE', signal });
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
  }, { signal: options.signal });
}

export function getMarketOrderBook(
  providerId: string,
  instrumentId: string,
  signal?: AbortSignal,
  cacheOnly = false,
): Promise<MarketOrderBook | MarketCollectionPending> {
  return request<MarketOrderBook | MarketCollectionPending>('/v1/market/order-book', {
    cache_only: String(cacheOnly),
    provider_id: providerId,
    instrument_id: instrumentId,
  }, { signal });
}

export function getMarketTradeTape(
  providerId: string,
  instrumentId: string,
  limit = 10_000,
  signal?: AbortSignal,
  cacheOnly = false,
): Promise<MarketTradeTape | MarketCollectionPending> {
  return request<MarketTradeTape | MarketCollectionPending>('/v1/market/trade-tape', {
    cache_only: String(cacheOnly),
    provider_id: providerId,
    instrument_id: instrumentId,
    limit,
  }, { signal });
}
