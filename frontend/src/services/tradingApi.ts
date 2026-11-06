import type { AssetClass, CanonicalTimeframe } from './marketApi';

export type BrokerCapability = {
  broker_id: string;
  display_name: string;
  status: 'ENABLED' | 'RESERVED' | 'DISABLED';
  execution_mode: 'PAPER' | 'LIVE';
  asset_classes: AssetClass[];
  supports_market_orders: boolean;
  supports_limit_orders: boolean;
  supports_stop_loss: boolean;
  supports_take_profit: boolean;
  supports_positions: boolean;
  connection_required: boolean;
};

export type TradingOrder = {
  order_id: string;
  broker_id: string;
  status: 'ACCEPTED' | 'PARTIALLY_FILLED' | 'REJECTED' | 'FILLED' | 'CANCELLED';
  instrument_id: string;
  asset_class: AssetClass;
  side: 'BUY' | 'SELL';
  order_type: 'MARKET' | 'LIMIT';
  quantity: string;
  limit_price: string | null;
  stop_loss_price: string | null;
  take_profit_price: string | null;
  time_in_force: 'DAY' | 'GTC';
  quote: {
    provider_id: string;
    instrument_id: string;
    timeframe: CanonicalTimeframe;
    price: string;
    observed_at: string;
    source_hash: string;
  };
  submitted_at: string;
  broker_order_id: string | null;
  message: string;
  source_type?: 'MANUAL' | 'AGENT' | 'STRATEGY' | 'PROTECTION';
  source_id?: string | null;
  filled_quantity?: string | null;
  total_fees?: string | null;
};

export type TradingConnection = {
  connection_id: string;
  broker_id: string | null;
  broker_kind: string;
  display_name: string;
  execution_mode: 'PAPER' | 'LIVE';
  state: 'ENABLED' | 'RESERVED' | 'DISABLED';
  asset_classes: AssetClass[];
  connection_required: boolean;
  capability_snapshot?: Record<string, unknown>;
};

export type TradingAccountBinding = {
  account_binding_id: string;
  connection_id: string;
  account_alias: string;
  account_ref: string | null;
  asset_scope: AssetClass[];
  state: 'ENABLED' | 'RESERVED' | 'DISABLED';
};

export type TradingRoutePreview = {
  valid: true;
  broker_id: string;
  connection_id: string | null;
  account_binding_id: string | null;
  capability: BrokerCapability;
  quote: TradingOrder['quote'];
};

export type SubmitTradingOrder = {
  broker_id?: string;
  connection_id?: string;
  account_binding_id?: string;
  provider_id: string;
  instrument_id: string;
  asset_class: AssetClass;
  side: 'BUY' | 'SELL';
  order_type: 'MARKET' | 'LIMIT';
  quantity: string;
  limit_price?: string | null;
  // Required key: the normalized contract accepts a null stop loss.
  stop_loss_price: string | null;
  take_profit_price?: string | null;
  time_in_force: 'DAY' | 'GTC';
  quote_timeframe: CanonicalTimeframe;
};

type ApiErrorPayload = { error?: { code?: string; message?: string } };

export class TradingApiError extends Error {
  constructor(message: string, readonly status: number, readonly code?: string) {
    super(message);
    this.name = 'TradingApiError';
  }
}

const apiBaseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${apiBaseUrl}${path}`, {
      ...init,
      headers: { Accept: 'application/json', ...init.headers },
    });
  } catch {
    throw new TradingApiError('无法连接交易 API。请确认后端已启动。', 0);
  }
  const payload = await response.json().catch(() => ({})) as T & ApiErrorPayload;
  if (!response.ok) {
    throw new TradingApiError(
      payload.error?.message ?? `交易 API 请求失败（HTTP ${response.status}）。`,
      response.status,
      payload.error?.code,
    );
  }
  return payload;
}

export function listTradingBrokers(): Promise<{ brokers: BrokerCapability[] }> {
  return request('/v1/trading/brokers');
}

export function listTradingConnections(): Promise<{ connections: TradingConnection[] }> {
  return request('/v1/trading/connections');
}

export function listTradingConnectionAccounts(connectionId: string): Promise<{ accounts: TradingAccountBinding[] }> {
  return request(`/v1/trading/connections/${encodeURIComponent(connectionId)}/accounts`);
}

export function listTradingOrders(
  connectionId?: string,
  accountBindingId?: string,
): Promise<{ orders: TradingOrder[] }> {
  if (connectionId && accountBindingId) {
    const query = new URLSearchParams({ connection_id: connectionId, account_binding_id: accountBindingId });
    return request(`/v1/trading/orders?${query.toString()}`);
  }
  return request('/v1/trading/orders');
}

export function previewTradingRoute(order: SubmitTradingOrder): Promise<{ route_preview: TradingRoutePreview }> {
  return request('/v1/trading/route-preview', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(order),
  });
}

export function submitTradingOrder(order: SubmitTradingOrder): Promise<{ order: TradingOrder }> {
  return request('/v1/trading/orders', {
    method: 'POST',
    // The server persists this key with the order intent.  Retrying a timed-out
    // request is therefore safe and cannot create a second Paper order.
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': crypto.randomUUID() },
    body: JSON.stringify(order),
  });
}
