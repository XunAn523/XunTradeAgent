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

import { commandJson, requestJson as request } from './http';
export { ApiError as TradingApiError } from './http';

export function listTradingBrokers(signal?: AbortSignal): Promise<{ brokers: BrokerCapability[] }> {
  return request('/v1/trading/brokers', { signal });
}

export function listTradingConnections(signal?: AbortSignal): Promise<{ connections: TradingConnection[] }> {
  return request('/v1/trading/connections', { signal });
}

export function listTradingConnectionAccounts(connectionId: string, signal?: AbortSignal): Promise<{ accounts: TradingAccountBinding[] }> {
  return request(`/v1/trading/connections/${encodeURIComponent(connectionId)}/accounts`, { signal });
}

export function listTradingOrders(
  connectionId?: string,
  accountBindingId?: string,
  signal?: AbortSignal,
): Promise<{ orders: TradingOrder[] }> {
  if (connectionId && accountBindingId) {
    const query = new URLSearchParams({ connection_id: connectionId, account_binding_id: accountBindingId });
    return request(`/v1/trading/orders?${query.toString()}`, { signal });
  }
  return request('/v1/trading/orders', { signal });
}

export function previewTradingRoute(order: SubmitTradingOrder, signal?: AbortSignal): Promise<{ route_preview: TradingRoutePreview }> {
  return request('/v1/trading/route-preview', {
    method: 'POST',
    signal,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(order),
  });
}

export function submitTradingOrder(order: SubmitTradingOrder, signal?: AbortSignal): Promise<{ order: TradingOrder }> {
  return commandJson('/v1/trading/orders', order, signal);
}
