import type { CanonicalTimeframe, MarketProvider } from '../../services/marketApi';

export type HealthRow = { provider_id: string; job_kind: string; health_state: 'HEALTHY' | 'DEGRADED' | 'OPEN' | 'UNKNOWN'; health_score: number | null };
const ids = ['tencent_cn_public', 'eastmoney_public'];

function grade(id: string, health: HealthRow[]) {
  const row = health.find(item => item?.job_kind === 'bars' && item.provider_id === id);
  if (row?.health_state === 'OPEN') return -1;
  if (!row || !['HEALTHY', 'DEGRADED'].includes(row.health_state)) return 100;
  const score = typeof row.health_score === 'number' && Number.isFinite(row.health_score)
    ? Math.min(100, Math.max(0, row.health_score)) : 50;
  return (row.health_state === 'HEALTHY' ? 200 : 0) + score;
}

export function cnBarOptions(providers: MarketProvider[], health: HealthRow[], frame: CanonicalTimeframe) {
  return ids.flatMap(id => {
    const p = providers.find(provider => provider.provider_id === id);
    if (!p || p.status !== 'ENABLED' || !p.asset_classes.includes('EQUITY') ||
        !p.supported_data_kinds.includes('BAR') || (p.data_use && !p.data_use.allowed_uses.includes('OBSERVE')) ||
        ![...p.native_timeframes, ...p.derived_timeframes].includes(frame) || grade(id, health) < 0) return [];
    return [p];
  });
}

export function defaultCnProvider(providers: MarketProvider[], health: HealthRow[], current = ids[0]) {
  const options = cnBarOptions(providers, health, '1d').filter(p => p.supports_instrument_search);
  const base = options.find(p => p.provider_id === current) ?? options[0];
  // Keep the existing default on unknown, tied or close grades.
  return options.find(p => grade(p.provider_id, health) >= grade(base.provider_id, health) + 10) ?? base;
}

export function barRoute(providers: MarketProvider[], health: HealthRow[], frame: CanonicalTimeframe,
                         primary: string, instrument: string, pinned: boolean, previousFallback?: string) {
  if (pinned || !ids.includes(primary) || !/^EQUITY:CN\.(SSE|SZSE|BSE):/.test(instrument)) return [primary];
  const pool = cnBarOptions(providers, health, frame).map(p => p.provider_id);
  // A fallback applies to one instrument/timeframe until a new selection.
  if (previousFallback) return pool.filter(id => id === previousFallback);
  return [primary, ...pool.filter(id => id !== primary)].filter(id => pool.includes(id));
}

export function temporaryFailure(status: number) {
  return status === 0 || status === 408 || status === 429 || status >= 500 && status < 600;
}
