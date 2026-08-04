/**
 * Frontend polling schedules are deliberately conservative and registry-ready:
 * each Provider / venue can add its own session resolver without changing page code.
 */
export type RealtimeMarketTarget = {
  providerId: string;
  assetClass: string;
  venueId: string;
};

export type RealtimePollingState = {
  isTradingSession: boolean;
  pollIntervalMs: number;
};

export const LIVE_MARKET_POLL_INTERVAL_MS = 3_000;
export const IDLE_MARKET_POLL_INTERVAL_MS = 60_000;

function chinaEquityClock(now: Date) {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Shanghai',
    weekday: 'short',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(now);
  const values = Object.fromEntries(parts.filter((part) => part.type !== 'literal').map((part) => [part.type, part.value]));
  return {
    weekday: values.weekday,
    minutes: Number(values.hour) * 60 + Number(values.minute),
  };
}

function isChinaEquityTradingSession(now: Date) {
  const { weekday, minutes } = chinaEquityClock(now);
  if (weekday === 'Sat' || weekday === 'Sun') return false;
  return (minutes >= 9 * 60 + 30 && minutes < 11 * 60 + 30)
    || (minutes >= 13 * 60 && minutes < 15 * 60);
}

export function getRealtimePollingState(target: RealtimeMarketTarget, now = new Date()): RealtimePollingState {
  const supportsChinaEquitySession = target.providerId === 'eastmoney_public'
    && target.assetClass === 'EQUITY'
    && target.venueId.startsWith('CN.');
  const isTradingSession = supportsChinaEquitySession && isChinaEquityTradingSession(now);
  return {
    isTradingSession,
    pollIntervalMs: isTradingSession ? LIVE_MARKET_POLL_INTERVAL_MS : IDLE_MARKET_POLL_INTERVAL_MS,
  };
}
