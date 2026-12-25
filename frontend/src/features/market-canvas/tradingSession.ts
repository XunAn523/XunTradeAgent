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

function clock(now: Date, timeZone: string) {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone,
    weekday: 'short',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(now);
  const values = Object.fromEntries(parts.filter((part) => part.type !== 'literal').map((part) => [part.type, part.value]));
  return { weekday: values.weekday, minutes: Number(values.hour) * 60 + Number(values.minute) };
}

function isUsEquityTradingSession(now: Date) {
  const value = clock(now, 'America/New_York');
  return value.weekday !== 'Sat' && value.weekday !== 'Sun' && value.minutes >= 9 * 60 + 30 && value.minutes < 16 * 60;
}

function isFxTradingSession(now: Date) {
  const value = clock(now, 'Asia/Shanghai');
  return value.weekday !== 'Sat' && value.weekday !== 'Sun';
}

function isChinaFuturesTradingSession(now: Date) {
  const value = chinaEquityClock(now);
  if (value.weekday === 'Sat' || value.weekday === 'Sun') return false;
  return (value.minutes >= 9 * 60 && value.minutes < 15 * 60)
    || (value.minutes >= 21 * 60 && value.minutes < 23 * 60);
}

export function getRealtimePollingState(target: RealtimeMarketTarget, now = new Date()): RealtimePollingState {
  const supportsChinaEquitySession = (target.providerId === 'eastmoney_public' || target.providerId === 'tencent_cn_public')
    && target.assetClass === 'EQUITY'
    && target.venueId.startsWith('CN.');
  const supportsUsEquitySession = target.providerId === 'tencent_us_public'
    && target.assetClass === 'EQUITY'
    && target.venueId.startsWith('US.');
  const supportsFxSession = target.providerId === 'sina_public' && target.assetClass === 'FX_SPOT';
  const supportsChinaFuturesSession = target.providerId === 'sina_public'
    && target.assetClass === 'FUTURE'
    && target.venueId.startsWith('CN.');
  const isTradingSession = (supportsChinaEquitySession && isChinaEquityTradingSession(now))
    || (supportsUsEquitySession && isUsEquityTradingSession(now))
    || (supportsFxSession && isFxTradingSession(now))
    || (supportsChinaFuturesSession && isChinaFuturesTradingSession(now));
  return {
    isTradingSession,
    pollIntervalMs: isTradingSession ? LIVE_MARKET_POLL_INTERVAL_MS : IDLE_MARKET_POLL_INTERVAL_MS,
  };
}
