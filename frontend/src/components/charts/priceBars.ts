import type { CanonicalMarketBar } from '../../services/marketApi';

export type PriceBar = { index: number; time: string; open: number; high: number; low: number; close: number;
  volume: number | null; turnover: number | null; volumeUnit: string };

export function toPriceBars(bars: readonly CanonicalMarketBar[]): PriceBar[] {
  return bars.reduce<PriceBar[]>((result, bar) => {
    const open = Number(bar.open), high = Number(bar.high), low = Number(bar.low), close = Number(bar.close);
    if (![open, high, low, close].every(Number.isFinite)) return result;
    const volume = bar.volume === null ? null : Number(bar.volume);
    const turnover = bar.turnover === null ? null : Number(bar.turnover);
    result.push({ index: result.length, time: bar.open_time, open, high, low, close,
      volume: volume !== null && Number.isFinite(volume) && volume >= 0 ? volume : null,
      turnover: turnover !== null && Number.isFinite(turnover) ? turnover : null, volumeUnit: bar.volume_unit });
    return result;
  }, []);
}
