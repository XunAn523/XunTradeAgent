import { Hand, Minus, RotateCcw, SlidersHorizontal, Trash2, TrendingUp, ZoomIn, ZoomOut } from 'lucide-react';
import { useCallback, useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { CSSProperties, PointerEvent as ReactPointerEvent } from 'react';
import type { CanonicalMarketBar, CanonicalTimeframe } from '../../services/marketApi';
import CandlestickPaint from './CandlestickPaint';
import { toPriceBars, type PriceBar } from './priceBars';
import { useFrameActions } from '../../hooks/useFrameActions';

const CHART = {
  width: 1000,
  left: 8,
  right: 76,
  priceTop: 12,
} as const;

const MIN_VISIBLE_BARS = 12;
const DEFAULT_VISIBLE_BARS = 80;
const VISIBLE_RANGE_PRESETS: Array<{ value: Exclude<VisibleRangePreset, 'custom'>; label: string }> = [
  { value: 30, label: '30' },
  { value: 60, label: '60' },
  { value: 120, label: '120' },
  { value: 'all', label: '全部' },
];

type DrawTool = 'browse' | 'pan' | 'trendline' | 'horizontal';
type Annotation =
  | { id: number; type: 'trendline'; start: DrawPoint; end: DrawPoint }
  | { id: number; type: 'horizontal'; price: number };
type DrawPoint = { index: number; price: number };
type Viewport = { span: number; offset: number };
type VisibleRangePreset = 30 | 60 | 120 | 'all' | 'custom';
type HoverState = { bar: PriceBar; x: number };
type IndicatorId = 'ema' | 'ma5' | 'ma10' | 'ma20' | 'ma30' | 'ma60' | 'bollinger' | 'macd' | 'rsi' | 'kdj' | 'atr' | 'volume_ma' | 'vwap' | 'sar';
type SubPane = { id: IndicatorId; label: string; top: number; height: number };
type ChartLayout = {
  height: number;
  priceTop: number;
  priceHeight: number;
  volumeTop: number;
  volumeHeight: number;
  axisY: number;
  subPanes: SubPane[];
};
type DragState =
  | { kind: 'pan'; pointerId: number; startX: number; startOffset: number; span: number }
  | { kind: 'draw'; pointerId: number; tool: 'trendline' | 'horizontal'; start: DrawPoint };

type Props = {
  bars: CanonicalMarketBar[];
  name: string;
  symbol: string;
  timeframe: CanonicalTimeframe;
  quoteCurrency: string;
  compact?: boolean;
  showIndicators?: boolean;
};

const INDICATOR_OPTIONS: Array<{ id: IndicatorId; label: string; kind: 'overlay' | 'sub' | 'volume' }> = [
  { id: 'ema', label: 'EMA 20', kind: 'overlay' },
  { id: 'ma5', label: 'MA 5', kind: 'overlay' },
  { id: 'ma10', label: 'MA 10', kind: 'overlay' },
  { id: 'ma20', label: 'MA 20', kind: 'overlay' },
  { id: 'ma30', label: 'MA 30', kind: 'overlay' },
  { id: 'ma60', label: 'MA 60', kind: 'overlay' },
  { id: 'bollinger', label: 'BOLL 20/2', kind: 'overlay' },
  { id: 'vwap', label: 'VWAP', kind: 'overlay' },
  { id: 'sar', label: 'SAR', kind: 'overlay' },
  { id: 'volume_ma', label: 'VOL MA 20', kind: 'volume' },
  { id: 'macd', label: 'MACD 12/26/9', kind: 'sub' },
  { id: 'rsi', label: 'RSI 14', kind: 'sub' },
  { id: 'kdj', label: 'KDJ 9/3/3', kind: 'sub' },
  { id: 'atr', label: 'ATR 14', kind: 'sub' },
];

const SUB_INDICATOR_IDS: IndicatorId[] = ['macd', 'rsi', 'kdj', 'atr'];

function createChartLayout(activeSubIndicatorIds: IndicatorId[], fitHeight: number, scale: number): ChartLayout {
  // Fit the plot in both dimensions without stretching the SVG or its canvas.
  // The toolbar and the readout stay outside the measured drawing area.
  if (fitHeight > 0) {
    const count = activeSubIndicatorIds.length;
    const gap = 24 / scale;
    const priceTop = 14 / scale;
    const axisY = (fitHeight - 22) / scale;
    const available = axisY - priceTop - (count + 2) * gap;
    const unit = available / (4 + count);
    const priceHeight = 3 * unit;
    const volumeTop = priceTop + priceHeight + gap;
    const subPanes = activeSubIndicatorIds.map((id, index) => ({
      id,
      label: INDICATOR_OPTIONS.find((option) => option.id === id)?.label ?? id.toUpperCase(),
      top: volumeTop + (index + 1) * (unit + gap),
      height: unit,
    }));
    return { height: fitHeight / scale, priceTop, priceHeight, volumeTop, volumeHeight: unit, axisY, subPanes };
  }
  const hasSubPanes = activeSubIndicatorIds.length > 0;
  const priceHeight = activeSubIndicatorIds.length >= 3 ? 276 : hasSubPanes ? 320 : 370;
  const volumeHeight = activeSubIndicatorIds.length >= 3 ? 82 : hasSubPanes ? 102 : 122;
  const volumeTop = CHART.priceTop + priceHeight + 28;
  const subPaneHeight = 76;
  const subPaneGap = 14;
  const firstSubPaneTop = volumeTop + volumeHeight + 22;
  const subPanes = activeSubIndicatorIds.map((id, index) => ({
    id,
    label: INDICATOR_OPTIONS.find((option) => option.id === id)?.label ?? id.toUpperCase(),
    top: firstSubPaneTop + index * (subPaneHeight + subPaneGap),
    height: subPaneHeight,
  }));
  const lastPaneBottom = subPanes.length
    ? subPanes.at(-1)!.top + subPanes.at(-1)!.height
    : volumeTop + volumeHeight;
  const axisY = lastPaneBottom + 30;
  return { height: axisY + 28, priceTop: CHART.priceTop, priceHeight, volumeTop, volumeHeight, axisY, subPanes };
}

const clamp = (value: number, minimum: number, maximum: number) => Math.min(Math.max(value, minimum), maximum);

function formatPrice(value: number, precision: number) {
  return value.toLocaleString('en-US', { minimumFractionDigits: precision, maximumFractionDigits: precision });
}

function formatCompact(value: number) {
  if (!Number.isFinite(value) || value <= 0) return '—';
  return new Intl.NumberFormat('zh-CN', { notation: 'compact', maximumFractionDigits: 1 }).format(value);
}

function formatQuantity(value: number) {
  if (!Number.isFinite(value)) return '—';
  const absolute = Math.abs(value);
  const maximumFractionDigits = absolute > 0 && absolute < 1
    ? Math.min(6, Math.max(2, Math.ceil(-Math.log10(absolute)) + 1))
    : 0;
  return new Intl.NumberFormat('en-US', { maximumFractionDigits }).format(value);
}

function formatTime(value: string) {
  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) return value;
  return new Intl.DateTimeFormat('zh-CN', {
    month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false,
  }).format(parsed);
}

function simpleMovingAverage(values: number[], period: number): Array<number | null> {
  let total = 0;
  return values.map((value, index) => {
    total += value;
    if (index >= period) total -= values[index - period];
    return index >= period - 1 ? total / period : null;
  });
}

function exponentialMovingAverage(values: number[], period: number): number[] {
  const alpha = 2 / (period + 1);
  let previous = values[0] ?? 0;
  return values.map((value, index) => {
    previous = index === 0 ? value : value * alpha + previous * (1 - alpha);
    return previous;
  });
}

function bollingerBands(values: number[], period: number, deviationMultiplier: number) {
  const middle = simpleMovingAverage(values, period);
  const upper: Array<number | null> = [];
  const lower: Array<number | null> = [];
  values.forEach((_value, index) => {
    if (index < period - 1 || middle[index] === null) {
      upper.push(null);
      lower.push(null);
      return;
    }
    const window = values.slice(index - period + 1, index + 1);
    const variance = window.reduce((sum, value) => sum + (value - middle[index]!) ** 2, 0) / period;
    const deviation = Math.sqrt(variance) * deviationMultiplier;
    upper.push(middle[index]! + deviation);
    lower.push(middle[index]! - deviation);
  });
  return { middle, upper, lower };
}

function relativeStrengthIndex(values: number[], period: number): Array<number | null> {
  const result: Array<number | null> = values.map(() => null);
  if (values.length <= period) return result;
  let gains = 0;
  let losses = 0;
  for (let index = 1; index <= period; index += 1) {
    const change = values[index] - values[index - 1];
    gains += Math.max(change, 0);
    losses += Math.max(-change, 0);
  }
  let averageGain = gains / period;
  let averageLoss = losses / period;
  result[period] = averageLoss === 0 ? 100 : 100 - 100 / (1 + averageGain / averageLoss);
  for (let index = period + 1; index < values.length; index += 1) {
    const change = values[index] - values[index - 1];
    averageGain = (averageGain * (period - 1) + Math.max(change, 0)) / period;
    averageLoss = (averageLoss * (period - 1) + Math.max(-change, 0)) / period;
    result[index] = averageLoss === 0 ? 100 : 100 - 100 / (1 + averageGain / averageLoss);
  }
  return result;
}

function stochasticKdj(series: PriceBar[], period: number, smoothPeriod: number) {
  const rawK: Array<number | null> = series.map((_bar, index) => {
    if (index < period - 1) return null;
    const window = series.slice(index - period + 1, index + 1);
    const high = Math.max(...window.map((bar) => bar.high));
    const low = Math.min(...window.map((bar) => bar.low));
    return high === low ? 50 : (series[index].close - low) / (high - low) * 100;
  });
  const k = simpleMovingAverage(rawK.map((value) => value ?? 50), smoothPeriod).map((value, index) => rawK[index] === null ? null : value);
  const d = simpleMovingAverage(k.map((value) => value ?? 50), smoothPeriod).map((value, index) => k[index] === null ? null : value);
  const j = k.map((value, index) => value === null || d[index] === null ? null : 3 * value - 2 * d[index]!);
  return { k, d, j };
}

function averageTrueRange(series: PriceBar[], period: number): Array<number | null> {
  const trueRanges = series.map((bar, index) => index === 0 ? bar.high - bar.low : Math.max(
    bar.high - bar.low,
    Math.abs(bar.high - series[index - 1].close),
    Math.abs(bar.low - series[index - 1].close),
  ));
  return simpleMovingAverage(trueRanges, period);
}

function volumeWeightedAveragePrice(series: PriceBar[]): Array<number | null> {
  let cumulativePriceVolume = 0;
  let cumulativeVolume = 0;
  let sessionKey = '';
  return series.map((bar) => {
    const nextSessionKey = bar.time.slice(0, 10);
    if (nextSessionKey !== sessionKey) {
      sessionKey = nextSessionKey;
      cumulativePriceVolume = 0;
      cumulativeVolume = 0;
    }
    if (bar.volume === null) return null;
    cumulativePriceVolume += ((bar.high + bar.low + bar.close) / 3) * bar.volume;
    cumulativeVolume += bar.volume;
    return cumulativeVolume > 0 ? cumulativePriceVolume / cumulativeVolume : null;
  });
}

function parabolicSar(series: PriceBar[], step = 0.02, maximum = 0.2): number[] {
  if (!series.length) return [];
  const values = [series[0].low];
  let rising = true;
  let extremePoint = series[0].high;
  let acceleration = step;
  for (let index = 1; index < series.length; index += 1) {
    const previousSar = values[index - 1];
    let nextSar = previousSar + acceleration * (extremePoint - previousSar);
    const previous = series[index - 1];
    const beforePrevious = series[index - 2];
    if (rising) {
      nextSar = Math.min(nextSar, previous.low, beforePrevious?.low ?? previous.low);
      if (series[index].low < nextSar) {
        rising = false;
        nextSar = extremePoint;
        extremePoint = series[index].low;
        acceleration = step;
      } else if (series[index].high > extremePoint) {
        extremePoint = series[index].high;
        acceleration = Math.min(maximum, acceleration + step);
      }
    } else {
      nextSar = Math.max(nextSar, previous.high, beforePrevious?.high ?? previous.high);
      if (series[index].high > nextSar) {
        rising = true;
        nextSar = extremePoint;
        extremePoint = series[index].high;
        acceleration = step;
      } else if (series[index].low < extremePoint) {
        extremePoint = series[index].low;
        acceleration = Math.min(maximum, acceleration + step);
      }
    }
    values.push(nextSar);
  }
  return values;
}

function finiteRange(values: Array<number | null>, fallbackMin = 0, fallbackMax = 1) {
  const finite = values.filter((value): value is number => value !== null && Number.isFinite(value));
  if (!finite.length) return { min: fallbackMin, max: fallbackMax };
  const min = Math.min(...finite);
  const max = Math.max(...finite);
  const padding = Math.max((max - min) * 0.12, Math.abs(max) * 0.03, 0.000001);
  return { min: min - padding, max: max + padding };
}

function defaultViewport(length: number): Viewport {
  return { span: Math.min(length, DEFAULT_VISIBLE_BARS), offset: 0 };
}

// Test the actual scroll chain, including extra indicator panes and reports
// around embedded charts. The dimensions may change without a window resize.
function hasVerticalScroll(surface: HTMLElement) {
  const page = document.scrollingElement;
  if (page && page.scrollHeight > page.clientHeight + 1) return true;
  for (let node: HTMLElement | null = surface; node && node !== page; node = node.parentElement) {
    if (node.scrollHeight > node.clientHeight + 1 && /^(auto|scroll)$/.test(getComputedStyle(node).overflowY)) return true;
  }
  return false;
}

export default function InteractiveCandlestickChart({ bars, name, symbol, timeframe, quoteCurrency, compact = false, showIndicators = false }: Props) {
  const series = useMemo(() => toPriceBars(bars), [bars]);
  const dataKey = [bars[0]?.instrument_id, bars[0]?.source.provider_id, bars[0]?.source.mapping_version,
    series.length, series[0]?.time, series.at(-1)?.time, timeframe].join(':');
  const [viewport, setViewport] = useState<Viewport>(() => defaultViewport(series.length));
  const [tool, setTool] = useState<DrawTool>('browse');
  const [wheelActive, setWheelActive] = useState(false);
  const [annotations, setAnnotations] = useState<Annotation[]>([]);
  const [draft, setDraft] = useState<Annotation | null>(null);
  const [hover, setHover] = useState<HoverState | null>(null);
  const [selectedIndicators, setSelectedIndicators] = useState<IndicatorId[]>([]);
  const [indicatorPanelOpen, setIndicatorPanelOpen] = useState(false);
  const [visibleRangePreset, setVisibleRangePreset] = useState<VisibleRangePreset>('custom');
  const [{ renderScale, fitHeight }, setDimensions] = useState({ renderScale: 1, fitHeight: 0 });
  const dragRef = useRef<DragState | null>(null);
  const nextAnnotationId = useRef(1);
  const surfaceRef = useRef<HTMLDivElement | null>(null);
  const { schedule: scheduleFrame, flush: flushFrame, cancel: cancelFrame } = useFrameActions();
  const pendingWheel = useRef<{ factor: number; anchor: number } | null>(null);
  const svgRef = useRef<SVGSVGElement | null>(null);
  const chartInstanceId = useId().replaceAll(':', '');
  const priceClipId = `interactive-candle-chart-price-clip-${chartInstanceId}`;
  const volumeClipId = `interactive-candle-chart-volume-clip-${chartInstanceId}`;

  useLayoutEffect(() => {
    cancelFrame();pendingWheel.current = null;
    const drag = dragRef.current;
    if (drag && svgRef.current?.hasPointerCapture(drag.pointerId)) svgRef.current.releasePointerCapture(drag.pointerId);
    dragRef.current = null;
    setViewport(defaultViewport(series.length));
    setAnnotations([]);
    setDraft(null);
    setHover(null);
    setTool('browse');
    setWheelActive(false);
    setVisibleRangePreset('custom');
  }, [dataKey]);

  useLayoutEffect(() => {
    const svg = svgRef.current;
    if (!svg) return undefined;
    const updateScale = () => {
      const { width, height } = svg.getBoundingClientRect();
      if (!width || !height) return;
      const nextScale = width / CHART.width;
      const nextHeight = getComputedStyle(svg).getPropertyValue('--fit-chart').trim() === '1' ? height : 0;
      setDimensions(current => current.renderScale === nextScale && current.fitHeight === nextHeight
        ? current : { renderScale: nextScale, fitHeight: nextHeight });
    };
    updateScale();
    const observer = new ResizeObserver(updateScale);
    observer.observe(svg);
    return () => observer.disconnect();
  }, []);

  const count = series.length;
  const minimumSpan = Math.min(MIN_VISIBLE_BARS, Math.max(1, count));
  const span = clamp(Math.round(viewport.span), minimumSpan, Math.max(1, count));
  const maxOffset = Math.max(0, count - span);
  const offset = clamp(Math.round(viewport.offset), 0, maxOffset);
  const start = Math.max(0, count - span - offset);
  const visible = useMemo(() => series.slice(start, start + span), [series, start, span]);
  const activeIndicatorSet = new Set(selectedIndicators);
  const activeSubIndicatorIds = SUB_INDICATOR_IDS.filter((id) => activeIndicatorSet.has(id));
  const layout = createChartLayout(activeSubIndicatorIds, fitHeight, renderScale);
  // Keep labels and their boxes in the same coordinate system. Reserve
  // room for the price badge even in the narrow watchlist preview.
  const svgTextScale = Math.max(0.52, renderScale);
  const plotRight = CHART.width - Math.max(CHART.right, 86 / svgTextScale);
  const plotWidth = plotRight - CHART.left;
  const priceBottom = layout.priceTop + layout.priceHeight;
  const candleStep = plotWidth / Math.max(1, visible.length);
  const candleWidth = Math.max(2, Math.min(14, candleStep * 0.58));
  const closeValues = useMemo(() => series.map((bar) => bar.close), [series]);
  const emaValues = useMemo(() => exponentialMovingAverage(closeValues, 20), [closeValues]);
  const ma5Values = useMemo(() => simpleMovingAverage(closeValues, 5), [closeValues]);
  const ma10Values = useMemo(() => simpleMovingAverage(closeValues, 10), [closeValues]);
  const ma20Values = useMemo(() => simpleMovingAverage(closeValues, 20), [closeValues]);
  const ma30Values = useMemo(() => simpleMovingAverage(closeValues, 30), [closeValues]);
  const ma60Values = useMemo(() => simpleMovingAverage(closeValues, 60), [closeValues]);
  const bollingerValues = useMemo(() => bollingerBands(closeValues, 20, 2), [closeValues]);
  const macdValues = useMemo(() => {
    const fast = exponentialMovingAverage(closeValues, 12);
    const slow = exponentialMovingAverage(closeValues, 26);
    const line = fast.map((value, index) => value - slow[index]);
    const signal = exponentialMovingAverage(line, 9);
    return { line, signal, histogram: line.map((value, index) => value - signal[index]) };
  }, [closeValues]);
  const rsiValues = useMemo(() => relativeStrengthIndex(closeValues, 14), [closeValues]);
  const kdjValues = useMemo(() => stochasticKdj(series, 9, 3), [series]);
  const atrValues = useMemo(() => averageTrueRange(series, 14), [series]);
  const volumeMaValues = useMemo(() => simpleMovingAverage(series.map((bar) => bar.volume ?? 0), 20), [series]);
  const vwapValues = useMemo(() => volumeWeightedAveragePrice(series), [series]);
  const sarValues = useMemo(() => parabolicSar(series), [series]);
  const hasReportedVolume = series.some((bar) => bar.volume !== null);
  const indicatorPriceValues = visible.flatMap((bar) => {
    const values: Array<number | null> = [];
    if (activeIndicatorSet.has('ema')) values.push(emaValues[bar.index]);
    if (activeIndicatorSet.has('ma5')) values.push(ma5Values[bar.index]);
    if (activeIndicatorSet.has('ma10')) values.push(ma10Values[bar.index]);
    if (activeIndicatorSet.has('ma20')) values.push(ma20Values[bar.index]);
    if (activeIndicatorSet.has('ma30')) values.push(ma30Values[bar.index]);
    if (activeIndicatorSet.has('ma60')) values.push(ma60Values[bar.index]);
    if (activeIndicatorSet.has('bollinger')) values.push(bollingerValues.upper[bar.index], bollingerValues.lower[bar.index]);
    if (activeIndicatorSet.has('vwap')) values.push(vwapValues[bar.index]);
    if (activeIndicatorSet.has('sar')) values.push(sarValues[bar.index]);
    return values.filter((value): value is number => value !== null && Number.isFinite(value));
  });
  const highs = visible.map((bar) => bar.high);
  const lows = visible.map((bar) => bar.low);
  const rawHigh = Math.max(...highs, ...indicatorPriceValues);
  const rawLow = Math.min(...lows, ...indicatorPriceValues);
  const rawRange = Math.max(rawHigh - rawLow, Math.abs(rawHigh) * 0.004, 0.000001);
  const priceMax = rawHigh + rawRange * 0.1;
  const priceMin = rawLow - rawRange * 0.1;
  const priceRange = Math.max(priceMax - priceMin, 0.000001);
  const volumeMax = Math.max(1, ...visible.map((bar) => bar.volume ?? 0));
  const precision = Math.min(8, Math.max(2, ...visible.map((bar) => (String(bar.close).split('.')[1]?.length ?? 0))));
  const latest = visible.at(-1) ?? series.at(-1);
  const svgStyle = { '--chart-render-scale': svgTextScale } as CSSProperties;
  const fixedSvgLength = (cssPixels: number) => cssPixels / svgTextScale;
  const separatorOffset = fitHeight ? fixedSvgLength(7) : 15;
  const paneLabelOffset = fitHeight ? fixedSvgLength(12) : 23;

  const xForIndex = (index: number) => CHART.left + (index - start + 0.5) * candleStep;
  const yForPrice = (value: number) => layout.priceTop + (priceMax - value) / priceRange * layout.priceHeight;
  const yForVolume = (value: number) => layout.volumeTop + layout.volumeHeight - value / volumeMax * layout.volumeHeight;
  const pointFromEvent = (event: ReactPointerEvent<SVGSVGElement>) => {
    const rect = event.currentTarget.getBoundingClientRect();
    return {
      x: (event.clientX - rect.left) / rect.width * CHART.width,
      y: (event.clientY - rect.top) / rect.height * layout.height,
    };
  };
  const selectVisibleRange = (preset: Exclude<VisibleRangePreset, 'custom'>) => {
    cancelFrame();pendingWheel.current = null;
    const nextSpan = preset === 'all' ? count : Math.min(count, Math.max(minimumSpan, preset));
    setViewport({ span: nextSpan, offset: 0 });
    setVisibleRangePreset(preset);
    setHover(null);
  };
  const pointToDrawPoint = (point: { x: number; y: number }): DrawPoint => ({
    index: clamp(Math.floor((point.x - CHART.left) / candleStep) + start, start, start + visible.length - 1),
    price: clamp(priceMax - (point.y - layout.priceTop) / layout.priceHeight * priceRange, priceMin, priceMax),
  });
  const volumeBottom = layout.volumeTop + layout.volumeHeight;
  const lastSubPane = layout.subPanes.at(-1);
  const dataPaneBottom = lastSubPane ? lastSubPane.top + lastSubPane.height : volumeBottom;
  const isInPricePane = (point: { x: number; y: number }) => point.x >= CHART.left && point.x <= plotRight && point.y >= layout.priceTop && point.y <= priceBottom;
  const isInDataPane = (point: { x: number; y: number }) => point.x >= CHART.left && point.x <= plotRight && point.y >= layout.priceTop && point.y <= dataPaneBottom;

  const updateHover = (point: { x: number; y: number }) => {
    if (!isInDataPane(point)) {
      setHover(null);
      return;
    }
    const index = clamp(Math.floor((point.x - CHART.left) / candleStep), 0, visible.length - 1);
    const bar = visible[index];
    if (bar) setHover({ bar, x: xForIndex(bar.index) });
  };

  const zoomAt = useCallback((factor: number, anchorX: number) => {
    setVisibleRangePreset('custom');
    setViewport((current) => {
      const currentSpan = clamp(Math.round(current.span), minimumSpan, count);
      const nextSpan = clamp(Math.round(currentSpan * factor), minimumSpan, count);
      if (nextSpan === currentSpan) return current;
      const currentOffset = clamp(Math.round(current.offset), 0, Math.max(0, count - currentSpan));
      const currentStart = count - currentSpan - currentOffset;
      const ratio = clamp((anchorX - CHART.left) / plotWidth, 0, 1);
      const anchorIndex = currentStart + ratio * currentSpan;
      const nextStart = clamp(Math.round(anchorIndex - ratio * nextSpan), 0, count - nextSpan);
      return { span: nextSpan, offset: count - nextSpan - nextStart };
    });
  }, [count, minimumSpan, plotWidth]);

  useEffect(() => {
    const surface = surfaceRef.current;
    if (!surface) return undefined;

    const handleNativeWheel = (event: WheelEvent) => {
      if (event.ctrlKey || event.metaKey || event.shiftKey || Math.abs(event.deltaX) >= Math.abs(event.deltaY)) return;
      if (!wheelActive && (compact || hasVerticalScroll(surface))) return;
      event.preventDefault();
      event.stopPropagation();
      const rect = svgRef.current?.getBoundingClientRect() ?? surface.getBoundingClientRect();
      if (!rect.width) return;
      const anchorX = (event.clientX - rect.left) / rect.width * CHART.width;
      pendingWheel.current = { factor: (pendingWheel.current?.factor ?? 1) * (event.deltaY < 0 ? 0.82 : 1.22), anchor: anchorX };
      scheduleFrame('wheel', () => {
        const wheel = pendingWheel.current;pendingWheel.current = null;
        if (wheel) zoomAt(wheel.factor, wheel.anchor);
      });
    };

    surface.addEventListener('wheel', handleNativeWheel, { passive: false });
    return () => surface.removeEventListener('wheel', handleNativeWheel);
  }, [zoomAt, scheduleFrame, wheelActive, compact]);

  const exitInteraction = () => {
    cancelFrame();
    pendingWheel.current = null;
    const drag = dragRef.current;
    dragRef.current = null;
    if (drag && svgRef.current?.hasPointerCapture(drag.pointerId)) svgRef.current.releasePointerCapture(drag.pointerId);
    setHover(null);
    setDraft(null);
    setWheelActive(false);
    setTool('browse');
  };

  const handlePointerDown = (event: ReactPointerEvent<SVGSVGElement>) => {
    flushFrame();
    if (event.button !== 0 || count === 0 || dragRef.current) return;
    if (event.pointerType === 'touch' && tool === 'browse') return;
    surfaceRef.current?.focus({ preventScroll: true });
    if (event.pointerType !== 'touch') setWheelActive(true);
    const point = pointFromEvent(event);
    updateHover(point);
    if (tool === 'pan' || tool === 'browse') {
      setVisibleRangePreset('custom');
      event.currentTarget.setPointerCapture(event.pointerId);
      dragRef.current = { kind: 'pan', pointerId: event.pointerId, startX: point.x, startOffset: offset, span };
      return;
    }
    if (!isInPricePane(point)) return;
    event.currentTarget.setPointerCapture(event.pointerId);
    const startPoint = pointToDrawPoint(point);
    dragRef.current = { kind: 'draw', pointerId: event.pointerId, tool, start: startPoint };
    setDraft(tool === 'trendline'
      ? { id: -1, type: 'trendline', start: startPoint, end: startPoint }
      : { id: -1, type: 'horizontal', price: startPoint.price });
  };

  const movePointer = (point: { x: number; y: number }, pointerId: number) => {
    updateHover(point);
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== pointerId) return;
    if (drag.kind === 'pan') {
      const deltaBars = (point.x - drag.startX) / plotWidth * drag.span;
      setViewport((current) => {
        const currentSpan = clamp(Math.round(current.span), minimumSpan, count);
        return { ...current, offset: clamp(Math.round(drag.startOffset + deltaBars), 0, Math.max(0, count - currentSpan)) };
      });
      return;
    }
    const end = pointToDrawPoint(point);
    setDraft(drag.tool === 'trendline'
      ? { id: -1, type: 'trendline', start: drag.start, end }
      : { id: -1, type: 'horizontal', price: end.price });
  };

  const handlePointerMove = (event: ReactPointerEvent<SVGSVGElement>) => {
    if (event.pointerType === 'touch' && !dragRef.current) return;
    const point = pointFromEvent(event), pointerId = event.pointerId;
    scheduleFrame('pointer', () => movePointer(point, pointerId));
  };

  const handlePointerUp = (event: ReactPointerEvent<SVGSVGElement>) => {
    flushFrame();
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== event.pointerId) return;
    const point = pointFromEvent(event);
    if (drag.kind === 'draw') {
      const end = pointToDrawPoint(point);
      const id = nextAnnotationId.current++;
      const annotation: Annotation = drag.tool === 'trendline'
        ? { id, type: 'trendline', start: drag.start, end }
        : { id, type: 'horizontal', price: end.price };
      setAnnotations((current) => [...current, annotation]);
    }
    setDraft(null);
    dragRef.current = null;
    if (event.currentTarget.hasPointerCapture(event.pointerId)) event.currentTarget.releasePointerCapture(event.pointerId);
  };

  const detailBar = hover?.bar ?? latest;
  const priceGrid = [0, .25, .5, .75, 1];
  const volumeGrid = layout.volumeHeight * renderScale < 42 ? [0, 1] : [0, .5, 1];
  const timeGrid = renderScale < 0.72 ? [0, .5, 1] : [0, .25, .5, .75, 1];
  const indicatorIndex = detailBar?.index ?? latest?.index ?? 0;
  const indicatorValue = (values: Array<number | null>) => values[indicatorIndex] ?? null;
  const formatIndicatorValue = (value: number | null) => value === null || !Number.isFinite(value) ? '—' : formatPrice(value, precision);
  const mainChartReadouts = [
    activeIndicatorSet.has('ema') ? { key: 'ema', text: `EMA(20) ${formatIndicatorValue(indicatorValue(emaValues))}` } : null,
    activeIndicatorSet.has('ma5') ? { key: 'ma5', text: `MA(5) ${formatIndicatorValue(indicatorValue(ma5Values))}` } : null,
    activeIndicatorSet.has('ma10') ? { key: 'ma10', text: `MA(10) ${formatIndicatorValue(indicatorValue(ma10Values))}` } : null,
    activeIndicatorSet.has('ma20') ? { key: 'ma20', text: `MA(20) ${formatIndicatorValue(indicatorValue(ma20Values))}` } : null,
    activeIndicatorSet.has('ma30') ? { key: 'ma30', text: `MA(30) ${formatIndicatorValue(indicatorValue(ma30Values))}` } : null,
    activeIndicatorSet.has('ma60') ? { key: 'ma60', text: `MA(60) ${formatIndicatorValue(indicatorValue(ma60Values))}` } : null,
    activeIndicatorSet.has('bollinger') ? { key: 'bollinger', text: `BOLL(20,2) ${formatIndicatorValue(indicatorValue(bollingerValues.upper))} / ${formatIndicatorValue(indicatorValue(bollingerValues.middle))} / ${formatIndicatorValue(indicatorValue(bollingerValues.lower))}` } : null,
    activeIndicatorSet.has('vwap') ? { key: 'vwap', text: `VWAP ${formatIndicatorValue(indicatorValue(vwapValues))}` } : null,
    activeIndicatorSet.has('sar') ? { key: 'sar', text: `SAR ${formatIndicatorValue(indicatorValue(sarValues))}` } : null,
  ].filter((readout): readout is { key: string; text: string } => readout !== null);
  const subPaneLabel = (pane: SubPane) => {
    if (pane.id === 'macd') return `MACD(12,26,9) ${formatIndicatorValue(indicatorValue(macdValues.line))} / ${formatIndicatorValue(indicatorValue(macdValues.signal))} / ${formatIndicatorValue(indicatorValue(macdValues.histogram))}`;
    if (pane.id === 'rsi') return `RSI(14) ${formatIndicatorValue(indicatorValue(rsiValues))}`;
    if (pane.id === 'kdj') return `KDJ(9,3,3) ${formatIndicatorValue(indicatorValue(kdjValues.k))} / ${formatIndicatorValue(indicatorValue(kdjValues.d))} / ${formatIndicatorValue(indicatorValue(kdjValues.j))}`;
    return `ATR(14) ${formatIndicatorValue(indicatorValue(atrValues))}`;
  };
  const pointsFor = (values: Array<number | null>, scale: (value: number) => number) => visible.flatMap((bar) => {
    const value = values[bar.index];
    return value === null || value === undefined || !Number.isFinite(value) ? [] : [`${xForIndex(bar.index)},${scale(value)}`];
  }).join(' ');
  const subPaneRange = (pane: SubPane) => {
    if (pane.id === 'rsi') return { min: 0, max: 100 };
    if (pane.id === 'kdj') {
      const values = visible.flatMap((bar) => [kdjValues.k[bar.index], kdjValues.d[bar.index], kdjValues.j[bar.index]]);
      const range = finiteRange(values, 0, 100);
      return { min: Math.min(0, range.min), max: Math.max(100, range.max) };
    }
    if (pane.id === 'macd') return finiteRange(visible.flatMap((bar) => [macdValues.line[bar.index], macdValues.signal[bar.index], macdValues.histogram[bar.index]]));
    return finiteRange(visible.map((bar) => atrValues[bar.index]));
  };
  const yForSubPane = (pane: SubPane, value: number, range: { min: number; max: number }) => pane.top + (range.max - value) / Math.max(range.max - range.min, 0.000001) * pane.height;
  const drawSubPane = (pane: SubPane) => {
    const range = subPaneRange(pane);
    const yForValue = (value: number) => yForSubPane(pane, value, range);
    const line = (values: Array<number | null>, className: string) => {
      const points = pointsFor(values, yForValue);
      return points ? <polyline points={points} className={className} /> : null;
    };
    const guideValues = pane.id === 'rsi' || pane.id === 'kdj' ? [20, 50, 80] : [range.max, (range.max + range.min) / 2, range.min];
    return <g key={`sub-pane-${pane.id}`} className="interactive-candle-chart__sub-pane">
      <line x1={CHART.left} x2={plotRight} y1={pane.top - separatorOffset} y2={pane.top - separatorOffset} className="interactive-candle-chart__separator" />
      <text x={CHART.left} y={pane.top - paneLabelOffset} className="interactive-candle-chart__indicator-pane-label">{subPaneLabel(pane)}</text>
      {guideValues.map((value) => <g key={`${pane.id}-guide-${value}`}><line x1={CHART.left} x2={plotRight} y1={yForValue(value)} y2={yForValue(value)} className="interactive-candle-chart__sub-grid" /><text x={plotRight + 10} y={yForValue(value) + 4} className="interactive-candle-chart__axis">{pane.id === 'rsi' || pane.id === 'kdj' ? value.toFixed(0) : formatPrice(value, precision)}</text></g>)}
      {pane.id === 'macd' && <>{line(macdValues.line, 'interactive-candle-chart__indicator-macd')}{line(macdValues.signal, 'interactive-candle-chart__indicator-signal')}</>}
      {pane.id === 'rsi' && line(rsiValues, 'interactive-candle-chart__indicator-rsi')}
      {pane.id === 'kdj' && <>{line(kdjValues.k, 'interactive-candle-chart__indicator-k')}{line(kdjValues.d, 'interactive-candle-chart__indicator-d')}{line(kdjValues.j, 'interactive-candle-chart__indicator-j')}</>}
      {pane.id === 'atr' && line(atrValues, 'interactive-candle-chart__indicator-atr')}
    </g>;
  };
  const drawAnnotation = (annotation: Annotation) => {
    if (annotation.type === 'horizontal') {
      const y = yForPrice(annotation.price);
      return <g key={annotation.id}><line x1={CHART.left} x2={plotRight} y1={y} y2={y} className="interactive-candle-chart__level" /><text x={plotRight - 5} y={y - 5} textAnchor="end" className="interactive-candle-chart__annotation-label">{formatPrice(annotation.price, precision)}</text></g>;
    }
    return <line key={annotation.id} x1={xForIndex(annotation.start.index)} y1={yForPrice(annotation.start.price)} x2={xForIndex(annotation.end.index)} y2={yForPrice(annotation.end.price)} className="interactive-candle-chart__trendline" />;
  };

  const paint = useMemo(() => {
    const pane = layout.subPanes.find((item) => item.id === 'macd');
    return { bars: visible, start, step: candleStep, candleWidth, height: layout.height,
      priceTop: layout.priceTop, priceHeight: layout.priceHeight, priceMin, priceMax,
      volumeTop: layout.volumeTop, volumeHeight: layout.volumeHeight, volumeMax, scale: renderScale,
      sar: selectedIndicators.includes('sar') ? sarValues : undefined,
      macd: pane ? { ...pane, ...subPaneRange(pane), values: macdValues.histogram } : undefined };
  }, [visible, start, candleStep, candleWidth, layout.height, layout.priceTop, layout.priceHeight,
    layout.volumeTop, layout.volumeHeight, priceMin, priceMax, volumeMax, renderScale, selectedIndicators, sarValues, macdValues]);

  return <div className={`interactive-candle-chart${compact ? ' interactive-candle-chart--compact' : ''}${layout.subPanes.length ? ' interactive-candle-chart--has-sub-panes' : ''}`}
    onKeyDown={(event) => { if (event.key === 'Escape') exitInteraction(); }}>
    <div className="interactive-candle-chart__toolbar" aria-label="K 线图交互工具">
      <div className="interactive-candle-chart__tools">
        <button type="button" className={tool === 'pan' ? 'is-active' : ''} onClick={() => setTool(tool === 'pan' ? 'browse' : 'pan')} aria-pressed={tool === 'pan'} title="拖拽移动 K 线"><Hand size={14} /> 移动</button>
        <button type="button" className={tool === 'trendline' ? 'is-active' : ''} onClick={() => setTool(tool === 'trendline' ? 'browse' : 'trendline')} aria-pressed={tool === 'trendline'} title="按住左键绘制趋势线"><TrendingUp size={14} /> 趋势线</button>
        <button type="button" className={tool === 'horizontal' ? 'is-active' : ''} onClick={() => setTool(tool === 'horizontal' ? 'browse' : 'horizontal')} aria-pressed={tool === 'horizontal'} title="单击设定水平价格线"><Minus size={14} /> 水平线</button>
        <span className="interactive-candle-chart__divider" />
        <button type="button" onClick={() => zoomAt(0.82, CHART.left + plotWidth / 2)} title="放大"><ZoomIn size={14} /></button>
        <button type="button" onClick={() => zoomAt(1.22, CHART.left + plotWidth / 2)} title="缩小"><ZoomOut size={14} /></button>
        <span className="interactive-candle-chart__divider" />
        <div className="interactive-candle-chart__ranges" role="group" aria-label="K 线显示区间">{VISIBLE_RANGE_PRESETS.map((item) => <button key={item.label} type="button" className={visibleRangePreset === item.value ? 'is-active' : ''} onClick={() => selectVisibleRange(item.value)}>{item.label}</button>)}</div>
        {showIndicators && <><span className="interactive-candle-chart__divider" /><button type="button" className={indicatorPanelOpen ? 'is-active' : ''} onClick={() => setIndicatorPanelOpen((open) => !open)} aria-expanded={indicatorPanelOpen} title="指标"><SlidersHorizontal size={14} /> 指标{selectedIndicators.length ? ` ${selectedIndicators.length}` : ''}</button></>}
      </div>
      <div className="interactive-candle-chart__actions">
        <span>{annotations.length ? `${annotations.length} 条本地标注` : '点击图表后滚轮缩放'}</span>
        <button type="button" onClick={() => { setViewport(defaultViewport(count)); setAnnotations([]); exitInteraction(); }} title="复位视图与标注"><RotateCcw size={14} /> 复位</button>
        <button type="button" onClick={() => setAnnotations([])} disabled={!annotations.length} title="清除本地标注"><Trash2 size={14} /> 清除</button>
      </div>
    </div>
    {showIndicators && indicatorPanelOpen && <div className="interactive-candle-chart__indicator-panel" aria-label="技术指标开关">
      <span>INDICATORS</span>
      {INDICATOR_OPTIONS.map((option) => {
        const needsVolume = option.id === 'volume_ma' || option.id === 'vwap';
        const unavailable = needsVolume && !hasReportedVolume;
        const enabled = activeIndicatorSet.has(option.id);
        return <button key={option.id} type="button" className={enabled ? 'is-active' : ''} disabled={unavailable} title={unavailable ? '当前数据源未提供成交量' : option.label} onClick={() => setSelectedIndicators((current) => current.includes(option.id) ? current.filter((id) => id !== option.id) : [...current, option.id])}>{option.label}</button>;
      })}
    </div>}
    <div ref={surfaceRef} tabIndex={0} role="region" aria-label={`${name} K 线视图，按回车启用滚轮缩放，Esc 退出`}
      className={`interactive-candle-chart__surface${tool === 'trendline' || tool === 'horizontal' ? ' is-drawing' : ''}`}
      style={{ '--sub-pane-count': layout.subPanes.length } as CSSProperties}
      onPointerLeave={() => { if (!dragRef.current) setWheelActive(false); }}
      onBlur={() => setWheelActive(false)}
      onKeyDown={(event) => { if (event.key === 'Enter') setWheelActive(true); }}>
      {wheelActive && <div className="interactive-candle-chart__mode" role="status"><span>滚轮缩放 · Esc 退出</span></div>}
      <svg
        viewBox={`0 0 ${CHART.width} ${layout.height}`}
        preserveAspectRatio="xMidYMid meet"
        ref={svgRef}
        style={svgStyle}
        className="interactive-candle-chart__svg"
        data-touch-mode={tool}
        role="img"
        aria-label={`${name} ${symbol} ${timeframe} K线图，${hasReportedVolume ? '含成交量、' : '当前数据源未提供真实成交量，'}缩放、平移和画线工具`}
        onPointerDown={handlePointerDown}
        onPointerMove={handlePointerMove}
        onPointerUp={handlePointerUp}
        onPointerCancel={exitInteraction}
        onLostPointerCapture={() => { if (dragRef.current) exitInteraction(); }}
        onPointerLeave={() => { if (!dragRef.current) scheduleFrame('pointer', () => setHover(null)); }}
        onDoubleClick={() => setViewport(defaultViewport(count))}
      >
        <defs><clipPath id={priceClipId}><rect x={CHART.left} y={layout.priceTop} width={plotWidth} height={layout.priceHeight} /></clipPath><clipPath id={volumeClipId}><rect x={CHART.left} y={layout.volumeTop} width={plotWidth} height={layout.volumeHeight} /></clipPath></defs>
        <rect x="0" y="0" width={CHART.width} height={layout.height} className="interactive-candle-chart__background" />
        <line x1={plotRight} x2={plotRight} y1={layout.priceTop} y2={dataPaneBottom} className="interactive-candle-chart__axis-line" />
        <line x1={CHART.left} x2={plotRight} y1={layout.axisY - 10} y2={layout.axisY - 10} className="interactive-candle-chart__axis-line" />
        <text x={plotRight - 4} y={fixedSvgLength(11)} textAnchor="end" className="interactive-candle-chart__axis-title">价格</text>
        <text x={plotRight + 10} y={layout.axisY} className="interactive-candle-chart__axis-title">时间</text>
        {priceGrid.map((fraction) => <g key={`price-grid-${fraction}`}><line x1={CHART.left} x2={plotRight} y1={layout.priceTop + layout.priceHeight * fraction} y2={layout.priceTop + layout.priceHeight * fraction} className="interactive-candle-chart__grid" /><text x={plotRight + 10} y={layout.priceTop + layout.priceHeight * fraction + 4} className="interactive-candle-chart__axis">{formatPrice(priceMax - priceRange * fraction, precision)}</text></g>)}
        {mainChartReadouts.map((readout, index) => <text key={readout.key} x={CHART.left + 6} y={layout.priceTop + fixedSvgLength(12 + index * 11.5)} className={`interactive-candle-chart__indicator-readout interactive-candle-chart__indicator-readout--${readout.key}`}>{readout.text}</text>)}
        <line x1={CHART.left} x2={plotRight} y1={layout.volumeTop - separatorOffset} y2={layout.volumeTop - separatorOffset} className="interactive-candle-chart__separator" />
        {hasReportedVolume ? <>
          <text x={CHART.left} y={layout.volumeTop - paneLabelOffset} className="interactive-candle-chart__volume-label">{`VOL ${detailBar?.volume === null || detailBar?.volume === undefined ? '—' : formatQuantity(detailBar.volume)} ${detailBar?.volumeUnit ?? latest?.volumeUnit ?? ''}${activeIndicatorSet.has('volume_ma') ? ` · VOL MA(20) ${formatQuantity(indicatorValue(volumeMaValues) ?? Number.NaN)}` : ''}`}</text>
          {volumeGrid.map((fraction) => {
            const value = volumeMax * (1 - fraction);
            const y = layout.volumeTop + layout.volumeHeight * fraction;
            return <g key={`volume-grid-${fraction}`}><line x1={CHART.left} x2={plotRight} y1={y} y2={y} className="interactive-candle-chart__volume-grid" /><text x={plotRight + 10} y={y + 4} className="interactive-candle-chart__axis">{formatCompact(value)}</text></g>;
          })}
        </> : <text x={(CHART.left + plotRight) / 2} y={layout.volumeTop + layout.volumeHeight / 2} textAnchor="middle" className="interactive-candle-chart__hint">当前数据源未提供真实成交量</text>}
        <CandlestickPaint {...paint} />
        {hover && hover.bar.volume !== null && <g clipPath={`url(#${volumeClipId})`}><rect
          x={xForIndex(hover.bar.index) - candleWidth / 2} y={yForVolume(hover.bar.volume)} width={candleWidth}
          height={Math.max(1, layout.volumeTop + layout.volumeHeight - yForVolume(hover.bar.volume))}
          className={`interactive-candle-chart__volume is-hovered ${hover.bar.close >= hover.bar.open ? 'is-up' : 'is-down'}`} /></g>}
        {hasReportedVolume && activeIndicatorSet.has('volume_ma') && pointsFor(volumeMaValues, yForVolume) && <polyline points={pointsFor(volumeMaValues, yForVolume)} className="interactive-candle-chart__indicator-volume-ma" />}
        <g clipPath={`url(#${priceClipId})`}>
          {activeIndicatorSet.has('ema') && pointsFor(emaValues, yForPrice) && <polyline points={pointsFor(emaValues, yForPrice)} className="interactive-candle-chart__indicator-ema" />}
          {activeIndicatorSet.has('ma5') && pointsFor(ma5Values, yForPrice) && <polyline points={pointsFor(ma5Values, yForPrice)} className="interactive-candle-chart__indicator-ma5" />}
          {activeIndicatorSet.has('ma10') && pointsFor(ma10Values, yForPrice) && <polyline points={pointsFor(ma10Values, yForPrice)} className="interactive-candle-chart__indicator-ma10" />}
          {activeIndicatorSet.has('ma20') && pointsFor(ma20Values, yForPrice) && <polyline points={pointsFor(ma20Values, yForPrice)} className="interactive-candle-chart__indicator-ma20" />}
          {activeIndicatorSet.has('ma30') && pointsFor(ma30Values, yForPrice) && <polyline points={pointsFor(ma30Values, yForPrice)} className="interactive-candle-chart__indicator-ma30" />}
          {activeIndicatorSet.has('ma60') && pointsFor(ma60Values, yForPrice) && <polyline points={pointsFor(ma60Values, yForPrice)} className="interactive-candle-chart__indicator-ma60" />}
          {activeIndicatorSet.has('bollinger') && <>{pointsFor(bollingerValues.upper, yForPrice) && <polyline points={pointsFor(bollingerValues.upper, yForPrice)} className="interactive-candle-chart__indicator-bollinger" />}{pointsFor(bollingerValues.middle, yForPrice) && <polyline points={pointsFor(bollingerValues.middle, yForPrice)} className="interactive-candle-chart__indicator-bollinger-middle" />}{pointsFor(bollingerValues.lower, yForPrice) && <polyline points={pointsFor(bollingerValues.lower, yForPrice)} className="interactive-candle-chart__indicator-bollinger" />}</>}
          {activeIndicatorSet.has('vwap') && pointsFor(vwapValues, yForPrice) && <polyline points={pointsFor(vwapValues, yForPrice)} className="interactive-candle-chart__indicator-vwap" />}
          {annotations.map(drawAnnotation)}
          {draft && drawAnnotation(draft)}
        </g>
        {layout.subPanes.map(drawSubPane)}
        {latest && <g data-candle={latest.close >= latest.open ? 'up' : 'down'}><line x1={CHART.left} x2={plotRight} y1={yForPrice(latest.close)} y2={yForPrice(latest.close)} className="interactive-candle-chart__last-price" /><rect x={plotRight + fixedSvgLength(4)} y={yForPrice(latest.close) - fixedSvgLength(10)} width={fixedSvgLength(78)} height={fixedSvgLength(20)} className="interactive-candle-chart__last-box" /><text x={plotRight + fixedSvgLength(43)} y={yForPrice(latest.close) + fixedSvgLength(4)} textAnchor="middle" className="interactive-candle-chart__last-text">{formatPrice(latest.close, precision)}</text></g>}
        {hover && (() => {
          const closeY = yForPrice(hover.bar.close);
          const timeLabel = formatTime(hover.bar.time);
          const priceLabel = formatPrice(hover.bar.close, precision);
          const timeLabelWidth = fixedSvgLength(Math.max(76, timeLabel.length * 6.4 + 16));
          const timeLabelX = clamp(hover.x - timeLabelWidth / 2, CHART.left, plotRight - timeLabelWidth);
          const priceLabelWidth = Math.min(CHART.width - plotRight - fixedSvgLength(6), fixedSvgLength(Math.max(78, priceLabel.length * 6.4 + 16)));
          return <g className="interactive-candle-chart__crosshair" aria-hidden="true">
            <line x1={hover.x} x2={hover.x} y1={layout.priceTop} y2={dataPaneBottom} />
            <line x1={CHART.left} x2={plotRight} y1={closeY} y2={closeY} />
            <circle cx={hover.x} cy={closeY} r={fixedSvgLength(3)} />
            <rect x={plotRight + fixedSvgLength(4)} y={closeY - fixedSvgLength(10)} width={priceLabelWidth} height={fixedSvgLength(20)} className="interactive-candle-chart__crosshair-axis-box" />
            <text x={plotRight + fixedSvgLength(4) + priceLabelWidth / 2} y={closeY + fixedSvgLength(4)} textAnchor="middle" className="interactive-candle-chart__crosshair-axis-text">{priceLabel}</text>
            <rect x={timeLabelX} y={layout.axisY - fixedSvgLength(18)} width={timeLabelWidth} height={fixedSvgLength(20)} className="interactive-candle-chart__crosshair-axis-box" />
            <text x={timeLabelX + timeLabelWidth / 2} y={layout.axisY - fixedSvgLength(4)} textAnchor="middle" className="interactive-candle-chart__crosshair-axis-text">{timeLabel}</text>
          </g>;
        })()}
        {timeGrid.map((fraction) => {
          const index = clamp(Math.floor(fraction * Math.max(0, visible.length - 1)), 0, visible.length - 1);
          const bar = visible[index];
          return bar ? <text key={`time-${fraction}`} x={xForIndex(bar.index)} y={layout.axisY}
            textAnchor={fraction === 0 ? 'start' : fraction === 1 ? 'end' : 'middle'} className="interactive-candle-chart__axis">
            {formatTime(bar.time)}
          </text> : null;
        })}
        <text x={CHART.left} y={layout.height - 4} className="interactive-candle-chart__hint">双击复位视图；画线模式下，标注仅保留在当前浏览器页面。</text>
      </svg>
    </div>
    {detailBar && <div className="interactive-candle-chart__readout" aria-live="polite"><span>{formatTime(detailBar.time)}</span><span>开 <b>{formatPrice(detailBar.open, precision)}</b></span><span>高 <b>{formatPrice(detailBar.high, precision)}</b></span><span>低 <b>{formatPrice(detailBar.low, precision)}</b></span><span>收 <b>{formatPrice(detailBar.close, precision)}</b></span>{hasReportedVolume ? <span>量 <b>{detailBar.volume === null ? '—' : formatQuantity(detailBar.volume)} {detailBar.volumeUnit}</b></span> : <span>量 <b>数据源未提供</b></span>}<span>额 <b>{detailBar.turnover === null ? '—' : formatCompact(detailBar.turnover)}</b></span><span>{quoteCurrency}</span></div>}
  </div>;
}
