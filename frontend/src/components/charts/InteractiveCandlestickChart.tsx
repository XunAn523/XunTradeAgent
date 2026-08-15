import { Hand, Minus, RotateCcw, Trash2, TrendingUp, ZoomIn, ZoomOut } from 'lucide-react';
import { useCallback, useEffect, useId, useMemo, useRef, useState } from 'react';
import type { CSSProperties, PointerEvent as ReactPointerEvent } from 'react';
import type { CanonicalMarketBar, CanonicalTimeframe } from '../../services/marketApi';

const CHART = {
  width: 1000,
  height: 620,
  left: 18,
  right: 94,
  priceTop: 24,
  priceHeight: 350,
  volumeTop: 418,
  volumeHeight: 112,
  axisY: 576,
} as const;

const MIN_VISIBLE_BARS = 12;
const DEFAULT_VISIBLE_BARS = 80;

type PriceBar = {
  index: number;
  time: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number | null;
  turnover: number | null;
  volumeUnit: string;
};

type DrawTool = 'pan' | 'trendline' | 'horizontal';
type Annotation =
  | { id: number; type: 'trendline'; start: DrawPoint; end: DrawPoint }
  | { id: number; type: 'horizontal'; price: number };
type DrawPoint = { index: number; price: number };
type Viewport = { span: number; offset: number };
type HoverState = { bar: PriceBar; x: number };
type DragState =
  | { kind: 'pan'; pointerId: number; startX: number; startOffset: number; span: number }
  | { kind: 'draw'; pointerId: number; tool: Exclude<DrawTool, 'pan'>; start: DrawPoint };

type Props = {
  bars: CanonicalMarketBar[];
  name: string;
  symbol: string;
  timeframe: CanonicalTimeframe;
  quoteCurrency: string;
  compact?: boolean;
};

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

function toPriceBars(bars: CanonicalMarketBar[]): PriceBar[] {
  return bars.reduce<PriceBar[]>((result, bar, index) => {
    const open = Number(bar.open);
    const high = Number(bar.high);
    const low = Number(bar.low);
    const close = Number(bar.close);
    if (![open, high, low, close].every(Number.isFinite)) return result;
    const parsedVolume = bar.volume === null ? null : Number(bar.volume);
    const parsedTurnover = bar.turnover === null ? null : Number(bar.turnover);
    result.push({
      index: result.length,
      time: bar.open_time,
      open,
      high,
      low,
      close,
      // Some public FX sources intentionally leave volume empty because they
      // do not expose a trustworthy traded-volume series. Keep it missing
      // instead of rendering a misleading zero in a nominal LOT unit.
      volume: parsedVolume !== null && Number.isFinite(parsedVolume) && parsedVolume >= 0 ? parsedVolume : null,
      turnover: parsedTurnover !== null && Number.isFinite(parsedTurnover) ? parsedTurnover : null,
      volumeUnit: bar.volume_unit,
    });
    return result;
  }, []);
}

function defaultViewport(length: number): Viewport {
  return { span: Math.min(length, DEFAULT_VISIBLE_BARS), offset: 0 };
}

export default function InteractiveCandlestickChart({ bars, name, symbol, timeframe, quoteCurrency, compact = false }: Props) {
  const series = useMemo(() => toPriceBars(bars), [bars]);
  const dataKey = `${series.length}:${series[0]?.time ?? ''}:${series.at(-1)?.time ?? ''}:${timeframe}`;
  const [viewport, setViewport] = useState<Viewport>(() => defaultViewport(series.length));
  const [tool, setTool] = useState<DrawTool>('pan');
  const [annotations, setAnnotations] = useState<Annotation[]>([]);
  const [draft, setDraft] = useState<Annotation | null>(null);
  const [hover, setHover] = useState<HoverState | null>(null);
  const [renderScale, setRenderScale] = useState(1);
  const dragRef = useRef<DragState | null>(null);
  const nextAnnotationId = useRef(1);
  const surfaceRef = useRef<HTMLDivElement | null>(null);
  const svgRef = useRef<SVGSVGElement | null>(null);
  const chartInstanceId = useId().replaceAll(':', '');
  const priceClipId = `interactive-candle-chart-price-clip-${chartInstanceId}`;
  const volumeClipId = `interactive-candle-chart-volume-clip-${chartInstanceId}`;

  useEffect(() => {
    setViewport(defaultViewport(series.length));
    setAnnotations([]);
    setDraft(null);
    setHover(null);
    setTool('pan');
  }, [dataKey]);

  useEffect(() => {
    const svg = svgRef.current;
    if (!svg) return undefined;
    const updateScale = () => {
      const width = svg.getBoundingClientRect().width;
      if (!width) return;
      const nextScale = width / CHART.width;
      setRenderScale((current) => Math.abs(current - nextScale) < 0.001 ? current : nextScale);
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
  const visible = series.slice(start, start + span);
  const plotRight = CHART.width - CHART.right;
  const plotWidth = plotRight - CHART.left;
  const priceBottom = CHART.priceTop + CHART.priceHeight;
  const candleStep = plotWidth / Math.max(1, visible.length);
  const candleWidth = Math.max(2, Math.min(14, candleStep * 0.58));
  const highs = visible.map((bar) => bar.high);
  const lows = visible.map((bar) => bar.low);
  const rawHigh = Math.max(...highs);
  const rawLow = Math.min(...lows);
  const rawRange = Math.max(rawHigh - rawLow, Math.abs(rawHigh) * 0.004, 0.000001);
  const priceMax = rawHigh + rawRange * 0.1;
  const priceMin = rawLow - rawRange * 0.1;
  const priceRange = Math.max(priceMax - priceMin, 0.000001);
  const hasReportedVolume = series.some((bar) => bar.volume !== null);
  const volumeMax = Math.max(1, ...visible.map((bar) => bar.volume ?? 0));
  const precision = Math.min(8, Math.max(2, ...visible.map((bar) => (String(bar.close).split('.')[1]?.length ?? 0))));
  const latest = visible.at(-1) ?? series.at(-1);
  // On wide work surfaces, keep terminal text in physical pixels instead of
  // enlarging it along with the responsive SVG. Compact chart panels retain
  // their existing reduction so labels still fit their constrained axis area.
  const svgTextScale = Math.max(1, renderScale);
  const svgStyle = { '--chart-render-scale': svgTextScale } as CSSProperties;
  const fixedSvgLength = (cssPixels: number) => cssPixels / svgTextScale;

  const emaValues = useMemo(() => {
    const alpha = 2 / 7;
    let previous = 0;
    return series.map((bar, index) => {
      previous = index === 0 ? bar.close : bar.close * alpha + previous * (1 - alpha);
      return previous;
    });
  }, [series]);

  const xForIndex = (index: number) => CHART.left + (index - start + 0.5) * candleStep;
  const yForPrice = (value: number) => CHART.priceTop + (priceMax - value) / priceRange * CHART.priceHeight;
  const yForVolume = (value: number) => CHART.volumeTop + CHART.volumeHeight - value / volumeMax * CHART.volumeHeight;
  const pointFromEvent = (event: ReactPointerEvent<SVGSVGElement>) => {
    const rect = event.currentTarget.getBoundingClientRect();
    return {
      x: (event.clientX - rect.left) / rect.width * CHART.width,
      y: (event.clientY - rect.top) / rect.height * CHART.height,
    };
  };
  const pointToDrawPoint = (point: { x: number; y: number }): DrawPoint => ({
    index: clamp(Math.floor((point.x - CHART.left) / candleStep) + start, start, start + visible.length - 1),
    price: clamp(priceMax - (point.y - CHART.priceTop) / CHART.priceHeight * priceRange, priceMin, priceMax),
  });
  const volumeBottom = CHART.volumeTop + CHART.volumeHeight;
  const isInPricePane = (point: { x: number; y: number }) => point.x >= CHART.left && point.x <= plotRight && point.y >= CHART.priceTop && point.y <= priceBottom;
  const isInDataPane = (point: { x: number; y: number }) => point.x >= CHART.left && point.x <= plotRight && point.y >= CHART.priceTop && point.y <= volumeBottom;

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
      event.preventDefault();
      event.stopPropagation();
      const rect = surface.getBoundingClientRect();
      if (!rect.width) return;
      const anchorX = (event.clientX - rect.left) / rect.width * CHART.width;
      zoomAt(event.deltaY < 0 ? 0.82 : 1.22, anchorX);
    };

    surface.addEventListener('wheel', handleNativeWheel, { passive: false });
    return () => surface.removeEventListener('wheel', handleNativeWheel);
  }, [zoomAt]);

  const handlePointerDown = (event: ReactPointerEvent<SVGSVGElement>) => {
    if (event.button !== 0 || count === 0) return;
    const point = pointFromEvent(event);
    updateHover(point);
    if (tool === 'pan') {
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

  const handlePointerMove = (event: ReactPointerEvent<SVGSVGElement>) => {
    const point = pointFromEvent(event);
    updateHover(point);
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== event.pointerId) return;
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

  const handlePointerUp = (event: ReactPointerEvent<SVGSVGElement>) => {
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
  const volumeGrid = [0, .5, 1];
  const timeGrid = [0, .25, .5, .75, 1];
  const emaPoints = visible.map((bar) => `${xForIndex(bar.index)},${yForPrice(emaValues[bar.index])}`).join(' ');
  const drawAnnotation = (annotation: Annotation) => {
    if (annotation.type === 'horizontal') {
      const y = yForPrice(annotation.price);
      return <g key={annotation.id}><line x1={CHART.left} x2={plotRight} y1={y} y2={y} className="interactive-candle-chart__level" /><text x={plotRight - 5} y={y - 5} textAnchor="end" className="interactive-candle-chart__annotation-label">{formatPrice(annotation.price, precision)}</text></g>;
    }
    return <line key={annotation.id} x1={xForIndex(annotation.start.index)} y1={yForPrice(annotation.start.price)} x2={xForIndex(annotation.end.index)} y2={yForPrice(annotation.end.price)} className="interactive-candle-chart__trendline" />;
  };

  return <div className={`interactive-candle-chart${compact ? ' interactive-candle-chart--compact' : ''}`}>
    <div className="interactive-candle-chart__toolbar" aria-label="K 线图交互工具">
      <div className="interactive-candle-chart__tools">
        <button type="button" className={tool === 'pan' ? 'is-active' : ''} onClick={() => setTool('pan')} aria-pressed={tool === 'pan'} title="拖拽移动 K 线"><Hand size={14} /> 移动</button>
        <button type="button" className={tool === 'trendline' ? 'is-active' : ''} onClick={() => setTool('trendline')} aria-pressed={tool === 'trendline'} title="按住左键绘制趋势线"><TrendingUp size={14} /> 趋势线</button>
        <button type="button" className={tool === 'horizontal' ? 'is-active' : ''} onClick={() => setTool('horizontal')} aria-pressed={tool === 'horizontal'} title="单击设定水平价格线"><Minus size={14} /> 水平线</button>
        <span className="interactive-candle-chart__divider" />
        <button type="button" onClick={() => zoomAt(0.82, CHART.left + plotWidth / 2)} title="放大"><ZoomIn size={14} /></button>
        <button type="button" onClick={() => zoomAt(1.22, CHART.left + plotWidth / 2)} title="缩小"><ZoomOut size={14} /></button>
      </div>
      <div className="interactive-candle-chart__actions">
        <span>{annotations.length ? `${annotations.length} 条本地标注` : '滚轮缩放 · 左键移动'}</span>
        <button type="button" onClick={() => { setViewport(defaultViewport(count)); setAnnotations([]); setTool('pan'); }} title="复位视图与标注"><RotateCcw size={14} /> 复位</button>
        <button type="button" onClick={() => setAnnotations([])} disabled={!annotations.length} title="清除本地标注"><Trash2 size={14} /> 清除</button>
      </div>
    </div>
    <div ref={surfaceRef} className={`interactive-candle-chart__surface${tool === 'pan' ? '' : ' is-drawing'}`}>
      <svg
        viewBox={`0 0 ${CHART.width} ${CHART.height}`}
        preserveAspectRatio="xMidYMid meet"
        ref={svgRef}
        style={svgStyle}
        className="interactive-candle-chart__svg"
        role="img"
        aria-label={`${name} ${symbol} ${timeframe} K线图，${hasReportedVolume ? '含成交量、' : '当前数据源未提供真实成交量，'}缩放、平移和画线工具`}
        onPointerDown={handlePointerDown}
        onPointerMove={handlePointerMove}
        onPointerUp={handlePointerUp}
        onPointerCancel={handlePointerUp}
        onPointerLeave={() => { if (!dragRef.current) setHover(null); }}
        onDoubleClick={() => setViewport(defaultViewport(count))}
      >
        <defs><clipPath id={priceClipId}><rect x={CHART.left} y={CHART.priceTop} width={plotWidth} height={CHART.priceHeight} /></clipPath><clipPath id={volumeClipId}><rect x={CHART.left} y={CHART.volumeTop} width={plotWidth} height={CHART.volumeHeight} /></clipPath></defs>
        <rect x="0" y="0" width={CHART.width} height={CHART.height} className="interactive-candle-chart__background" />
        {priceGrid.map((fraction) => <g key={`price-grid-${fraction}`}><line x1={CHART.left} x2={plotRight} y1={CHART.priceTop + CHART.priceHeight * fraction} y2={CHART.priceTop + CHART.priceHeight * fraction} className="interactive-candle-chart__grid" /><text x={plotRight + 10} y={CHART.priceTop + CHART.priceHeight * fraction + 4} className="interactive-candle-chart__axis">{formatPrice(priceMax - priceRange * fraction, precision)}</text></g>)}
        <line x1={CHART.left} x2={plotRight} y1={CHART.volumeTop - 15} y2={CHART.volumeTop - 15} className="interactive-candle-chart__separator" />
        {hasReportedVolume ? <>
          <text x={CHART.left} y={CHART.volumeTop - 23} className="interactive-candle-chart__volume-label">{`VOL ${detailBar?.volume === null || detailBar?.volume === undefined ? '—' : formatQuantity(detailBar.volume)} ${detailBar?.volumeUnit ?? latest?.volumeUnit ?? ''}`}</text>
          {volumeGrid.map((fraction) => {
            const value = volumeMax * (1 - fraction);
            const y = CHART.volumeTop + CHART.volumeHeight * fraction;
            return <g key={`volume-grid-${fraction}`}><line x1={CHART.left} x2={plotRight} y1={y} y2={y} className="interactive-candle-chart__volume-grid" /><text x={plotRight + 10} y={y + 4} className="interactive-candle-chart__axis">{formatCompact(value)}</text></g>;
          })}
          <g clipPath={`url(#${volumeClipId})`}>{visible.map((bar) => {
            if (bar.volume === null) return null;
            const up = bar.close >= bar.open;
            const y = yForVolume(bar.volume);
            const isHovered = hover?.bar.index === bar.index;
            return <rect key={`volume-${bar.index}`} x={xForIndex(bar.index) - candleWidth / 2} y={y} width={candleWidth} height={Math.max(1, CHART.volumeTop + CHART.volumeHeight - y)} className={`${up ? 'interactive-candle-chart__volume is-up' : 'interactive-candle-chart__volume is-down'}${isHovered ? ' is-hovered' : ''}`} />;
          })}</g>
        </> : <text x={(CHART.left + plotRight) / 2} y={CHART.volumeTop + CHART.volumeHeight / 2} textAnchor="middle" className="interactive-candle-chart__hint">当前数据源未提供真实成交量</text>}
        <g clipPath={`url(#${priceClipId})`}>
          {visible.map((bar) => {
            const up = bar.close >= bar.open;
            const bodyTop = yForPrice(Math.max(bar.open, bar.close));
            const bodyBottom = yForPrice(Math.min(bar.open, bar.close));
            return <g key={bar.index} className={up ? 'interactive-candle-chart__candle is-up' : 'interactive-candle-chart__candle is-down'}><line x1={xForIndex(bar.index)} x2={xForIndex(bar.index)} y1={yForPrice(bar.high)} y2={yForPrice(bar.low)} /><rect x={xForIndex(bar.index) - candleWidth / 2} y={bodyTop} width={candleWidth} height={Math.max(1.5, bodyBottom - bodyTop)} /></g>;
          })}
          {emaPoints && <polyline points={emaPoints} className="interactive-candle-chart__ema" />}
          {annotations.map(drawAnnotation)}
          {draft && drawAnnotation(draft)}
        </g>
        {latest && <g><line x1={CHART.left} x2={plotRight} y1={yForPrice(latest.close)} y2={yForPrice(latest.close)} className="interactive-candle-chart__last-price" /><rect x={plotRight + fixedSvgLength(4)} y={yForPrice(latest.close) - fixedSvgLength(10)} width={fixedSvgLength(78)} height={fixedSvgLength(20)} className="interactive-candle-chart__last-box" /><text x={plotRight + fixedSvgLength(43)} y={yForPrice(latest.close) + fixedSvgLength(4)} textAnchor="middle" className="interactive-candle-chart__last-text">{formatPrice(latest.close, precision)}</text></g>}
        {hover && (() => {
          const closeY = yForPrice(hover.bar.close);
          const timeLabel = formatTime(hover.bar.time);
          const priceLabel = formatPrice(hover.bar.close, precision);
          const timeLabelWidth = fixedSvgLength(Math.max(76, timeLabel.length * 6.4 + 16));
          const timeLabelX = clamp(hover.x - timeLabelWidth / 2, CHART.left, plotRight - timeLabelWidth);
          const priceLabelWidth = Math.min(CHART.width - plotRight - fixedSvgLength(6), fixedSvgLength(Math.max(78, priceLabel.length * 6.4 + 16)));
          return <g className="interactive-candle-chart__crosshair" aria-hidden="true">
            <line x1={hover.x} x2={hover.x} y1={CHART.priceTop} y2={CHART.volumeTop + CHART.volumeHeight} />
            <line x1={CHART.left} x2={plotRight} y1={closeY} y2={closeY} />
            <circle cx={hover.x} cy={closeY} r={fixedSvgLength(3)} />
            <rect x={plotRight + fixedSvgLength(4)} y={closeY - fixedSvgLength(10)} width={priceLabelWidth} height={fixedSvgLength(20)} className="interactive-candle-chart__crosshair-axis-box" />
            <text x={plotRight + fixedSvgLength(4) + priceLabelWidth / 2} y={closeY + fixedSvgLength(4)} textAnchor="middle" className="interactive-candle-chart__crosshair-axis-text">{priceLabel}</text>
            <rect x={timeLabelX} y={CHART.axisY - fixedSvgLength(18)} width={timeLabelWidth} height={fixedSvgLength(20)} className="interactive-candle-chart__crosshair-axis-box" />
            <text x={timeLabelX + timeLabelWidth / 2} y={CHART.axisY - fixedSvgLength(4)} textAnchor="middle" className="interactive-candle-chart__crosshair-axis-text">{timeLabel}</text>
          </g>;
        })()}
        {timeGrid.map((fraction) => { const index = clamp(Math.floor(fraction * Math.max(0, visible.length - 1)), 0, visible.length - 1); const bar = visible[index]; return bar ? <text key={`time-${fraction}`} x={xForIndex(bar.index)} y={CHART.axisY} textAnchor="middle" className="interactive-candle-chart__axis">{formatTime(bar.time)}</text> : null; })}
        <text x={CHART.left} y={CHART.height - 18} className="interactive-candle-chart__hint">双击复位视图；画线模式下，标注仅保留在当前浏览器页面。</text>
      </svg>
    </div>
    {detailBar && <div className="interactive-candle-chart__readout" aria-live="polite"><span>{formatTime(detailBar.time)}</span><span>开 <b>{formatPrice(detailBar.open, precision)}</b></span><span>高 <b>{formatPrice(detailBar.high, precision)}</b></span><span>低 <b>{formatPrice(detailBar.low, precision)}</b></span><span>收 <b>{formatPrice(detailBar.close, precision)}</b></span>{hasReportedVolume ? <span>量 <b>{detailBar.volume === null ? '—' : formatQuantity(detailBar.volume)} {detailBar.volumeUnit}</b></span> : <span>量 <b>数据源未提供</b></span>}<span>额 <b>{detailBar.turnover === null ? '—' : formatCompact(detailBar.turnover)}</b></span><span>{quoteCurrency}</span></div>}
  </div>;
}
