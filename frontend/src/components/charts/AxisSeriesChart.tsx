import { useMemo, useState } from 'react';
import type { PointerEvent as ReactPointerEvent } from 'react';

export type AxisSeries = {
  id: string;
  label: string;
  values: Array<number | null>;
  color: string;
};

type RangePreset = 30 | 60 | 120 | 'all';

type Props = {
  series: AxisSeries[];
  xAxisLabel: string;
  yAxisLabel: string;
  ariaLabel: string;
  emptyText: string;
  compact?: boolean;
  formatY?: (value: number) => string;
};

const PRESETS: Array<{ value: RangePreset; label: string }> = [
  { value: 30, label: '30' },
  { value: 60, label: '60' },
  { value: 120, label: '120' },
  { value: 'all', label: '全部' },
];

const clamp = (value: number, minimum: number, maximum: number) => Math.min(Math.max(value, minimum), maximum);

function defaultFormat(value: number) {
  if (!Number.isFinite(value)) return '—';
  const absolute = Math.abs(value);
  if (absolute >= 1_000_000) return new Intl.NumberFormat('zh-CN', { notation: 'compact', maximumFractionDigits: 2 }).format(value);
  if (absolute >= 1000) return value.toLocaleString('zh-CN', { maximumFractionDigits: 2 });
  if (absolute >= 1) return value.toLocaleString('zh-CN', { maximumFractionDigits: 3 });
  return value.toLocaleString('zh-CN', { maximumFractionDigits: 5 });
}

function finiteValues(series: AxisSeries[], enabled: Set<string>, start: number) {
  return series.flatMap((item) => enabled.has(item.id)
    ? item.values.slice(start).filter((value): value is number => typeof value === 'number' && Number.isFinite(value))
    : []);
}

/**
 * Reusable terminal chart for research and backtest results.
 *
 * The values come from a completed run, so its X axis deliberately uses a
 * sample sequence rather than inventing calendar dates that the API did not
 * return. K-line charts keep their actual market-time axis in
 * InteractiveCandlestickChart.
 */
export default function AxisSeriesChart({
  series,
  xAxisLabel,
  yAxisLabel,
  ariaLabel,
  emptyText,
  compact = false,
  formatY = defaultFormat,
}: Props) {
  const total = Math.max(0, ...series.map((item) => item.values.length));
  const [preset, setPreset] = useState<RangePreset>(120);
  const [hidden, setHidden] = useState<Set<string>>(() => new Set());
  const [hoverIndex, setHoverIndex] = useState<number | null>(null);
  const enabled = useMemo(() => new Set(series.filter((item) => !hidden.has(item.id)).map((item) => item.id)), [hidden, series]);
  const count = preset === 'all' ? total : Math.min(total, preset);
  const start = Math.max(0, total - count);
  const values = finiteValues(series, enabled, start);

  if (total < 2 || values.length < 2 || enabled.size === 0) {
    return <div className={`axis-series-chart${compact ? ' axis-series-chart--compact' : ''}`}>
      <div className="axis-series-chart__toolbar" aria-label={`${ariaLabel} 视图区间`}>
        <span>{xAxisLabel} / {yAxisLabel}</span>
        <div className="axis-series-chart__ranges">{PRESETS.map((item) => <button key={item.label} type="button" className={preset === item.value ? 'is-active' : ''} onClick={() => setPreset(item.value)}>{item.label}</button>)}</div>
      </div>
      <div className="axis-series-chart__empty">{emptyText}</div>
    </div>;
  }

  const rawMin = Math.min(...values);
  const rawMax = Math.max(...values);
  const span = Math.max(rawMax - rawMin, Math.abs(rawMax) * 0.02, 0.000001);
  const minimum = rawMin - span * 0.1;
  const maximum = rawMax + span * 0.1;
  const ySpan = Math.max(maximum - minimum, 0.000001);
  const width = 1000;
  const height = compact ? 190 : 300;
  const padding = compact ? { left: 44, right: 72, top: 16, bottom: 38 } : { left: 52, right: 88, top: 18, bottom: 50 };
  const plotWidth = width - padding.left - padding.right;
  const plotHeight = height - padding.top - padding.bottom;
  const xFor = (index: number) => padding.left + (index - start) / Math.max(count - 1, 1) * plotWidth;
  const yFor = (value: number) => padding.top + (maximum - value) / ySpan * plotHeight;
  const visibleIndex = hoverIndex === null ? total - 1 : clamp(hoverIndex, start, total - 1);
  const showHover = hoverIndex !== null && visibleIndex >= start && visibleIndex < total;
  const onPointerMove = (event: ReactPointerEvent<SVGSVGElement>) => {
    const rect = event.currentTarget.getBoundingClientRect();
    if (!rect.width) return;
    const localX = (event.clientX - rect.left) / rect.width * width;
    const ratio = clamp((localX - padding.left) / plotWidth, 0, 1);
    setHoverIndex(start + Math.round(ratio * Math.max(count - 1, 0)));
  };
  const toggle = (id: string) => {
    setHidden((current) => {
      const enabledCount = series.length - current.size;
      if (!current.has(id) && enabledCount <= 1) return current;
      const next = new Set(current);
      if (next.has(id)) next.delete(id); else next.add(id);
      return next;
    });
  };
  const pathFor = (item: AxisSeries) => {
    let connected = false;
    return item.values.slice(start, start + count).map((value, index) => {
      if (typeof value !== 'number' || !Number.isFinite(value)) { connected = false; return ''; }
      const point = `${connected ? 'L' : 'M'}${xFor(start + index)},${yFor(value)}`;
      connected = true;
      return point;
    }).join(' ');
  };
  const yGrid = [0, .25, .5, .75, 1];
  const xGrid = [0, .25, .5, .75, 1];

  return <div className={`axis-series-chart${compact ? ' axis-series-chart--compact' : ''}`}>
    <div className="axis-series-chart__toolbar" aria-label={`${ariaLabel} 视图控制`}>
      <div className="axis-series-chart__legend">{series.map((item) => <button key={item.id} type="button" className={hidden.has(item.id) ? 'is-muted' : ''} onClick={() => toggle(item.id)} title={hidden.has(item.id) ? `显示 ${item.label}` : `隐藏 ${item.label}`}><i style={{ backgroundColor: item.color }} />{item.label}</button>)}</div>
      <div className="axis-series-chart__ranges" role="group" aria-label="显示区间">{PRESETS.map((item) => <button key={item.label} type="button" className={preset === item.value ? 'is-active' : ''} onClick={() => { setPreset(item.value); setHoverIndex(null); }}>{item.label}</button>)}</div>
    </div>
    <svg className="axis-series-chart__svg" viewBox={`0 0 ${width} ${height}`} preserveAspectRatio="none" role="img" aria-label={ariaLabel} onPointerMove={onPointerMove} onPointerLeave={() => setHoverIndex(null)}>
      <rect x="0" y="0" width={width} height={height} className="axis-series-chart__background" />
      {yGrid.map((fraction) => {
        const y = padding.top + plotHeight * fraction;
        const value = maximum - ySpan * fraction;
        return <g key={`y-${fraction}`}><line x1={padding.left} x2={width - padding.right} y1={y} y2={y} className="axis-series-chart__grid" /><text x={width - padding.right + 9} y={y + 4} className="axis-series-chart__axis">{formatY(value)}</text></g>;
      })}
      {xGrid.map((fraction) => {
        const index = start + Math.round(fraction * Math.max(count - 1, 0));
        const x = xFor(index);
        return <g key={`x-${fraction}`}><line x1={x} x2={x} y1={padding.top} y2={height - padding.bottom} className="axis-series-chart__grid axis-series-chart__grid--vertical" /><text x={x} y={height - padding.bottom + 18} textAnchor="middle" className="axis-series-chart__axis">{index + 1}</text></g>;
      })}
      <line x1={padding.left} x2={width - padding.right} y1={height - padding.bottom} y2={height - padding.bottom} className="axis-series-chart__axis-line" />
      <line x1={width - padding.right} x2={width - padding.right} y1={padding.top} y2={height - padding.bottom} className="axis-series-chart__axis-line" />
      <text x={padding.left} y={padding.top - 5} className="axis-series-chart__axis-title">{yAxisLabel}</text>
      <text x={width - padding.right} y={height - 8} textAnchor="end" className="axis-series-chart__axis-title">{xAxisLabel}</text>
      {series.filter((item) => enabled.has(item.id)).map((item) => <path key={item.id} d={pathFor(item)} className="axis-series-chart__line" style={{ stroke: item.color }} />)}
      {showHover && <g className="axis-series-chart__crosshair"><line x1={xFor(visibleIndex)} x2={xFor(visibleIndex)} y1={padding.top} y2={height - padding.bottom} /><rect x={xFor(visibleIndex) - 21} y={height - padding.bottom + 4} width="42" height="16" /><text x={xFor(visibleIndex)} y={height - padding.bottom + 15} textAnchor="middle">{visibleIndex + 1}</text>{series.filter((item) => enabled.has(item.id)).map((item, index) => { const value = item.values[visibleIndex]; return typeof value === 'number' && Number.isFinite(value) ? <g key={item.id}><circle cx={xFor(visibleIndex)} cy={yFor(value)} r="3" style={{ fill: item.color }} /><text x={padding.left + 6} y={padding.top + 15 + index * 14} style={{ fill: item.color }} className="axis-series-chart__readout">{item.label} {formatY(value)}</text></g> : null; })}</g>}
    </svg>
  </div>;
}
