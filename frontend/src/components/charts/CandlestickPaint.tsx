import { memo, useContext, useLayoutEffect, useRef } from 'react';
import { ThemeContext } from '../../design-system/theme';
import type { PriceBar } from './priceBars';

type Pane = { top: number; height: number; min: number; max: number; values: number[] };
type Props = { bars: PriceBar[]; start: number; step: number; candleWidth: number; height: number;
  priceTop: number; priceHeight: number; priceMin: number; priceMax: number;
  volumeTop: number; volumeHeight: number; volumeMax: number;
  macd?: Pane; sar?: number[]; scale: number };

/** Paint every original visible observation in order; SVG retains axes and hit testing. */
function CandlestickPaint(props: Props) {
  const reference = useRef<HTMLCanvasElement>(null);
  const theme = useContext(ThemeContext);
  useLayoutEffect(() => {
    const canvas = reference.current;
    if (!canvas) return;
    const rect = canvas.getBoundingClientRect(), ratio = window.devicePixelRatio || 1;
    if (!rect.width || !rect.height) return;
    const width = Math.round(rect.width * ratio), height = Math.round(rect.height * ratio);
    if (canvas.width !== width) canvas.width = width;
    if (canvas.height !== height) canvas.height = height;
    const context = canvas.getContext('2d');
    if (!context) return;
    context.resetTransform();context.clearRect(0, 0, width, height);
    context.setTransform(width / 1000, 0, 0, height / props.height, 0, 0);
    context.lineWidth = 1000 / rect.width;
    const styles = getComputedStyle(canvas);
    const profit = styles.getPropertyValue('--chart-up').trim(), loss = styles.getPropertyValue('--chart-down').trim();
    const sar = styles.getPropertyValue('--chart-sar').trim();
    const volumeUp = styles.getPropertyValue('--chart-volume-up').trim();
    const volumeDown = styles.getPropertyValue('--chart-volume-down').trim();
    const xFor = (index: number) => 8 + (index - props.start + .5) * props.step;
    const yFor = (price: number) => props.priceTop + (props.priceMax - price) / (props.priceMax - props.priceMin) * props.priceHeight;
    const clip = (top: number, height: number, draw: () => void) => {
      context.save();context.beginPath();context.rect(8, top, 916, height);context.clip();draw();context.restore();
    };
    clip(props.priceTop, props.priceHeight, () => {
      let direction: boolean | null = null, wicks = new Path2D(), bodies = new Path2D();
      const flush = () => {
        if (direction === null) return;
        context.fillStyle = context.strokeStyle = direction ? profit : loss;
        context.stroke(wicks);context.fill(bodies);context.stroke(bodies);
        wicks = new Path2D();bodies = new Path2D();
      };
      for (const bar of props.bars) {
        const x = xFor(bar.index), top = yFor(Math.max(bar.open, bar.close));
        const up = bar.close >= bar.open;
        // Opaque adjacent candles of the same color share a path. Direction
        // boundaries retain the original overlap order; no bar is sampled out.
        if (direction !== null && up !== direction) flush();
        direction = up;wicks.moveTo(x, yFor(bar.high));wicks.lineTo(x, yFor(bar.low));
        const bodyHeight = Math.max(1.5, yFor(Math.min(bar.open, bar.close)) - top);
        bodies.rect(x - props.candleWidth / 2, top, props.candleWidth, bodyHeight);
      }
      flush();
      if (props.sar) for (const bar of props.bars) {
        const value = props.sar[bar.index];
        if (Number.isFinite(value)) { context.fillStyle = sar;context.fillRect(xFor(bar.index) - 1.5, yFor(value) - 1.5, 3, 3); }
      }
    });
    clip(props.volumeTop, props.volumeHeight, () => {
      for (const bar of props.bars) {
        if (bar.volume === null) continue;
        const barHeight = bar.volume / props.volumeMax * props.volumeHeight;
        context.fillStyle = bar.close >= bar.open ? volumeUp : volumeDown;
        context.fillRect(xFor(bar.index) - props.candleWidth / 2, props.volumeTop + props.volumeHeight - barHeight,
          props.candleWidth, Math.max(1, barHeight));
      }
    });
    if (props.macd) {
      const pane = props.macd;
      const y = (value: number) => pane.top + (pane.max - value) / (pane.max - pane.min) * pane.height;
      clip(pane.top, pane.height, () => {
        context.globalAlpha = .55;
        for (const bar of props.bars) {
          const value = pane.values[bar.index];
          if (!Number.isFinite(value)) continue;
          context.fillStyle = value >= 0 ? profit : loss;
          context.fillRect(xFor(bar.index) - props.candleWidth / 2, Math.min(y(0), y(value)), props.candleWidth, Math.max(1, Math.abs(y(0) - y(value))));
        }
      });
    }
  }, [props, theme]);
  return <foreignObject x="0" y="0" width="1000" height={props.height} pointerEvents="none">
    <canvas ref={reference} aria-hidden="true" className="interactive-candle-chart__paint" style={{ display: 'block', width: 1000, height: props.height }} />
  </foreignObject>;
}

export default memo(CandlestickPaint);
