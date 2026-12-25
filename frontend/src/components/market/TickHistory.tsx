import { useEffect, useState } from 'react';
import { requestJson } from '../../services/http';
import './TickHistory.css';

type Row = { time_ms: number; sequence?: number; px?: string; qty?: string; side?: string;
  last?: string; bid?: string; ask?: string; bid_qty?: string; ask_qty?: string };
type Result = { rows: Row[]; state: string; time_basis: string; quantity_unit: string };
const labels: Record<string, string> = { BUY: '买', SELL: '卖', NEUTRAL: '中性', UNKNOWN: '未知' };
const clock = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
const date = new Intl.DateTimeFormat('sv-SE', { timeZone: 'Asia/Shanghai' });

export default function TickHistory({ source, instrument, initial }: {
  source: string; instrument: string; initial: 'trade' | 'quote';
}) {
  const [provider, setProvider] = useState(source);
  const [kind, setKind] = useState(initial);
  const [day, setDay] = useState('');
  const [update, refresh] = useState(0);
  const [response, setResponse] = useState<{ key: string; result?: Result; failed?: boolean }>();
  const query = new URLSearchParams({ provider_id: provider, instrument_id: instrument, kind, limit: '200' });
  if (day) query.set('day', day);
  const key = query.toString();
  const trade = kind === 'trade';
  useEffect(() => {
    if (!instrument) return;
    const controller = new AbortController();
    let timer = 0;
    const load = async () => {
      try {
        const result = await requestJson<Result>('/v1/market/ticks?' + key, { signal: controller.signal });
        if (!controller.signal.aborted) setResponse({ key, result });
      } catch {
        if (!controller.signal.aborted) setResponse({ key, failed: true });
      }
      if (!controller.signal.aborted && !day) timer = window.setTimeout(load, 8000);
    };
    void load();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [key, day, update, instrument]);
  if (!instrument) return <p className="market-side-panel__state">选择标的后可查看 Tick。</p>;
  const current = response?.key === key ? response : undefined;
  const data = current?.result;
  const rows = data?.rows ?? [];
  const missing = current?.failed ? '读取失败，请重试' : !data ? '查询中…' :
    data.state === 'UNSUPPORTED' ? '当前来源没有该标的的成交明细，请查看报价。' :
    data.state === 'HISTORY_DISABLED' ? '未启用历史存储' : '该时段暂无入库记录。';
  return <div className="tick-history">
    <div className="tick-controls">
      <select aria-label="Tick 类型" value={kind} onChange={e => setKind(e.target.value as typeof kind)}>
        <option value="quote">报价</option><option value="trade">成交</option>
      </select>
      {instrument.startsWith('EQUITY:CN.') && <select value={provider} aria-label="Tick 来源" onChange={e => setProvider(e.target.value)}>
        <option value="eastmoney_public">东财</option><option value="tencent_cn_public">腾讯</option>
      </select>}
      <input aria-label="北京时间日期" title="按北京时间查询，清空查看最近记录" type="date" value={day} onChange={e => setDay(e.target.value)} />
      <button data-tone="info" type="button" title="查询" onClick={() => refresh(v => v + 1)}>查</button>
    </div>
    <div className="tick-caption">{trade ? '公开成交明细 · 可能聚合或缺失' : '买一卖一采样 · 非成交'}
      {rows.length > 0 && ' · ' + date.format(rows[0].time_ms)}</div>
    {!rows.length ? <p className="market-side-panel__state">{missing}</p> :
      <div className="tick-scroll" tabIndex={0} role="region" aria-label={trade ? '成交 Tick 历史' : '报价 Tick 历史'}><table><thead><tr><th>时间</th>
        {trade ? <><th>价格</th><th>数量</th><th>方向</th></> : <><th className="tick-bid">买一</th><th className="tick-ask">卖一</th><th>最新</th></>}
      </tr></thead><tbody>
        {rows.map((row, i) => <tr key={i} title={date.format(row.time_ms) + ' ' + clock.format(row.time_ms)}>
          <td>{clock.format(row.time_ms)}</td>
          {trade ? <><td>{row.px}</td><td>{row.qty ?? '—'}</td><td data-side={row.side}>{labels[row.side ?? ''] ?? '—'}</td></> :
            <><td className={row.bid == null ? undefined : 'tick-bid'} title={'买量 ' + (row.bid_qty ?? '—')}>{row.bid ?? '—'}</td><td className={row.ask == null ? undefined : 'tick-ask'} title={'卖量 ' + (row.ask_qty ?? '—')}>{row.ask ?? '—'}</td><td>{row.last ?? '—'}</td></>}
        </tr>)}
      </tbody></table></div>}
    <small>{trade ? (data?.time_basis === 'TIME_WITH_INFERRED_DAY' ? '日期按采集日推算 · 原始量' : '来源日期 · 股') : '本机观测时间 · 北京时间'} · 最近 200 条</small>
  </div>;
}
