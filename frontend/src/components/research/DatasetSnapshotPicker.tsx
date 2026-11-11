import { useEffect, useState } from 'react';
import { requestJson } from '../../services/http';

type Snapshot = { snapshot_id: string; snapshot_hash: string; state: string; start_at: string; end_at: string; bar_count: number;
  members: Array<{ instrument_id: string; timeframe: string }>;
  provenance: { provider_id?: string; source_profile?: string; [key: string]: unknown } };
const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

/** Market dataset IDs only. Agent input snapshots belong to a separate namespace. */
export default function DatasetSnapshotPicker({ value, onChange, label = '数据快照', disabled = false }: {
  value: string; onChange: (value: string) => void; label?: string; disabled?: boolean;
}) {
  const [query, setQuery] = useState('');
  const [offset, setOffset] = useState(0);
  const [manual, setManual] = useState(false);
  const [catalogue, setCatalogue] = useState<{ items: Snapshot[]; total: number } | null>(null);
  const [selected, setSelected] = useState<Snapshot | null>(null);
  const [error, setError] = useState('');
  useEffect(() => {
    const controller = new AbortController();
    const timer = setTimeout(() => {
      void requestJson<{ kind: string; items: Snapshot[]; total: number }>(`/v1/market/snapshots?limit=20&offset=${offset}&query=${encodeURIComponent(query)}`, { signal: controller.signal }).then(result => {
        if (controller.signal.aborted) return;
        if (result.kind !== 'MARKET_DATASET') throw new Error('快照目录类型不匹配');
        setCatalogue(result); setError('');
      }).catch(reason => { if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : '无法读取快照目录'); });
    }, 200);
    return () => { clearTimeout(timer); controller.abort(); };
  }, [query, offset]);
  useEffect(() => {
    setSelected(null);
    if (!uuid.test(value)) return;
    const controller = new AbortController();
    void requestJson<Snapshot>(`/v1/market/snapshots/${encodeURIComponent(value)}`, { signal: controller.signal }).then(result => {
      if (!controller.signal.aborted && result.snapshot_id === value) { setSelected(result); setError(''); }
    }).catch(reason => { if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : '无法读取此市场研究快照'); });
    return () => controller.abort();
  }, [value]);
  return <div className="snapshot-picker">
    <label>{label}<select disabled={disabled} aria-label={`选择${label}`} value={value} onChange={event => onChange(event.target.value)}><option value="">请选择市场研究快照</option>{value && !catalogue?.items.some(item => item.snapshot_id === value) && <option value={value}>当前固定快照 · {value.slice(-8)}</option>}{catalogue?.items.map(item => <option key={item.snapshot_id} value={item.snapshot_id}>{item.members.map(member => `${member.instrument_id} ${member.timeframe}`).join(', ')} · {item.bar_count} 根 · {item.provenance.provider_id} · {item.snapshot_id.slice(-8)}</option>)}</select></label>
    <details><summary>检索或按 ID 指定快照</summary><label>检索市场研究快照<input aria-label={`检索${label}`} value={query} onChange={event => { setQuery(event.target.value); setOffset(0); }} disabled={disabled} /></label><div className="research-actions"><button type="button" disabled={!offset || disabled} onClick={() => setOffset(offset - 20)}>上一页快照</button><span>{catalogue?.total ?? '—'} 个市场研究快照</span><button type="button" disabled={!catalogue || offset + 20 >= catalogue.total || disabled} onClick={() => setOffset(offset + 20)}>下一页快照</button></div><label><input type="checkbox" checked={manual} onChange={event => setManual(event.target.checked)} /> 按 ID 指定</label>{manual && <label>{label} ID<input aria-label={`${label} ID`} value={value} onChange={event => onChange(event.target.value.trim())} disabled={disabled} /></label>}</details>
    {selected && <><p data-testid="selected-market-snapshot">市场研究快照 · {selected.provenance.provider_id} · {selected.bar_count} 根 · {selected.start_at} 至 {selected.end_at} · {selected.state}。用途资格在预检或提交时校验。</p>{/SYNTHETIC|FIXTURE/.test(JSON.stringify(selected.provenance.source_versions ?? [])) && <p className="research-replay-banner">模拟数据 · 来源声明为合成或受控夹具。</p>}<details><summary>来源、单位与快照证明</summary><p>{selected.snapshot_hash}</p><pre>{JSON.stringify(selected.provenance, null, 2)}</pre></details></>}
    {error && <p role="alert" className="research-error">{error}</p>}
  </div>;
}
