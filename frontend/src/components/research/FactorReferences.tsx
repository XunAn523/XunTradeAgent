import { useState } from 'react';
import { useTaskPolling } from '../../hooks/useTaskPolling';
import { getFactorReferences } from '../../services/miningApi';

export default function FactorReferences({ factorId, revision }: { factorId: string; revision: number }) {
  const [offset, setOffset] = useState(0);
  const state = useTaskPolling(`${factorId}:${revision}:${offset}`, (_, signal) => getFactorReferences(factorId, revision, offset, signal), () => true);
  return <section aria-label="策略引用列表"><button onClick={state.refresh}>刷新引用</button>
    {state.error && <p role="alert" className="research-error">{state.error}</p>}
    {state.value && <><p>共 {state.value.total} 项固定版本引用（包含归档策略）。</p>
      <div className="research-table"><table><thead><tr><th>策略 / 固定修订</th><th>引用别名</th><th>当前状态</th></tr></thead><tbody>{state.value.items.map((row) => <tr key={`${row.kind}:${row.strategy_id}:${row.strategy_revision}:${row.alias}`}><td>{row.name}<small>{row.strategy_id} / r{row.strategy_revision}</small></td><td>{row.alias ?? '旧因子策略'}<small>{row.kind}</small></td><td>{row.state}</td></tr>)}</tbody></table></div>
      <div className="research-actions"><button disabled={!offset} onClick={() => setOffset(offset - 20)}>上一页引用</button><button disabled={offset + 20 >= state.value.total} onClick={() => setOffset(offset + 20)}>下一页引用</button></div>
    </>}
  </section>;
}
