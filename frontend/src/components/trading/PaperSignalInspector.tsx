import { Link } from 'react-router-dom';
import { useTaskPolling } from '../../hooks/useTaskPolling';
import { getPaperSignal } from '../../services/paperStrategyApi';

const immutable = () => true;
export default function PaperSignalInspector({ signalId }: { signalId: string | null }) {
  const detail = useTaskPolling(signalId, getPaperSignal, immutable);
  if (!signalId) return null;
  return <section className="research-panel" data-testid="paper-signal-detail"><h3>信号与委托证据</h3>
    {detail.error && <p role="alert" className="research-error">{detail.error}</p>}
    {detail.value && <>
      <dl className="research-facts"><div><dt>信号</dt><dd>{detail.value.signal_id}</dd></div><div><dt>固定策略</dt><dd>{detail.value.strategy_id} · r{detail.value.strategy_revision}</dd></div><div><dt>快照</dt><dd>{detail.value.dataset_snapshot_id}</dd></div><div><dt>结果</dt><dd>{detail.value.state} · {detail.value.reason ?? '—'}</dd></div><div><dt>输入摘要</dt><dd>{detail.value.input_hash}</dd></div><div><dt>结果摘要</dt><dd>{detail.value.result_hash}</dd></div></dl>
      <div className="research-actions"><Link to={`/backtests?mode=strategy&resource=${detail.value.strategy_id}&revision=${detail.value.strategy_revision}&snapshot=${detail.value.dataset_snapshot_id}`}>用此快照做探索回测</Link>
        {detail.value.order_id && <Link to={`/paper?binding=${detail.value.binding_id}&signal=${detail.value.signal_id}&order=${detail.value.order_id}`}>定位关联订单</Link>}</div>
      <details><summary>查看冻结输入与结果</summary><pre>{JSON.stringify({ input: detail.value.input, result: detail.value.result }, null, 2)}</pre></details>
    </>}
  </section>;
}
