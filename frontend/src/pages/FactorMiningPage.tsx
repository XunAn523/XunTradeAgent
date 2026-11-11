import { useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import MiningConfiguration from '../components/research/MiningConfiguration';
import MiningTask from '../components/research/MiningTask';
import FactorRevision from '../components/research/FactorRevision';
import LegacyResearch from '../components/research/LegacyResearch';
import { useTaskPolling } from '../hooks/useTaskPolling';
import { isMiningTerminal, listMining, listResearchFactors, miningCapabilities } from '../services/miningApi';

export default function FactorMiningPage() {
  const [params, setParams] = useSearchParams();
  const [historyOffset, setHistoryOffset] = useState(0);
  const [libraryOffset, setLibraryOffset] = useState(0);
  const runId = params.get('run');
  const factorId = params.get('factor');
  const revision = Number(params.get('revision') ?? '1');
  const view = factorId ? 'revision' : runId ? 'task' : params.get('view') ?? 'experiments';
  const show = (next: string) => setParams(current => { const result = new URLSearchParams(current); result.set('view', next); result.delete('run'); result.delete('factor'); result.delete('revision'); return result; });
  const capabilities = useTaskPolling(view === 'new' ? 'mining-capabilities' : null, (_, signal) => miningCapabilities(signal), () => true);
  const history = useTaskPolling(view === 'experiments' ? String(historyOffset) : null, (_, signal) => listMining(historyOffset, signal), (value) => value.items.every(isMiningTerminal));
  const library = useTaskPolling(view === 'library' ? String(libraryOffset) : null, (_, signal) => listResearchFactors(libraryOffset, signal), () => true);
  const chooseRun = (id: string) => setParams((current) => { const next = new URLSearchParams(current); next.set('run', id); next.delete('factor'); next.delete('revision'); return next; });
  const chooseFactor = (id: string, version: number) => setParams((current) => { const next = new URLSearchParams(current); next.set('factor', id); next.set('revision', String(version)); return next; });
  return <section className="page page--scroll research-workspace">
    <header><h2>因子挖掘工作台</h2><span>模板搜索 · AlphaMaster 子集 · 固定因子组合</span></header>
    <nav className="research-actions" aria-label="因子研究视图"><button onClick={() => show('experiments')}>实验列表</button><button className="primary-button" onClick={() => show('new')}>新建实验</button><button onClick={() => show('library')}>因子库</button></nav>
    {view === 'new' && <>
    {capabilities.error && <p className="research-error" role="alert">{capabilities.error}</p>}
    {capabilities.value && <details className="research-panel"><summary>引擎与运行能力</summary><pre>{JSON.stringify(capabilities.value, null, 2)}</pre></details>}
    <MiningConfiguration enabled={Boolean(capabilities.value?.durable_queue_enabled)} onCreated={(id) => { chooseRun(id); history.refresh(); }} />
    </>}
    {view === 'experiments' && <section className="research-panel"><header><h3>实验列表</h3><button onClick={history.refresh}>刷新任务历史</button></header>
      {history.error && <p className="research-error" role="alert">{history.error}</p>}
      <div className="research-history">{history.value?.items.map((run) => <button key={run.run_id} aria-pressed={runId === run.run_id} onClick={() => chooseRun(run.run_id)}>{run.state} · {run.research_series_id} · {run.run_id.slice(-8)}</button>)}</div>
      <div className="research-actions"><button disabled={!historyOffset} onClick={() => setHistoryOffset(historyOffset - 20)}>上一页任务</button><span>{history.value?.total ?? '—'} 项任务</span><button disabled={!history.value || historyOffset + 20 >= history.value.total} onClick={() => setHistoryOffset(historyOffset + 20)}>下一页任务</button></div>
    </section>}
    {view === 'task' && runId && <MiningTask key={runId} runId={runId} onFactor={chooseFactor} onTerminal={() => { history.refresh(); library.refresh(); }} />}
    {view === 'library' && <section className="research-panel"><header><h3>研究因子库</h3><button onClick={library.refresh}>刷新因子库</button></header><p>只显示新协议登记的具体修订；独立评价失败仍保留证据。发布须在修订详情由服务端重新检查。</p>
      {library.error && <p className="research-error" role="alert">{library.error}</p>}
      <div className="research-table"><table><thead><tr><th>公式 / 修订</th><th>生命周期</th><th>独立验证来源</th><th>详情</th></tr></thead><tbody>{library.value?.items.map((factor) => <tr key={`${factor.factor_id}:${factor.revision}`}><td>{factor.canonical_name} · r{factor.revision}<small>{factor.factor_id}</small></td><td>{factor.state}</td><td>{factor.validation_origin} / {factor.validation_state}<small>{factor.report_scope}</small></td><td><button onClick={() => chooseFactor(factor.factor_id, factor.revision)}>查看修订 {factor.revision}</button></td></tr>)}</tbody></table></div>
      <div className="research-actions"><button disabled={!libraryOffset} onClick={() => setLibraryOffset(libraryOffset - 20)}>上一页因子</button><span>{library.value?.total ?? '—'} 个修订</span><button disabled={!library.value || libraryOffset + 20 >= library.value.total} onClick={() => setLibraryOffset(libraryOffset + 20)}>下一页因子</button></div>
    </section>}
    {factorId && Number.isInteger(revision) && revision > 0 && <FactorRevision key={`${factorId}:${revision}`} factorId={factorId} revision={revision} onChanged={library.refresh} />}
    {view === 'library' && <><LegacyResearch /><p>当前支持单标的研究。F2 截面研究待具备历史成员与当时可见的 PIT 数据。</p></>}
  </section>;
}
