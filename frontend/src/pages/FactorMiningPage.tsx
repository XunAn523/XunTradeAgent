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
  const capabilities = useTaskPolling('mining-capabilities', (_, signal) => miningCapabilities(signal), () => true);
  const history = useTaskPolling(String(historyOffset), (_, signal) => listMining(historyOffset, signal), (value) => value.items.every(isMiningTerminal));
  const library = useTaskPolling(String(libraryOffset), (_, signal) => listResearchFactors(libraryOffset, signal), () => true);
  const chooseRun = (id: string) => setParams((current) => { const next = new URLSearchParams(current); next.set('run', id); next.delete('factor'); next.delete('revision'); return next; });
  const chooseFactor = (id: string, version: number) => setParams((current) => { const next = new URLSearchParams(current); next.set('factor', id); next.set('revision', String(version)); return next; });
  return <section className="page page--scroll research-workspace lab-page">
    <header><h2>因子挖掘工作台</h2><span>F1 · 单标的时序研究</span></header>
    <div className="lab-columns">
      <section className="lab-pane" aria-label="因子配置与引擎">
        {capabilities.error && <p className="research-error" role="alert">{capabilities.error}</p>}
        <MiningConfiguration enabled={Boolean(capabilities.value?.durable_queue_enabled)} onCreated={(id) => { chooseRun(id); history.refresh(); }} />
        {capabilities.value && (
          <section className="research-panel">
            <h3>引擎与任务状态</h3>
            <p>{capabilities.value.durable_queue_enabled ? '持久化研究任务已启用。' : '研究任务尚未启用，请检查持久化与服务配置。'} {capabilities.value.formal_mining_enabled ? '支持注册引擎研究、独立验证与指定修订发布。' : '启用持久化研究任务后可使用独立验证与发布。'}</p>
            <dl className="lab-engines">
              {capabilities.value.engines.map((engine) => (
                <div key={engine.engine_id}>
                  <dt>{engine.engine_id}</dt>
                  <dd>{engine.protocol_status}{engine.runtime_status && ` / ${engine.runtime_status}`}</dd>
                </div>
              ))}
            </dl>
            <details><summary>特征、算子与实现摘要</summary><pre>{JSON.stringify(capabilities.value.registry, null, 2)}</pre></details>
          </section>
        )}
      </section>
      <section className="lab-pane" aria-label="挖掘任务与因子库">
        <section className="research-panel"><header><h3>持久化任务历史</h3><button onClick={history.refresh}>刷新任务历史</button></header>
          {history.error && <p className="research-error" role="alert">{history.error}</p>}
          <div className="research-history">{history.value?.items.map((run) => <button key={run.run_id} aria-pressed={runId === run.run_id} onClick={() => chooseRun(run.run_id)}>{run.state} · {run.research_series_id} · {run.run_id.slice(-8)}</button>)}</div>
          <div className="research-actions"><button disabled={!historyOffset} onClick={() => setHistoryOffset(historyOffset - 20)}>上一页任务</button><span>{history.value?.total ?? 0} 项任务</span><button disabled={!history.value || historyOffset + 20 >= history.value.total} onClick={() => setHistoryOffset(historyOffset + 20)}>下一页任务</button></div>
        </section>
        {runId && <MiningTask key={runId} runId={runId} onFactor={chooseFactor} onTerminal={() => { history.refresh(); library.refresh(); }} />}
        <section className="research-panel lab-library"><header><h3>F1 研究因子库</h3><button onClick={library.refresh}>刷新因子库</button></header><p>只显示新协议登记的具体修订；独立评价失败仍保留证据。发布须在修订详情由服务端重新检查。</p>
          {library.error && <p className="research-error" role="alert">{library.error}</p>}
          <div className="research-table"><table><thead><tr><th>公式 / 修订</th><th>生命周期</th><th>独立验证来源</th><th>详情</th></tr></thead><tbody>{library.value?.items.map((factor) => <tr key={`${factor.factor_id}:${factor.revision}`}><td>{factor.canonical_name} · r{factor.revision}<small>{factor.factor_id}</small></td><td>{factor.state}</td><td>{factor.validation_origin} / {factor.validation_state}<small>{factor.report_scope}</small></td><td><button onClick={() => chooseFactor(factor.factor_id, factor.revision)}>查看修订 {factor.revision}</button></td></tr>)}</tbody></table></div>
          <div className="research-actions"><button disabled={!libraryOffset} onClick={() => setLibraryOffset(libraryOffset - 20)}>上一页因子</button><span>{library.value?.total ?? 0} 个修订</span><button disabled={!library.value || libraryOffset + 20 >= library.value.total} onClick={() => setLibraryOffset(libraryOffset + 20)}>下一页因子</button></div>
        </section>
        {factorId && Number.isInteger(revision) && revision > 0 && <FactorRevision key={`${factorId}:${revision}`} factorId={factorId} revision={revision} onChanged={library.refresh} />}
        <LegacyResearch />
      </section>
    </div>
  </section>;
}
