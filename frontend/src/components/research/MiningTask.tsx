import { useEffect, useRef, useState } from 'react';
import { useTaskPolling } from '../../hooks/useTaskPolling';
import { cancelMining, getMiningBundle, getTrial, isMiningTerminal, type TrialDetail } from '../../services/miningApi';
import AxisSeriesChart from '../charts/AxisSeriesChart';
import { numberText } from './BacktestReport';

function TrialInspection({ runId, sequence }: { runId: string; sequence: number }) {
  const [series, setSeries] = useState(false);
  const data = useTaskPolling<TrialDetail>(`${runId}:${sequence}:${series}`, (_, signal) => getTrial(runId, sequence, series, signal), () => true);
  return <div className="research-panel" aria-label="候选详情"><h4>候选 #{sequence} · 搜索段详情</h4>
    {data.error && <p role="alert" className="research-error">{data.error}</p>}
    {data.value && <><p>{data.value.formula} · {data.value.status} · {data.value.reason}</p><details><summary>选择协议、冻结映射和重复证据</summary><pre>{JSON.stringify({ definition: data.value.definition, selection: data.value.selection, duplicate_comparisons: data.value.duplicate_comparisons }, null, 2)}</pre></details>
      <button disabled={series} onClick={() => setSeries(true)}>加载搜索段原始值曲线</button>
      {data.value.values && <><p>训练与选择验证前缀的因子原始值，不包含最终留出；无效位置保留为空隙，不填零。</p><div className="research-curve"><AxisSeriesChart series={[{ id: 'raw', label: '搜索段原始值', color: '#73b9ff', values: data.value.values.map((value, index) => data.value?.valid_mask?.[index] ? value : null) }]} xAxisLabel="快照 K 线序号" yAxisLabel="原始因子值" ariaLabel="搜索段因子原始值曲线" emptyText="没有足够的有效值" /></div></>}
    </>}
  </div>;
}

export default function MiningTask({ runId, onFactor, onTerminal }: { runId: string; onFactor: (id: string, revision: number) => void; onTerminal: () => void }) {
  const [showTraining, setShowTraining] = useState(false);
  const [offset, setOffset] = useState(0);
  const [after, setAfter] = useState(0);
  const [selected, setSelected] = useState<number[]>([]);
  const [compareOnly, setCompareOnly] = useState(false);
  const [detail, setDetail] = useState<number | null>(null);
  const [notice, setNotice] = useState('');
  const [busy, setBusy] = useState(false);
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  const state = useTaskPolling(`${runId}:${offset}:${after}`, (_, signal) => getMiningBundle(runId, offset, after, signal), (value) => isMiningTerminal(value.run));
  const value = state.value;
  const notified = useRef(false);
  useEffect(() => {
    if (value && isMiningTerminal(value.run) && !notified.current) { notified.current = true; onTerminal(); }
  }, [value?.run.state, onTerminal]);
  const cancel = async () => {
    const current = new AbortController(); controller.current?.abort(); controller.current = current; setBusy(true);
    try { await cancelMining(runId, current.signal); if (!current.signal.aborted) state.refresh(); }
    catch (error) { if (!current.signal.aborted) setNotice(error instanceof Error ? error.message : '取消失败'); }
    finally { if (!current.signal.aborted) setBusy(false); }
  };
  return <section className="research-panel" aria-label="挖掘任务详情"><header><h3>当前任务 · {runId}</h3><button disabled={!value || isMiningTerminal(value.run) || busy || value.run.cancel_requested} onClick={() => void cancel()}>取消挖掘任务</button></header>
    {state.error && <p role="alert" className="research-error">{state.error} <button onClick={state.refresh}>重新读取</button></p>}
    {notice && <p className="research-error">{notice}</p>}
    {value && <><p data-testid="mining-status">{value.run.state} · {value.run.stage} · attempt {value.run.attempt_count} · 已消费尝试 {value.run.trial_count}</p>
      {value.run.error?.reason && <p className="research-error">{value.run.error.reason}</p>}
      {value.run.state === 'SUCCEEDED' && <p>搜索完成，独立评价通过 {value.run.summary.validated_count ?? 0} 个。正式发布需在修订详情重新检查。{!value.run.summary.validated_count && '没有候选通过完整门槛；请检查淘汰、重复或独立评价原因。'}</p>}
      {value.run.state === 'WAITING_FOR_DATA' && <p>已保存任务，等待足够的闭合行情；不会伪装成已开始训练。</p>}
      <details><summary>运行与数据详情</summary><dl className="research-facts"><div><dt>快照</dt><dd>{value.run.snapshot_id ?? '尚未就绪'}</dd></div><div><dt>请求摘要</dt><dd>{value.run.request_hash}</dd></div></dl>
      {value.run.summary.prepared_samples && <p data-testid="mining-samples">已冻结 {value.run.summary.prepared_samples.bars} 根；有效样本：训练 {value.run.summary.prepared_samples.train} / 选择验证 {value.run.summary.prepared_samples.validation} / 最终留出 {value.run.summary.prepared_samples.holdout}</p>}
      <p data-testid="mining-resources">{value.run.resources?.maximum_rss_bytes ? `已登记阶段的进程树峰值 ${(value.run.resources.maximum_rss_bytes / 1048576).toFixed(2)} MiB，累计耗时 ${(value.run.resources.elapsed_ms / 1000).toFixed(2)} 秒（含恢复尝试）` : '尚无已完成阶段的资源测量'}</p>
      </details>
      <details><summary>完整冻结配置与运行摘要</summary><pre>{JSON.stringify({ request: value.run.request, summary: value.run.summary }, null, 2)}</pre></details>
      <h4>本次尝试与候选比较</h4><p>训练、选择验证的时序 IC 与成本后回报分别列示；这些数值不作为最终留出分数。选择候选后可对比，全部失败及重复也计入尝试。</p>
      <div className="research-actions"><button disabled={offset === 0} onClick={() => { setOffset(offset - 20); setSelected([]); setCompareOnly(false); }}>上一页候选</button><span>{Math.min(offset + 1, value.trials.total)}–{Math.min(offset + 20, value.trials.total)} / {value.trials.total}</span><button disabled={offset + 20 >= value.trials.total} onClick={() => { setOffset(offset + 20); setSelected([]); setCompareOnly(false); }}>下一页候选</button><button disabled={!selected.length} onClick={() => setCompareOnly(!compareOnly)}>{compareOnly ? '显示全部候选' : '比较已选候选'}</button><button onClick={() => { setSelected([]); setCompareOnly(false); }}>清除比较选择</button></div>
      <label><input type="checkbox" checked={showTraining} onChange={event => setShowTraining(event.target.checked)} /> 显示训练指标</label>
      <div className="research-table"><table><thead><tr><th>比较 / 公式</th><th>状态与原因</th>{showTraining && <th>训练时序 IC</th>}<th>选择验证时序 IC</th><th>选择验证成本后收益</th><th>详情 / 独立报告</th></tr></thead><tbody>{value.trials.items.filter((item) => !compareOnly || selected.includes(item.sequence)).map((item) => {
        const summary = item.summary_json; const evaluation = summary.selection_summary;
        return <tr key={item.sequence}><td><label><input type="checkbox" checked={selected.includes(item.sequence)} aria-label={`比较候选 ${item.sequence}`} onChange={(event) => setSelected(event.target.checked ? [...selected, item.sequence] : selected.filter((id) => id !== item.sequence))} /> #{item.sequence} {summary.formula ?? `${summary.kind} ${JSON.stringify(summary.parameters)}`}</label></td><td>{item.status}<small>{[summary.reason, ...(evaluation?.reasons ?? [])].filter(Boolean).join('；')}</small>{Boolean(summary.duplicate_summary?.length || summary.duplicate_of) && <small>已保存重复归属与共同样本证据</small>}</td>{showTraining && <td>{numberText(evaluation?.train?.time_series_pearson_ic)}<small>{evaluation?.train?.status} / {evaluation?.train?.paired_samples ?? '—'} 对</small></td>}<td>{numberText(evaluation?.validation?.time_series_pearson_ic)}<small>{evaluation?.validation?.status} / {evaluation?.validation?.paired_samples ?? '—'} 对</small></td><td>{numberText(evaluation?.validation_cost?.total_return, true)}</td><td><button disabled={value.run.state !== 'SUCCEEDED'} onClick={() => setDetail(item.sequence)}>候选详情 #{item.sequence}</button>{item.factor_id && item.factor_revision && <button onClick={() => onFactor(item.factor_id!, item.factor_revision!)}>独立报告 r{item.factor_revision}</button>}</td></tr>;
      })}</tbody></table></div>
      {value.trials.total === 0 && <p>本任务尚无已登记候选；历史因子不会填入本表。</p>}
      <details><summary>运行事件 · 当前 {value.events.length} 条</summary><div className="research-actions"><button disabled={after === 0} onClick={() => setAfter(0)}>最早事件</button><button disabled={value.events.length < 200} onClick={() => setAfter(value.events[value.events.length - 1].sequence)}>后续事件</button></div><pre>{value.events.map((event) => `${event.sequence} ${event.at} ${event.type} ${JSON.stringify(event.payload)}`).join('\n')}</pre></details>
    </>}
    {detail !== null && <TrialInspection key={`${runId}:${detail}`} runId={runId} sequence={detail} />}
  </section>;
}
