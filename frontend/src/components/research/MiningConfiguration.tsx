import DatasetSnapshotPicker from './DatasetSnapshotPicker';
import MiningParameters from './MiningParameters';
import { useEffect, useRef, useState } from 'react';
import { createMining, preflightMining, type MiningPreflight, type MiningRequest } from '../../services/miningApi';

export const defaultMiningConfiguration = {
  seed: 0,
  templates: [
    { kind: 'MOMENTUM', parameters: { window: [2, 3, 5, 10, 20] } },
    { kind: 'EMA_SPREAD', parameters: { fast: [3, 6], slow: [10, 20] } },
    ...['MEAN_REVERSION', 'VOLATILITY', 'PRICE_VOLUME'].map((kind) => ({ kind, parameters: { window: [5, 10, 20] } })),
  ],
  split: { warmup: 30, horizon: 1, gap: 0, train_fraction: 0.6, validation_fraction: 0.2, minimum_train: 120, minimum_validation: 40, minimum_holdout: 40, minimum_coverage: 0.9 },
  validation: { evaluation_scope: 'FORMAL_RESEARCH', minimum_abs_validation_ic: 0.02, minimum_holdout_ic: 0, minimum_net_return: 0, maximum_turnover: 100, minimum_cost_trades: 1, minimum_positive_validation_folds: 2, duplicate_abs_correlation: 0.98, minimum_duplicate_pairs: 20, maximum_exposure: 1 },
  budget: { max_attempts: 64, max_nodes: 32, max_seconds: 30, max_memory_mb: 512, concurrency: 1, worker_retry_limit: 3, data_wait_seconds: 300 },
  execution: { initial_cash: '1000000', commission_rate: '0.0003', minimum_commission: '5', sell_tax_rate: '0.0005', slippage_bps: '5' },
};
const segmentLabels: Record<string, string> = { train: '训练', validation: '选择验证', holdout: '最终留出' };

export default function MiningConfiguration({ enabled, onCreated }: { enabled: boolean; onCreated: (id: string) => void }) {
  const [step, setStep] = useState(0);
  const [input, setInput] = useState('snapshot');
  const [snapshot, setSnapshot] = useState('');
  const [provider, setProvider] = useState('eastmoney_public');
  const [instrument, setInstrument] = useState('EQUITY:CN.SSE:600519');
  const [barLimit, setBarLimit] = useState('500');
  const [series, setSeries] = useState('study-' + crypto.randomUUID());
  const [configuration, setConfiguration] = useState(JSON.stringify(defaultMiningConfiguration, null, 2));
  const [engine,setEngine] = useState('template_search_v1');
  const [preview, setPreview] = useState<MiningPreflight | null>(null);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('预检和任务使用同一份配置。研究发布需要独立评价通过。');
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  const change = (update: () => void) => { setPreview(null); update(); };
  const inspect = async () => {
    const current = new AbortController(); controller.current?.abort(); controller.current = current; setBusy(true); setPreview(null);
    try {
      const advanced = JSON.parse(configuration) as Record<string, unknown>;
      if (advanced === null || typeof advanced !== 'object' || Array.isArray(advanced)) throw new Error('挖掘配置必须是 JSON 对象。');
      const payload: MiningRequest = { ...advanced, research_series_id: series };
      if (input === 'snapshot') payload.snapshot_id = snapshot;
      else payload.source = { provider_id: provider, instrument_id: instrument, timeframe: '1d', max_bars: Number(barLimit) };
      const result = await preflightMining(payload, current.signal);
      if (!current.signal.aborted) { setPreview(result); setNotice(result.reason || result.warnings?.join('；') || '预检完成，请检查分段与排除原因。'); }
    } catch (error) { if (!current.signal.aborted) setNotice(error instanceof Error ? error.message : '预检失败'); }
    finally { if (!current.signal.aborted) setBusy(false); }
  };
  let summary: Record<string, any> = {};
  try { summary = JSON.parse(configuration) ?? {}; } catch { /* Preflight reports invalid JSON. */ }
  const create = async () => {
    if (!preview?.can_create || !preview.frozen_request) return;
    const current = new AbortController(); controller.current?.abort(); controller.current = current; setBusy(true);
    try {
      const result = await createMining(preview.frozen_request, current.signal);
      if (!current.signal.aborted) { onCreated(result.run.run_id); setNotice('任务已保存，等待研究服务处理。'); }
    } catch (error) { if (!current.signal.aborted) setNotice(error instanceof Error ? error.message : '创建任务失败'); }
    finally { if (!current.signal.aborted) setBusy(false); }
  };
  return <section className="research-panel"><h3>配置与数据预检</h3><p>单标的时序价量因子 · 沪市普通主板日频。可选择模板搜索或 AlphaMaster 已验证的特征/算子子集；后者需要配置独立计算环境。</p><p>研究计算、回测、Paper 和订单分别校验来源用途。正式评价必须通过快照、日历和分段预检。</p>
    <nav className="research-actions" aria-label="实验配置步骤">{['数据', '方法与参数', '预检与确认'].map((label, index) => <button type="button" key={label} disabled={busy} aria-pressed={step === index} onClick={() => setStep(index)}>{index + 1}. {label}</button>)}</nav>
    <fieldset className="research-form" disabled={busy}>
      {step === 1 && <>

      <label>挖掘引擎<select aria-label="挖掘引擎" value={engine} onChange={(event)=>change(()=>{
        const value=event.target.value;setEngine(value);setConfiguration(JSON.stringify(value==='template_search_v1' ? defaultMiningConfiguration : value==='alpha_master_rl_qualified_v1' ? {
          ...defaultMiningConfiguration,engine_id:'alpha_master_rl_qualified_v1',alpha:{steps:4,batch_size:8,formula_length:6},
          budget:{...defaultMiningConfiguration.budget,max_attempts:32,max_seconds:120,max_memory_mb:1024},
        } : {...defaultMiningConfiguration,engine_id:'factor_combination_v1',combination:{
          factors:[{factor_id:'',revision:1},{factor_id:'',revision:1}],
          weight_grid:[[0.5,0.5],[0.75,0.25],[0.25,0.75]],
        }},null,2));
      })}><option value="template_search_v1">F1 模板搜索</option><option value="alpha_master_rl_qualified_v1">AlphaMaster 已验证子集</option><option value="factor_combination_v1">F3 固定因子组合</option></select></label>
      {engine==='factor_combination_v1' && <p>从下方选择已发布的固定修订，并预先声明权重。组件研究必须早于本次输入区间。</p>}
      </>}
      {step === 0 && <>
      <label>输入方式<select value={input} onChange={(event) => change(() => setInput(event.target.value))}><option value="snapshot">已冻结快照</option><option value="source">从来源准备并冻结</option></select></label>
      {input === 'snapshot' ? <DatasetSnapshotPicker label="研究快照" value={snapshot} onChange={value => change(() => setSnapshot(value))} disabled={busy} /> : <><label>来源 ID<input value={provider} onChange={(event) => change(() => setProvider(event.target.value))} /></label><label>标的 ID<input value={instrument} onChange={(event) => change(() => setInstrument(event.target.value))} /></label><label>请求 K 线数量<input type="number" min="40" max="10000" value={barLimit} onChange={(event) => change(() => setBarLimit(event.target.value))} /></label></>}
      <label>研究系列<input value={series} onChange={(event) => change(() => setSeries(event.target.value))} /></label>
      </>}
    </fieldset>
    {step === 1 && <>
    <MiningParameters value={configuration} onChange={text => change(() => setConfiguration(text))} disabled={busy} />
    <details><summary>模板、种子、分段、门槛、预算与费用</summary><p>JSON 只包含注册引擎参数，不接受 Python 源码。组合必须指定因子修订及预先固定的权重。更换系列或任务 ID 不会重置留出访问历史。</p><label htmlFor="mining-config-json">挖掘配置 JSON</label><textarea id="mining-config-json" disabled={busy} value={configuration} onChange={(event) => change(() => {
      setConfiguration(event.target.value);
      try { const selected=JSON.parse(event.target.value).engine_id ?? 'template_search_v1'; if (['template_search_v1','alpha_master_rl_qualified_v1','factor_combination_v1'].includes(selected)) setEngine(selected); } catch { /* Keep the selected engine while JSON is incomplete. */ }
    })} spellCheck={false} style={{ minHeight: 300 }} /></details>
    </>}
    {step < 2 && <button type="button" disabled={busy} onClick={() => setStep(step + 1)}>下一步</button>}
    {step === 2 && <>
    <h4>确认本次冻结配置</h4><p>{input === 'snapshot' ? `市场研究快照：${snapshot}` : `${provider} · ${instrument} · 1d · ${barLimit} 根`} · {engine}</p><p>来源是否为模拟数据、样本区间与可用用途以预检证明为准。</p><dl className="research-facts"><div><dt>尝试 / 秒数 / 内存 MiB</dt><dd>{summary.budget?.max_attempts ?? '协议默认'} / {summary.budget?.max_seconds ?? '协议默认'} / {summary.budget?.max_memory_mb ?? '协议默认'}</dd></div><div><dt>训练 / 验证比例</dt><dd>{summary.split?.train_fraction ?? '协议默认'} / {summary.split?.validation_fraction ?? '协议默认'}</dd></div><div><dt>现金 / 佣金 / 最低费用 / 卖出税 / 滑点 bps</dt><dd>{summary.execution ? [summary.execution.initial_cash, summary.execution.commission_rate, summary.execution.minimum_commission, summary.execution.sell_tax_rate, summary.execution.slippage_bps].join(' / ') : '协议默认，随预检冻结'}</dd></div></dl><details><summary>提交参数与费用摘要</summary><pre>{configuration}</pre></details>
    <div className="research-actions"><button disabled={!enabled || busy || !series || (input === 'snapshot' && !snapshot)} onClick={() => void inspect()}>运行数据预检</button><button disabled={!enabled || busy || !preview?.can_create} onClick={() => void create()}>{preview?.state === 'WAITING_FOR_DATA' ? '创建等待数据任务' : '创建挖掘任务'}</button><span role="status">{notice}</span></div>
    {preview && <div aria-label="数据预检结果"><p>{preview.state} · {preview.can_create ? '可创建任务' : '未通过创建检查'} · 预计尝试 {preview.configured_attempts ?? '—'}</p>
      {preview.snapshot && <dl className="research-facts"><div><dt>冻结快照</dt><dd>{preview.snapshot.snapshot_id}</dd></div><div><dt>数据摘要</dt><dd>{preview.snapshot.snapshot_hash}</dd></div><div><dt>冻结请求</dt><dd>{preview.request_hash}</dd></div></dl>}
      {preview.preflight && <><div className="research-table"><table><thead><tr><th>分段</th><th>开始 / 截止（不含）</th><th>有效样本 / 下限</th><th>覆盖率</th></tr></thead><tbody>{['train', 'validation', 'holdout'].filter((name) => preview.preflight!.segments[name]).map((name) => { const item = preview.preflight!.segments[name]; return <tr key={name}><td>{segmentLabels[name]}</td><td>{item.start}<small>{item.end_exclusive ?? '快照末尾'}</small></td><td>{item.effective_samples} / {item.minimum_samples}</td><td>{(item.coverage * 100).toFixed(2)}%</td></tr>; })}</tbody></table></div><p className="research-error">{[...preview.preflight.reasons, ...(preview.warnings ?? [])].join('；')}</p><details><summary>排除原因与数据证明</summary><pre>{JSON.stringify({ excluded: preview.preflight.excluded, provenance: preview.snapshot?.provenance, protocol_hash: preview.preflight.protocol_hash }, null, 2)}</pre></details></>}
    </div>}
    </>}
  </section>;
}
