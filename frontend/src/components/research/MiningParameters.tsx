import { useEffect, useState } from 'react';
import { listResearchFactors, type FactorSummary } from '../../services/miningApi';

type Configuration = Record<string, any>;
export default function MiningParameters({ value, onChange, disabled }: { value: string; onChange: (value: string) => void; disabled: boolean }) {
  let config: Configuration;
  try {
    config = JSON.parse(value);
    if (!config || Array.isArray(config) || typeof config !== 'object') throw new Error();
    for (const key of ['budget', 'split', 'execution', 'alpha', 'combination']) {
      if (config[key] !== undefined && (!config[key] || typeof config[key] !== 'object' || Array.isArray(config[key]))) throw new Error();
    }
    if (config.templates !== undefined && (!Array.isArray(config.templates) || config.templates.some((item: unknown) => !item || typeof item !== 'object'))) throw new Error();
    if (config.combination && (!Array.isArray(config.combination.factors) || !Array.isArray(config.combination.weight_grid)
      || config.combination.factors.some((item: Configuration) => !item || typeof item.factor_id !== 'string')
      || config.combination.weight_grid.some((row: unknown) => !Array.isArray(row)))) throw new Error();
  }
  catch { return <p role="alert">配置 JSON 尚未有效，请在高级配置修正后使用表单。</p>; }
  const update = (patch: Configuration) => onChange(JSON.stringify({ ...config, ...patch }, null, 2));
  return <fieldset disabled={disabled}>
    <div className="research-form">
      <label>随机种子<input type="number" value={config.seed ?? 0} onChange={event => update({ seed: Number(event.target.value) })} /></label>
      {(['max_attempts', 'max_seconds', 'max_memory_mb', 'max_nodes'] as const).map((name, index) => <label key={name}>{['最大尝试数', '最长运行秒数', '内存上限 MiB', '节点上限'][index]}<input type="number" min="1" value={config.budget?.[name] ?? ''} onChange={event => update({ budget: { ...config.budget, [name]: event.target.value === '' ? null : Number(event.target.value) } })} /></label>)}
      {(['train_fraction', 'validation_fraction', 'warmup', 'horizon', 'gap'] as const).map((name, index) => <label key={name}>{['训练比例', '验证比例', '预热根数', '预测跨度', '分段间隔'][index]}<input type="number" step="any" value={config.split?.[name] ?? ''} onChange={event => update({ split: { ...config.split, [name]: event.target.value === '' ? null : Number(event.target.value) } })} /></label>)}
    </div>
    {config.engine_id === 'factor_combination_v1' ? <CombinationConfiguration config={config} update={update} /> : config.engine_id === 'alpha_master_rl_qualified_v1' ? <><p>AlphaMaster 已验证子集 · RET / HL_RANGE · ADD / SUB / MUL / NEG</p><div className="research-form">{['steps', 'batch_size', 'formula_length'].map((name, index) => <label key={name}>{['训练步数', '每批提案数', '公式长度'][index]}<input type="number" min="1" value={config.alpha?.[name] ?? ''} onChange={event => update({ alpha: { ...config.alpha, [name]: Number(event.target.value) } })} /></label>)}</div></> : <details><summary>搜索模板与参数范围</summary>{(config.templates ?? []).map((item: Configuration, index: number) => <p key={index}>{item.kind} · {JSON.stringify(item.parameters)}</p>)}</details>}
    <details><summary>费用配置</summary><div className="research-form">{['initial_cash', 'commission_rate', 'minimum_commission', 'sell_tax_rate', 'slippage_bps'].map((name, index) => <label key={name}>{['初始现金', '佣金率', '最低佣金', '卖出税率', '滑点 bps'][index]}<input value={config.execution?.[name] ?? ''} onChange={event => update({ execution: { ...config.execution, [name]: event.target.value } })} /></label>)}</div></details>
  </fieldset>;
}

function CombinationConfiguration({ config, update }: { config: Configuration; update: (value: Configuration) => void }) {
  const [options, setOptions] = useState<FactorSummary[]>([]);
  const [offset, setOffset] = useState(0);
  const [hasMore, setHasMore] = useState(false);
  const [error, setError] = useState('');
  useEffect(() => {
    const controller = new AbortController();
    void listResearchFactors(offset, controller.signal).then(result => {
      if (controller.signal.aborted) return;
      setOptions(current => [...current, ...result.items.filter(item => item.state === 'PUBLISHED')].filter((item, index, all) => all.findIndex(other => other.factor_id === item.factor_id && other.revision === item.revision) === index));
      setHasMore(offset + 20 < result.total); setError('');
    }).catch(reason => { if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : '无法读取因子'); });
    return () => controller.abort();
  }, [offset]);
  const factors: Array<{ factor_id: string; revision: number }> = config.combination?.factors ?? [];
  const weights: Array<Array<number | null>> = config.combination?.weight_grid ?? [];
  const change = (patch: Configuration) => update({ combination: { ...config.combination, ...patch } });
  return <section aria-label="固定因子组合配置"><h4>F3 固定修订与预声明权重</h4><p>组件研究须早于整个组合输入区间，提交时由服务端再次校验。</p>
    {error && <p role="alert">{error}</p>}
    {factors.map((factor, index) => <div className="research-actions" key={index}><label>组件 {index + 1}<select aria-label={`组合组件 ${index + 1}`} value={JSON.stringify([factor.factor_id, factor.revision])} onChange={event => { const [id, revision] = JSON.parse(event.target.value); change({ factors: factors.map((item, i) => i === index ? { factor_id: id, revision } : item) }); }}><option value={JSON.stringify([factor.factor_id, factor.revision])}>{options.find(item => item.factor_id === factor.factor_id && item.revision === factor.revision)?.canonical_name ?? '选择已发布固定修订'} · r{factor.revision}</option>{options.filter(item => item.factor_id !== factor.factor_id || item.revision !== factor.revision).map(item => <option key={`${item.factor_id}:${item.revision}`} value={JSON.stringify([item.factor_id, item.revision])}>{item.canonical_name} · r{item.revision} · {item.factor_id.slice(-8)}</option>)}</select></label><button type="button" disabled={factors.length <= 2} onClick={() => change({ factors: factors.filter((_, i) => i !== index), weight_grid: weights.map(row => row.filter((_, i) => i !== index)) })}>移除组件 {index + 1}</button></div>)}
    <div className="research-actions"><button type="button" disabled={factors.length >= 8} onClick={() => change({ factors: [...factors, { factor_id: '', revision: 1 }], weight_grid: weights.map(row => [...row, 0]) })}>增加组件</button>{hasMore && <button type="button" onClick={() => setOffset(current => current + 20)}>读取更多因子修订</button>}</div>
    {weights.map((row, index) => <div className="research-form" key={index}>{row.map((weight, column) => <label key={column}>方案 {index + 1} / 组件 {column + 1}<input aria-label={`权重 ${index + 1}-${column + 1}`} type="number" step="any" value={weight ?? ''} onChange={event => change({ weight_grid: weights.map((values, i) => i === index ? values.map((item, j) => j === column ? event.target.value === '' ? null : Number(event.target.value) : item) : values) })} /></label>)}<button type="button" disabled={weights.length <= 1} onClick={() => change({ weight_grid: weights.filter((_, i) => i !== index) })}>移除权重方案 {index + 1}</button></div>)}
    <button type="button" disabled={weights.length >= 64} onClick={() => change({ weight_grid: [...weights, factors.map(() => 1 / factors.length)] })}>增加等权方案</button>
  </section>;
}
