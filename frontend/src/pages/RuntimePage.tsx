import { useEffect, useRef, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { useTaskPolling } from '../hooks/useTaskPolling';
import { createConsumerReplay, getConsumerReplay, getDeliveries, getRuntime, replayEnded, type Delivery } from '../services/runtimeApi';

const queueNames: Record<string, string> = { outbox: '事件发布', consumption: '行情处理', replays: '人工恢复', strategies: '策略与撮合观测' };
const labels: Record<string, string> = { pending: '待发布', retrying: '重试中', dead: '死信', leased: '处理中', expired_leases: '过期租约',
  oldest_pending_seconds: '最老待发布（秒）', last_published_at: '最近发布', received: '已收取', waiting: '等待行情',
  unresolved_quarantine: '未恢复隔离', oldest_wait_seconds: '最久等待（秒）', last_processed_at: '最近处理',
  queued: '等待恢复', running: '恢复中', failed: '恢复失败', quarantined: '再次隔离', processing_latency_p95_seconds: '行情处理延迟 p95（秒，最近1000次）',
  decisions_24h: '24小时决策', succeeded_24h: '24小时求值成功', unavailable_24h: '24小时不可计算', blocked_24h: '24小时阻止执行', failed_24h: '24小时失败',
  routed_orders_24h: '24小时新委托', last_decision_at: '最近策略决策', measured_fills: '有处理观测的成交（最多1000）', fill_latency_p95_seconds: '闭合至撮合处理 p95（秒）' };
const workerNames: Record<string, string> = { 'outbox-publisher': '事件发布', 'paper-matching': 'Paper 撮合',
  'consumer-replay': '隔离恢复', 'factor-mining': '因子挖掘', 'versioned-backtest': '版本回测' };
const runtimeSections = { health: '运行状态', queues: '业务队列', kafka: 'Kafka 消费', recovery: '隔离恢复' };
type RuntimeSection = keyof typeof runtimeSections;

const neverEnds = () => false;

export default function RuntimePage() {
  const [params, setParams] = useSearchParams();
  const [section, setSection] = useState<RuntimeSection>(() => params.has('replay') ? 'recovery' : 'health');
  const [offset, setOffset] = useState(0);
  const [selected, setSelected] = useState<Delivery | null>(null);
  const [reason, setReason] = useState('');
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('选择隔离记录并说明已完成的修复，再提交恢复请求。');
  const command = useRef<AbortController | null>(null);
  const runtime = useTaskPolling('runtime', getRuntime, neverEnds);
  const deliveries = useTaskPolling(runtime.value?.mode && runtime.value.mode !== 'LOCAL_DEMO' ? String(offset) : null, getDeliveries, neverEnds);
  const replay = useTaskPolling(params.get('replay'), getConsumerReplay, replayEnded);
  const flink = runtime.value?.dependencies.find((item) => item.dependency === 'flink')?.job;
  useEffect(() => () => command.current?.abort(), []);

  const recover = async () => {
    if (!selected || busy || !reason.trim()) return;
    command.current?.abort();
    const controller = new AbortController(); command.current = controller; setBusy(true);
    try {
      const result = await createConsumerReplay(selected.delivery_id, reason.trim(), controller.signal);
      if (!controller.signal.aborted) {
        setParams({ replay: result.replay.replay_id });
        setSelected({ ...selected, replay_id: result.replay.replay_id, replay_state: result.replay.state });
        deliveries.refresh(); runtime.refresh();
        setNotice('恢复请求已保存，等待恢复服务处理。');
      }
    } catch (error) {
      if (!controller.signal.aborted) setNotice(error instanceof Error ? error.message : '提交恢复失败');
    } finally { if (!controller.signal.aborted) setBusy(false); }
  };

  return <section className="page page--scroll research-workspace runtime-page">
    <header><h2>运行与恢复</h2><button onClick={() => { runtime.refresh(); deliveries.refresh(); }}>刷新状态</button></header>
    {runtime.error && <p role="alert" className="research-error">{runtime.error}</p>}
    <div className="runtime-overview">
      <div className="runtime-switch" role="group" aria-label="运行视图">
        {(Object.keys(runtimeSections) as RuntimeSection[]).map((key) => (
          <button key={key} type="button" aria-pressed={section === key} onClick={() => setSection(key)}>
            {runtimeSections[key]}
          </button>
        ))}
      </div>
      <p data-testid="runtime-status" data-ready={runtime.value?.status === 'ready'}>{runtime.value ? `${runtime.value.status === 'ready' ? '已就绪' : '尚未就绪'} · ${runtime.value.mode}` : '正在读取状态…'}</p>
      <p>未恢复隔离 <strong>{runtime.value?.queues.consumption?.unresolved_quarantine ?? '—'}</strong></p>
      <p>更新时间 <time title={runtime.value?.checked_at}>{runtime.value ? new Date(runtime.value.checked_at).toLocaleString('zh-CN', { hour12: false }) : '—'}</time></p>
    </div>
    {section === 'health' && <div className="runtime-board runtime-health">
      <section className="research-panel"><h3>基础组件</h3>
      <div className="research-table"><table><thead><tr><th>依赖</th><th>状态</th><th>响应（毫秒）</th><th>原因</th></tr></thead><tbody>
        {runtime.value?.dependencies.map((item) => <tr key={item.dependency}><td>{item.dependency}</td><td data-healthy={item.required ? ['UP', 'READY'].includes(item.state) : undefined}>{item.required ? item.state : '当前模式不需要'}</td><td>{item.latency_ms ?? '—'}</td><td>{item.error_class ?? '—'}</td></tr>)}
      </tbody></table></div>
      {flink && <p data-testid="runtime-flink-checkpoint">行情处理运行中 · 已完成 {flink.checkpoints_completed} 次检查点 · 最近完成 {flink.last_checkpoint_at} · 距今 {flink.checkpoint_age_seconds.toFixed(1)} 秒</p>}
      </section>
      <section className="research-panel"><h3>后台服务</h3>
      <div className="research-table"><table><thead><tr><th>服务</th><th>状态</th><th>最近心跳距今（秒）</th><th>原因</th></tr></thead><tbody>
        {runtime.value?.workers.map((item) => <tr key={item.component}><td>{workerNames[item.component] ?? item.component}</td><td data-healthy={item.required ? ['UP', 'READY'].includes(item.state) : undefined}>{item.required ? item.state : `${item.state}（可选）`}</td><td>{item.age_seconds == null ? '—' : item.age_seconds.toFixed(1)}</td><td>{item.error_class ?? '—'}</td></tr>)}
      </tbody></table></div>
      </section>
    </div>}
    {section === 'queues' && <div className="runtime-board runtime-queues">
    {Object.entries(runtime.value?.queues ?? {}).map(([name, queue]) => <section className="research-panel" key={name}><h3>{queueNames[name]}</h3>
      {queue === null ? <p>状态未知，等待数据库恢复后读取。</p> : <dl className="research-facts">{Object.entries(queue).map(([key, value]) => <div key={key}><dt>{labels[key] ?? key}</dt><dd>{value ?? '—'}</dd></div>)}</dl>}
    </section>)}
    </div>}
    {section === 'kafka' && <section className="runtime-board runtime-kafka" aria-label="Kafka 消费进度">
      {runtime.value?.streams == null ? <p>尚无流观测；依赖不可用时不能当作零滞后。</p> : runtime.value.streams.length === 0 ? <p>当前模式不需要行情消费进度。</p> : runtime.value.streams.map((stream) => <section className="research-panel" key={stream.component}><h4>{stream.component} · {stream.topic}</h4><p>{stream.state} · 待处理记录：{stream.lag_records ?? '未知'}</p>
        <div className="research-table"><table><thead><tr><th>分区</th><th>状态</th><th>保留起点</th><th>末尾</th><th>已提交位置</th><th>滞后</th></tr></thead><tbody>{stream.partitions.map((partition) => <tr key={partition.partition}><td>{partition.partition}</td><td>{partition.state}</td><td>{partition.beginning_offset}</td><td>{partition.end_offset}</td><td>{partition.committed_offset ?? '未知'}</td><td>{partition.lag_records ?? '未知'}</td></tr>)}</tbody></table></div>
      </section>)}
    </section>}
    {section === 'recovery' && <section className="runtime-recovery">
      <div className="research-panel runtime-deliveries"><h3>行情隔离记录</h3>
      {runtime.value?.mode === 'LOCAL_DEMO' ? <p>本地演示模式未启用持久化恢复。</p> : <>
        {deliveries.error && <p role="alert" className="research-error">{deliveries.error}</p>}
        <div className="research-table"><table><thead><tr><th>隔离时间</th><th>原因</th><th>分区 / 位置</th><th>最近恢复</th><th>操作</th></tr></thead><tbody>
          {deliveries.value?.deliveries.map((item) => <tr key={item.delivery_id}><td>{item.first_seen_at}</td><td>{item.reason}<small>{item.failure_reason}</small></td><td>{item.kafka_partition} / {item.kafka_offset}</td><td>{item.replay_state ?? '未提交'}</td><td><button disabled={busy} onClick={() => { setSelected(item); setReason(''); setParams(item.replay_id ? { replay: item.replay_id } : {}); }}>查看记录</button></td></tr>)}
        </tbody></table></div>
        {deliveries.value?.deliveries.length === 0 && <p>本页没有隔离记录。</p>}
        <div className="research-actions"><button disabled={offset === 0 || busy} onClick={() => setOffset(Math.max(0, offset - 20))}>上一页</button><span>第 {offset / 20 + 1} 页</span><button disabled={deliveries.value?.deliveries.length !== 20 || busy} onClick={() => setOffset(offset + 20)}>下一页</button></div>
      </>}
      </div>
      <aside className="research-panel runtime-action">
        {selected ? <section><h4>恢复选定记录</h4><p>{selected.delivery_id} · {selected.reason}</p>
          <pre>{JSON.stringify(selected.reference, null, 2)}</pre>
          <label className="research-form">修复说明<textarea maxLength={500} value={reason} disabled={busy} onChange={(event) => setReason(event.target.value)} /></label>
          <p>已截断、无法校验或存在身份冲突的记录会被拒绝；请保留原始隔离证据。恢复任务只处理原记录，不回退消费位置。</p>
          <button disabled={busy || !reason.trim() || selected.raw_truncated || ['QUEUED', 'RUNNING', 'SUCCEEDED'].includes(selected.replay_state ?? '')} onClick={() => void recover()}>提交恢复请求</button>
        </section> : <h3>恢复说明</h3>}
      {replay.value && <p data-testid="consumer-replay-status">恢复状态：{replay.value.state} · 尝试 {replay.value.attempt_count}/{replay.value.max_attempts} · {replay.value.error_class ?? '—'}</p>}
      {replay.error && <p role="alert" className="research-error">{replay.error}</p>}
      <p role="status">{notice}</p>
      </aside>
    </section>}
  </section>;
}
