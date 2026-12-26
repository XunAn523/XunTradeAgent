import { BarChart3, FlaskConical, Workflow } from 'lucide-react';
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { getWorkspaceOverview } from '../services/mvpApi';
import { flowNames, status, useAcceptance } from '../services/acceptance';
import { getWorkflowOverview, validWorkflowId, workflowReviewUrl, type FlowStatus, type WorkflowOverview } from '../services/workflowApi';
import './WorkspacePage.css';

const names: Record<string, string> = {
  QUEUED: '排队中', WAITING: '等待依赖', WAITING_DATA: '等待数据', WAITING_APPROVAL: '等待确认',
  RUNNING: '运行中', ANALYZING: '分析中', OBSERVING: '观察中', PAUSED: '已暂停', CANCELLED: '已取消',
  FAILED: '需复查', STOPPED: '已停止', COMPLETED: '已完成', NO_QUALIFIED_CANDIDATE: '无合格候选',
  BUDGET_EXHAUSTED: '额度耗尽', APPROVED: '已批准', EXECUTING: '模拟委托处理中',
  DATA_CHECK: '行情检查', RESEARCH_DESIGN: '研究设计', FACTOR_SEARCH: '单因子挖掘',
  COMBINATION: '多因子合成', ASSEMBLY_BACKTEST: '策略装配与回测', ATTRIBUTION: '回测归因',
  INDEPENDENT_VALIDATION: '独立验证', PAPER_ADMISSION: 'Paper 准入', PAPER_RUNNING: 'Paper 观察',
  RECONCILIATION: '收盘对账', DIAGNOSIS: '市场诊断', DECISION: '决策计划',
  MODEL_BUDGET_REQUIRED: '等待关联模型预算', PA_MODEL_BUDGET_REQUIRED: '等待关联 PA 预算',
  PA_CONFIRMATION_REQUIRED: '等待人工确认计划', DATA_RANGE_DELIVERY_REQUIRED: '等待行情交付',
  PA_NO_TRADE: '本轮无交易计划', ROLE_PROJECTION_PENDING: '等待因子时序投影',
  ROLE_COMPUTE_REVIEW_REQUIRED: '因子计算待复核',
  FUTURE_REVIEWED_CALENDAR_REQUIRED: '等待审核交易日历', FUTURE_RANGE_PENDING: '等待未来行情',
  PAPER_ACTUAL_TRADING_DATES_PENDING: '等待实际交易日收盘',
};
const label = (value: string) => names[value] ?? value;

function stateText(flow: FlowStatus) {
  if (!flow.enabled) return '未启用';
  if (flow.flow === 'PA' && flow.state === 'STOPPED' && flow.reason === 'PA_NO_TRADE') return '本轮观望';
  if (['NO_RUN', 'NO_RUNS', 'EMPTY', 'NOT_STARTED', 'IDLE'].includes(flow.state) && !flow.run_id) return '尚无运行';
  return label(flow.state) || (flow.run_id ? '状态未知' : '尚无运行');
}

function FlowOverview() {
  const [data, setData] = useState<WorkflowOverview | null>(null);
  const [failed, setFailed] = useState(false);
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setFailed(false);
    setData(null);
    void getWorkflowOverview(controller.signal).then(value => {
      if (!controller.signal.aborted) setData(value);
    }).catch(() => { if (!controller.signal.aborted) setFailed(true); });
    return () => controller.abort();
  }, [revision]);

  return <details className="workspace-flows">
    <summary><strong>双流程状态</strong>
      {data ? <>
        {data.flows.map(item => <span key={item.flow}>{item.flow} · {stateText(item)}</span>)}
        <span>知识库 · {data.knowledge.ready ? `已就绪（${data.knowledge.chunks} 段）` : '尚未就绪'}</span>
        {data.environment === 'PAPER' && !data.live_supported && <span>仅 Paper</span>}
      </> : <span role="status">{failed ? '状态暂不可用，展开后重试' : '正在读取…'}</span>}
    </summary>
    {data && <div className="workspace-flows__columns">{data.flows.map(item => {
      const quant = item.flow === 'A';
      const id = item.run_id;
      return <article key={item.flow} aria-label={item.flow + ' 运行状态'}>
        <header><strong>{quant ? 'A · 量化研究' : 'PA · Agent 分析'}</strong>
          <Link to={quant ? '/workflows' + (validWorkflowId(id) ? '?run=' + id : '') : '/research'}>
            {quant ? '量化工作流' : 'Agent 研究'}
          </Link>
          {validWorkflowId(id) && <Link to={workflowReviewUrl(item.flow, id)}>问答复盘 · {item.flow}</Link>}
        </header>
        <p>{stateText(item)}{item.stage && item.stage !== item.state && <> · {label(item.stage)}</>}
          {item.updated_at && <time dateTime={item.updated_at}>{new Date(item.updated_at).toLocaleString('zh-CN')}</time>}
        </p>
        {item.reason && <p className="workspace-flows__reason">{label(item.reason)}</p>}
        {item.next_step && <p>下一步　{label(item.next_step)}</p>}
      </article>;
    })}</div>}
    <footer>{data && <span title={data.knowledge.revision}>知识库版本　{data.knowledge.revision?.slice(0, 10) || '未知'}</span>}
      <button type="button" disabled={!data && !failed} onClick={() => setRevision(n => n + 1)}>刷新流程状态</button>
    </footer>
  </details>;
}

function AcceptanceSummary() {
  const { snapshot, error, busy } = useAcceptance();
  return <section className="workspace-acceptance" aria-label="隔离验收">
    <strong>隔离验收</strong><span>合成行情 · 只读</span>
    {busy ? '正在核验…' : error || flowNames.map(name => {
      const item = snapshot?.flows.find(f => f.flow === name);
      return <span key={name}><b>{name}</b>　{item ? status[item.state] : '暂无证据'}
        {item?.observed != null && ' · 已观察 ' + item.observed + ' 个收盘'}</span>;
    })}
    <Link to="/acceptance">打开验收中心 →</Link>
  </section>;
}

export default function WorkspacePage() {
  const [overview, setOverview] = useState<{ factor_runs: number; factors: number; published_factors: number; strategies: number; backtests: number; updated_at: string } | null>(null); const [notice, setNotice] = useState('正在读取工作区真实投影。');
  const refresh = async () => { try { const value = await getWorkspaceOverview(); setOverview(value.overview); setNotice(`已更新：${new Date(value.overview.updated_at).toLocaleString()}`); } catch (e) { setNotice(e instanceof Error ? e.message : '无法读取工作区'); } }; useEffect(() => { void refresh(); }, []);
  return <section className="page workspace-page"><header className="route-title"><h2>总览</h2></header><div className="strategy-summary"><div><span>因子搜索</span><strong>{overview?.factor_runs ?? '—'}</strong><small>真实 Run</small></div><div><span>已发布因子</span><strong>{overview?.published_factors ?? '—'}</strong><small>可用于策略</small></div><div><span>策略</span><strong>{overview?.strategies ?? '—'}</strong><small>收盘信号</small></div><div><span>回测</span><strong>{overview?.backtests ?? '—'}</strong><small>快照重放</small></div></div>
    <FlowOverview />
    <AcceptanceSummary />
    <section className="workspace-grid"><article className="workspace-card"><FlaskConical size={19} /><strong>因子与验证</strong><p>公式、快照与验证版本均从因子中台读取。</p></article><article className="workspace-card"><Workflow size={19} /><strong>策略与 Agent</strong><p>策略只引用已发布 revision；Agent 只生成研究草稿。</p></article><article className="workspace-card"><BarChart3 size={19} /><strong>回测与 Paper</strong><p>回测与订单都保留独立审计边界。</p></article></section><p className="factor-mining-notice">{notice}</p></section>;
}
