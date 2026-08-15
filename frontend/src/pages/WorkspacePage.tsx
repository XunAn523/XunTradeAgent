import { BarChart3, FlaskConical, Workflow } from 'lucide-react';
import { useEffect, useState } from 'react';
import { getWorkspaceOverview } from '../services/mvpApi';
import './pages.css';

export default function WorkspacePage() {
  const [overview, setOverview] = useState<{ factor_runs: number; factors: number; published_factors: number; strategies: number; backtests: number; updated_at: string } | null>(null); const [notice, setNotice] = useState('正在读取工作区真实投影。');
  const refresh = async () => { try { const value = await getWorkspaceOverview(); setOverview(value.overview); setNotice(`已更新：${new Date(value.overview.updated_at).toLocaleString()}`); } catch (e) { setNotice(e instanceof Error ? e.message : '无法读取工作区'); } }; useEffect(() => { void refresh(); }, []);
  return <section className="page workspace-page"><header className="route-title"><h2>总览</h2></header><div className="strategy-summary"><div><span>因子搜索</span><strong>{overview?.factor_runs ?? '—'}</strong><small>真实 Run</small></div><div><span>已发布因子</span><strong>{overview?.published_factors ?? '—'}</strong><small>可用于策略</small></div><div><span>策略</span><strong>{overview?.strategies ?? '—'}</strong><small>收盘信号</small></div><div><span>回测</span><strong>{overview?.backtests ?? '—'}</strong><small>快照重放</small></div></div><section className="workspace-grid"><article className="workspace-card"><FlaskConical size={19} /><strong>因子与验证</strong><p>公式、快照与验证版本均从因子中台读取。</p></article><article className="workspace-card"><Workflow size={19} /><strong>策略与 Agent</strong><p>策略只引用已发布 revision；Agent 只生成研究草稿。</p></article><article className="workspace-card"><BarChart3 size={19} /><strong>回测与 Paper</strong><p>回测与订单都保留独立审计边界。</p></article></section><p className="factor-mining-notice">{notice}</p></section>;
}
