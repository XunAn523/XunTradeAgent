import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { listAgentRuns } from '../services/agentApi';
import { listMining, listResearchFactors } from '../services/miningApi';
import { listUserStrategies } from '../services/userStrategyApi';
import { listReplays } from '../services/backtestApi';
import StatusBadge from '../components/layout/StatusBadge';

type Entry = { id: string; name: string; state: string; href: string; kind: string; at?: string };
type Stat = { label: string; count: number | null; href: string };
const labels = ['Agent 研究', '因子实验', '因子修订', '用户策略', '版本回测'];
const links = ['/research', '/factors', '/factors?view=library', '/strategies', '/backtests'];
export default function WorkspacePage() {
  const [retry, setRetry] = useState(0);
  const [entries, setEntries] = useState<Entry[]>([]);
  const [stats, setStats] = useState<Stat[]>(labels.map((label, index) => ({ label, count: null, href: links[index] })));
  const [errors, setErrors] = useState<string[]>([]);
  const [notice, setNotice] = useState('正在读取工作区…');
  const [loaded, setLoaded] = useState(false);
  useEffect(() => {
    const controller = new AbortController(); setLoaded(false);
    void Promise.allSettled([listAgentRuns(controller.signal), listMining(0, controller.signal), listResearchFactors(0, controller.signal), listUserStrategies(controller.signal), listReplays(controller.signal)]).then(results => {
      if (controller.signal.aborted) return;
      const next: Entry[] = []; const failures: string[] = []; const counts: Array<number | null> = [null,null,null,null,null];
      results.forEach((result, index) => {
        if (result.status === 'rejected') { failures.push(`${labels[index]}：${result.reason instanceof Error ? result.reason.message : '读取失败'}`); return; }
        const data = result.value as any;
        if (!data || typeof data !== 'object') { failures.push(`${labels[index]}：返回格式不正确`); return; }
        const items = index === 3 ? data.strategies : data.items;
        if (!Array.isArray(items) || (index !== 3 && !Number.isInteger(data.total))) { failures.push(`${labels[index]}：返回格式不正确`); return; }
        counts[index] = index === 3 ? items.length : data.total;
        if (index === 2) return;
        for (const item of items.slice(0, 5)) {
          if (index === 0) next.push({ id:item.run_id, name:item.instrument_id, state:item.state, href:`/research?run=${item.run_id}`, kind:labels[index], at:item.updated_at });
          if (index === 1) next.push({ id:item.run_id, name:item.research_series_id, state:item.state, href:`/factors?run=${item.run_id}`, kind:labels[index] });
          if (index === 3) next.push({ id:item.strategy_id, name:item.name, state:item.draft_validation_state === 'INVALID' ? 'INVALID' : item.state, href:`/strategies?strategy=${item.strategy_id}`, kind:labels[index], at:item.updated_at });
          if (index === 4) next.push({ id:item.run_id, name:`${item.request.mode === 'FACTOR' ? '因子' : '策略'} r${item.request.revision}`, state:item.state, href:`/backtests?run=${item.run_id}`, kind:labels[index], at:item.created_at });
        }
      });
      setEntries(next); setStats(labels.map((label,index) => ({ label, count:counts[index], href:links[index] })));
      setErrors(failures); setLoaded(true); setNotice(`界面读取于 ${new Date().toLocaleString('zh-CN', {hour12:false})}`);
    });
    return () => controller.abort();
  }, [retry]);
  const issues = entries.filter(item => ['FAILED','failed','INVALID','BUDGET_EXHAUSTED','WAITING_FOR_DATA'].includes(item.state));
  return <section className="page page--scroll workspace-page">
    <header className="route-title"><h2>工作台</h2><button type="button" className="toolbar-button" onClick={() => setRetry(value => value + 1)}>刷新工作台</button></header>
    <div className="workspace-stat-links">{stats.map(item => <Link key={item.label} to={item.href}><span>{item.label}</span><strong>{item.count ?? '—'}</strong></Link>)}</div>
    {entries[0] && <Link className="workspace-resume" to={entries[0].href}>继续{entries[0].kind} · {entries[0].name}</Link>}
    {errors.length > 0 && <section className="research-panel" aria-label="工作台读取异常">{errors.map(error => <p key={error} role="alert">{error}</p>)}</section>}
    {issues.length > 0 && <section className="research-panel"><h3>待处理</h3>{issues.map(item => <Link key={item.id} className="workspace-entry" to={item.href}><span>{item.kind} · {item.name}</span><StatusBadge state={item.state} /></Link>)}</section>}
    <div className="workspace-recent">{labels.filter(kind => entries.some(item => item.kind === kind)).map(kind => <section key={kind} className="research-panel"><h3>最近{kind}</h3>{entries.filter(item => item.kind === kind).map(item => <Link className="workspace-entry" key={item.id} to={item.href}><span>{item.name}{item.at && <small>{new Date(item.at).toLocaleString('zh-CN', {hour12:false})}</small>}</span><StatusBadge state={item.state} /></Link>)}</section>)}</div>
    {loaded && !entries.length && !errors.length && <p>还没有研究任务。<Link to="/research">开始一次研究</Link></p>}
    <p role="status">{notice}</p>
  </section>;
}
