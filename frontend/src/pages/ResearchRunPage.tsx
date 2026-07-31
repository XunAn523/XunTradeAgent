import { type FormEvent, useMemo, useState } from 'react';
import { ArrowRight, Bot, Check, ChevronDown, CircleDashed, FileSearch2, Play, SendHorizontal, ShieldAlert, Sparkles } from 'lucide-react';
import { useNavigate } from 'react-router-dom';
import { demoStages } from '../demo/data';
import './pages.css';

type Message = { role: 'user' | 'agent'; text: string; type?: 'tool' | 'summary' };

const initialMessages: Message[] = [
  { role: 'user', text: '评估贵州茅台的日线趋势、关键风险位和可观察条件。' },
  { role: 'agent', text: '我会先读取固定的市场快照与因子信号，再将结构、风险和条件整理成可审阅的演示决策。', type: 'summary' },
];

export default function ResearchRunPage() {
  const [messages, setMessages] = useState<Message[]>(initialMessages);
  const [input, setInput] = useState('');
  const [runningStage, setRunningStage] = useState(-1);
  const [openTool, setOpenTool] = useState<number | null>(null);
  const navigate = useNavigate();
  const completedCount = Math.max(0, runningStage);
  const isRunning = runningStage >= 0 && runningStage < demoStages.length;
  const stageStatuses = useMemo(() => demoStages.map((_, index) => index < completedCount ? 'completed' : index === runningStage ? 'running' : 'pending'), [completedCount, runningStage]);

  const playDemo = () => {
    if (isRunning) return;
    setRunningStage(0);
    demoStages.forEach((stage, index) => {
      window.setTimeout(() => {
        setRunningStage(index + 1);
        setMessages((current) => [...current, { role: 'agent', text: `${stage.tool} 已完成：${stage.detail}`, type: 'tool' }]);
      }, 700 * (index + 1));
    });
    window.setTimeout(() => setMessages((current) => [...current, { role: 'agent', text: '演示结论：趋势保持向上，但需要以 748.00 作为观察性止损边界；以下订单卡仅用于阅读审计字段。', type: 'summary' }]), 700 * (demoStages.length + 1));
  };

  const sendMessage = (event: FormEvent) => {
    event.preventDefault();
    const trimmed = input.trim();
    if (!trimmed) return;
    setMessages((current) => [...current, { role: 'user', text: trimmed }]);
    setInput('');
  };

  return (
    <section className="research-page">
      <header className="research-runbar"><div><span className="eyebrow">AGENT RUN · THREAD 01</span><h2>贵州茅台 <span>· 1D</span></h2></div><div className="runbar-meta"><span className="status-chip status-chip--success"><Check size={13} /> 已收盘快照</span><span className="status-chip"><CircleDashed size={13} /> paper 演示</span><span className="demo-tag">演示数据</span></div></header>
      <div className="research-layout">
        <aside className="research-plan"><div className="panel-title"><span>计划</span><span>{Math.min(completedCount, 4)}/4</span></div>{demoStages.map((stage, index) => <button key={stage.tool} type="button" className={`plan-stage plan-stage--${stageStatuses[index]}`} onClick={() => setOpenTool(openTool === index ? null : index)}><span className="plan-stage__icon">{stageStatuses[index] === 'completed' ? <Check size={14} /> : stageStatuses[index] === 'running' ? <CircleDashed size={14} /> : index + 1}</span><span><strong>{stage.label}</strong><small>{stageStatuses[index] === 'completed' ? '已完成' : stageStatuses[index] === 'running' ? '正在演示' : '等待执行'}</small></span>{openTool === index ? <ChevronDown size={15} /> : <ArrowRight size={15} />}</button>)}</aside>
        <main className="conversation-pane"><div className="conversation-pane__scroll">{messages.map((message, index) => <article className={`message message--${message.role}`} key={`${message.role}-${index}`}><div className="message__avatar">{message.role === 'agent' ? <Bot size={16} /> : 'YU'}</div><div className={`message__body${message.type === 'tool' ? ' message__body--tool' : ''}`}>{message.type === 'tool' && <span className="message__tool-label"><FileSearch2 size={13} /> Skill / MCP 演示事件</span>}<p>{message.text}</p>{message.type === 'tool' && <button className="message__detail" type="button">查看输入与返回摘要 <ChevronDown size={13} /></button>}</div></article>)}{isRunning && <article className="message message--agent"><div className="message__avatar"><Bot size={16} /></div><div className="message__body message__body--loading"><span /><span /><span /> 正在播放本地演示过程</div></article>}</div><form className="research-composer" onSubmit={sendMessage}><textarea value={input} onChange={(event) => setInput(event.target.value)} placeholder="补充研究条件（仅添加本地消息）" rows={2} /><div><span>不会发送到服务端</span><button type="submit" className="send-button" aria-label="添加本地消息"><SendHorizontal size={16} /></button></div></form></main>
        <aside className="decision-pane"><div className="panel-title"><span>Decision audit</span><span className="status-dot status-dot--success" /></div><div className="audit-score"><span>决策置信度</span><strong>68<small>/100</small></strong><div><i style={{ width: '68%' }} /></div></div><div className="decision-nodes"><p className="section-label">DECISION TREE</p>{['市场结构：高低点抬升', '因子确认：EMA 与波动率一致', '风险条件：止损距离可计算', '结论：仅展示 Paper 意图'].map((node, index) => <button type="button" key={node} className="decision-node"><span>{index + 1}</span>{node}</button>)}</div><div className="audit-card"><ShieldAlert size={17} /><div><strong>风险预算</strong><p>¥2,000 · 只读演示值</p></div></div><button type="button" className="secondary-button secondary-button--wide" onClick={() => navigate('/paper')}>查看订单意图 <ArrowRight size={15} /></button><button type="button" className="primary-button primary-button--wide" onClick={playDemo} disabled={isRunning}><Play size={15} /> {isRunning ? '演示进行中' : '播放 Agent 演示'}</button></aside>
      </div>
    </section>
  );
}
