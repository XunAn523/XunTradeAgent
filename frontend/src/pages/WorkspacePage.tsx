import { ArrowUpRight, Clock3, FolderKanban, MessageSquareText, Plus, Sparkles } from 'lucide-react';
import { useNavigate } from 'react-router-dom';
import { demoThreads, demoWorkspaces } from '../demo/data';
import './pages.css';

export default function WorkspacePage() {
  const navigate = useNavigate();
  return (
    <section className="page page--scroll">
      <header className="page-header">
        <div><span className="eyebrow">WORKSPACE GALLERY</span><h2>持续研究，而不是一次性问答</h2><p>此视觉基线复刻 LangAlpha 的工作区层级；内容为本地演示数据。</p></div>
        <button className="primary-button" type="button" onClick={() => navigate('/research')}><Plus size={16} /> 新建研究（演示）</button>
      </header>
      <div className="workspace-hero"><div><span className="demo-tag">REFERENCE STYLE · LOCAL DATA</span><h3>将市场、任务和研究记忆放在同一个工作区</h3><p>从卡片进入线程，再进入具备过程可见性的研究回合。</p></div><Sparkles size={34} /></div>
      <div className="workspace-grid">
        {demoWorkspaces.map((workspace) => <article className="workspace-card" key={workspace.id}><div className="workspace-card__title"><span className="workspace-item__mark">{workspace.name.slice(0, 1)}</span><span><h3>{workspace.name}</h3><p>{workspace.subtitle}</p></span><button type="button" className="icon-button" aria-label={`打开 ${workspace.name}`} onClick={() => navigate('/research')}><ArrowUpRight size={17} /></button></div><div className="workspace-card__meta"><span><MessageSquareText size={14} /> {workspace.threads} 条线程</span><span><Clock3 size={14} /> {workspace.updatedAt}</span></div></article>)}
        <button className="workspace-card workspace-card--create" type="button" onClick={() => navigate('/research')}><Plus size={20} /><span>创建一个演示工作区</span><small>不保存任何数据</small></button>
      </div>
      <section className="thread-gallery"><div className="section-heading"><span><FolderKanban size={17} /> 最近线程</span><button type="button" className="text-button" onClick={() => navigate('/research')}>查看全部</button></div><div className="thread-gallery__list">{demoThreads.map((thread) => <button key={thread.id} type="button" className="thread-gallery__row" onClick={() => navigate('/research')}><span className="thread-item__dot" /><span><strong>{thread.title}</strong><small>{thread.preview}</small></span><time>{thread.time}</time><ArrowUpRight size={16} /></button>)}</div></section>
    </section>
  );
}
