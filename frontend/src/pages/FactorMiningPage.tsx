import { ArrowRight, BadgeCheck, Braces, ChartSpline, CircleAlert, Database, FlaskConical, Layers3, Play, Settings2, Sparkles } from 'lucide-react';
import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import './pages.css';

type FactorCandidate = {
  id: string;
  formula: string;
  score: string;
  validation: string;
  rankIc: string;
  turnover: string;
  family: string;
  state: '候选' | '验证通过' | '保留';
};

const factorCandidates: FactorCandidate[] = [
  { id: 'alpha_0042', formula: 'rank(ts_mean(ret_5, 20)) · zscore(atr_14)', score: '0.742', validation: '0.691', rankIc: '0.046', turnover: '18.4%', family: '趋势 / 波动', state: '保留' },
  { id: 'alpha_0137', formula: 'ts_rank(volume_ratio_20, 10) - zscore(drawdown_20)', score: '0.716', validation: '0.668', rankIc: '0.041', turnover: '22.1%', family: '量价 / 回撤', state: '验证通过' },
  { id: 'alpha_0189', formula: 'decay_linear(close / ema_20, 8) · rank(rsi_14)', score: '0.702', validation: '0.634', rankIc: '0.038', turnover: '16.8%', family: '均线 / 动量', state: '候选' },
];

const featureGroups = [
  { id: 'price', label: '价格与收益', count: 14, items: ['RET_1', 'RET_5', 'LOG_RETURN', 'GAP', 'DRAWNDOWN'] },
  { id: 'trend', label: '趋势与动量', count: 12, items: ['EMA_DIFF', 'MACD_HIST', 'RSI_14', 'TRIX', 'SLOPE_20'] },
  { id: 'volatility', label: '波动与区间', count: 10, items: ['ATR_14', 'REALIZED_VOL', 'BB_WIDTH', 'PARKINSON_VOL'] },
  { id: 'volume', label: '量价与流动性', count: 8, items: ['VOLUME_RATIO', 'OBV_SLOPE', 'MFI', 'VWAP_BIAS'] },
];

const operatorGroups = [
  ['时序变换', 'ts_mean · ts_rank · decay_linear · delta'],
  ['横截面变换', 'rank · zscore · winsorize'],
  ['组合运算', '+ · - · × · ÷ · min · max'],
  ['约束', '最大深度 6 · 无未来函数 · 有效窗口'],
];

function FactorPreview({ factor }: { factor: FactorCandidate }) {
  const values = factor.id === 'alpha_0042'
    ? [47, 44, 51, 49, 57, 63, 59, 68, 71, 66, 74, 79]
    : factor.id === 'alpha_0137'
      ? [56, 61, 52, 58, 54, 62, 65, 60, 69, 64, 67, 72]
      : [45, 51, 48, 55, 58, 52, 62, 59, 66, 61, 70, 68];
  const points = values.map((value, index) => `${8 + index * 22},${88 - value}`).join(' ');
  return <svg viewBox="0 0 260 96" className="factor-preview" role="img" aria-label={`${factor.id} 因子序列预览`}>
    <line x1="0" x2="260" y1="48" y2="48" className="factor-preview__zero" />
    <polyline points={points} fill="none" stroke="#7f9bca" strokeWidth="2.5" />
    <polyline points={`8,96 ${points} 250,96`} fill="rgba(65,97,164,.16)" stroke="none" />
  </svg>;
}

export default function FactorMiningPage() {
  const navigate = useNavigate();
  const [selectedId, setSelectedId] = useState(factorCandidates[0].id);
  const [activeGroups, setActiveGroups] = useState(() => new Set(featureGroups.map((group) => group.id)));
  const [notice, setNotice] = useState('研究配置仅保存在当前前端界面；因子训练任务尚未接入后端。');
  const selected = factorCandidates.find((candidate) => candidate.id === selectedId) ?? factorCandidates[0];

  const toggleGroup = (groupId: string) => {
    setActiveGroups((current) => {
      const next = new Set(current);
      if (next.has(groupId)) next.delete(groupId);
      else next.add(groupId);
      return next;
    });
  };

  return <section className="page page--scroll factor-mining-page">
    <header className="page-header">
      <div><span className="eyebrow">FACTOR MINING · ALPHAMASTER-INSPIRED RESEARCH FLOW</span><h2>因子挖掘</h2><p>将规范行情、特征注册表、算子空间、可解释公式与验证集评分置于同一条研究链路；训练、回测和实时信号必须复用同一公式语义。</p></div>
      <div className="header-status"><span className="status-chip status-chip--success"><BadgeCheck size={14} /> StackVM-compatible</span><span className="demo-tag">研究界面原型</span></div>
    </header>

    <nav className="factor-flow" aria-label="因子挖掘流程">
      {[
        ['01', '数据快照', '已收盘 K 线 / as-of 边界'],
        ['02', '特征与算子', 'Registry / 受约束搜索空间'],
        ['03', '公式搜索', '强化学习候选与训练曲线'],
        ['04', '验证闸门', '样本外评分 / 可送回测'],
      ].map(([index, title, detail], position) => <div className={`factor-flow__step${position === 2 ? ' is-current' : ''}`} key={index}><span>{index}</span><div><strong>{title}</strong><small>{detail}</small></div></div>)}
    </nav>

    <section className="factor-mining-toolbar" aria-label="因子挖掘配置">
      <label><span><Database size={14} /> 数据源</span><select defaultValue="eastmoney_public"><option value="eastmoney_public">东方财富 · A 股</option><option value="tencent_us_public">腾讯财经 · 美股</option><option value="sina_public">新浪财经 · 外汇 / 期货</option></select></label>
      <label><span>标的</span><input defaultValue="600519.SH" aria-label="因子挖掘标的" /></label>
      <label><span>周期</span><select defaultValue="1d"><option>1m</option><option>5m</option><option>15m</option><option>1h</option><option>4h</option><option>1d</option></select></label>
      <label><span>数据窗口</span><select defaultValue="1500"><option value="500">500 根</option><option value="1500">1,500 根</option><option value="3000">3,000 根</option></select></label>
      <div className="factor-mining-toolbar__actions"><button type="button" className="secondary-button" onClick={() => setNotice('当前已固定 as-of 边界和已收盘 K 线约束；等待后端任务编排接入。')}><Settings2 size={15} /> 校验配置</button><button type="button" className="primary-button" onClick={() => setNotice('前端已就绪，但不会伪造训练执行；请接入因子挖掘中台任务 API 后启动搜索。')}><Play size={15} /> 启动搜索</button></div>
    </section>

    <div className="factor-mining-layout">
      <aside className="factor-side-panel">
        <section className="factor-panel"><div className="panel-title"><span><Layers3 size={17} /> 特征注册表</span><small>{activeGroups.size} / {featureGroups.length} 组</small></div><p className="factor-panel__copy">复用 AlphaMaster 的注册表思想：训练、验证、回测和实时计算只能从同一份特征定义读取。</p><div className="feature-group-list">{featureGroups.map((group) => <button key={group.id} type="button" onClick={() => toggleGroup(group.id)} className={`feature-group${activeGroups.has(group.id) ? ' is-enabled' : ''}`}><span><strong>{group.label}</strong><small>{group.count} 个特征</small></span><em>{activeGroups.has(group.id) ? '已加入' : '已排除'}</em><code>{group.items.slice(0, 2).join(' · ')}</code></button>)}</div></section>
        <section className="factor-panel"><div className="panel-title"><span><Braces size={17} /> 算子空间</span><small>受约束</small></div><dl className="factor-operator-list">{operatorGroups.map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}</dl></section>
      </aside>

      <main className="factor-candidate-panel">
        <div className="factor-candidate-panel__header"><div><span className="eyebrow">FORMULA CANDIDATES</span><h3>候选因子池</h3><p>按验证集评分排序；仅可解释、通过时间边界检查的表达式允许进入回测。</p></div><span className="status-chip status-chip--warning">未运行 · 示例候选</span></div>
        <div className="factor-candidate-table"><div className="factor-candidate-table__head"><span>因子</span><span>训练分</span><span>验证分</span><span>Rank IC</span><span>换手</span><span>状态</span></div>{factorCandidates.map((candidate) => <button type="button" key={candidate.id} className={`factor-candidate-row${selected.id === candidate.id ? ' is-selected' : ''}`} onClick={() => setSelectedId(candidate.id)}><span><strong>{candidate.id}</strong><code>{candidate.formula}</code></span><span>{candidate.score}</span><span>{candidate.validation}</span><span>{candidate.rankIc}</span><span>{candidate.turnover}</span><span className={`factor-state factor-state--${candidate.state === '候选' ? 'draft' : candidate.state === '验证通过' ? 'verified' : 'kept'}`}>{candidate.state}</span></button>)}</div>
        <div className="factor-run-log"><div><span><Sparkles size={15} /> 搜索运行状态</span><strong>未连接</strong></div><pre>{`[registry] 已载入 ${[...activeGroups].length} 个特征组\n[search] 等待因子挖掘中台创建 run\n[guard] 仅允许已收盘 K 线；禁止未来函数与跨阶段公式漂移`}</pre></div>
      </main>

      <aside className="factor-detail-panel">
        <section className="factor-panel factor-panel--selected"><div className="panel-title"><span><FlaskConical size={17} /> 当前候选</span><small>{selected.state}</small></div><strong className="factor-id">{selected.id}</strong><span className="factor-family">{selected.family}</span><code className="factor-formula">{selected.formula}</code><FactorPreview factor={selected} /><div className="factor-position-rule"><span>仓位映射</span><code>position = tanh(factor)</code><small>同一 StackVM 公式将被回测与实时信号复用。</small></div></section>
        <section className="factor-panel"><div className="panel-title"><span><ChartSpline size={17} /> 验证闸门</span><small>执行前必过</small></div><ul className="factor-gates"><li><BadgeCheck size={14} /> 时间切分与 as-of 边界</li><li><BadgeCheck size={14} /> 无未来函数 / 无数据泄漏</li><li><CircleAlert size={14} /> 样本外评分与稳定性待运行</li></ul><button type="button" className="primary-button factor-to-backtest" onClick={() => navigate(`/backtests?mode=factor&factor=${selected.id}`)}>带入因子回测 <ArrowRight size={15} /></button></section>
      </aside>
    </div>

    <p className="factor-mining-notice"><CircleAlert size={14} /> {notice}</p>
  </section>;
}
