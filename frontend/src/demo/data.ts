export type DemoStageStatus = 'completed' | 'running' | 'pending';

export const demoWorkspaces = [
  { id: 'cn-value', name: '中国核心资产', subtitle: '价值与趋势研究', updatedAt: '刚刚', threads: 4 },
  { id: 'macro', name: '宏观与流动性', subtitle: '利率、汇率、风险偏好', updatedAt: '2 小时前', threads: 7 },
  { id: 'quant', name: '因子实验室', subtitle: 'AlphaMaster 公式回放', updatedAt: '昨天', threads: 3 },
];

export const demoThreads = [
  { id: 'maotai', title: '贵州茅台：趋势与风险评估', preview: '评估日线结构、EMA 与风险边界', time: '15:32', active: true },
  { id: 'banks', title: '银行板块：股息因子跟踪', preview: '回顾策略版本 v1.3 的近期表现', time: '昨天', active: false },
  { id: 'csi300', title: '沪深 300：波动率观察', preview: '比较 ATR 与成交量状态', time: '周二', active: false },
];

export const demoStages = [
  { label: '读取市场快照', detail: '已固定 1D 收盘数据与质量报告', tool: 'market.snapshot' },
  { label: '检查因子信号', detail: 'EMA 趋势与波动率特征完成比对', tool: 'factor.signal' },
  { label: '构造价格行为决策', detail: '整理结构、支撑位与风险条件', tool: 'price-action-decision' },
  { label: '生成订单意图', detail: '仅生成带止损的 Paper 演示意图', tool: 'trading.precheck' },
];

export const demoBars = [
  [714, 720, 708, 717], [718, 723, 714, 720], [720, 726, 716, 718], [717, 725, 713, 723],
  [723, 731, 719, 728], [728, 730, 721, 724], [724, 734, 722, 731], [731, 738, 727, 736],
  [736, 740, 730, 733], [733, 742, 731, 739], [739, 746, 735, 744], [744, 748, 738, 741],
  [741, 752, 739, 749], [749, 756, 744, 752], [752, 758, 749, 755], [755, 761, 750, 754],
  [754, 760, 746, 748], [748, 755, 742, 751], [751, 757, 745, 746], [746, 752, 740, 744],
  [744, 750, 738, 747], [747, 754, 741, 752], [752, 759, 748, 756], [756, 765, 751, 763],
  [763, 769, 758, 761], [761, 767, 756, 765], [765, 773, 762, 770], [770, 778, 766, 775],
  [775, 781, 769, 772], [772, 779, 767, 776], [776, 784, 773, 782], [782, 786, 775, 778],
];

export const demoFillRows = [
  { time: '2026-07-30 09:30', action: '意图创建', state: 'proposed', note: '已引用快照与交易规格' },
  { time: '2026-07-30 09:30', action: '风控预检', state: 'accepted', note: '止损、风险预算、发布闸门通过' },
  { time: '2026-07-30 09:31', action: '人工审批', state: 'awaiting_approval', note: '仅演示：不会产生订单' },
  { time: '2026-07-31 09:30', action: 'Paper 成交', state: 'filled', note: 'ohlc-conservative-v1 · 仅演示数据' },
];
