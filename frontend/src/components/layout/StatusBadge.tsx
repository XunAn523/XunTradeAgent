const labels: Record<string, string> = { QUEUED: '等待', PENDING: '等待', RUNNING: '运行中', SUCCEEDED: '完成',
  FAILED: '失败', CANCELLED: '已取消', VALIDATED: '已验证', PUBLISHED: '已发布', REVOKED: '已撤销',
  DRAFT: '草稿', INVALID: '校验失败', ACTIVE: '已启用', PAUSED: '已暂停', ARCHIVED: '已归档',
  BUDGET_EXHAUSTED: '预算耗尽', WAITING_FOR_DATA: '等待数据', CREATED: '已创建', COMPLETED: '完成',
  DIAGNOSING: '诊断中', DECIDING: '决策中', LOADING_SNAPSHOT: '准备数据中' };

export default function StatusBadge({ state }: { state: string }) {
  return <span className="state-label" data-state={state} title={state}>{labels[state.toUpperCase()] ?? state}</span>;
}
