import { useCallback, useEffect, useRef, useState } from 'react';
import { createUserStrategy, getUserStrategy, listUserStrategies, type UserStrategy, type UserStrategySummary } from '../services/userStrategyApi';
import { useRequestScope } from './useRequestScope';

const errorMessage = (error: unknown) => error instanceof Error ? error.message : '请求失败，请稍后重试。';

/** Selection owns its requests; saved responses never replace later edits. */
export function useUserStrategyDraft(onSelection: (strategy: UserStrategy | null) => void) {
  const requests = useRequestScope();
  const callback = useRef(onSelection); callback.current = onSelection;
  const selection = useRef<string | null>(null);
  const editVersion = useRef(0);
  const [strategies, setStrategies] = useState<UserStrategySummary[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [selected, setSelected] = useState<UserStrategy | null>(null);
  const [draft, updateDraft] = useState('');
  const [busy, setBusy] = useState<string | null>(null);
  const [notice, setNotice] = useState('新建策略后，在中间编码区编写受限 Python DSL；保存、校验、发布均由后端持久化并审计。');
  const setDraft = (text: string) => { editVersion.current += 1; updateDraft(text); };
  const refresh = useCallback(async (parent?: AbortSignal) => {
    const request = requests.begin('registry', parent);
    try {
      const result = await listUserStrategies(request.signal);
      if (request.current()) setStrategies(result.strategies);
    } finally { request.finish(); }
  }, [requests]);
  useEffect(() => {
    const request = requests.begin('bootstrap');
    void refresh(request.signal).catch((error) => { if (request.current()) setNotice(errorMessage(error)); });
    return () => requests.cancel('bootstrap');
  }, [refresh, requests]);

  const loadStrategy = async (strategyId: string) => {
    requests.cancel('mutation');
    const request = requests.begin('selection');
    selection.current = strategyId; setSelectedId(strategyId); setSelected(null);
    editVersion.current += 1; updateDraft(''); callback.current(null); setBusy('load');
    try {
      const result = await getUserStrategy(strategyId, request.signal);
      if (!request.current()) return;
      if (result.strategy.strategy_id !== strategyId) throw new Error('策略读取引用与当前选择不匹配。');
      setSelected(result.strategy); updateDraft(result.strategy.draft.source_text); callback.current(result.strategy);
    } catch (error) { if (request.current()) setNotice(errorMessage(error)); }
    finally { if (request.finish()) setBusy(null); }
  };

  const create = async (name: string) => {
    if (!name.trim() || requests.pending('mutation') || requests.pending('selection')) return false;
    const request = requests.begin('mutation'); setBusy('create');
    try {
      const result = await createUserStrategy(name.trim(), request.signal);
      if (!request.current()) return false;
      selection.current = result.strategy.strategy_id; setSelectedId(result.strategy.strategy_id);
      setSelected(result.strategy); editVersion.current += 1; updateDraft(result.strategy.draft.source_text);
      callback.current(result.strategy);
      let detail = '';
      try { await refresh(request.signal); } catch { detail = ' 登记簿刷新失败，可稍后重新读取。'; }
      if (!request.current()) return false;
      setNotice(`已创建 ${result.strategy.name}。现在可在编码区填写 Python 策略。${detail}`);
      return true;
    } catch (error) { if (request.current()) setNotice(errorMessage(error)); return false; }
    finally { if (request.finish()) setBusy(null); }
  };

  const mutate = async (kind: string, operation: (context: {
    strategy: UserStrategy; source: string; signal: AbortSignal; hasNewEdits: () => boolean;
  }) => Promise<{ strategy: UserStrategy; message: string }>) => {
    if (!selected || selected.strategy_id !== selection.current || requests.pending('mutation') || requests.pending('selection')) return;
    const request = requests.begin('mutation');
    const version = editVersion.current;
    const hasNewEdits = () => editVersion.current !== version;
    setBusy(kind);
    try {
      const result = await operation({ strategy: selected, source: draft, signal: request.signal, hasNewEdits });
      if (!request.current()) return;
      if (result.strategy.strategy_id !== selected.strategy_id) throw new Error('策略操作收据与当前选择不匹配。');
      setSelected(result.strategy);
      if (!hasNewEdits()) updateDraft(result.strategy.draft.source_text);
      let detail = '';
      try { await refresh(request.signal); } catch { detail = ' 登记簿刷新失败，操作收据已确认。'; }
      if (request.current()) setNotice(result.message + (hasNewEdits() ? ' 当前有较新的未保存编辑，请保存并重新校验。' : '') + detail);
    } catch (error) { if (request.current()) setNotice(errorMessage(error)); }
    finally { if (request.finish()) setBusy(null); }
  };
  return { strategies, selectedId, selected, draft, setDraft, busy, notice, setNotice, loadStrategy, create, mutate,
    isDirty: Boolean(selected && draft !== selected.draft.source_text) };
}
