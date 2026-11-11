import { useCallback, useEffect, useState, type Dispatch, type SetStateAction } from 'react';
import { getMarketOrderBook, getMarketTradeTape, isMarketCollectionPending, type CatalogInstrument,
  type MarketOrderBook, type MarketProvider, type MarketTradeTape, type MarketCollectionPending } from '../services/marketApi';
import { useRequestScope } from './useRequestScope';
import { requestDelay } from './requestDelay';

type Resource<T> = { key: string | null; value: T | null; loading: boolean; message: string };
const bookEmpty: Resource<MarketOrderBook> = { key: null, value: null, loading: false, message: '请选择标的以读取真实盘口。' };
const tapeEmpty: Resource<MarketTradeTape> = { key: null, value: null, loading: false, message: '请选择标的以读取真实逐笔成交。' };

export function useMarketDetails(target: { current: string | null }, formatError: (error: unknown) => string, enabled = true) {
  const requests = useRequestScope();
  const [book, setBook] = useState(bookEmpty);
  const [tape, setTape] = useState(tapeEmpty);
  const read = useCallback(async <T extends MarketOrderBook | MarketTradeTape>(channel: string,
    provider: MarketProvider, instrument: CatalogInstrument, set: Dispatch<SetStateAction<Resource<T>>>,
    fetch: (signal: AbortSignal) => Promise<T | MarketCollectionPending>, supported: boolean,
    messages: { unsupported: string; waiting: string; ready: (value: T) => string }, parent?: AbortSignal, skipBusy = false) => {
    const key = `${provider.provider_id}:${instrument.instrument_id}`;
    if (target.current !== key || (skipBusy && requests.pending(channel))) return;
    const request = requests.begin(channel, parent);
    const current = () => request.current() && target.current === key;
    const update = (value: Partial<Resource<T>>) => {
      if (current()) set((previous) => current() ? { ...(previous.key === key ? previous : { value: null, loading: false, message: '' }), ...value, key } : previous);
    };
    try {
      if (!supported) { update({ value: null, message: messages.unsupported, loading: false }); return; }
      update({ loading: true });
      for (let attempt = 0; attempt < 5; attempt += 1) {
        const value = await fetch(request.signal);
        if (!current()) return;
        if (!isMarketCollectionPending(value)) { update({ value, message: messages.ready(value) }); return; }
        update({ message: value.message });
        if (attempt < 4) await requestDelay(Math.min(4000, Math.max(value.retry_after_ms, 250)), request.signal);
      }
      update({ message: messages.waiting });
    } catch (error) {
      update({ value: null, message: formatError(error) });
      return false;
    } finally {
      if (request.finish() && target.current === key) set((previous) => ({ ...previous, loading: false }));
    }
  }, [requests, target, formatError]);
  const loadMarketDetails = useCallback(async (provider: MarketProvider, instrument: CatalogInstrument, signal?: AbortSignal, skipBusy = false) => {
    if (!enabled) return true;
    const results = await Promise.all([
      read('book', provider, instrument, setBook, (request) => getMarketOrderBook(provider.provider_id, instrument.instrument_id, request),
        provider.supported_data_kinds.includes('ORDER_BOOK'), {
          unsupported: '当前数据源未声明盘口能力，未展示模拟数据。',
          waiting: '盘口采集仍在等待缓存快照；将随下一次刷新继续读取。',
          ready: (value) => value.bids.length || value.asks.length ? '' : '当前来源未返回可展示的盘口档位。',
        }, signal, skipBusy),
      read('tape', provider, instrument, setTape, (request) => getMarketTradeTape(provider.provider_id, instrument.instrument_id, 10000, request),
        provider.supported_data_kinds.includes('TICK'), {
          unsupported: '当前数据源未声明逐笔成交能力，未展示模拟成交。',
          waiting: '逐笔成交采集仍在等待缓存快照；将随下一次刷新继续读取。',
          ready: (value) => value.trades.length ? '' : '当前来源未返回可展示的逐笔成交。',
        }, signal, skipBusy),
    ]);
    return results.every((result) => result !== false);
  }, [read, enabled]);
  const resetDetails = useCallback(() => {
    const request = requests.begin('reset');
    requests.cancel('book'); requests.cancel('tape');
    if (request.current()) { setBook(bookEmpty); setTape(tapeEmpty); }
    request.finish();
  }, [requests]);
  useEffect(() => { if (!enabled) resetDetails(); }, [enabled, resetDetails]);
  const currentBook = book.key === target.current ? book : bookEmpty;
  const currentTape = tape.key === target.current ? tape : tapeEmpty;
  return { orderBook: currentBook.value, tradeTape: currentTape.value, loadingOrderBook: currentBook.loading,
    loadingTradeTape: currentTape.loading, orderBookMessage: currentBook.message, tradeTapeMessage: currentTape.message,
    loadMarketDetails, resetDetails };
}
