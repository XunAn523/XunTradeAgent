import { Search } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { formatInstrumentSymbol } from '../../features/market-canvas/instrumentDisplay';
import {
  type AssetClass,
  type CatalogInstrument,
  type MarketProvider,
  searchMarketInstruments,
} from '../../services/marketApi';

type Props = {
  provider: MarketProvider | null;
  value: string;
  onChange: (value: string) => void;
  onSelect: (instrument: CatalogInstrument) => void;
  assetClass?: AssetClass;
  placeholder: string;
  disabled?: boolean;
  className?: string;
  inputClassName?: string;
  ariaLabel: string;
};

/**
 * Shared instrument picker for every page that selects a market instrument.
 * It deliberately delegates matching to the current Provider's catalog so a
 * code, display name and canonical instrument ID behave identically to the
 * Market page.
 */
export default function MarketInstrumentAutocomplete({
  provider,
  value,
  onChange,
  onSelect,
  assetClass,
  placeholder,
  disabled = false,
  className = '',
  inputClassName = '',
  ariaLabel,
}: Props) {
  const [suggestions, setSuggestions] = useState<CatalogInstrument[]>([]);
  const [open, setOpen] = useState(false);
  const [loading, setLoading] = useState(false);
  const requestVersion = useRef(0);
  const blurTimer = useRef<number | null>(null);
  useEffect(() => () => { if (blurTimer.current !== null) window.clearTimeout(blurTimer.current); }, []);
  const searchable = Boolean(provider?.supports_instrument_search);

  useEffect(() => {
    const keyword = value.trim();
    if (!keyword || !provider || !searchable) {
      setSuggestions([]);
      setLoading(false);
      return undefined;
    }
    let active = true;
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      const version = ++requestVersion.current;
      setLoading(true);
      void searchMarketInstruments(provider.provider_id, keyword, assetClass, controller.signal)
        .then((result) => {
          if (active && version === requestVersion.current) setSuggestions(result.instruments);
        })
        .catch(() => {
          if (active && version === requestVersion.current) setSuggestions([]);
        })
        .finally(() => {
          if (active && version === requestVersion.current) setLoading(false);
        });
    }, 220);
    return () => {
      active = false;
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [assetClass, provider, searchable, value]);

  const select = (instrument: CatalogInstrument) => {
    onChange(instrument.symbol);
    setOpen(false);
    onSelect(instrument);
  };

  return <div className={`market-instrument-autocomplete ${className}`}>
    <label>
      <Search size={14} />
      <input
        className={inputClassName}
        value={value}
        onFocus={() => {
          if (blurTimer.current !== null) window.clearTimeout(blurTimer.current);
          blurTimer.current = null; setOpen(true);
        }}
        onBlur={() => {
          if (blurTimer.current !== null) window.clearTimeout(blurTimer.current);
          blurTimer.current = window.setTimeout(() => { blurTimer.current = null; setOpen(false); }, 120);
        }}
        onChange={(event) => {
          onChange(event.target.value);
          setOpen(true);
        }}
        onKeyDown={(event) => {
          if (event.key !== 'Enter' || !suggestions[0]) return;
          event.preventDefault();
          select(suggestions[0]);
        }}
        placeholder={searchable ? placeholder : '当前数据源不支持标的搜索'}
        aria-label={ariaLabel}
        aria-autocomplete="list"
        aria-expanded={open && searchable}
        disabled={disabled || !searchable}
      />
    </label>
    {open && searchable && value.trim() && <div className="market-search-suggestions" role="listbox" aria-label={`${ariaLabel}联想结果`}>
      {loading ? <p>正在查询当前数据源的标的目录…</p> : suggestions.length ? suggestions.map((instrument) => <button key={instrument.instrument_id} type="button" role="option" onMouseDown={(event) => event.preventDefault()} onClick={() => select(instrument)}>
        <strong>{formatInstrumentSymbol(instrument.symbol, instrument.venue_id)}</strong><span>{instrument.display_name}</span><small>{instrument.venue_id} · {instrument.quote_currency}</small>
      </button>) : <p>未找到当前数据源可用的匹配标的</p>}
    </div>}
  </div>;
}
