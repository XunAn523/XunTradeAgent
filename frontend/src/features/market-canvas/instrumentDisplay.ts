const aShareVenueSuffixes: Record<string, string> = {
  'CN.SSE': 'SH',
  'CN.SZSE': 'SZ',
  'CN.BSE': 'BJ',
};

/** Formats A-share symbols for display without changing canonical identifiers or provider queries. */
export function formatInstrumentSymbol(symbol: string, venueId: string) {
  const suffix = aShareVenueSuffixes[venueId];
  const normalized = symbol.trim().toUpperCase();
  if (!suffix || !/^\d{6}(?:\.(?:SH|SZ|BJ))?$/i.test(normalized)) return symbol;
  return `${normalized.slice(0, 6)}.${suffix}`;
}
