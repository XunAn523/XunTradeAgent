import { test } from 'node:test';
import assert from 'node:assert/strict';
import { barRoute, defaultCnProvider, temporaryFailure } from '../../src/features/market-canvas/cnBarRouting.ts';

const tx = 'tencent_cn_public', em = 'eastmoney_public';
const cn = 'EQUITY:CN.SSE:600519';
const provider = provider_id => ({
  provider_id, status: 'ENABLED', asset_classes: ['EQUITY'], supports_instrument_search: true,
  supported_data_kinds: ['BAR', 'TICK'], native_timeframes: ['1d'], derived_timeframes: ['5m'],
  data_use: { allowed_uses: ['OBSERVE'] },
});
const providers = [provider(em), provider(tx)];
const row = (provider_id, health_state, health_score, job_kind = 'bars') =>
  ({ provider_id, health_state, health_score, job_kind });
const open = row(tx, 'OPEN', 0);

test('preserves Tencent by default and ignores health of tape, quote and other providers', () => {
  for (const health of [[], [row(tx, 'UNKNOWN', null)], [row(tx, 'OPEN', 0, 'trade-tape')],
    [row(tx, 'OPEN', 0, 'order-book')], [row('sina_public', 'HEALTHY', 100)]]) {
    assert.equal(defaultCnProvider(providers, health).provider_id, tx);
  }
});
test('selects a materially healthier source and avoids oscillation on a small score gap', () => {
  const choose = (a, b, current) => defaultCnProvider(providers, [a,b], current).provider_id;
  assert.equal(choose(row(tx,'HEALTHY',78), row(em,'HEALTHY',95)), em);
  assert.equal(choose(row(tx,'HEALTHY',90), row(em,'HEALTHY',95)), tx);
  assert.equal(choose(row(tx,'HEALTHY',95), row(em,'HEALTHY',90), em), em);
  assert.equal(choose(row(tx,'DEGRADED',72), row(em,'HEALTHY',73)), em);
  assert.equal(choose(open, row(em,'UNKNOWN',null)), em);
});
test('neither manually pinned nor non-A shares can be redirected', () => {
  assert.deepEqual(barRoute(providers,[open],'1d',tx,cn,true),[tx]);
  assert.deepEqual(barRoute(providers,[open],'1d','tencent_us_public','EQUITY:US.NASDAQ:AAPL',false),['tencent_us_public']);
  assert.deepEqual(barRoute(providers,[open],'1d','sina_public','FUTURE:CN.SHF:AU0',false),['sina_public']);
});
test('failover stays on backup and stops if it becomes unavailable', () => {
  assert.deepEqual(barRoute(providers,[],'5m',tx,cn,false),[tx,em]);
  assert.deepEqual(barRoute(providers,[open],'5m',tx,cn,false),[em]);
  assert.deepEqual(barRoute(providers,[],'5m',tx,cn,false,em),[em]);
  assert.deepEqual(barRoute(providers,[row(em,'OPEN',null)],'5m',tx,cn,false,em),[]);
  assert.deepEqual(barRoute(providers,[open,row(em,'OPEN',0)],'5m',tx,cn,false),[]);
  assert.equal(defaultCnProvider(providers,[open,row(em,'OPEN',0)]),undefined);
});
test('backup needs the exact timeframe, BAR capability, ENABLED and observation access', () => {
  for (const patch of [{status:'DISABLED'}, {supported_data_kinds:['TICK','ORDER_BOOK']},
    {derived_timeframes:[]}, {data_use:{allowed_uses:['PAPER']}}, {asset_classes:['FUTURE']}]) {
    const changed = [provider(tx), {...provider(em), ...patch}];
    assert.deepEqual(barRoute(changed,[],'5m',tx,cn,false),[tx]);
  }
});
test('request errors and permission denials never trigger failover', () => {
  for (const status of [0,408,429,500,502,503,504]) assert.equal(temporaryFailure(status),true);
  for (const status of [400,401,403,404,409,422]) assert.equal(temporaryFailure(status),false);
});
