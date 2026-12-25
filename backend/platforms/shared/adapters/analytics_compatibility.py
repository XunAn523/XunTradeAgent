"""Typed analytical projections; unknown fields remain null, exact source JSON stays in v2."""
from datetime import datetime,timezone
from decimal import Decimal
import math
from uuid import UUID,uuid5

from platforms.shared.adapters.analytics import canonical,digest,instant
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID


def decimal(value):return Decimal(str(value)) if value is not None else None
def number(value):
    if value is None:return None
    result=float(value)
    if not math.isfinite(result):raise ValueError('Analytical values must be finite')
    return result


def compatibility_rows(identifier,kind,body,series):
    now=datetime.now(timezone.utc)
    def event(name,index):return str(uuid5(UUID(identifier),name+':'+str(index)))
    def result(table,columns,rows):return table,columns.split(','),rows
    if kind=='quotes':
        rows=[]
        for i,quote in enumerate(body['quotes']):
            rows.append([event('quotes',i),1,LOCAL_TENANT_ID,quote['provider_id'],quote['instrument_id'],
                quote['instrument_id'].split(':',1)[0],instant(quote['observed_at']),decimal(quote.get('last')),
                decimal(quote.get('bid_price')),decimal(quote.get('ask_price')),decimal(quote.get('bid_size')),
                decimal(quote.get('ask_size')),decimal(quote.get('turnover')),digest(quote),now])
        yield result('market_data.quote_ticks_v1','event_id,schema_version,tenant_id,provider_id,instrument_id,asset_class,observed_at,last_price,bid_price,ask_price,bid_size,ask_size,turnover,source_hash,ingested_at',rows)
    elif kind=='book':
        # Sampling L1 produces a quote observation, never a trade print.
        bid = next((x for x in body['bids'] if x.get('level') == 1), {})
        ask = next((x for x in body['asks'] if x.get('level') == 1), {})
        if (bid or ask or body.get('last_price') is not None) and body.get('snapshot_status') != 'LAST_VALID_SNAPSHOT':
            quote = {key: body[key] for key in ('provider_id', 'instrument_id', 'observed_at')}
            quote.update(last=body.get('last_price'), bid_price=bid.get('price'), ask_price=ask.get('price'),
                         bid_size=bid.get('quantity'), ask_size=ask.get('quantity'))
            yield from compatibility_rows(identifier, 'quotes', {'quotes': [quote]}, series)
        def levels(name):return [(Decimal(item['price']),decimal(item.get('quantity'))) for item in body[name]]
        yield result('market_data.order_book_l1_snapshots_v1','event_id,schema_version,tenant_id,provider_id,instrument_id,asset_class,observed_at,bids,asks,market_status,source_hash,ingested_at',
            [[event('book',0),1,LOCAL_TENANT_ID,body['provider_id'],body['instrument_id'],body['instrument_id'].split(':',1)[0],instant(body['observed_at']),levels('bids'),levels('asks'),body.get('market_status','UNKNOWN'),digest(body),now]])
    elif kind=='tape':
        rows=[[event('trade',i),LOCAL_TENANT_ID,body['provider_id'],body['instrument_id'],instant(point['observed_at']),
            point['sequence'],Decimal(point['price']),decimal(point.get('quantity')),point['side'],digest(point),now] for i,point in enumerate(body['trades'])]
        yield result('market_data.trade_prints_v1','event_id,tenant_id,provider_id,instrument_id,observed_at,sequence,price,quantity,side,source_hash,ingested_at',rows)
    elif kind=='bars':
        rows=[]
        for i,bar in enumerate(body['bars']):
            source=bar.get('source',{})
            rows.append([event('quality',i),source['provider_id'],bar['instrument_id'],bar['timeframe'],bar.get('quality_status','UNKNOWN'),
                None,None,instant(bar['close_time'])])
        yield result('market_data.market_quality_facts_v1','event_id,provider_id,instrument_id,timeframe,quality_status,missing_count,duplicate_count,observed_at',rows)
    elif kind=='backtest':
        run=body['run_id'] if 'run_id' in body else body['request'].get('run_id')
        # The worker adds the immutable run id to projection context, never to the original report JSON.
        run=run or body.get('_projection_run_id')
        rows=[]
        for i,point in enumerate(series['equity_curve']):
            clock=body['_projection_clock']
            rows.append([event('equity_curve',i),run,clock['opens'][i],number(point),None,None,now,i,clock['phases'][i],clock['times'][i]])
        yield result('research_data.backtest_equity_curve_points_v1','event_id,backtest_run_id,open_time,equity,drawdown,exposure,ingested_at,curve_index,valuation_phase,observed_at',rows)
        members=body.get('snapshot',{}).get('members',[])
        instrument=members[0]['instrument_id'] if len(members)==1 else None
        rows=[]
        for i,point in enumerate(series['trades']):
            observed=point.get('open_time') or point.get('execution_bar') or point.get('timestamp') or point.get('filled_at')
            if observed is None:raise ValueError('Backtest trade lacks its time identity')
            rows.append([event('trades',i),run,point.get('instrument_id') or instrument,instant(observed),point['side'],
                number(point['quantity']),number(point['price']),number(point.get('pnl')),now])
        yield result('research_data.backtest_trade_points_v1','event_id,backtest_run_id,instrument_id,open_time,side,quantity,price,pnl,ingested_at',rows)
    elif kind=='mining':
        metrics=[]
        for factor in body['factors']:
            name='factor:'+factor['factor_id']+':'+str(factor['revision'])
            rows=[]
            for i,point in enumerate(series[name]):
                if not point['valid']:continue
                rows.append([event(name,i),LOCAL_TENANT_ID,factor['factor_id'],factor['revision'],point['snapshot_id'],point['instrument_id'],
                    instant(point['open_time']),number(point['value']),None,now])
            yield result('research_data.factor_value_points_v1','event_id,tenant_id,factor_id,factor_revision,dataset_snapshot_id,instrument_id,open_time,factor_value,target_exposure,ingested_at',rows)
            values=factor['metrics']
            metrics.append([event('metric',len(metrics)),body['run_id'],int(values['trial_sequence']),factor['formula_hash'],
                number(values.get('sharpe')),number(values.get('max_drawdown')),number(values.get('turnover')),instant(body['created_at'])])
        yield result('research_data.factor_search_metrics_v1','event_id,factor_run_id,candidate_rank,formula_hash,sharpe,max_drawdown,turnover,measured_at',metrics)
    elif kind=='signal':
        output=next((body[key] for key in ('result_json','output_json','signal_json','signal') if isinstance(body.get(key),dict)),{})
        input_=next((body[key] for key in ('input_json','input_context') if isinstance(body.get(key),dict)),{})
        observed=body.get('open_time') or input_.get('as_of') or input_.get('open_time') or body.get('created_at')
        strategy=body.get('strategy_id')
        instrument=body.get('instrument_id') or input_.get('instrument_id')
        revision=body.get('strategy_revision') or body.get('revision')
        if strategy and instrument and revision and observed:
            yield result('research_data.strategy_signal_points_v1','event_id,tenant_id,strategy_id,strategy_revision,instrument_id,open_time,signal,target_exposure,reason,ingested_at',
                [[event('signal',0),LOCAL_TENANT_ID,strategy,revision,instrument,instant(observed),output.get('action') or output.get('state','UNKNOWN'),number(output.get('target_exposure')),output.get('reason') or '',now]])
    elif kind=='order':
        envelope=body['event']
        payload=envelope['payload']
        order=payload.get('order',payload)
        yield result('trading_analytics.order_lifecycle_facts_v1','event_id,tenant_id,order_id,account_id,event_type,state,occurred_at,payload,ingested_at',
            [[event('order',0),LOCAL_TENANT_ID,body['order_id'],body['account_id'],envelope['event_type'],order.get('status') or order.get('state') or 'UNKNOWN',
              instant(envelope['occurred_at']),canonical(payload),now]])
