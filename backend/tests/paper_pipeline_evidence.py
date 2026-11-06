"""Financial comparison for isolated runs; UUIDs and wall-clock audit times are metadata."""
from datetime import date,datetime,timezone
from copy import deepcopy
from decimal import Decimal
import json
from platforms.trading_hub.domain.execution_contracts import execution_hash


PROOF_SEMANTICS={'engine_id','evaluator_version','feature_hash','formula_hash','operator_hash','revision','selection_hash'}
PROOF_IDENTITIES={'factor_id','run_id','report_hash','snapshot_hash','validation_report_id'}


def economic_identity(value):
    """Call only after validating original publications and materialized snapshot rows."""
    result=deepcopy(value);strategy=result['strategy']
    strategy['scope']['data_profile_id']='<controlled source profile>'
    declarations=strategy['inputs']['factors']
    proofs=strategy['runtime_contract']['factor_references']
    if set(declarations)!=set(proofs):raise ValueError('Economic input factor aliases differ from their proofs')
    for alias,proof in proofs.items():
        if set(proof)!=PROOF_SEMANTICS|PROOF_IDENTITIES:raise ValueError('The factor comparison protocol changed')
        marker='formula:'+proof['formula_hash']
        declaration=declarations[alias]
        if declaration['revision']!=proof['revision'] or declaration['factor_id'] not in {proof['factor_id'],marker}:
            raise ValueError('Economic input factor declaration differs from its verified proof')
        declaration['factor_id']=marker
        proofs[alias]={key:proof[key] for key in sorted(PROOF_SEMANTICS)}|{'factor_id':marker}
    return result


def bars_content_hash(rows):
    content=deepcopy(list(rows))
    for row in content:
        for key in ('open','high','low','close','volume','turnover'):
            if isinstance(row[key],float):raise TypeError('Snapshot evidence cannot use binary floats')
            if row[key] is not None:row[key]=exact_json(Decimal(row[key]))
    return execution_hash(content)


def difference_paths(left,right,path='$',limit=8):
    if type(left) is not type(right):return [path]
    if isinstance(left,dict):
        paths=[]
        for key in sorted(set(left)|set(right)):
            paths.extend([path+'.'+key] if key not in left or key not in right else difference_paths(left[key],right[key],path+'.'+key,limit))
            if len(paths)>=limit:break
        return paths[:limit]
    if isinstance(left,list):
        if len(left)!=len(right):return [path+'.length']
        paths=[]
        for index,(one,two) in enumerate(zip(left,right)):
            paths.extend(difference_paths(one,two,path+f'[{index}]',limit))
            if len(paths)>=limit:break
        return paths[:limit]
    return [] if left==right else [path]


def compare_baseline(record,golden):
    actual=economic_identity(record['economic_input']);expected=economic_identity(golden['economic_input'])
    actual_hash=execution_hash(actual);expected_hash=execution_hash(expected)
    assert actual_hash==expected_hash,'Economic inputs differ at '+', '.join(difference_paths(actual,expected))
    financial_hash=execution_hash(record['financial_state'])
    assert financial_hash==golden['financial_hash'],'Financial state differs at '+', '.join(difference_paths(record['financial_state'],golden['financial_state']))
    return {'comparison_version':'paper-economic-comparison-v1','input_hash':actual_hash,'financial_hash':financial_hash}


def exact_json(value):
    if isinstance(value,Decimal):
        if not value.is_finite():raise ValueError('Financial evidence must be finite')
        if value==0:return '0'
        result=format(value,'f')
        return result.rstrip('0').rstrip('.') if '.' in result else result
    if isinstance(value,datetime):return value.astimezone(timezone.utc).isoformat()
    if isinstance(value,date):return value.isoformat()
    if isinstance(value,dict):return {key:exact_json(item) for key,item in value.items()}
    if isinstance(value,(tuple,list)):return [exact_json(item) for item in value]
    if isinstance(value,float):raise TypeError('Financial evidence cannot use binary floats')
    return value


async def financial_state(connection):
    if connection.is_in_transaction():return await _financial_state(connection)
    async with connection.transaction(isolation='repeatable_read',readonly=True):
        return await _financial_state(connection)


async def _financial_state(connection):
    queries={
        'orders':"""select s.open_time as decision_open,i.source_type,i.instrument_id,i.side,i.order_type,i.quantity,
            i.limit_price,i.stop_loss_price,i.take_profit_price,i.time_in_force,i.state as intent_state,
            o.status,o.broker_id,o.submitted_at,i.quote_snapshot,i.execution_profile_revision,i.execution_config,i.execution_config_hash,
            p.filled_quantity,p.cumulative_notional,p.cumulative_commission,p.cumulative_tax
            from trading.orders o join trading.order_intents i using(order_intent_id)
            left join strategy.paper_signal_runs s on s.order_id=o.order_id
            left join trading.paper_order_progress p on p.order_id=o.order_id
            order by o.submitted_at,i.side,i.quantity""",
        'fills':"""select s.open_time as decision_open,i.side,f.instrument_id,f.execution_bar_open,f.execution_at,
            f.execution_timing,f.quantity,f.price,f.fee,f.currency,f.market_revision
            from trading.fills f join trading.orders o using(order_id) join trading.order_intents i using(order_intent_id)
            left join strategy.paper_signal_runs s on s.order_id=o.order_id
            order by f.execution_bar_open,s.open_time,i.side,f.quantity""",
        'balances':"""select currency,available_cash,reserved_cash from trading.account_balances order by currency""",
        'cash_ledger':"""select e.currency,e.entry_type,e.amount,e.reference_type,
            s.open_time as order_decision_open,f.execution_bar_open,
            case when f.fill_id is null then e.reference_id else null end as non_fill_reference
            from trading.cash_ledger_entries e left join trading.fills f on f.fill_id::text=e.reference_id and e.reference_type='FILL'
            left join trading.orders o on o.order_id=f.order_id
            left join strategy.paper_signal_runs s on s.order_id=o.order_id
            order by e.entry_type,s.open_time nulls first,f.execution_bar_open,e.amount""",
        'positions':"""select instrument_id,net_quantity,average_open_price,realized_pnl
            from trading.positions order by instrument_id""",
        'lots':"""select l.instrument_id,s.open_time as origin_decision_open,f.execution_bar_open as open_fill_bar,
            l.remaining_quantity,l.open_price,l.opened_at,l.closed_at,l.side,l.execution_session,l.execution_version
            from trading.position_lots l join trading.fills f on f.fill_id=l.open_fill_id
            join trading.orders o on o.order_id=f.order_id
            left join strategy.paper_signal_runs s on s.order_id=o.order_id
            order by f.execution_bar_open,s.open_time,l.open_price""",
        'protections':"""select s.open_time as origin_decision_open,r.instrument_id,r.entry_side,r.remaining_quantity,
            r.stop_loss_price,r.take_profit_price,r.state,r.triggered_by,r.triggered_at,
            x.status as exit_status,i.side as exit_side,i.quantity as exit_quantity
            from trading.protective_exit_rules r left join strategy.paper_signal_runs s on s.order_id=r.origin_order_id
            left join trading.orders x on x.order_id=r.exit_order_id
            left join trading.order_intents i on i.order_intent_id=x.order_intent_id
            order by s.open_time,r.instrument_id,r.entry_side""",
    }
    snapshot={}
    for key,query in queries.items():
        rows=[dict(row) for row in await connection.fetch(query)]
        if key=='orders':
            for row in rows:
                for field in ('execution_config','quote_snapshot'):
                    if isinstance(row[field],str):row[field]=json.loads(row[field])
        snapshot[key]=exact_json(rows)
    return snapshot
