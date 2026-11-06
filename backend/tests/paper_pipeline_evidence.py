"""Financial comparison for isolated runs; UUIDs and wall-clock audit times are metadata."""
from datetime import date,datetime,timezone
from decimal import Decimal
import json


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
