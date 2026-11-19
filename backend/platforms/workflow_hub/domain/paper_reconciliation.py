"""Replay financial truth; runtime receipts and elapsed dates are separate proofs."""
from collections import defaultdict
from decimal import Decimal,localcontext

from platforms.trading_hub.domain.execution import Account,FeeProgress,advance_session,apply_fill,number,rounded


def financial_replay(config,fills,entries,sessions,*,cash,quantity,lot_quantity,reserved_cash,average_price=None,realized_pnl=0):
    """Dedicated accounts allow one opening balance and fill/fee postings only."""
    with localcontext() as arithmetic:
        arithmetic.prec=128
        openings=[row for row in entries if row['entry_type']=='OPENING_BALANCE']
        if (len(openings)!=1 or number(openings[0]['amount'])!=config.initial_cash or reserved_cash!=0
                or openings[0]['reference_type']!='ACCOUNT_OPENING'):
            raise ValueError('PAPER_OPENING_FUNDING_RECONCILIATION_REQUIRED')
        postings=defaultdict(list)
        for row in entries:
            if row['entry_type']=='OPENING_BALANCE':continue
            if row['reference_type']!='FILL' or row['entry_type'] not in {'FILL','FEE'}:raise ValueError('PAPER_UNKNOWN_CASH_POSTING')
            postings[str(row['reference_id'])].append((row['entry_type'],number(row['amount'])))
        if len({str(row['fill_id']) for row in fills})!=len(fills):raise ValueError('PAPER_DUPLICATE_FILL')
        fills=sorted(fills,key=lambda row:(row['execution_bar_open'],str(row['fill_id'])))
        account=Account(config.initial_cash);progress={};fees=Decimal(0);lots=[];offset=0;points=[];average=None;realized=Decimal(0)
        def consume(fill):
            nonlocal account,fees,average,realized
            account=advance_session(account,fill['trading_session'].isoformat())
            before=account
            account,updated,receipt=apply_fill(account,side=fill['side'],quantity=fill['fill_quantity'],price=fill['price'],
                config=config,progress=progress.get(str(fill['order_id']),FeeProgress()))
            progress[str(fill['order_id'])]=updated
            fee=number(receipt['fees']);notional=number(receipt['notional'])
            if fee!=number(fill['fee']):raise ValueError('PAPER_FILL_FEE_RECONCILIATION_REQUIRED')
            expected=[('FILL',-notional if fill['side']=='BUY' else notional)]+([('FEE',-fee)] if fee else [])
            if sorted(postings.pop(str(fill['fill_id']),[]))!=sorted(expected):raise ValueError('PAPER_FILL_CASH_POSTINGS_DIFFER')
            fees+=fee
            if fill['side']=='BUY':
                average=((average or Decimal(0))*before.quantity+number(fill['price'])*number(fill['fill_quantity']))/account.quantity
                lots.append(number(fill['fill_quantity']))
            else:
                realized=rounded(realized+number(fill['fill_quantity'])*(number(fill['price'])-average)*config.contract_multiplier,config.cash_precision)
                if account.quantity==0:average=None
                remaining=number(fill['fill_quantity'])
                for index,value in enumerate(lots):
                    consumed=min(value,remaining);lots[index]-=consumed;remaining-=consumed
                    if not remaining:break
                if remaining:raise ValueError('PAPER_FILL_LOT_RECONCILIATION_REQUIRED')
        for session in sorted(sessions,key=lambda row:row['open_time']):
            while offset<len(fills) and fills[offset]['execution_bar_open']<session['open_time']:
                consume(fills[offset]);offset+=1
            account=advance_session(account,session['trading_session'].isoformat())
            opening=account.cash+account.quantity*number(session['open_price']);fees_before=fees
            while offset<len(fills) and fills[offset]['execution_bar_open']<=session['open_time']:
                consume(fills[offset]);offset+=1
            point={'cash':str(account.cash),'quantity':str(account.quantity),'available':str(account.available),
                'total_fees':str(fees),'lot_count':sum(value>0 for value in lots),
                'equity':str(account.cash+account.quantity*number(session['close_price']))}
            actual=session['account']
            if not isinstance(actual,dict):raise ValueError('PAPER_SESSION_ACCOUNT_MISSING')
            if any(number(actual[key])!=number(value) for key,value in point.items()):raise ValueError('PAPER_SESSION_ACCOUNT_RECONCILIATION_REQUIRED')
            points.append({'open_time':session['open_time'].isoformat(),'opening_equity':str(opening),'fees_before':str(fees_before),**point})
        while offset<len(fills):consume(fills[offset]);offset+=1
        if (postings or account.cash!=number(cash) or account.quantity!=number(quantity) or account.quantity!=number(lot_quantity)
                or average!=(Decimal(str(average_price)) if average_price is not None else None) or realized!=number(realized_pnl)
                or sum((number(row['amount']) for row in entries),Decimal(0))!=account.cash):
            raise ValueError('PAPER_CURRENT_ACCOUNT_RECONCILIATION_REQUIRED')
        return {'cash':str(account.cash),'quantity':str(account.quantity),'total_fees':str(fees),'fill_count':len(fills),
            'average_price':str(average) if average is not None else None,'realized_pnl':str(realized),'points':points}


def runtime_dates(binding,expected,sessions,now):
    minimum=binding['body']['policy']['minimum_runtime_sessions']
    if binding['body'].get('clock_evidence','WALL_CLOCK_ONLY')!='WALL_CLOCK_ONLY':return 'CONTROLLED_HISTORY_IS_NOT_ELAPSED_RUNTIME'
    if len(expected)<minimum:return 'PAPER_ACTUAL_TRADING_DATES_PENDING'
    if len({row['trading_date'] for row in expected[:minimum]})!=minimum:return 'PAPER_DISTINCT_TRADING_DATES_REQUIRED'
    if len(sessions)!=minimum:return 'PAPER_CLOSED_SESSIONS_MISSING'
    for calendar,session in zip(expected[:minimum],sessions):
        receipt=session['receipt']
        if (calendar['open_at']!=session['open_time'] or calendar['close_at']!=session['close_time']
                or session['open_time']<max(binding['created_at'],binding.get('effective_from',binding['created_at']))
                or session['close_time']>now or session['created_at']<session['close_time']
                or receipt['clock_evidence']!='WALL_CLOCK_ONLY' or receipt['eligible_runtime_session'] is not True
                or receipt['execution']['state']=='BLOCKED' or receipt['execution'].get('reason')=='EXECUTION_OPEN_WAS_PAUSED'
                or receipt['binding_id']!=str(binding['binding_id']) or receipt['bundle_hash']!=binding['bundle_hash']
                or receipt['run_id']!=str(binding['run_id']) or receipt['decision_source']!='QUANT_STRATEGY'
                or receipt['open_time']!=session['open_time'].isoformat() or receipt['observed_at']!=session['close_time'].isoformat()
                or not receipt.get('source_event_id') or not receipt.get('correlation_id')
                or receipt['live_qualified'] or receipt['real_alpha_qualified']):return 'PAPER_RUNTIME_TIMELINE_OR_IDENTITY_INVALID'
    return None
