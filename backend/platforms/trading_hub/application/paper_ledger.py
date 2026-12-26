"""Transactional cash-equity execution using the original research ledger.

This component only executes explicitly versioned orders. The legacy matcher
cannot see its storage broker ID; ordinary broker wiring is a separate cutover.
"""
from datetime import date
from decimal import Decimal,localcontext
import json

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID,PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.adapters.brokers.paper.order_records import intent_from_record
from platforms.trading_hub.application.paper_execution_context import decoded,paper_session
from platforms.trading_hub.domain.execution import (
    Account,FeeProgress,number,rounded,apply_fill,affordable_buy,sellable_quantity,
    validate_order_quantity,fill_price,protective_exit,can_settle_sell,
)
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,PAPER_STORAGE_BROKER_ID,PAPER_ORDER_POLICY,execution_hash
from platforms.trading_hub.domain.order_identity import ORDER_REQUEST_VERSION,order_request_hash


class PostgresPaperLedger:
    def __init__(self,database_url):
        self.outbox=PostgresOutboxRepository(database_url)

    async def close(self):
        await self.outbox.close()

    async def order(self,connection,order_id,*,lock=False):
        row=await connection.fetchrow("""select o.order_id,o.broker_id,o.status,o.submitted_at,o.broker_order_id,i.*
            from trading.orders o join trading.order_intents i using(order_intent_id)
            join trading.accounts a using(account_id) where o.order_id=$1::uuid
              and i.tenant_id=$2::uuid and a.tenant_id=$2::uuid"""+(' for update of o,i' if lock else ''),order_id,LOCAL_TENANT_ID)
        if row is None:
            raise ValueError('PAPER_ORDER_NOT_FOUND')
        return dict(row)

    @staticmethod
    def configuration(row):
        bundle=row['broker_id']=='workflow_bundle_paper_v1'
        if row['broker_id'] not in {PAPER_STORAGE_BROKER_ID,'workflow_bundle_paper_v1'} or row['execution_config'] is None or row['execution_context'] is None:
            raise ValueError('PAPER_UNVERSIONED_ORDER')
        config=ExecutionConfig.model_validate(decoded(row['execution_config']))
        context=decoded(row['execution_context'])
        if (config.market!='CN_MAIN_BOARD_DAILY' or config.order_policy!=('day-orders-sized-to-participation-v1' if bundle else PAPER_ORDER_POLICY)
                or (bundle and (not context.get('workflow_bundle_target') or row['source_type'] not in {'QUANT_STRATEGY','PROTECTION'}))
                or execution_hash(config.model_dump(mode='json'))!=row['execution_config_hash']
                or execution_hash(context)!=row['execution_context_hash']):
            raise ValueError('PAPER_EXECUTION_INPUT_HASH_MISMATCH')
        identity=order_request_hash(intent_from_record(row),source_type=row['source_type'],source_id=row['source_id'])
        if row['request_hash_version']!=ORDER_REQUEST_VERSION or identity!=row['request_hash']:
            raise ValueError('PAPER_ORDER_REQUEST_HASH_MISMATCH')
        return config,context

    async def load_account(self,connection,account_id,instrument_id,session,config):
        """Caller holds the account lock, acquired after its source policy lock."""
        balance=await connection.fetchrow("select available_cash,reserved_cash from trading.account_balances where account_id=$1::uuid and currency='CNY' for update",account_id)
        if balance is None or balance['reserved_cash']!=0:
            raise ValueError('PAPER_FUNDING_RECONCILIATION_REQUIRED')
        recorded=await connection.fetchval("select coalesce(sum(amount),0) from trading.cash_ledger_entries where account_id=$1::uuid and currency='CNY'",account_id)
        if recorded!=balance['available_cash']:
            raise ValueError('PAPER_CASH_LEDGER_MISMATCH')
        position=await connection.fetchrow('select * from trading.positions where account_id=$1::uuid and instrument_id=$2 for update',account_id,instrument_id)
        quantity=number(position['net_quantity']) if position else Decimal(0)
        lots=await connection.fetch("""select lot.*,f.order_id as origin_order_id from trading.position_lots lot
            join trading.fills f on f.fill_id=lot.open_fill_id where lot.account_id=$1::uuid and lot.instrument_id=$2
            and lot.remaining_quantity>0 order by lot.opened_at,lot.lot_id for update of lot""",account_id,instrument_id)
        if (quantity<0 or any(lot['side']!='BUY' or lot['execution_session'] is None or lot['execution_version']!=config.version for lot in lots)
                or sum((lot['remaining_quantity'] for lot in lots),Decimal(0))!=quantity):
            raise ValueError('PAPER_POSITION_RECONCILIATION_REQUIRED')
        available=Decimal(0)
        unsettled=[]
        for lot in lots:
            opened=lot['execution_session'].isoformat()
            if opened>session:
                raise ValueError('PAPER_POSITION_SESSION_IN_FUTURE')
            if config.settlement_sessions==0 or opened<session:
                available+=lot['remaining_quantity']
            else:
                unsettled.append((opened,lot['remaining_quantity']))
        return Account(number(balance['available_cash']),quantity,available,tuple(unsettled),session),position,lots

    async def fill_order(self,connection,order_id,bar,*,previous_close,suppress_buy=False):
        if not connection.is_in_transaction():
            raise ValueError('Paper ledger requires an active transaction')
        with localcontext() as arithmetic:
            arithmetic.prec=128
            return await self._fill(connection,order_id,bar,previous_close,suppress_buy)

    async def _fill(self,connection,order_id,bar,previous_close,suppress_buy):
        row=await self.order(connection,order_id)
        config,context=self.configuration(row)
        total_requested=number(row['quantity'])
        if total_requested<=0 or total_requested>config.maximum_order_quantity or (row['side']=='BUY' and total_requested%config.quantity_step):
            raise ValueError('PAPER_INVALID_REQUESTED_QUANTITY')
        bar_hash=execution_hash(bar.to_dict())
        previous=await connection.fetchrow("""select * from trading.paper_execution_decisions where order_id=$1::uuid
            and provider_id=$2 and timeframe=$3 and open_time=$4""",order_id,bar.source.provider_id,bar.timeframe.value,bar.open_time)
        if previous:
            return self._replay(previous,bar,bar_hash)
        if row['status'] not in {'ACCEPTED','PARTIALLY_FILLED'}:
            return {'replayed':False,'receipt':None,'reason':'ORDER_TERMINAL'}
        if row['broker_id']=='workflow_bundle_paper_v1':
            from platforms.data_hub.application.data_policy import resolve_profile
            await resolve_profile(connection,context['provider_id'],'EQUITY')
            marker=context['workflow_bundle_target']
            bundle=await connection.fetchval('select bundle_id from workflow.paper_bindings where binding_id=$1::uuid',marker['binding_id'])
            if bundle is None:raise ValueError('WORKFLOW_PAPER_BINDING_NOT_FOUND')
            await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','workflow-bundle-authority:'+str(bundle))
        session=await paper_session(connection,bar,context)
        if context.get('pa_plan') and row['source_type']!='PROTECTION':
            # Execution/revocation take policy before account/order locks. Keep
            # matching in the same order, including cancellation FK checks.
            # Source profile comes first, as in the closed-bar dispatcher.
            from platforms.workflow_hub.application.pa_order_context import lock_policy
            await lock_policy(connection,context['pa_plan']['plan_id'])
        account_row=await connection.fetchrow("select state,base_currency from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for update",row['account_id'],LOCAL_TENANT_ID)
        if account_row is None or account_row['state']!='ACTIVE' or account_row['base_currency']!='CNY':
            raise ValueError('PAPER_ACCOUNT_NOT_ACTIVE')
        # A blocked account lock may cross a source permission expiry.
        await paper_session(connection,bar,context)
        locked=await self.order(connection,order_id,lock=True)
        if locked['account_id']!=row['account_id']:
            raise ValueError('PAPER_ACCOUNT_CHANGED')
        row=locked
        config,context=self.configuration(row)
        previous=await connection.fetchrow("""select * from trading.paper_execution_decisions where order_id=$1::uuid
            and provider_id=$2 and timeframe=$3 and open_time=$4""",order_id,bar.source.provider_id,bar.timeframe.value,bar.open_time)
        if previous:
            return self._replay(previous,bar,bar_hash)
        if row['status'] not in {'ACCEPTED','PARTIALLY_FILLED'}:
            return {'replayed':False,'receipt':None,'reason':'ORDER_TERMINAL'}
        policy=await connection.fetchval('select rules from trading.paper_execution_profiles where account_id=$1::uuid and revision=$2',row['account_id'],row['execution_profile_revision'])
        if context.get('pa_plan') and row['source_type']!='PROTECTION':
            # A replay of a pre-submission bar must not cancel the live plan.
            if row['submitted_at']>bar.open_time:
                return {'replayed':False,'receipt':None,'reason':'NOT_NEXT_ELIGIBLE_BAR'}
            from platforms.workflow_hub.application.pa_close_boundary import STALE, TIMEOUT
            from platforms.workflow_hub.application.pa_order_context import fill_denial
            denial=await fill_denial(connection,row,bar)
            if denial==STALE:
                return {'replayed':False,'receipt':None,'reason':denial}
            if denial:
                at=await connection.fetchval('select clock_timestamp()') if denial==TIMEOUT else bar.close_time
                await self._change(connection,order_id,'CANCELLED','order.cancelled',{'reason':denial},at)
                return {'replayed':False,'receipt':None,'reason':denial}
        if policy is None or execution_hash(decoded(policy))!=row['execution_config_hash']:
            raise ValueError('PAPER_REGISTERED_PROFILE_CHANGED')
        clock=await connection.fetchrow('select * from trading.paper_position_clock where account_id=$1::uuid and instrument_id=$2',row['account_id'],bar.instrument_id)
        if clock and (clock['last_open_time']>bar.open_time or clock['trading_session']>date.fromisoformat(session)):
            raise ValueError('PAPER_OUT_OF_ORDER_FACT')
        if await connection.fetchval("""select exists(select 1 from trading.paper_execution_decisions
            where account_id=$1::uuid and provider_id=$2 and instrument_id=$3 and timeframe=$4 and open_time=$5
              and (bar_revision<>$6 or bar_hash<>$7))""",row['account_id'],bar.source.provider_id,bar.instrument_id,
            bar.timeframe.value,bar.open_time,bar.revision,bar_hash):
            raise ValueError('PAPER_ACCOUNT_BAR_IDENTITY_CONFLICT')
        if previous_close is not None:
            previous_price=number(previous_close)
            if previous_price<=0:
                raise ValueError('PAPER_INVALID_PREVIOUS_CLOSE')
            lower=rounded(previous_price*(1-config.price_limit_rate),config.price_tick)
            upper=rounded(previous_price*(1+config.price_limit_rate),config.price_tick)
            if number(bar.low)<lower or number(bar.high)>upper:
                raise ValueError('PAPER_BAR_OUTSIDE_DECLARED_PRICE_BANDS')
        quote=decoded(row['quote_snapshot'])
        protected=context.get('protection')
        origin=None
        trigger=None
        reason=None
        timing='OPEN'
        bundle_order=row['broker_id']=='workflow_bundle_paper_v1'
        if bundle_order:
            from platforms.workflow_hub.application.paper_order_context import validate_bundle_fill
            account,position,lots=await self.load_account(connection,row['account_id'],bar.instrument_id,session,config)
            planned=await validate_bundle_fill(connection,row,bar,account,config)
            trigger=number(planned['trigger_price']) if planned['trigger_price'] is not None else None
            reason=planned['trigger_reason'];timing=planned['timing']
        elif protected:
            if row['side']!='SELL' or row['order_type']!='MARKET':
                raise ValueError('PAPER_PROTECTION_REQUIRES_MARKET_SELL')
            rule=await connection.fetchrow("""select * from trading.protective_exit_rules where protective_exit_id=$1::uuid
                and account_id=$2::uuid and exit_order_id=$3::uuid and state='EXIT_PENDING' for update""",protected['rule_id'],row['account_id'],order_id)
            if rule is None or rule['created_at']>bar.open_time or str(rule['origin_order_id'])!=protected['origin_order_id']:
                raise ValueError('PAPER_PROTECTION_OWNERSHIP_MISMATCH')
            origin=rule['origin_order_id']
            if protected['trigger_bar_open']==bar.open_time.isoformat():
                trigger,reason=protective_exit(bar=bar.to_dict(),stop_loss=rule['stop_loss_price'],take_profit=rule['take_profit_price'])
                if trigger is None or trigger!=number(protected['trigger_price']) or reason!=protected['trigger_reason']:
                    raise ValueError('PAPER_PROTECTION_TRIGGER_MISMATCH')
                timing='OPEN' if reason.endswith('GAP') else 'INTRABAR_UNORDERED'
            else:
                reason='PROTECTION_REMAINDER'
        else:
            intent=intent_from_record(row)
            if row['submitted_at']>bar.open_time or intent.quote.observed_at>=bar.open_time:
                return {'replayed':False,'receipt':None,'reason':'NOT_NEXT_ELIGIBLE_BAR'}
        if not bundle_order:account,position,lots=await self.load_account(connection,row['account_id'],bar.instrument_id,session,config)
        progress=await connection.fetchrow('select * from trading.paper_order_progress where order_id=$1::uuid',order_id)
        filled=progress['filled_quantity'] if progress else Decimal(0)
        fee_state=FeeProgress(progress['cumulative_notional'],progress['cumulative_commission'],progress['cumulative_tax'],row['side']) if progress else FeeProgress()
        actual=await connection.fetchrow('''select coalesce(sum(quantity),0) as quantity,
            coalesce(sum(round(quantity*price*$2::numeric/$3::numeric)*$3::numeric),0) as notional,
            coalesce(sum(fee),0) as fees from trading.fills where order_id=$1::uuid''',order_id,config.contract_multiplier,config.cash_precision)
        if (actual['quantity']!=filled or actual['notional']!=fee_state.notional
                or actual['fees']!=fee_state.commission+fee_state.tax
                or fee_state.commission!=(rounded(max(config.minimum_commission,fee_state.notional*config.commission_rate),config.cash_precision) if filled else Decimal(0))
                or fee_state.tax!=(rounded(fee_state.notional*config.sell_tax_rate,config.cash_precision) if row['side']=='SELL' else Decimal(0))):
            raise ValueError('PAPER_PERSISTENT_FEE_PROGRESS_MISMATCH')
        wanted=number(row['quantity'])-filled
        if wanted<=0:
            raise ValueError('PAPER_ORDER_PROGRESS_MISMATCH')
        participation=await connection.fetchrow("""select coalesce(sum(filled_quantity),0) as used,min(participation_limit) as minimum
            from trading.paper_execution_decisions where account_id=$1::uuid and provider_id=$2 and instrument_id=$3
              and timeframe=$4 and open_time=$5""",row['account_id'],bar.source.provider_id,bar.instrument_id,bar.timeframe.value,bar.open_time)
        cap=min(config.maximum_volume_participation,participation['minimum'] or config.maximum_volume_participation)
        volume=number(bar.volume) if bar.volume is not None else Decimal(0)
        desired=min(wanted,max(Decimal(0),volume*cap-participation['used']),config.maximum_order_quantity)
        if origin is not None:
            desired=min(desired,sum((lot['remaining_quantity'] for lot in lots if lot['origin_order_id']==origin
                and (not config.settlement_sessions or lot['execution_session']<date.fromisoformat(session))),Decimal(0)))
        price,price_reason=fill_price(side=row['side'],order_type=row['order_type'],bar=bar.to_dict(),config=config,
            limit_price=row['limit_price'],previous_close=previous_close,trigger_price=trigger)
        quantity=Decimal(0)
        if row['side']=='BUY' and (suppress_buy or await connection.fetchval("select exists(select 1 from trading.protective_exit_rules where account_id=$1::uuid and instrument_id=$2 and state='EXIT_PENDING')",row['account_id'],bar.instrument_id)):
            price_reason='PROTECTION_EXIT_PRIORITY' if suppress_buy else 'PROTECTION_EXIT_PENDING'
            price=None
        risk_check=None;risk_denial=None
        if price is not None and context.get('pa_plan') and row['source_type']=='AGENT' and row['side']=='BUY':
            from platforms.workflow_hub.application.pa_order_context import check_fill_risk
            risk_check=await check_fill_risk(connection,row,price,fee_state,filled,config)
            if risk_check and not risk_check['allowed']:
                risk_denial=risk_check['reason'];price_reason=risk_denial;price=None
        if price is not None:
            quantity=affordable_buy(account.cash,desired,price,config,progress=fee_state) if row['side']=='BUY' else sellable_quantity(desired,account,config)
            if not quantity:
                price_reason=('VOLUME_PARTICIPATION_EXHAUSTED' if desired<=0 else
                    'INSUFFICIENT_CASH_OR_BUY_LOT' if row['side']=='BUY' else
                    'NO_SETTLED_AVAILABLE_QUANTITY' if not account.available else 'SELL_LOT_CONSTRAINT')
            elif row['side']=='SELL' and not can_settle_sell(account.cash,quantity,price,config,progress=fee_state):
                quantity=Decimal(0)
                price_reason='INSUFFICIENT_CASH_FOR_SELL_FEES'
        receipt={'version':'paper-ledger-v1','order_id':order_id,'account_id':str(row['account_id']),
            'provider_id':bar.source.provider_id,'instrument_id':bar.instrument_id,'timeframe':bar.timeframe.value,
            'execution_bar_open':bar.open_time.isoformat(),'bar_revision':bar.revision,'bar_hash':bar_hash,
            'execution_config_hash':row['execution_config_hash'],'execution_context_hash':row['execution_context_hash'],
            'session':session,'requested_remaining':str(wanted),'quantity':'0','fees':'0','reason':price_reason,
            'execution_at':bar.open_time.isoformat() if timing=='OPEN' else None,'timing':timing,
            'previous_close':str(previous_close) if previous_close is not None else None}
        if risk_check is not None:receipt['pa_risk_check']=risk_check
        next_account=account
        updated_fee=fee_state
        fill_id=None
        if quantity:
            validate_order_quantity(row['side'],quantity,account,config)
            next_account,updated_fee,transition=apply_fill(account,side=row['side'],quantity=quantity,price=price,config=config,progress=fee_state)
            receipt.update(transition,reason=reason or 'ORDER',quantity_policy='REDUCED_BY_CONSTRAINT' if quantity<wanted else 'AS_REQUESTED')
            fill_id=await self._record_fill(connection,row,bar,session,config,account,next_account,position,lots,quantity,price,
                number(transition['notional']),number(transition['fees']),origin,timing)
            filled+=quantity
        else:
            receipt.update(reason=price_reason or 'CASH_LOT_LIQUIDITY_OR_SETTLEMENT_CONSTRAINT',
                cash_before=str(account.cash),cash_after=str(account.cash),quantity_before=str(account.quantity),
                quantity_after=str(account.quantity),available_after=str(account.available))
        await connection.execute("""insert into trading.paper_order_progress(order_id,filled_quantity,cumulative_notional,
            cumulative_commission,cumulative_tax) values($1::uuid,$2,$3,$4,$5) on conflict(order_id) do update
            set filled_quantity=$2,cumulative_notional=$3,cumulative_commission=$4,cumulative_tax=$5,updated_at=clock_timestamp()""",
            order_id,filled,updated_fee.notional,updated_fee.commission,updated_fee.tax)
        state='FILLED' if filled==number(row['quantity']) else 'PARTIALLY_FILLED' if filled else row['status']
        if fill_id:
            await self._change(connection,order_id,state,'order.filled' if state=='FILLED' else 'order.partially_filled',
                {'fill_id':fill_id,**receipt},bar.close_time)
        cancel=(bool(risk_denial) or row['time_in_force']=='DAY' or (row['side']=='SELL' and next_account.quantity==0)) and filled<number(row['quantity'])
        if cancel:
            state='CANCELLED'
            await self._change(connection,order_id,state,'order.cancelled',{'reason':risk_denial or ('DAY_REMAINDER' if row['time_in_force']=='DAY' else 'POSITION_EXHAUSTED'),
                'unfilled_quantity':str(number(row['quantity'])-filled)},bar.close_time)
        if row['side']=='SELL' and quantity:
            await self._sync_protection(connection,row,bar)
        receipt.update(state=state,fill_id=fill_id,cumulative_filled_quantity=str(filled),
            cumulative_commission=str(updated_fee.commission),cumulative_tax=str(updated_fee.tax))
        await connection.execute("""insert into trading.paper_execution_decisions(order_id,account_id,provider_id,instrument_id,
            timeframe,open_time,bar_revision,bar_hash,fill_id,filled_quantity,participation_limit,receipt_hash,receipt)
            values($1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8,$9::uuid,$10,$11,$12,$13::jsonb)""",order_id,row['account_id'],
            bar.source.provider_id,bar.instrument_id,bar.timeframe.value,bar.open_time,bar.revision,bar_hash,fill_id,quantity,cap,
            execution_hash(receipt),json.dumps(receipt))
        await connection.execute("""insert into trading.paper_position_clock(account_id,instrument_id,last_open_time,trading_session)
            values($1::uuid,$2,$3,$4) on conflict(account_id,instrument_id) do update set last_open_time=$3,trading_session=$4""",
            row['account_id'],bar.instrument_id,bar.open_time,date.fromisoformat(session))
        return {'replayed':False,'receipt':receipt}

    @staticmethod
    def _replay(previous,bar,bar_hash):
        receipt=decoded(previous['receipt'])
        if previous['bar_revision']!=bar.revision or previous['bar_hash']!=bar_hash or execution_hash(receipt)!=previous['receipt_hash']:
            raise ValueError('PAPER_DECISION_IDENTITY_CONFLICT')
        return {'replayed':True,'receipt':receipt}

    async def _record_fill(self,connection,row,bar,session,config,before,after,position,lots,quantity,price,notional,fees,origin,timing):
        fill_id=new_uuid7()
        await connection.execute("""insert into trading.fills(fill_id,order_id,instrument_id,quantity,price,fee,currency,
            market_revision,filled_at,execution_bar_open,execution_at,execution_timing) values($1::uuid,$2::uuid,$3,$4,$5,$6,
            'CNY',$7,$8,$9,$10,$11)""",fill_id,row['order_id'],bar.instrument_id,quantity,price,fees,bar.revision,bar.close_time,
            bar.open_time,bar.open_time if timing=='OPEN' else None,timing)
        await connection.execute("""insert into trading.paper_fill_observations(fill_id,tenant_id,provider_id,instrument_id,timeframe,
            bar_open_time,bar_close_time) values($1::uuid,$2::uuid,$3,$4,$5,$6,$7)""",fill_id,LOCAL_TENANT_ID,
            bar.source.provider_id,bar.instrument_id,bar.timeframe.value,bar.open_time,bar.close_time)
        average=Decimal(position['average_open_price']) if position and position['average_open_price'] is not None else Decimal(0)
        if not average.is_finite() or abs(average)>Decimal('1e28') or len(average.as_tuple().digits)>128:
            raise ValueError('PAPER_AVERAGE_COST_OUT_OF_RANGE')
        realized=number(position['realized_pnl']) if position else Decimal(0)
        if row['side']=='BUY':
            average=(average*before.quantity+price*quantity)/after.quantity
            await connection.execute("""insert into trading.position_lots(lot_id,account_id,instrument_id,open_fill_id,
                remaining_quantity,open_price,opened_at,side,execution_session,execution_version)
                values($1::uuid,$2::uuid,$3,$4::uuid,$5,$6,$7,'BUY',$8,$9)""",new_uuid7(),row['account_id'],bar.instrument_id,
                fill_id,quantity,price,bar.close_time,date.fromisoformat(session),config.version)
        else:
            realized=rounded(realized+quantity*(price-average)*config.contract_multiplier,config.cash_precision)
            remaining=quantity
            for lot in lots:
                if origin is not None and lot['origin_order_id']!=origin:
                    continue
                if config.settlement_sessions and lot['execution_session']>=date.fromisoformat(session):
                    continue
                consumed=min(remaining,lot['remaining_quantity'])
                if consumed:
                    await connection.execute("update trading.position_lots set remaining_quantity=remaining_quantity-$2,closed_at=case when remaining_quantity=$2 then $3::timestamptz else null end where lot_id=$1::uuid",lot['lot_id'],consumed,bar.close_time)
                    remaining-=consumed
                if not remaining:
                    break
            if remaining:
                raise ValueError('PAPER_SETTLED_LOT_ALLOCATION_MISMATCH')
            if after.quantity==0:
                average=None
        await connection.execute("""insert into trading.positions(account_id,instrument_id,net_quantity,average_open_price,realized_pnl)
            values($1::uuid,$2,$3,$4,$5) on conflict(account_id,instrument_id) do update set net_quantity=$3,average_open_price=$4,realized_pnl=$5,updated_at=clock_timestamp()""",
            row['account_id'],bar.instrument_id,after.quantity,average,realized)
        for kind,amount in (('FILL',-notional if row['side']=='BUY' else notional),('FEE',-fees)):
            if amount or kind=='FILL':
                await connection.execute("""insert into trading.cash_ledger_entries(entry_id,account_id,currency,entry_type,amount,
                    reference_type,reference_id,occurred_at) values($1::uuid,$2::uuid,'CNY',$3,$4,'FILL',$5,$6)""",
                    new_uuid7(),row['account_id'],kind,amount,fill_id,bar.close_time)
        await connection.execute("update trading.account_balances set available_cash=$2,updated_at=clock_timestamp() where account_id=$1::uuid and currency='CNY'",row['account_id'],after.cash)
        if row['side']=='BUY' and (row['stop_loss_price'] is not None or row['take_profit_price'] is not None):
            old=await connection.fetchrow('select state from trading.protective_exit_rules where origin_order_id=$1::uuid for update',row['order_id'])
            if old and old['state']!='V1_ACTIVE':
                raise ValueError('PAPER_COMPLETED_PROTECTION_CANNOT_REOPEN')
            await connection.execute("""insert into trading.protective_exit_rules(protective_exit_id,tenant_id,account_id,instrument_id,
                origin_order_id,entry_side,remaining_quantity,stop_loss_price,take_profit_price,state,created_at)
                values($1::uuid,$2::uuid,$3::uuid,$4,$5::uuid,'BUY',$6,$7,$8,'V1_ACTIVE',$9) on conflict(origin_order_id)
                do update set remaining_quantity=trading.protective_exit_rules.remaining_quantity+excluded.remaining_quantity""",
                new_uuid7(),LOCAL_TENANT_ID,row['account_id'],bar.instrument_id,row['order_id'],quantity,row['stop_loss_price'],row['take_profit_price'],bar.close_time)
        return fill_id

    async def _change(self,connection,order_id,state,kind,payload,at):
        sequence=await connection.fetchval('select coalesce(max(sequence),0)+1 from trading.order_events where order_id=$1::uuid',order_id)
        await connection.execute("update trading.orders set status=$2,completed_at=case when $2 in ('FILLED','CANCELLED') then $3::timestamptz else null end,updated_at=clock_timestamp() where order_id=$1::uuid",order_id,state,at)
        if state=='CANCELLED':
            await connection.execute("update trading.order_intents set state='CANCELLED',updated_at=clock_timestamp() where order_intent_id=(select order_intent_id from trading.orders where order_id=$1::uuid)",order_id)
        await connection.execute("insert into trading.order_events(order_id,sequence,event_id,event_type,payload,occurred_at) values($1::uuid,$2,$3::uuid,$4,$5::jsonb,$6)",order_id,sequence,new_uuid7(),kind,json.dumps(payload),at)
        await connection.execute("insert into core.audit_events(audit_id,tenant_id,aggregate_type,aggregate_id,event_type,payload) values($1::uuid,$2::uuid,'order',$3,$4,$5::jsonb)",new_uuid7(),LOCAL_TENANT_ID,order_id,kind,json.dumps(payload))
        await self.outbox.append(EventEnvelope.create('trading.order.changed.v1',{'order_id':order_id,'sequence':sequence,'status':state},
            dedup_key=f'{order_id}:{sequence}',tenant_id=LOCAL_TENANT_ID),aggregate_type='order',aggregate_id=order_id,connection=connection)

    async def _sync_protection(self,connection,row,bar):
        rules=await connection.fetch("select * from trading.protective_exit_rules where account_id=$1::uuid and instrument_id=$2 and state in ('V1_ACTIVE','EXIT_PENDING') for update",row['account_id'],bar.instrument_id)
        for rule in rules:
            remaining=await connection.fetchval("""select coalesce(sum(l.remaining_quantity),0) from trading.position_lots l
                join trading.fills f on f.fill_id=l.open_fill_id where f.order_id=$1::uuid""",rule['origin_order_id'])
            state=rule['state'] if remaining else 'TRIGGERED' if rule['exit_order_id']==row['order_id'] else 'CANCELLED'
            await connection.execute("update trading.protective_exit_rules set remaining_quantity=$2::numeric,state=$3,triggered_at=case when $2::numeric=0 then $4::timestamptz else triggered_at end where protective_exit_id=$1::uuid",rule['protective_exit_id'],remaining,state,bar.close_time)
            if not remaining:
                for identity in (rule['origin_order_id'],rule['exit_order_id']):
                    if identity is None or identity==row['order_id']:
                        continue
                    status=await connection.fetchval('select status from trading.orders where order_id=$1::uuid for update',identity)
                    if status in {'ACCEPTED','PARTIALLY_FILLED'}:
                        await self._change(connection,str(identity),'CANCELLED','order.cancelled',{'reason':'PROTECTED_POSITION_CLOSED'},bar.close_time)
