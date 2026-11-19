"""Wait for the exact fact, then commit Paper effects and delivery together."""
from dataclasses import dataclass
from datetime import datetime,timezone
from decimal import Decimal
import logging
from pathlib import Path
import traceback

from platforms.data_hub.application.data_policy import resolve_profile,profile_proof
from platforms.data_hub.domain.closed_bar_event import decode_event,digest
from platforms.data_hub.domain.data_use import DataUse,require_data_use,DataUseDeniedError
from platforms.shared.adapters.postgres.consumer_repository import TERMINAL
from platforms.shared.kernel.errors import TradingOrderValidationError


@dataclass(frozen=True)
class ConsumptionBudget:
    max_wait_seconds:int=120
    max_attempts:int=30
    fact_timeout_seconds:float=5
    preparation_timeout_seconds:float=10
    effect_timeout_seconds:float=15

    def __post_init__(self):
        if (type(self.max_wait_seconds) is not int or not 1<=self.max_wait_seconds<=300
                or type(self.max_attempts) is not int or not 1<=self.max_attempts<=100
                or not 0<self.fact_timeout_seconds<=30 or not 0<self.preparation_timeout_seconds<=15 or not 0<self.effect_timeout_seconds<=30):
            raise ValueError('invalid market consumption retry budget')


class ClosedBarConsumer:
    def __init__(self,*,repository,reader,matcher,budget=None,router=None):
        self.repository,self.reader,self.matcher=repository,reader,matcher
        self.budget=budget or ConsumptionBudget()
        self.router=router

    async def process(self,message):
        raw=message.value if isinstance(message.value,bytes) else b''
        reason=None
        event=None
        reference=None
        event_hash=scope_hash=reference_hash=None
        redact=False
        try:
            event=decode_event(raw)
            if message.topic!='market.bar.closed.v1':
                reason='TOPIC_CONTRACT_MISMATCH'
            elif event.tenant_id is not None and str(event.tenant_id)!=self.repository.tenant_id:
                reason='TENANT_SCOPE_MISMATCH'
                redact=True
            else:
                reference=event.payload.model_dump(mode='json',exclude_none=True)
                reference['open_time']=event.payload.open_time.astimezone(timezone.utc).isoformat()
                canonical=event.model_dump(mode='json',exclude_none=True)
                canonical.update(tenant_id=self.repository.tenant_id,payload=reference,
                    occurred_at=event.occurred_at.astimezone(timezone.utc).isoformat())
                event_hash=digest(canonical)
                slot={key:reference[key] for key in ('provider_id','instrument_id','timeframe','open_time')}
                scope_hash=digest(slot)
                reference_hash=digest(reference)
        except (ValueError,TypeError):
            reason='EVENT_SCHEMA_REJECTED'
        delivery=await self.repository.observe(topic=message.topic,partition=message.partition,offset=message.offset,raw=raw,
            event=event if not reason else None,event_hash=event_hash,scope_hash=scope_hash,reference_hash=reference_hash,
            reference=reference,reason=reason,redact=redact)
        if delivery['state'] in TERMINAL:
            return delivery
        duplicate=await self.repository.duplicate(delivery['delivery_id'])
        if duplicate:
            return duplicate
        try:
            require_data_use(event.payload.provider_id,DataUse.PAPER)
        except DataUseDeniedError:
            return await self.repository.quarantine(delivery['delivery_id'],'DATA_USE_DENIED')
        import asyncio
        try:
            history=await asyncio.wait_for(self.reader.read_closed_bars(provider_id=event.payload.provider_id,
                instrument_id=event.payload.instrument_id,timeframe=event.payload.timeframe,
                start_at=event.payload.open_time,end_at=event.payload.open_time,limit=1,revision=event.payload.revision),
                timeout=self.budget.fact_timeout_seconds)
        except Exception:
            return await self._wait(delivery,'FACT_STORE_UNAVAILABLE')
        if not history.bars:
            return await self._wait(delivery,'EXACT_FACT_NOT_READY')
        if len(history.bars)!=1:
            return await self.repository.quarantine(delivery['delivery_id'],'FACT_SCOPE_MISMATCH')
        bar=history.bars[0]
        invalid=verify_fact(bar,event.payload,now=await self.repository.now())
        if invalid=='FACT_QUALITY_NOT_READY':
            return await self._wait(delivery,invalid)
        if invalid:
            return await self.repository.quarantine(delivery['delivery_id'],invalid)
        prepared=None
        if self.router is not None:
            try:
                prepared=await asyncio.wait_for(self.router.prepare(bar),timeout=self.budget.preparation_timeout_seconds)
                if prepared is not None:
                    prepared={**prepared,'source_event_id':str(event.event_id),'correlation_id':str(event.correlation_id)}
            except Exception as error:
                logging.getLogger(__name__).warning('Paper strategy preparation will retry after %s',type(error).__name__)
                return await self._wait(delivery,'STRATEGY_HISTORY_OR_PREPARATION_NOT_READY')
        async def effects(connection):
            profile=await resolve_profile(connection,bar.source.provider_id,bar.instrument_id.split(':',1)[0])
            require_data_use(bar.source.provider_id,DataUse.PAPER,profile=profile)
            if event.payload.data_profile_id and str(profile['data_profile_id'])!=str(event.payload.data_profile_id):
                raise ValueError('event profile does not match its authorized source')
            count=await self.matcher.match_closed_bar(bar,connection=connection)
            routed=await self.router.route(connection,prepared,bar) if self.router is not None else None
            if routed is not None:count+=routed.get('additional_matched_count',0)
            frozen_bar=bar.to_dict()
            return {'matched_count':count,'bar_revision':bar.revision,'bar_hash':digest(frozen_bar),
                    'bar':frozen_bar,'data_use':profile_proof(profile),**({'strategy_signal':routed} if self.router is not None else {})}
        try:
            return await asyncio.wait_for(self.repository.apply(delivery['delivery_id'],effects),timeout=self.budget.effect_timeout_seconds)
        except DataUseDeniedError:
            return await self.repository.quarantine(delivery['delivery_id'],'DATA_USE_DENIED')
        except (ValueError,TradingOrderValidationError):
            return await self.repository.quarantine(delivery['delivery_id'],'MATCH_INPUT_REJECTED')
        except Exception as exc:
            logging.getLogger(__name__).warning('Paper matching retry: %s; frames=%s',type(exc).__name__,
                [(Path(frame.filename).name,frame.lineno,frame.name) for frame in traceback.extract_tb(exc.__traceback__)])
            return await self._wait(delivery,'MATCHING_RETRYABLE_FAILURE')

    async def _wait(self,delivery,reason):
        return await self.repository.wait(delivery['delivery_id'],reason=reason,
            max_seconds=self.budget.max_wait_seconds,max_attempts=self.budget.max_attempts)


def verify_fact(bar,reference,*,now=None):
    try:
        if (bar.source.provider_id!=reference.provider_id or bar.instrument_id!=reference.instrument_id
                or bar.timeframe.value!=reference.timeframe or bar.open_time!=reference.open_time
                or type(bar.revision) is not int or bar.revision!=reference.revision):
            return 'FACT_SCOPE_MISMATCH'
        if not bar.is_closed or bar.quality_status.value!='AVAILABLE':
            return 'FACT_QUALITY_NOT_READY'
        if bar.open_time.tzinfo is None or bar.close_time.tzinfo is None or bar.close_time<=bar.open_time or bar.close_time>(now or datetime.now(timezone.utc)):
            return 'INVALID_FACT_TIMELINE'
        prices=[Decimal(str(getattr(bar,name))) for name in ('open','high','low','close')]
        open_,high,low,close=prices
        if any(not value.is_finite() or value<=0 for value in prices) or low>min(open_,close) or high<max(open_,close):
            return 'INVALID_FACT_VALUES'
        volume=Decimal(str(bar.volume))
        if not volume.is_finite() or volume<0:
            return 'INVALID_FACT_VOLUME'
    except (AttributeError,ValueError,ArithmeticError):
        return 'INVALID_FACT_VALUES'
    return None
