"""F2 research-only PIT panels; no publication, trading or provider calls."""
from collections import defaultdict
from decimal import Decimal
import math
from typing import Literal
from pydantic import AwareDatetime, Field, StrictBool, model_validator, field_validator
from platforms.factor_hub.domain.mining_contracts import Contract, canonical_hash
from platforms.factor_hub.domain.registry import validate_formula_definition
from platforms.factor_hub.domain.formula_evaluator import evaluate_formula
from platforms.factor_hub.domain.evaluation import time_series_ic


class Session(Contract):
    close_at: AwareDatetime
    decision_at: AwareDatetime

    @model_validator(mode='after')
    def closed(self):
        if self.close_at > self.decision_at: raise ValueError('Decision precedes closed session')
        return self


class Membership(Contract):
    instrument_id: str = Field(min_length=5,max_length=160)
    effective_at: AwareDatetime
    known_at: AwareDatetime
    active: StrictBool


class Classification(Contract):
    instrument_id: str = Field(min_length=5,max_length=160)
    effective_at: AwareDatetime
    known_at: AwareDatetime
    industry: str = Field(min_length=1,max_length=80)
    free_float_market_cap: Decimal = Field(gt=0,le=Decimal('1e30'),allow_inf_nan=False)

    @field_validator('free_float_market_cap',mode='before')
    @classmethod
    def exact_input(cls,value):
        if isinstance(value,(float,bool)): raise ValueError('Use decimal strings for financial inputs')
        return value


class Price(Contract):
    instrument_id: str = Field(min_length=5,max_length=160)
    close_at: AwareDatetime
    available_at: AwareDatetime
    close: Decimal = Field(gt=0,le=Decimal('1e20'),allow_inf_nan=False)
    volume: Decimal | None = Field(default=None,ge=0,le=Decimal('1e30'),allow_inf_nan=False)

    @field_validator('close','volume',mode='before')
    @classmethod
    def exact_input(cls,value):
        if isinstance(value,(float,bool)): raise ValueError('Use decimal strings for financial inputs')
        return value

    @model_validator(mode='after')
    def closed(self):
        if self.available_at < self.close_at: raise ValueError('Closed price cannot be known before close')
        return self


class PanelInput(Contract):
    schema_version: Literal['factor-panel.v1'] = 'factor-panel.v1'
    dataset_kind: Literal['SYNTHETIC_TECHNICAL_TEST']
    source_label: str = Field(min_length=5,max_length=160)
    universe_version: str = Field(min_length=1,max_length=100)
    sessions: tuple[Session,...] = Field(min_length=4,max_length=300)
    membership: tuple[Membership,...] = Field(min_length=1,max_length=1000)
    classifications: tuple[Classification,...] = Field(min_length=1,max_length=10000)
    prices: tuple[Price,...] = Field(min_length=4,max_length=10000)
    formula: dict

    @model_validator(mode='after')
    def bounded_panel(self):
        validate_formula_definition(self.formula)
        if any(a.close_at>=b.close_at or a.decision_at>=b.close_at for a,b in zip(self.sessions,self.sessions[1:])):
            raise ValueError('Sessions must be ordered with nonoverlapping decisions')
        instruments={row.instrument_id for row in self.membership}
        if len(instruments)>32 or len(instruments)*len(self.sessions)>5000:
            raise ValueError('Panel point budget exceeded')
        for items,fields in ((self.membership,('instrument_id','effective_at','known_at')),
                (self.classifications,('instrument_id','effective_at','known_at')),
                (self.prices,('instrument_id','close_at','available_at'))):
            keys=[tuple(getattr(row,key) for key in fields) for row in items]
            if len(keys)!=len(set(keys)): raise ValueError('Ambiguous duplicate PIT revision')
            if any(row.instrument_id not in instruments for row in items): raise ValueError('Unknown universe instrument')
        if any(row.close_at not in {s.close_at for s in self.sessions} for row in self.prices):
            raise ValueError('Price outside explicit panel sessions')
        return self


def asof(items,session):
    eligible=[row for row in items if row.effective_at<=session.close_at and row.known_at<=session.decision_at]
    return max(eligible,key=lambda row:(row.effective_at,row.known_at)) if eligible else None


def neutralize(rows):
    """Industry fixed effects plus log-cap by Frisch-Waugh-Lovell, per date."""
    eligible=[row for row in rows if row['raw_factor'] is not None and row['industry'] is not None and row['market_cap'] is not None]
    groups=defaultdict(list)
    for row in eligible: groups[row['industry']].append(row)
    centered=[]
    for group in groups.values():
        mx=math.fsum(math.log(float(row['market_cap'])) for row in group)/len(group)
        my=math.fsum(row['raw_factor'] for row in group)/len(group)
        centered.extend((row,math.log(float(row['market_cap']))-mx,row['raw_factor']-my) for row in group)
    denominator=math.fsum(x*x for _,x,_ in centered)
    beta=math.fsum(x*y for _,x,y in centered)/denominator if denominator>1e-20 else 0.0
    for row,x,y in centered: row['neutral_factor']=y-beta*x
    return {'version':'industry-logcap-fwl-v1','fitted_rows':len(centered),'cap_slope':beta,
        'cap_status':'FITTED' if denominator>1e-20 else 'CONSTANT_WITHIN_INDUSTRY'}


def materialize(request: PanelInput):
    members=defaultdict(list);facts=defaultdict(list);prices=defaultdict(list)
    for row in request.membership: members[row.instrument_id].append(row)
    for row in request.classifications: facts[row.instrument_id].append(row)
    for row in request.prices: prices[(row.instrument_id,row.close_at)].append(row)
    output=[]
    for index,session in enumerate(request.sessions):
        rows=[]
        for instrument in sorted(members):
            member=asof(members[instrument],session)
            if not member or not member.active: continue
            fact=asof(facts[instrument],session)
            history=[];current=None
            for prior in request.sessions[:index+1]:
                candidates=[p for p in prices[(instrument,prior.close_at)] if p.available_at<=session.decision_at]
                price=max(candidates,key=lambda p:p.available_at) if candidates else None
                history.append({'close':str(price.close) if price else None,'volume':str(price.volume) if price and price.volume is not None else None})
                if prior==session: current=price
            values=evaluate_formula(request.formula,tuple(history))
            factor=values.values[-1] if len(history)>=values.warmup and all(row['close'] is not None for row in history[-values.warmup:]) else None
            rows.append({'instrument_id':instrument,'close_at':session.close_at.isoformat(),'decision_at':session.decision_at.isoformat(),
                'close':str(current.close) if current else None,'raw_factor':factor, 'neutral_factor':None,
                'industry':fact.industry if fact else None,'market_cap':str(fact.free_float_market_cap) if fact else None,
                'missing_price':current is None,'missing_classification':fact is None,
                'membership_known_at':member.known_at.isoformat(),'classification_known_at':fact.known_at.isoformat() if fact else None,
                'price_available_at':current.available_at.isoformat() if current else None})
        fit=neutralize(rows)
        output.append({'close_at':session.close_at.isoformat(),'rows':rows,'neutralization':fit})
    return {'schema_version':'factor-panel-materialization.v1','dataset_kind':request.dataset_kind,
        'source_label':request.source_label,'universe_version':request.universe_version,
        'input_hash':canonical_hash(request.model_dump(mode='json')),'formula_hash':canonical_hash(request.formula),
        'sessions':output,'publication_eligible':False,'validation_scope':'SYNTHETIC_PIT_CONTRACT_ONLY'}


def cross_sectional_report(panel,request):
    if (panel.get('input_hash')!=canonical_hash(request.model_dump(mode='json'))
            or panel.get('formula_hash')!=canonical_hash(request.formula)):
        raise ValueError('Panel and evaluation inputs differ')
    # Labels use the next explicit session and its own visibility cutoff. They
    # never enter materialization, membership selection or neutralization fits.
    output=[]
    for index,current in enumerate(panel['sessions']):
        following=request.sessions[index+1] if index+1<len(request.sessions) else None
        labels=[];values=[];instruments=[]
        for row in current['rows']:
            future=[p for p in request.prices if following and p.instrument_id==row['instrument_id'] and p.close_at==following.close_at and p.available_at<=following.decision_at]
            price=max(future,key=lambda p:p.available_at) if future else None
            labels.append(float(price.close/Decimal(row['close'])-1) if price and row['close'] else None)
            values.append(row['neutral_factor']);instruments.append(row['instrument_id'])
        metric=time_series_ic(values,labels,list(range(len(values))),minimum_pairs=4)
        output.append({'close_at':current['close_at'],'metric_scope':'CROSS_SECTIONAL','status':metric['status'],
            'pearson_ic':metric['time_series_pearson_ic'],'rank_ic':metric['time_series_spearman_ic'],
            'paired_instruments':[instruments[i] for i in metric['indices']], 'eligible_members':len(instruments),
            'missing_label_count':sum(value is None for value in labels)})
    valid=[row['rank_ic'] for row in output if row['rank_ic'] is not None]
    return {'schema_version':'factor-panel-evaluation.v1','input_hash':panel['input_hash'],
        'metric_scope':'CROSS_SECTIONAL','label':'NEXT_SESSION_CLOSE_RETURN_NOT_EXECUTABLE_PNL',
        'rank_ic_mean':math.fsum(valid)/len(valid) if valid else None,'computable_dates':len(valid),
        'dates':output,'publication_eligible':False,'validation_scope':'SYNTHETIC_PIT_CONTRACT_ONLY'}
