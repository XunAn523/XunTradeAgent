"""Strict v1 closed-bar references. Never select a different provider/revision."""
import hashlib
import json
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime,BaseModel,ConfigDict,Field,field_validator


def database_text(value):
    value.encode('utf-8')
    if '\x00' in value:
        raise ValueError('event text cannot contain a null character')
    return value


class ClosedBarReference(BaseModel):
    model_config=ConfigDict(extra='forbid')
    instrument_id:str=Field(min_length=1,max_length=160)
    timeframe:Literal['1m','5m','15m','30m','1h','4h','1d','1month']
    open_time:AwareDatetime
    revision:int=Field(strict=True,ge=1,le=2147483647)
    provider_id:str=Field(min_length=1,max_length=80)
    data_profile_id:UUID | None=None

    _text=field_validator('instrument_id','provider_id')(database_text)

    @field_validator('open_time',mode='before')
    @classmethod
    def explicit_timestamp(cls,value):
        if not isinstance(value,str):
            raise ValueError('wire timestamps must be timezone-aware strings')
        return value

    @field_validator('data_profile_id',mode='before')
    @classmethod
    def explicit_profile(cls,value):
        if value is None:
            raise ValueError('an explicit data_profile_id must be a UUID')
        return value


class ClosedBarEvent(BaseModel):
    model_config=ConfigDict(extra='forbid')
    event_id:UUID
    event_type:Literal['market.bar.closed.v1']
    schema_version:int=Field(strict=True,ge=1,le=1)
    occurred_at:AwareDatetime
    correlation_id:UUID
    causation_id:UUID | None=None
    dedup_key:str=Field(min_length=1,max_length=512)
    tenant_id:UUID | None=None
    payload:ClosedBarReference

    _text=field_validator('dedup_key')(database_text)

    @field_validator('occurred_at',mode='before')
    @classmethod
    def explicit_timestamp(cls,value):
        if not isinstance(value,str):
            raise ValueError('wire timestamps must be timezone-aware strings')
        return value

    @field_validator('tenant_id',mode='before')
    @classmethod
    def explicit_tenant(cls,value):
        if value is None:
            raise ValueError('an explicit tenant_id must be a UUID')
        return value


def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()


def decode_event(raw:bytes):
    if len(raw)>256*1024:
        raise ValueError('closed-bar envelope exceeds its byte budget')
    def unique(pairs):
        result={}
        for key,value in pairs:
            if key in result:
                raise ValueError('duplicate JSON fields are not supported')
            result[key]=value
        return result
    return ClosedBarEvent.model_validate(json.loads(raw,object_pairs_hook=unique))
