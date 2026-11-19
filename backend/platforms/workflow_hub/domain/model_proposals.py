"""Finite role proposals and a reviewed CNY ceiling for the configured Flash route."""
from decimal import Decimal, ROUND_UP
from typing import Literal

from pydantic import Field, model_validator
from platforms.factor_hub.domain.mining_contracts import Contract

PRICE_POLICY={'version':'deepseek-flash-cny-20261119-peak','model':'deepseek-flash',
    'source':'https://api-docs.deepseek.com/zh-cn/quick_start/pricing/',
    'input_cny_per_million':'2','output_cny_per_million':'8','context_token_ceiling':1000000,
    'max_output_tokens':2048,'max_request_bytes':16000}


def request_reservation():
    return ((Decimal(PRICE_POLICY['context_token_ceiling'])*2+Decimal(PRICE_POLICY['max_output_tokens'])*8)
            /1000000).quantize(Decimal('.01'),rounding=ROUND_UP)


def usage_upper(usage):
    if not isinstance(usage,dict):return None
    prompt,completion=usage.get('prompt_tokens'),usage.get('completion_tokens')
    if (type(prompt) is not int or type(completion) is not int or not 0<=prompt<=1000000
            or not 0<=completion<=PRICE_POLICY['max_output_tokens']):return None
    # Charge all prompt tokens at peak cache-miss rate, ignoring discounts/cache hits.
    return (Decimal(prompt)*2+Decimal(completion)*8)/1000000


class FactorProposal(Contract):
    role: Literal['ENTRY','EXIT','TAKE_PROFIT','STOP_LOSS']
    name: str = Field(min_length=1,max_length=80)
    hypothesis: str = Field(min_length=1,max_length=400)
    formula: str = Field(min_length=1,max_length=2000)


class ProposalBatch(Contract):
    proposals: tuple[FactorProposal,...] = Field(min_length=4,max_length=16)

    @model_validator(mode='after')
    def role_coverage(self):
        if {p.role for p in self.proposals}!={'ENTRY','EXIT','TAKE_PROFIT','STOP_LOSS'}:
            raise ValueError('Model proposals must cover all four trading roles')
        return self
