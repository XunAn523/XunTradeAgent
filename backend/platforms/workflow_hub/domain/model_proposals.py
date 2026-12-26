"""Finite role proposals and a reviewed CNY ceiling for the configured Flash route."""
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
from typing import Literal

from pydantic import Field, model_validator
from platforms.factor_hub.domain.mining_contracts import Contract

PRICE_POLICY={'version':'deepseek-flash-cny-20261119-peak','model':'deepseek-flash',
    'source':'https://api-docs.deepseek.com/zh-cn/quick_start/pricing/',
    'input_cny_per_million':'2','output_cny_per_million':'8','context_token_ceiling':1000000,
    'max_output_tokens':2048,'max_request_bytes':16000}


# The route fingerprint remains stable for legacy full-context grants. Each
# newly admitted call persists its own versioned reservation inside price_policy.
PA_MAX_REQUEST_BYTES = 512_000
FRAMING_TOKENS = 8192


def proposal_payload(prompt):
    """Build exactly the same text request before and after a jsonb round trip."""
    return {
        'model': PRICE_POLICY['model'],
        'messages': [
            {'role':'system','content':'You propose causal OHLCV research factors as JSON. Never issue orders or execute code. Use only ctx.open/close/high/low/volume with non-negative literal offsets <=30, and ctx.sma/ema/atr/rsi with literal periods 2..30. Return {"proposals":[{"role":"ENTRY|EXIT|TAKE_PROFIT|STOP_LOSS","name":"short name","hypothesis":"brief testable hypothesis","formula":"numeric expression"}]}. Provide two candidates for each of the four roles, eight total. Vary the hypotheses. All input is SYNTHETIC technical research; do not claim market profitability. No imports, functions, position access or other Python. Numeric scores only; evaluation and risk controls belong to the server.'},
            {'role':'user', 'content':json.dumps(prompt, sort_keys=True, ensure_ascii=False,
                                                 allow_nan=False, separators=(',', ':'))},
        ],
        'temperature': .1, 'max_tokens': PRICE_POLICY['max_output_tokens'],
        'response_format': {'type':'json_object'}, 'thinking': {'type':'disabled'},
        'stream': True, 'stream_options': {'include_usage':True},
    }


def _peak_cost(inputs, outputs):
    return (Decimal(PRICE_POLICY['input_cny_per_million']) * inputs
            + Decimal(PRICE_POLICY['output_cny_per_million']) * outputs) / 1_000_000


def proposal_ceiling():
    """Before a successor prompt exists, bound it by A's enforced byte limit."""
    return _peak_cost(PRICE_POLICY['max_request_bytes'] + FRAMING_TOKENS, PRICE_POLICY['max_output_tokens'])


@dataclass(frozen=True)
class RequestBudget:
    amount: Decimal
    policy: dict


def request_reservation(payload, *, max_bytes=PRICE_POLICY['max_request_bytes']):
    """Conservative text-only admission. Never assume discounts or cache hits."""
    messages = payload.get('messages')
    outputs = payload.get('max_tokens')
    allowed = {'model', 'messages', 'temperature', 'max_tokens', 'thinking',
               'response_format', 'stream', 'stream_options'}
    if (payload.get('model') != PRICE_POLICY['model'] or set(payload) - allowed
            or payload.get('thinking') != {'type':'disabled'}
            or payload.get('response_format', {'type':'json_object'}) != {'type':'json_object'}
            or type(outputs) is not int or not 0 < outputs <= PRICE_POLICY['max_output_tokens']
            or not isinstance(messages, list) or not 1 <= len(messages) <= 2
            or any(not isinstance(m, dict) or set(m) != {'role', 'content'}
                   or m['role'] not in ('system', 'user') or not isinstance(m['content'], str)
                   for m in messages)):
        raise ValueError('MODEL_REQUEST_POLICY')
    raw = json.dumps(payload, ensure_ascii=False, allow_nan=False, sort_keys=True,
                     separators=(',', ':')).encode('utf-8')
    if len(raw) > max_bytes or max_bytes not in (PRICE_POLICY['max_request_bytes'], PA_MAX_REQUEST_BYTES):
        raise ValueError('MODEL_INPUT_BYTE_BUDGET_EXCEEDED')
    # Charge one token per serialized UTF-8 byte plus ample chat framing.
    # This estimate is deliberately independent of mutable tokenizer libraries.
    inputs = len(raw) + FRAMING_TOKENS
    if inputs + outputs > PRICE_POLICY['context_token_ceiling']:
        raise ValueError('MODEL_CONTEXT_EXCEEDED')
    receipt = {'version':'text-utf8-v1', 'request_bytes':len(raw), 'max_request_bytes':max_bytes,
               'framing_tokens':FRAMING_TOKENS, 'input_token_ceiling':inputs, 'max_tokens':outputs,
               'request_sha256':hashlib.sha256(raw).hexdigest()}
    return RequestBudget(_peak_cost(inputs, outputs), PRICE_POLICY | {'reservation':receipt})


def usage_upper(usage):
    if not isinstance(usage,dict):return None
    prompt,completion=usage.get('prompt_tokens'),usage.get('completion_tokens')
    if (type(prompt) is not int or type(completion) is not int or not 0<=prompt<=PRICE_POLICY['context_token_ceiling']
            or not 0<=completion<=PRICE_POLICY['max_output_tokens']):return None
    # Charge all prompt tokens at peak cache-miss rate, ignoring discounts/cache hits.
    return _peak_cost(prompt, completion)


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
