import math
import pytest
from platforms.factor_hub.domain import alpha_qualified as q

def bars():
    return [{'open':str(10+i/10),'high':str(10.2+i/10),'low':str(9.8+i/10),'close':str(10+i/10),'volume':'10000'} for i in range(40)]

@pytest.mark.parametrize('program',[['RET'],['HL_RANGE','NEG'],['RET','HL_RANGE','ADD'],['RET','HL_RANGE','SUB'],['RET','RET','MUL','NEG']])
def test_every_qualified_program_is_prefix_causal_with_explicit_missing_mask(program):
    rows=bars();d=q.definition(program);full=q.evaluate(d,rows)
    assert full.values[0] is None and full.valid_mask[0] is False
    for cut in range(2,len(rows)):
        assert q.evaluate(d,rows[:cut]).values==full.values[:cut]
    rows[12]['close']=None;missing=q.evaluate(d,rows)
    assert missing.values[12] is None
    if 'RET' in program:assert missing.values[13] is None
    assert missing.values[:12]==full.values[:12]

@pytest.mark.parametrize('tokens',[['RET','DIV'],['RET','EMA_20'],['RET','HL_RANGE'],['ADD'],['ATR'],['RET','NEG','RET']])
def test_unqualified_or_malformed_program_is_rejected(tokens):
    with pytest.raises(ValueError):q.definition(tokens)

def test_formula_implementation_and_float32_are_bound():
    d=q.definition(['RET','NEG']);d['operator_hash']='0'*64
    with pytest.raises(ValueError):q.evaluate(d,bars())
    assert q.f32(float('inf')) is None and q.f32(1e100) is None
    assert q.f32(1/3)!=1/3

def test_old_request_shape_and_qualified_budget_are_explicit():
    from platforms.factor_hub.domain.mining_contracts import SearchConfiguration
    from pydantic import ValidationError
    base=SearchConfiguration().canonical()
    assert 'alpha' not in base and 'combination' not in base
    with pytest.raises(ValidationError):SearchConfiguration(engine_id=q.ENGINE)
    with pytest.raises(ValidationError):SearchConfiguration(engine_id=q.ENGINE,alpha={'steps':16,'batch_size':16},budget={'max_attempts':16})
    config=SearchConfiguration(engine_id=q.ENGINE,alpha={'steps':2,'batch_size':8})
    assert config.alpha.steps*config.alpha.batch_size==16

def test_interrupted_search_never_resets_consumed_budget_or_imports_optional_runtime(monkeypatch):
    from platforms.factor_hub.adapters import qualified_alpha_search as runtime
    from platforms.factor_hub.domain.mining_contracts import SearchConfiguration
    monkeypatch.setattr(runtime,'prepare_bundle',lambda:pytest.fail('interrupted attempt must not restart training'))
    config=SearchConfiguration(engine_id=q.ENGINE,alpha={'steps':2,'batch_size':8})
    result=runtime.search(config,[],previous_attempts=1)
    assert result['state']=='BUDGET_EXHAUSTED' and not result['attempts']
