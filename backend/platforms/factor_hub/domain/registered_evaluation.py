"""Dispatch without changing the frozen template evaluator's physical digest."""
from platforms.factor_hub.domain.formula_evaluator import evaluate_formula as template_evaluate
from platforms.factor_hub.domain.alpha_qualified import evaluate as alpha_evaluate
from platforms.factor_hub.domain.factor_combination import evaluate as combination_evaluate

def evaluate_formula(definition,bars):
    engine=definition.get('engine_id')
    if engine=='alpha_master_rl_qualified_v1':return alpha_evaluate(definition,bars)
    if engine=='factor_combination_v1':return combination_evaluate(definition,bars)
    return template_evaluate(definition,bars)
