"""Real AlphaGPT/LoRD/REINFORCE on a registered, deliberately small grammar."""
import hashlib
import json
import os
from pathlib import Path
import random
import sys
import types
import traceback

from platforms.factor_hub.domain import alpha_qualified as q

def prepare_bundle():
    bundle=Path(os.environ['XUNTRADE_ALPHA_BUNDLE']).resolve()
    expected=q.source_manifest()
    inventory={p.relative_to(bundle).as_posix() for p in bundle.rglob('*.py')}|{'LICENSE'}
    if inventory!=set(expected):raise ValueError('Frozen qualified AlphaMaster inventory changed')
    for name,sha in expected.items():
        p=bundle/name
        if p.is_symlink() or not p.resolve().is_relative_to(bundle) or hashlib.sha256(p.read_bytes()).hexdigest()!=sha:
            raise ValueError('Frozen qualified AlphaMaster implementation changed')
    config=types.ModuleType('config')
    config.Config=type('Config',(),{'STRATEGY_FILE':'champion.json','CHECKPOINT_DIR':'checkpoints','COST_RATE':.0003})
    sys.modules['config']=config;sys.path.insert(0,str(bundle))
    import torch
    from model_core.engine import AlphaEngine
    from model_core.config import ModelConfig
    from model_core.vocab import FORMULA_VOCAB
    return torch,AlphaEngine,ModelConfig,FORMULA_VOCAB

def search(request,bars,*,progress=None,started=None,previous_attempts=0,**_):
    if previous_attempts:
        return {'state':'BUDGET_EXHAUSTED','reason':'ALPHA_INTERRUPTED_ATTEMPTS_RETAINED','attempt_count':0,
            'configured_attempts':request.alpha.steps*request.alpha.batch_size,'attempts':[]}
    torch,AlphaEngine,ModelConfig,vocab=prepare_bundle()
    random.seed(request.seed);torch.manual_seed(request.seed);torch.set_num_threads(2)
    ModelConfig.TRAIN_STEPS=request.alpha.steps;ModelConfig.BATCH_SIZE=request.alpha.batch_size
    ModelConfig.MAX_FORMULA_LEN=request.alpha.formula_length;ModelConfig.PARALLEL_EVAL=False
    ModelConfig.DEVICE=torch.device('cpu');ModelConfig.REWARD_MODE='standard'
    bank=q.features(bars)
    if any(v is None for values in bank.values() for v in values[1:]):raise ValueError('Qualified search requires complete positive prices')
    feat=torch.zeros((1,len(vocab.feature_names),len(bars)),dtype=torch.float32)
    names=list(vocab.token_names)
    for name,values in bank.items():feat[0,names.index(name),:]=torch.tensor([v if v is not None else 0 for v in values])
    raw={k:torch.tensor([[float(b[k]) for b in bars]],dtype=torch.float32) for k in ('open','high','low','close','volume')}
    # Remove the invalid first feature and the two labels beyond this prefix.
    manager=types.SimpleNamespace(raw_dict={k:v[:,1:-2] for k,v in raw.items()},feat_tensor=feat[:,:,1:-2],
        target_ret=torch.log(raw['open'][:,3:]/raw['open'][:,2:-1]),symbols=['QUALIFIED_ALPHA'])
    engine=AlphaEngine(data_manager=manager,use_lord_regularization=True,n_folds=3,target_symbol='qualified_alpha')
    # Versioned adapter policy: native arithmetic, no global-constant branch or
    # upstream output normalization. Formal train-only mapping is independent.
    engine.vm._normalize_output=lambda x:x
    allowed={names.index(name) for name in (*q.FEATURES,*q.OPS)}
    mask=engine.sampler.apply_mask_to_logits
    def qualified_mask(logits,*args,**kwargs):
        result=mask(logits,*args,**kwargs)
        result[...,list(set(range(len(names)))-allowed)]=float('-inf')
        return result
    engine.sampler.apply_mask_to_logits=qualified_mask
    def parameters_hash():
        return hashlib.sha256(b''.join(k.encode()+v.detach().cpu().contiguous().numpy().tobytes()
            for k,v in sorted(engine.model.state_dict().items()))).hexdigest()
    initial=parameters_hash();attempts=[];seen={};original=engine._eval_formula_task
    def evaluate(index,tokens,*args):
        program=[names[int(token)] for token in tokens]
        item={'sequence':len(attempts)+1,'kind':'ALPHA_RPN','parameters':{'program':program},'validation_state':'NOT_RUN'}
        if len(attempts)>=request.budget.max_attempts:raise ValueError('Qualified trial budget exhausted')
        if started:started(dict(item))
        result=original(index,tokens,*args)
        try:
            definition=q.definition(program)
            identity=hashlib.sha256(json.dumps(definition,sort_keys=True,separators=(',',':')).encode()).hexdigest()
            item.update(definition=definition,formula_hash=identity,formula=' '.join(program))
            if len(program)>request.budget.max_nodes:item.update(state='INVALID',reason='FORMULA_NODE_BUDGET_EXCEEDED')
            elif identity in seen:item.update(state='STRUCTURAL_DUPLICATE',duplicate_of=seen[identity])
            else:
                seen[identity]=item['sequence'];values=q.evaluate(definition,bars)
                # Verify the native upstream arithmetic on every valid sample.
                native=engine.vm.execute(tokens,feat)
                if native is None:raise ValueError('Native qualified VM rejected its formula')
                actual=native.detach().cpu().reshape(-1).tolist()
                if any(valid and expected!=actual[i] for i,(expected,valid) in enumerate(zip(values.values,values.valid_mask))):
                    raise ValueError('Native qualified VM differs from independent evaluator')
                item.update(state='CANDIDATE',values=list(values.values),valid_mask=list(values.valid_mask),warmup=values.warmup,numeric_reasons=values.reasons)
        except ValueError:item.update(state='INVALID',reason='QUALIFIED_FORMULA_REJECTED')
        attempts.append(item)
        if progress:progress(item)
        return result
    engine._eval_formula_task=evaluate
    completion='NORMAL'
    try:engine.train(end_step=request.alpha.steps,verbose_header=False)
    except UnboundLocalError as exc:
        # Exact pinned upstream bug: an empty champion leaves only the last
        # summary print's save_path unbound, after history and checkpoint save.
        # No incomplete step, missing trial or other training error is accepted.
        frame=traceback.extract_tb(exc.__traceback__)[-1]
        expected=Path(os.environ['XUNTRADE_ALPHA_BUNDLE'])/'model_core/engine.py'
        if ("save_path" not in str(exc) or Path(frame.filename).resolve()!=expected.resolve() or frame.lineno!=1195
            or engine.best_formula is not None or len(engine.training_history['step'])!=request.alpha.steps
            or len(attempts)!=request.alpha.steps*request.alpha.batch_size or any('status' not in t for t in attempts)):
            raise
        completion='PINNED_UPSTREAM_EMPTY_CHAMPION_FINAL_PRINT; ALL_STEPS_AND_TRIALS_COMPLETED'
    return {'state':'SUCCEEDED','reason':None,'attempt_count':len(attempts),
        'configured_attempts':request.alpha.steps*request.alpha.batch_size,'attempts':attempts,
        'alpha_execution':{'initial_parameters_sha256':initial,'final_parameters_sha256':parameters_hash(),
            'training_steps':request.alpha.steps,'allowed_tokens':sorted((*q.FEATURES,*q.OPS)),
            'input_scope':'TRAIN_VALIDATION_ONLY','adapter_policy':q.VERSION,'torch_version':torch.__version__,
            'python_version':sys.version,'source_manifest_hash':q.canonical_hash(q.source_manifest()),
            'training_adapter_sha256':hashlib.sha256(Path(__file__).read_bytes().replace(b'\r\n',b'\n')).hexdigest(),
            'upstream_completion_diagnostic':completion}}
