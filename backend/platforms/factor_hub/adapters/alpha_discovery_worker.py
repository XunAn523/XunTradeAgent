"""Bounded research experiment using a frozen external AlphaMaster bundle.

Not a formal F1 executor: upstream reward, warmup and invalid-value semantics
remain unqualified for publication. No provider, MT5 manager or broker import.
"""
import argparse
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import random
import sys
import types


def digest(raw): return hashlib.sha256(raw).hexdigest()


def run(input_file,expected_hash,*,verify_result_sha=None,verification_output=None):
    raw=input_file.read_bytes()
    if len(raw)>8*1024**2 or digest(raw)!=expected_hash: raise ValueError('Discovery input checksum mismatch')
    packet=json.loads(raw)
    if packet['schema_version']!='alpha-discovery.v1': raise ValueError('Unknown discovery contract')
    workspace=input_file.parent;bundle=workspace/'upstream'
    inventory={path.relative_to(bundle).as_posix() for path in bundle.rglob('*.py')}|{'LICENSE'}
    if inventory!=set(packet['source_manifest']): raise ValueError('Unexpected frozen source inventory')
    if digest(Path(__file__).read_bytes())!=packet['adapter_sha256']: raise ValueError('Discovery adapter changed')
    for name,sha in packet['source_manifest'].items():
        path=(bundle/name).resolve()
        if not path.is_relative_to(bundle.resolve()) or digest(path.read_bytes())!=sha:
            raise ValueError('Frozen AlphaMaster source changed')
    import torch
    # Prevent reference config.py from reading its own .env or live settings.
    config=types.ModuleType('config')
    config.Config=type('Config',(),{'STRATEGY_FILE':'strategy.json','CHECKPOINT_DIR':'checkpoints','COST_RATE':.0003})
    sys.modules['config']=config
    sys.path.insert(0,str(bundle));os.chdir(workspace)
    from model_core.config import ModelConfig
    from model_core.engine import AlphaEngine
    from model_core.features import MT5FeatureEngineer
    from model_core.vocab import FORMULA_VOCAB,VOCAB_VERSION
    from model_core.vm import StackVM
    random.seed(packet['seed']);torch.manual_seed(packet['seed']);torch.set_num_threads(2)
    ModelConfig.TRAIN_STEPS=packet['steps'];ModelConfig.BATCH_SIZE=packet['batch_size']
    ModelConfig.MAX_FORMULA_LEN=packet['formula_length'];ModelConfig.PARALLEL_EVAL=False
    ModelConfig.DEVICE=torch.device('cpu');ModelConfig.REWARD_MODE='standard'
    bars=packet['bars']
    raw_dict={key:torch.tensor([[float(row[key]) for row in bars]],dtype=torch.float32)
        for key in ('open','high','low','close','volume')}
    raw_dict['time']=torch.tensor([[int(datetime.fromisoformat(row['open_time']).timestamp()) for row in bars]],dtype=torch.int64)
    features=MT5FeatureEngineer.compute_features(raw_dict)
    if verify_result_sha:
        result_raw=(workspace/'result.json').read_bytes()
        if digest(result_raw)!=verify_result_sha: raise ValueError('Discovery result checksum mismatch')
        result=json.loads(result_raw)
        registry=result['registry']
        expected={'vocab_version':VOCAB_VERSION,'features':list(FORMULA_VOCAB.feature_names),
            'operators':list(FORMULA_VOCAB.operator_names),'source_manifest':packet['source_manifest'],
            'adapter_sha256':packet['adapter_sha256'],'torch_version':torch.__version__,'python_version':sys.version}
        if registry!=expected or result['input_hash']!=packet['input_hash']: raise ValueError('Discovery registry or input differs')
        vm=StackVM()
        for candidate in result['candidates']:
            values=vm.execute(candidate['tokens'],features)
            if values is None or values.detach().cpu().reshape(-1).tolist()!=candidate['values']:
                raise ValueError('Independent process formula recomputation differs')
        with verification_output.open('x',encoding='utf-8') as stream:
            json.dump({'state':'VERIFIED','result_sha256':verify_result_sha,'candidates_exact':len(result['candidates']),
                'input_hash':packet['input_hash'],'publication_eligible':False},stream)
        return
    # Do not invent zero labels at the authorized prefix boundary: remove its
    # last two decisions; both next-open prices remain inside the input prefix.
    target=torch.log(raw_dict['open'][:,2:]/raw_dict['open'][:,1:-1])
    manager=types.SimpleNamespace(raw_dict={k:v[:,:-2] for k,v in raw_dict.items()},
        feat_tensor=features[:,:,:-2],target_ret=target,symbols=['XUN_DISCOVERY'])
    cuts=sorted({len(bars)//2,len(bars)-20,len(bars)-2})
    prefixes={cut:MT5FeatureEngineer.compute_features({k:v[:,:cut] for k,v in raw_dict.items()}) for cut in cuts}
    feature_causal=all(torch.allclose(features[:,:,:cut],value,atol=1e-6,rtol=1e-6) for cut,value in prefixes.items())
    engine=AlphaEngine(data_manager=manager,use_lord_regularization=True,n_folds=3,target_symbol='xun_discovery')
    def parameters_hash():
        return digest(b''.join(name.encode()+value.detach().cpu().contiguous().numpy().tobytes()
            for name,value in sorted(engine.model.state_dict().items())))
    initial=parameters_hash();trials=[];original=engine._eval_formula_task
    def evaluate(index,tokens,*args):
        if len(trials)>=packet['steps']*packet['batch_size']: raise ValueError('Discovery trial budget exhausted')
        item={'sequence':len(trials)+1,'tokens':tokens,'state':'STARTED'};trials.append(item)
        with (workspace/'progress.ndjson').open('a',encoding='utf-8') as stream:
            stream.write(json.dumps(item)+'\n');stream.flush();os.fsync(stream.fileno())
        result=original(index,tokens,*args)
        item.update(state=result['status'],upstream_validation_score=float(result['val_score']) if math.isfinite(float(result['val_score'])) else None)
        return result
    engine._eval_formula_task=evaluate
    engine.train(end_step=packet['steps'],verbose_header=False)
    candidates=[];seen=set();vm=StackVM()
    for trial in sorted(trials,key=lambda x:-(x['upstream_validation_score'] if x['upstream_validation_score'] is not None else -1e100)):
        tokens=trial['tokens'];identity=tuple(tokens)
        if identity in seen: continue
        seen.add(identity)
        values=vm.execute(tokens,features)
        if values is None or not torch.isfinite(values).all(): continue
        causal=feature_causal
        for cut,prefix in prefixes.items():
            other=vm.execute(tokens,prefix)
            causal=causal and other is not None and torch.allclose(values[:,:cut],other,atol=1e-6,rtol=1e-6)
        if not causal: continue
        candidates.append({'tokens':tokens,'values':values.detach().cpu().reshape(-1).tolist(),
            'causality_probe':'PASSED_AT_DECLARED_CUTOFFS','upstream_validation_score':trial['upstream_validation_score'],
            'formal_valid_mask':None,'qualification':'UPSTREAM_WARMUP_AND_MASK_NOT_FORMALLY_QUALIFIED'})
        if len(candidates)==8: break
    registry={'vocab_version':VOCAB_VERSION,'features':list(FORMULA_VOCAB.feature_names),
        'operators':list(FORMULA_VOCAB.operator_names),'source_manifest':packet['source_manifest'],
        'adapter_sha256':packet['adapter_sha256'],'torch_version':torch.__version__,'python_version':sys.version}
    result={'schema_version':'alpha-discovery-result.v1','input_hash':packet['input_hash'],
        'source_snapshot_id':packet['source_snapshot_id'],'authorized_prefix_bars':len(bars),
        'training_decisions':len(bars)-2,'seed':packet['seed'],'steps_completed':len(engine.training_history['step']),
        'trials':trials,'candidates':candidates,'registry':registry,'registry_hash':digest(json.dumps(registry,sort_keys=True).encode()),
        'initial_parameters_sha256':initial,'final_parameters_sha256':parameters_hash(),
        'feature_causality_probe':feature_causal,'publication_eligible':False,
        'validation_scope':'EXPLORATORY_ENGINE_EXECUTION_ONLY','service_credentials_present':
            [key for key in ('DATABASE_URL','AGENT_LLM_API_KEY','S3_SECRET_KEY','PA_DEEPSEEK_FLASH_API_KEY') if os.environ.get(key)]}
    # Fresh VM and independently rebuilt features must reproduce each vector.
    rebuilt=MT5FeatureEngineer.compute_features(raw_dict);fresh=StackVM()
    for candidate in candidates:
        values=fresh.execute(candidate['tokens'],rebuilt)
        if values is None or values.detach().cpu().reshape(-1).tolist()!=candidate['values']:
            raise ValueError('Independent formula recomputation differs')
    result['fresh_feature_and_vm_recomputations_exact']=len(candidates)
    (workspace/'result.json').write_text(json.dumps(result,ensure_ascii=False,allow_nan=False),encoding='utf-8')


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--input',type=Path,required=True);parser.add_argument('--sha256',required=True)
    parser.add_argument('--verify-result-sha256');parser.add_argument('--verification-output',type=Path)
    args=parser.parse_args();run(args.input,args.sha256,verify_result_sha=args.verify_result_sha256,verification_output=args.verification_output)
