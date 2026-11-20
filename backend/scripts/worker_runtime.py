"""Mode-aware independent workers with checkout-scoped, verified process ownership."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import psutil

from platforms.shared.adapters.object_store.publication_lock import publication_lock


WORKERS={'outbox-publisher':'apps.outbox_publisher.main','paper-matching':'apps.trading_service.paper_matching_worker',
    'versioned-backtest':'apps.backtest_service.worker','factor-mining':'apps.factor_mining_service.worker',
    'consumer-replay':'apps.trading_service.replay_market_worker'}
WORKERS.update({'market-collector':'apps.market_gateway.collector_worker','agent-analysis':'apps.agent_service.worker',
    'dispatch-recovery':'apps.dispatch_recovery.main','analytics-projection':'apps.analytics_service.worker'})
WORKERS['quant-workflow']='apps.workflow_service.worker'
WORKERS['factor-proposal']='apps.workflow_service.model_worker'
WORKERS['pa-workflow']='apps.pa_service.worker'


class WorkerRuntimeConflict(RuntimeError):pass


def runtime_plan():
    from apps.operations_service.bootstrap import RuntimeOperations
    runtime=RuntimeOperations()  # Hydrates the same allowlisted local configuration as the API; no probes run.
    for key,default in (('MVP_RESEARCH_BACKEND','memory'),('TRADING_STATE_BACKEND','memory'),('STRATEGY_STATE_BACKEND',runtime.research.backend)):
        if os.getenv(key,default).casefold() not in {'memory','postgres'}:raise ValueError('Unsupported state backend: '+key)
    if runtime.routing and (not runtime.paper or not runtime.research_enabled or os.getenv('STRATEGY_STATE_BACKEND',runtime.research.backend).casefold()!='postgres'):
        raise WorkerRuntimeConflict('Automatic Paper routing requires persistent strategy, research and trading backends')
    if (runtime.events or runtime.paper or runtime.research_enabled) and not runtime.research.database_url:
        raise WorkerRuntimeConflict('Independent persistent workers require DATABASE_URL')
    enabled={'outbox-publisher':runtime.events,'paper-matching':runtime.paper,'versioned-backtest':runtime.research_enabled,
        'factor-mining':runtime.mining,'consumer-replay':runtime.paper}
    enabled.update({name:runtime.stack.unified for name in ('market-collector','agent-analysis','dispatch-recovery','analytics-projection')})
    enabled['quant-workflow']=runtime.workflow
    enabled['factor-proposal']=runtime.workflow_model
    enabled['pa-workflow']=runtime.pa_workflow
    extras=[]
    if runtime.events:extras.append('events')
    if runtime.pg:extras.append('storage')
    return {'mode':'PAPER' if runtime.paper else 'RESEARCH' if runtime.research_enabled else 'PERSISTENT' if runtime.pg else 'LOCAL_DEMO',
        'workers':[{'component':key,'module':module} for key,module in WORKERS.items() if enabled[key]],
        'dependencies':[name for name,required in runtime.required.items() if required],
        'extras':extras,'paper_strategy_routing':runtime.routing}


def verify_dependencies(plan):
    modules={'events':('aiokafka','jsonschema'),'storage':('pyarrow','clickhouse_connect','boto3')}
    for extra in plan['extras']:
        if any(importlib.util.find_spec(module) is None for module in modules[extra]):
            raise WorkerRuntimeConflict('Missing runtime dependency group: '+extra)


def settings_hash(backend=None):
    names={'DATABASE_URL','ARTIFACT_STORE','ARTIFACT_LOCAL_DIR','S3_ENDPOINT_URL','S3_BUCKET','S3_ACCESS_KEY','S3_SECRET_KEY',
        'KAFKA_BOOTSTRAP_SERVERS','CLICKHOUSE_URL','CLICKHOUSE_USER','CLICKHOUSE_PASSWORD',
        'XUNTRADE_ALPHA_PYTHON','XUNTRADE_ALPHA_BUNDLE','XUNTRADE_STACK_PROFILE','EXECUTION_MODE',
        'TASK_DISPATCH_BACKEND','REDIS_URL','REDIS_COORDINATION_URL','WORKFLOW_A_ENABLED','WORKFLOW_LLM_ENABLED','WORKFLOW_PAPER_ENABLED','WORKFLOW_COMPUTE_DIR',
        'WORKFLOW_B_ENABLED','WORKFLOW_B_MODEL_METADATA'}
    credential_names=(model_credential_names(os.environ)|{key for key in os.environ if key.startswith('AGENT_')}
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified' else set())
    values={key:value for key,value in os.environ.items() if key in names|credential_names or key.startswith(('MARKET_','CATALOG_','WATCHLIST_','PAPER_','FACTOR_','F1_',
        'OUTBOX_','BACKTEST_','CONSUMER_','MVP_RESEARCH_','STRATEGY_STATE_','TRADING_STATE_','FLINK_'))}
    digest=hashlib.sha256(json.dumps(values,sort_keys=True,separators=(',',':')).encode())
    root=Path(backend or Path(__file__).resolve().parents[1])
    for directory,pattern in (('apps','*.py'),('platforms','*.py'),('scripts','*.py'),('migrations','*.sql')):
        for path in sorted((root/directory).rglob(pattern)):
            digest.update(str(path.relative_to(root)).encode());digest.update(path.read_bytes())
    return digest.hexdigest()


def model_credential_names(environment):
    names={'AGENT_LLM_API_KEY','PA_DEEPSEEK_FLASH_API_KEY'}
    raw=environment.get('AGENT_LLM_PROVIDERS_JSON','')
    if raw:
        definitions=json.loads(raw)
        if isinstance(definitions,dict):definitions=definitions['providers']
        for definition in definitions:
            name=definition.get('api_key_env')
            if name:names.add(name)
    return names


def worker_environment(component):
    environment=dict(os.environ)
    # Startup already resolved local configuration. Children must not reload .env
    # and reintroduce stripped credentials or replace their injected database.
    environment['XUNTRADE_LOAD_LOCAL_CONFIG']='0'
    if component not in {'agent-analysis','factor-proposal','pa-workflow'}:
        for name in model_credential_names(environment):environment.pop(name,None)
        environment.update(AGENT_ANALYSIS_ENGINE='deterministic')
        if component!='quant-workflow':environment['AGENT_LLM_PROVIDERS_JSON']=''
    return environment


class WorkerLauncher:
    def __init__(self,backend,*,python=None,directory=None):
        self.backend=Path(backend).resolve()
        # Keep a POSIX venv's symlink: resolving it would launch the base interpreter.
        self.python=Path(os.path.abspath(python or sys.executable))
        self.directory=Path(directory or self.backend/'var/runtime/workers').resolve()

    def record_path(self,component):
        if not component or any(value not in 'abcdefghijklmnopqrstuvwxyz0123456789-' for value in component):raise ValueError('Invalid worker component')
        return self.directory/(component+'.json')

    def same_scope(self,process,module):
        try:
            command=process.cmdline()
            return Path(process.cwd()).resolve()==self.backend and any(left=='-m' and right==module for left,right in zip(command,command[1:]))
        except (psutil.NoSuchProcess,psutil.AccessDenied):return False

    def owned(self,record,module):
        try:
            process=psutil.Process(record['pid'])
            if (record['module']==module and record['backend']==str(self.backend) and record['python']==str(self.python)
                    and abs(process.create_time()-record['created_at'])<.001 and self.same_scope(process,module)
                    and Path(os.path.abspath(process.cmdline()[0]))==self.python):return process
        except (KeyError,TypeError,ValueError,psutil.NoSuchProcess,psutil.AccessDenied):pass
        return None

    def read_record(self,path):
        if not path.is_file():return None
        try:
            value=json.loads(path.read_text(encoding='utf-8'))
            if isinstance(value,dict):return value
        except (ValueError,OSError):pass
        raise WorkerRuntimeConflict('Worker ownership metadata is invalid; retain and inspect it before restarting')

    def retire_preboot_record(self,path,record):
        # A previous boot's PID can belong to an unrelated process now. Retain
        # the receipt, but never inspect or terminate that new process as ours.
        if (record and record.get('backend')==str(self.backend)
                and isinstance(record.get('created_at'),(int,float))
                and 0<record['created_at']<psutil.boot_time()):
            archive=self.directory/'previous-boots';archive.mkdir(exist_ok=True)
            destination=archive/(path.stem+'-'+hashlib.sha256(path.read_bytes()).hexdigest()+'.json')
            if not destination.exists():destination.write_bytes(path.read_bytes())
            path.unlink();return None
        return record

    def start(self,component,module,fingerprint):
        self.directory.mkdir(parents=True,exist_ok=True)
        path=self.record_path(component)
        with publication_lock(path):
            record=self.retire_preboot_record(path,self.read_record(path))
            process=self.owned(record,module) if record else None
            if process:
                if record.get('settings_hash')!=fingerprint:raise WorkerRuntimeConflict('Worker configuration changed; stop the verified owned worker before restarting')
                return {'component':component,'state':'ALREADY_RUNNING','pid':process.pid}
            if record and psutil.pid_exists(record.get('pid',-1)):
                raise WorkerRuntimeConflict('Recorded PID no longer proves ownership; no process was changed')
            if any(self.same_scope(process,module) for process in psutil.process_iter()):
                raise WorkerRuntimeConflict('An unmanaged worker already uses this checkout and module; no duplicate was started')
            flags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0
            with (self.directory/(component+'.out.log')).open('ab') as output,(self.directory/(component+'.err.log')).open('ab') as errors:
                child=subprocess.Popen([str(self.python),'-m',module],cwd=self.backend,stdin=subprocess.DEVNULL,
                    stdout=output,stderr=errors,creationflags=flags,start_new_session=os.name!='nt',env=worker_environment(component))
            try:
                process=psutil.Process(child.pid)
                record={'pid':process.pid,'created_at':process.create_time(),'module':module,'backend':str(self.backend),
                    'python':str(self.python),'settings_hash':fingerprint}
                temporary=path.with_suffix('.json.tmp')
                with temporary.open('w',encoding='utf-8') as stream:
                    json.dump(record,stream);stream.flush();os.fsync(stream.fileno())
                os.replace(temporary,path)
            except BaseException:
                if child.poll() is None:
                    from platforms.factor_hub.adapters.mining_process import _kill_owned
                    _kill_owned(psutil.Process(child.pid));child.wait(timeout=5)
                raise
            time.sleep(.15)
            if child.poll() is not None:raise WorkerRuntimeConflict('Worker exited during startup; inspect its scoped log')
            return {'component':component,'state':'STARTED','pid':child.pid}

    def stop(self,component,module):
        path=self.record_path(component)
        if not path.is_file():return {'component':component,'state':'NOT_OWNED'}
        with publication_lock(path):
            record=self.retire_preboot_record(path,self.read_record(path))
            if record is None:return {'component':component,'state':'STOPPED'}
            process=self.owned(record,module)
            if process is None:
                if psutil.pid_exists(record.get('pid',-1)):raise WorkerRuntimeConflict('PID ownership changed; no process was stopped')
                return {'component':component,'state':'STOPPED'}
            from platforms.factor_hub.adapters.mining_process import _kill_owned
            members=_kill_owned(process)
            _,alive=psutil.wait_procs(members,timeout=5)
            if alive:raise WorkerRuntimeConflict('Owned worker process tree did not stop')
            return {'component':component,'state':'STOPPED'}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    action=parser.add_mutually_exclusive_group()
    action.add_argument('--check',action='store_true')
    action.add_argument('--stop',action='store_true',help='Stop only verified workers recorded by this checkout')
    action.add_argument('--supervise',action='store_true',help='Keep the fixed worker plan alive; stop this parent before --stop')
    args=parser.parse_args()
    try:
        backend=Path(__file__).resolve().parents[1]
        if args.stop:
            launcher=WorkerLauncher(backend)
            result={'workers':[launcher.stop(component,module) for component,module in WORKERS.items()]}
        else:
            plan=runtime_plan();verify_dependencies(plan)
            result=plan
            if not args.check:
                launcher=WorkerLauncher(backend);fingerprint=settings_hash()
                result={**plan,'processes':[launcher.start(row['component'],row['module'],fingerprint) for row in plan['workers']]}
        print(json.dumps(result,ensure_ascii=True),flush=True)
        if args.supervise:
            while True:
                time.sleep(5)
                for row in plan['workers']:
                    status=launcher.start(row['component'],row['module'],fingerprint)
                    if status['state']=='STARTED':print(json.dumps(status),flush=True)
    except Exception as error:
        # Config/probe libraries can include private values in exception text.
        print(json.dumps({'error':type(error).__name__,'message':str(error) if isinstance(error,WorkerRuntimeConflict) else 'Invalid runtime configuration'}))
        raise SystemExit(1)


if __name__=='__main__':main()
