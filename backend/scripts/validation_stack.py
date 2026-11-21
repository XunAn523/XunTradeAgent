"""Create or operate an on-demand validation stack, never a registered runtime."""
import argparse,base64,json,os,socket,subprocess,time
from pathlib import Path
from uuid import uuid4
from scripts.runtime_isolation import deny_validation_resources,inspect
from scripts.host_guardian import read,write

def command(*args):
    result=subprocess.run(list(args),capture_output=True,timeout=45)
    if result.returncode:raise RuntimeError('VALIDATION_DOCKER_COMMAND_FAILED')
    return result.stdout.decode('utf-8').strip()

def operate(path,action):
    path=Path(path).resolve()
    root=Path(__file__).resolve().parents[1]/'var/validation'
    if not path.is_relative_to(root.resolve()):raise ValueError('VALIDATION_PATH_REQUIRED')
    if action=='create':
        if path.exists():raise ValueError('VALIDATION_MANIFEST_ALREADY_EXISTS')
        token=uuid4().hex;ports={}
        for name in ('postgres','redis','coordination','clickhouse','kafka'):
            with socket.socket() as s:s.bind(('127.0.0.1',0));ports[name]=s.getsockname()[1]
        data={'purpose':'validation','token':token,'ports':ports,'services':{},'resources':{},'network':'xun-validation-'+token,'database':'xuntradeagent_test_stack'}
        path.parent.mkdir(parents=True,exist_ok=True)
        data['network_id']=command('docker','network','create','--label','xuntrade.stack-lab='+token,'--label','xuntrade.purpose=validation',data['network']);write(path,data)
        specs={
            'postgres':('postgres:16-alpine',5432,{'POSTGRES_PASSWORD':'test-only','POSTGRES_DB':data['database']},[]),
            'redis':('redis:7-alpine',6379,{},['redis-server','--maxmemory','64mb','--maxmemory-policy','allkeys-lfu']),
            'coordination':('redis:7-alpine',6379,{},['redis-server','--maxmemory','32mb','--maxmemory-policy','noeviction']),
            'clickhouse':('clickhouse/clickhouse-server:24.8',8123,{'CLICKHOUSE_PASSWORD':'test-only','CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT':'1'},[]),
            'kafka':('apache/kafka:3.8.0',9092,{'KAFKA_NODE_ID':1,'KAFKA_PROCESS_ROLES':'broker,controller','KAFKA_CONTROLLER_QUORUM_VOTERS':'1@localhost:9093',
                'KAFKA_LISTENERS':'HOST://:9092,INTERNAL://:19092,CONTROLLER://:9093',
                'KAFKA_ADVERTISED_LISTENERS':f'HOST://127.0.0.1:{ports["kafka"]},INTERNAL://xun-stack-kafka-{token}:19092',
                'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'HOST:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT','KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER','KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL',
                'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':1,'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':1,'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':1,
                'KAFKA_AUTO_CREATE_TOPICS_ENABLE':'false','KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':0,'KAFKA_HEAP_OPTS':'-Xms128m -Xmx256m','CLUSTER_ID':base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip('=')},[])}
        for kind,(image,inner,env,tail) in specs.items():
            image_id=json.loads(command('docker','image','inspect',image))[0]['Id']
            args=['docker','create','--network',data['network'],'--name','xun-stack-'+kind+'-'+token,
                '--label','xuntrade.stack-lab='+token,'--label','xuntrade.purpose=validation','--restart','no','--cpus','1',
                '--memory', '1536m' if kind=='clickhouse' else '768m' if kind=='kafka' else '512m',
                '--publish',f'127.0.0.1:{ports[kind]}:{inner}']
            for key,value in env.items():args+=['--env',key+'='+str(value)]
            identifier=command(*args,image_id,*tail);row=inspect('container',identifier)
            data['services'][kind]=identifier;data['resources'][kind]={'id':identifier,'mounts':row['Mounts']};write(path,data)
            command('docker','start',identifier)
        print(json.dumps({'state':'CREATED','services':5,'purpose':'validation','manifest':str(path)}));return data
    data=read(path)
    if data.get('purpose')!='validation':raise ValueError('VALIDATION_PURPOSE_REQUIRED')
    deny_validation_resources(data)
    for identifier in data['services'].values():
        row=inspect('container',identifier)
        if (row['Config'].get('Labels') or {}).get('xuntrade.stack-lab')!=data['token']:raise ValueError('VALIDATION_OWNERSHIP_CHANGED')
    for name,identifier in data['services'].items():
        if action in {'start','stop'}:command('docker',action,identifier)
    print(json.dumps({'state':action.upper(),'purpose':'validation','services':5}));return data

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('action',choices=['create','start','stop','status']);p.add_argument('--manifest',type=Path,required=True);args=p.parse_args()
    try:operate(args.manifest,args.action)
    except Exception as error:print(json.dumps({'state':'FAILED','error_class':type(error).__name__}));raise SystemExit(1) from None
if __name__=='__main__':main()
