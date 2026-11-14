"""Create a fresh owned local lab, run the unchanged financial oracle, clean up."""
import argparse
import base64
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time
import tempfile
from uuid import uuid4
import xml.etree.ElementTree as ET

from tests.local_pipeline_guard import PORTS,ROOT,inspect,verify_service

BACKEND=Path(__file__).resolve().parents[1]
CASES=('baseline','fresh-owned-market-services','claim-before-send','ack-before-mark','stale-publisher',
    'commit-before-ack','projection-late','before-financial-commit','duplicate-dispatch','invalid-notifications',
    'paused-strategy','paused-binding','revoked-research','new-factor-revision','kafka-outage','clickhouse-outage','postgres-outage')
def command(*args,timeout=60):
    return subprocess.run([shutil.which(args[0]) or args[0],*args[1:]],cwd=BACKEND,
        check=True,capture_output=True,text=True,encoding='utf-8',errors='replace',timeout=timeout).stdout.strip()

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--check',action='store_true')
    selected=parser.add_mutually_exclusive_group()
    selected.add_argument('--case',choices=CASES,help='One diagnostic case; its receipt never claims full acceptance')
    selected.add_argument('--host-recovery',action='store_true',help='Actual owned JobManager restart and guardian checkpoint restore only')
    args=parser.parse_args()
    for port in PORTS.values():
        with socket.socket() as sock:
            sock.settimeout(.2)
            if sock.connect_ex(('127.0.0.1',port))==0:raise RuntimeError('A laboratory port is occupied; no service was changed')
    if not shutil.which('mvn'):raise RuntimeError('Java 17 and pinned Maven must be on PATH')
    if 'version "17.' not in command('java','-version'):
        # java writes its version on stderr.
        r=subprocess.run(['java','-version'],capture_output=True,text=True,timeout=10)
        if 'version "17.' not in r.stderr:raise RuntimeError('Java 17 is required')
    if not command('mvn','--version').startswith('Apache Maven 3.10.0'):raise RuntimeError('Maven 3.10.0 is required')
    if args.check:print('Local laboratory ports and toolchain verified');return
    token=uuid4().hex;directory=ROOT/token;directory.mkdir(parents=True,exist_ok=False)
    data={'version':'local-pipeline.v1','token':token,'database':'xuntradeagent_test_'+token,
        'ports':PORTS,'network_name':'xun-local-'+token,'services':{}}
    created=[];network=None;result=None;cleanup=[];passed=False;test_process=None;test_identity=None
    allowed={'PATH','SYSTEMROOT','SYSTEMDRIVE','WINDIR','TEMP','TMP','LOCALAPPDATA','APPDATA','USERPROFILE',
        'HOMEDRIVE','HOMEPATH','PATHEXT','COMSPEC','PROGRAMFILES','JAVA_HOME','MAVEN_HOME','MAVEN_OPTS','MAVEN_ARGS'}
    env={k:v for k,v in os.environ.items() if k.upper() in allowed}
    env.update(XUNTRADE_LOAD_LOCAL_CONFIG='0',PYTHONUTF8='1',PYTHONIOENCODING='utf-8')
    try:
        with (directory/'java-verify.log').open('wb') as log:
            subprocess.run([shutil.which('mvn'),'-B','-ntp','-f','jobs/flink/normalize-bars/pom.xml','verify'],
                cwd=BACKEND,env=env,stdout=log,stderr=log,check=True,timeout=240)
        network=command('docker','network','create','--label','xuntrade.local-run='+token,data['network_name']);data['network_id']=network
        cluster=base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip('=')
        specifications={
            'postgres':('postgres:16-alpine','5432',{'POSTGRES_USER':'postgres','POSTGRES_PASSWORD':'test-only','POSTGRES_DB':data['database']}),
            'clickhouse':('clickhouse/clickhouse-server:24.8','8123',{'CLICKHOUSE_PASSWORD':'test-only','CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT':'1'}),
            'kafka':('apache/kafka:3.8.0','19194',{'KAFKA_NODE_ID':1,'KAFKA_PROCESS_ROLES':'broker,controller',
                'KAFKA_CONTROLLER_QUORUM_VOTERS':'1@localhost:19095','KAFKA_LISTENERS':'EXTERNAL://:19194,INTERNAL://:9092,CONTROLLER://:19095',
                'KAFKA_ADVERTISED_LISTENERS':f'EXTERNAL://127.0.0.1:19194,INTERNAL://xun-local-kafka-{token}:9092',
                'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
                'KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER','KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL',
                'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':1,'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':1,
                'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':1,'KAFKA_AUTO_CREATE_TOPICS_ENABLE':'false',
                'KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':0,'KAFKA_HEAP_OPTS':'-Xms128m -Xmx512m','CLUSTER_ID':cluster})}
        for kind,(image,inner,settings) in specifications.items():
            argv=['docker','create','--network',data['network_name'],'--label','xuntrade.local-run='+token,
                '--label','xuntrade.local-service='+kind,'--publish',f'127.0.0.1:{PORTS[kind]}:{inner}',
                '--name','xun-local-'+kind+'-'+token]
            for k,v in settings.items():argv+=['--env',f'{k}={v}']
            identifier=command(*argv,image);created.append((kind,identifier));data['services'][kind]={'id':identifier,'container_port':inner}
            command('docker','start',identifier)
        manifest=directory/'manifest.json';manifest.write_text(json.dumps(data,indent=2),encoding='utf-8')
        url=f'postgresql://postgres:test-only@127.0.0.1:{PORTS["postgres"]}/{data["database"]}'
        env.update(XUNTRADE_LOCAL_PIPELINE_MANIFEST=str(manifest.resolve()),XUNTRADE_TEST_PIPELINE_REQUIRED='1',
            XUNTRADE_TEST_DATABASE_URL=url,XUNTRADE_TEST_KAFKA_BOOTSTRAP_SERVERS=f'127.0.0.1:{PORTS["kafka"]}',
            XUNTRADE_TEST_KAFKA_ISOLATED='1',XUNTRADE_TEST_CLICKHOUSE_URL=f'http://127.0.0.1:{PORTS["clickhouse"]}',
            CLICKHOUSE_URL=f'http://127.0.0.1:{PORTS["clickhouse"]}',CLICKHOUSE_USER='default',CLICKHOUSE_PASSWORD='test-only')
        import httpx
        deadline=time.monotonic()+90
        while True:
            try:
                command('docker','exec',data['services']['postgres']['id'],'pg_isready','-U','postgres',timeout=5)
                with httpx.Client(trust_env=False,timeout=2) as c:
                    c.get(env['CLICKHOUSE_URL'],params={'query':'SELECT 1'},headers={'X-ClickHouse-User':'default','X-ClickHouse-Key':'test-only'}).raise_for_status()
                command('docker','exec',data['services']['kafka']['id'],'/opt/kafka/bin/kafka-broker-api-versions.sh','--bootstrap-server','localhost:19194',timeout=8)
                break
            except (subprocess.SubprocessError,httpx.HTTPError):
                if time.monotonic()>deadline:raise TimeoutError('Owned laboratory did not become ready')
                time.sleep(.3)
        for module in ('scripts.migrate_clickhouse',):
            with (directory/'migration.log').open('ab') as log:
                subprocess.run([sys.executable,'-m',module],cwd=BACKEND,env=env,stdout=log,stderr=log,check=True,timeout=60)
        scope='host checkpoint recovery' if args.host_recovery else 'one financial diagnostic' if args.case else 'original upgrade and 17 financial scenarios'
        print('Owned local laboratory READY; running '+scope,flush=True)
        # Keep Windows artifact + UUID paths below legacy MAX_PATH; preserve this
        # newly created evidence directory instead of cleaning an arbitrary path.
        temporary=Path(tempfile.mkdtemp(prefix='xlp-')).resolve()
        (directory/'pytest-directory.json').write_text(json.dumps({'owned_temp':str(temporary)}),encoding='utf-8')
        target='tests/integration/test_flink_pipeline.py'
        if args.host_recovery:target='tests/integration/test_flink_host_recovery.py'
        if args.case:target+='::test_real_outbox_flink_facts_fixed_factor_and_independent_paper_workers['+args.case+'-EQUITY:CN.SSE:600518]'
        with (directory/'pytest.log').open('wb') as log:
            test_process=subprocess.Popen([sys.executable,'-m','pytest','-q','-x',target,
                '--junitxml='+str(directory/'junit.xml'),'--basetemp='+str(temporary/'tests')],
                cwd=BACKEND,env=env,stdout=log,stderr=log,stdin=subprocess.DEVNULL,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0,start_new_session=os.name!='nt')
            import psutil
            test_identity=psutil.Process(test_process.pid).create_time()
            result=test_process.wait(timeout=2100)
        xml=ET.parse(directory/'junit.xml');cases=xml.findall('.//testcase')
        if result or len(cases)!=(1 if args.case or args.host_recovery else 18) or any(list(c) for c in cases if c.find('failure') is not None or c.find('error') is not None or c.find('skipped') is not None):
            raise RuntimeError('Pipeline acceptance failed; inspect the private log, no skipped case counts as passed')
        passed=True
    finally:
        if test_process is not None and test_process.poll() is None:
            import psutil
            from platforms.factor_hub.adapters.mining_process import _kill_owned
            process=psutil.Process(test_process.pid)
            if process.create_time()!=test_identity:raise RuntimeError('Test process ownership changed')
            members=_kill_owned(process);_,alive=psutil.wait_procs(members,timeout=5)
            if alive:cleanup.append('OwnedTestProcessStillRunning')
        # A timed-out test may not have reached its fixture finalizers. Collect
        # only extra containers carrying this invocation's random run label.
        if network:
            identifiers=command('docker','ps','-aq','--no-trunc','--filter','label=xuntrade.local-run='+token).split()
            for identifier in identifiers:
                if identifier in {i for _,i in created}:continue
                try:
                    detail=inspect('container',identifier)
                    if detail['Config']['Labels'].get('xuntrade.local-run')!=token or data['network_name'] not in detail['NetworkSettings']['Networks']:
                        raise RuntimeError('Child laboratory ownership changed')
                    if detail['State'].get('Paused'):command('docker','unpause',identifier)
                    command('docker','rm','--force','--volumes',identifier)
                except Exception as error:cleanup.append(type(error).__name__)
        for kind,identifier in reversed(created):
            try:
                verify_service(data,kind,data['services'][kind]);detail=inspect('container',identifier)
                if detail['State'].get('Paused'):command('docker','unpause',identifier)
                (directory/(kind+'.log')).write_text(command('docker','logs',identifier),encoding='utf-8')
                command('docker','rm','--force','--volumes',identifier)
            except Exception as error:cleanup.append(type(error).__name__)
        if network:
            try:
                if inspect('network',network).get('Labels',{}).get('xuntrade.local-run')!=token:raise RuntimeError('Network ownership changed')
                command('docker','network','rm',network)
            except Exception as error:cleanup.append(type(error).__name__)
        (directory/'receipt.json').write_text(json.dumps({'state':'PASSED' if passed and not cleanup else 'FAILED',
            'scope':'HOST_CHECKPOINT_RECOVERY' if args.host_recovery else 'SINGLE_DIAGNOSTIC_CASE' if args.case else 'FULL_UPGRADE_AND_17_FINANCIAL_CASES','selected_case':args.case,
            'cleanup_errors':cleanup,'git_sha':command('git','rev-parse','HEAD'),'github_actions':False,'laboratory':token},indent=2),encoding='utf-8')
        print('Local evidence:',directory,flush=True)
        if cleanup:raise RuntimeError('Owned laboratory cleanup requires review')
    print(('Host checkpoint recovery' if args.host_recovery else 'Diagnostic case' if args.case else '18 pipeline cases')+' passed; owned laboratory removed',flush=True)

if __name__=='__main__':main()
