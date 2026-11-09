"""Fresh owned Kafka/ClickHouse per fault case, with identical economic inputs."""
import asyncio
import base64
import http.client
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

from tests.flink_pipeline_support import BACKEND,command


class OwnedPostgresService:
    """Only the exact ephemeral service ID supplied by this labelled CI job."""
    def __init__(self):
        from tests.local_pipeline_guard import local_manifest
        self.local=local_manifest()
        if self.local:
            self.identifier=self.local['services']['postgres']['id'];return
        if os.getenv('GITHUB_ACTIONS')!='true' or os.getenv('XUNTRADE_TEST_PIPELINE_REQUIRED')!='1':
            raise RuntimeError('PostgreSQL fault requires the dedicated isolated CI job')
        self.identifier=os.getenv('XUNTRADE_TEST_POSTGRES_CONTAINER','')
        self.run_id=os.getenv('GITHUB_RUN_ID','')
        import re
        if not re.fullmatch('[0-9a-f]{64}',self.identifier) or not self.run_id.isdigit():
            raise RuntimeError('PostgreSQL fault requires an explicit CI service identity')

    def owned(self):
        if self.local:
            from tests.local_pipeline_guard import verify_service
            return verify_service(self.local,'postgres',self.local['services']['postgres'])
        details=json.loads(command('docker','inspect',self.identifier))[0]
        labels=details.get('Config',{}).get('Labels') or {}
        environment=details.get('Config',{}).get('Env',[])
        ports=details.get('HostConfig',{}).get('PortBindings',{}).get('5432/tcp') or []
        if (details.get('Id')!=self.identifier or labels.get('xuntrade.validation-run')!=self.run_id
                or not any(value.startswith('POSTGRES_DB=xuntradeagent_test_') for value in environment)
                or not any(value.get('HostPort')=='55432' for value in ports)):
            raise RuntimeError('PostgreSQL service ownership changed; no service was changed')
        return details

    def pause(self):
        self.owned();command('docker','pause',self.identifier,timeout=15)

    def restore(self):
        if self.owned()['State'].get('Paused'):command('docker','unpause',self.identifier,timeout=15)


class IsolatedMarketServices:
    bootstrap='127.0.0.1:19096'
    clickhouse_url='http://127.0.0.1:18124'

    def __init__(self,directory):
        from tests.local_pipeline_guard import require_pipeline,PORTS
        self.local=require_pipeline()
        if self.local:
            self.bootstrap=f'127.0.0.1:{PORTS["case-kafka"]}'
            self.clickhouse_url=f'http://127.0.0.1:{PORTS["case-clickhouse"]}'
        self.token=uuid4().hex
        self.directory=Path(directory)/('market-services-'+self.token)
        self.containers=[]

    def create(self,kind,image,port,settings):
        arguments=['docker','create','--label','xuntrade.validation-token='+self.token,
            '--name','xun-market-'+kind+'-'+self.token,'--publish',port]
        if self.local:arguments+=['--network',self.local['network_name'],'--label','xuntrade.local-run='+self.local['token'],
            '--label','xuntrade.local-service=case-'+kind]
        for key,value in settings.items():arguments+=['--env',key+'='+str(value)]
        identifier=command(*arguments,image)
        self.containers.append((kind,identifier))
        command('docker','start',identifier)

    def start(self):
        self.directory.mkdir(parents=True)
        from urllib.parse import urlsplit
        ch_port=urlsplit(self.clickhouse_url).port;kafka_port=self.bootstrap.rsplit(':',1)[1]
        self.create('clickhouse','clickhouse/clickhouse-server:24.8',f'127.0.0.1:{ch_port}:8123',{
            'CLICKHOUSE_PASSWORD':'test-only','CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT':'1'})
        settings={
            'KAFKA_NODE_ID':1,'KAFKA_PROCESS_ROLES':'broker,controller',
            'KAFKA_CONTROLLER_QUORUM_VOTERS':'1@localhost:19095',
            'KAFKA_LISTENERS':f'PLAINTEXT://:{kafka_port},CONTROLLER://:19095',
            'KAFKA_ADVERTISED_LISTENERS':f'PLAINTEXT://{"host.docker.internal" if self.local else "127.0.0.1"}:{kafka_port}',
            'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
            'KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER','KAFKA_INTER_BROKER_LISTENER_NAME':'PLAINTEXT',
            'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':1,'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':1,
            'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':1,'KAFKA_AUTO_CREATE_TOPICS_ENABLE':'false',
            'KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':0,'KAFKA_HEAP_OPTS':'-Xms128m -Xmx512m',
            'CLUSTER_ID':base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip('=')}
        if self.local:
            settings.update(KAFKA_LISTENERS=f'EXTERNAL://:{kafka_port},INTERNAL://:9092,CONTROLLER://:19095',
                KAFKA_ADVERTISED_LISTENERS=f'EXTERNAL://127.0.0.1:{kafka_port},INTERNAL://xun-market-kafka-{self.token}:9092',
                KAFKA_LISTENER_SECURITY_PROTOCOL_MAP='EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
                KAFKA_INTER_BROKER_LISTENER_NAME='INTERNAL')
        self.create('kafka','apache/kafka:3.8.0',f'127.0.0.1:{kafka_port}:{kafka_port}',settings)

    def clickhouse_ready(self):
        from urllib.parse import urlsplit
        connection=http.client.HTTPConnection('127.0.0.1',urlsplit(self.clickhouse_url).port,timeout=1)
        try:
            connection.request('GET','/?query=SELECT%201',headers={'X-ClickHouse-User':'default','X-ClickHouse-Key':'test-only'})
            response=connection.getresponse()
            return response.status==200 and response.read(16).strip()==b'1'
        finally:connection.close()

    async def ready(self):
        from aiokafka.admin import AIOKafkaAdminClient
        deadline=time.monotonic()+60
        while time.monotonic()<deadline:
            admin=AIOKafkaAdminClient(bootstrap_servers=self.bootstrap,request_timeout_ms=1000)
            try:
                async with asyncio.timeout(3):
                    await admin.start();await admin.describe_cluster()
                    if await asyncio.to_thread(self.clickhouse_ready):return
            except (OSError,TimeoutError):pass
            except Exception as error:
                from aiokafka.errors import KafkaError
                if not isinstance(error,KafkaError):raise
            finally:await admin.close()
            await asyncio.sleep(.2)
        raise TimeoutError('Owned market services did not become ready')

    def migrate(self):
        environment={**os.environ,'CLICKHOUSE_URL':self.clickhouse_url,'CLICKHOUSE_USER':'default','CLICKHOUSE_PASSWORD':'test-only'}
        result=subprocess.run([sys.executable,'-m','scripts.migrate_clickhouse'],cwd=BACKEND,env=environment,
            capture_output=True,text=True,timeout=60,check=True)
        (self.directory/'migration.log').write_text(result.stdout+result.stderr,encoding='utf-8')

    def owned(self,kind):
        identifier=next(identifier for name,identifier in self.containers if name==kind)
        details=json.loads(command('docker','inspect',identifier))[0]
        if details['Config']['Labels'].get('xuntrade.validation-token')!=self.token:
            raise RuntimeError('Market-service ownership changed; no service was changed')
        return identifier

    def pause(self,kind):command('docker','pause',self.owned(kind),timeout=15)
    def unpause(self,kind):command('docker','unpause',self.owned(kind),timeout=15)

    def close(self):
        failures=[]
        for kind,identifier in reversed(self.containers):
            try:
                self.owned(kind)
                details=json.loads(command('docker','inspect',identifier))[0]
                if details['State'].get('Paused'):command('docker','unpause',identifier,timeout=15)
                logs=subprocess.run(['docker','logs',identifier],capture_output=True,text=True,timeout=10)
                (self.directory/(kind+'.log')).write_text(logs.stdout+logs.stderr,encoding='utf-8')
                command('docker','rm','--force','--volumes',identifier,timeout=15)
            except Exception as error:failures.append(type(error).__name__)
        if failures:raise RuntimeError('Owned market-service cleanup failed: '+', '.join(failures))
