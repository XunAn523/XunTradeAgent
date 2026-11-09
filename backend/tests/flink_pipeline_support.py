"""Actual Flink 1.20 cluster, restricted to this dedicated GitHub Actions job."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import shutil
import time
from contextlib import asynccontextmanager
from uuid import uuid4

import httpx


BACKEND = Path(__file__).resolve().parents[1]
IMAGE = 'flink:1.20.0-scala_2.12-java17@sha256:b46dcc4c70cde81859ef0daa2210a4c2f7bb3f96eb0fee5c9a1229f95176551e'
LEGACY_COMMIT = '6faf29c0461d16f7eeefa4b609c735347be16317'


@asynccontextmanager
async def paper_api(directory):
    import asyncio
    import socket
    from tests.browser_runtime import ApiProcess,ready,stop
    listener=socket.socket();listener.bind(('127.0.0.1',0));listener.listen(128)
    base_url='http://127.0.0.1:'+str(listener.getsockname()[1])
    process=None
    try:
        process=ApiProcess(listener,dict(os.environ),Path(directory)/'paper-api.log','apps.api.src.main:app')
        await asyncio.to_thread(ready,base_url+'/healthz',process)
        async with httpx.AsyncClient(base_url=base_url,timeout=5,trust_env=False) as client:
            yield client
    finally:
        if process is not None:await asyncio.to_thread(stop,process)
        listener.close()


def source_has_checkpointed_records(stream):
    """An untouched empty partition has no record to checkpoint; keep its lag unknown."""
    return bool(stream['partitions']) and all(
        row['state']=='KNOWN' and row['lag_records']==0 or row['state']=='UNINITIALIZED'
        and row['beginning_offset']==row['end_offset']==0 for row in stream['partitions'])


def command(*args, timeout=180, cwd=None):
    return subprocess.run([shutil.which(args[0]) or args[0],*args[1:]], cwd=cwd or BACKEND, check=True, capture_output=True,
                          text=True, encoding='utf-8', errors='replace', timeout=timeout).stdout.strip()


class FlinkCluster:
    """Never attach to or remove an existing service; verify each created label."""
    def __init__(self, directory):
        from tests.local_pipeline_guard import require_pipeline,PORTS
        self.local=require_pipeline()
        self.directory = Path(directory)
        self.token = uuid4().hex
        self.containers = []
        self.url='http://127.0.0.1:'+str(PORTS['flink'] if self.local else 8081)
        self.http = httpx.Client(base_url=self.url, timeout=5, trust_env=False)
        self.jobs = []

    def start(self):
        checkpoints = self.directory / 'checkpoints'
        checkpoints.mkdir(parents=True)
        checkpoints.chmod(0o777)
        properties = '\n'.join((
            'jobmanager.rpc.address: localhost', 'jobmanager.bind-host: 0.0.0.0',
            'taskmanager.host: localhost', 'taskmanager.bind-host: 0.0.0.0',
            'rest.address: localhost', 'rest.bind-address: 0.0.0.0',
            'taskmanager.numberOfTaskSlots: 2', 'parallelism.default: 1',
            'jobmanager.memory.process.size: 768m', 'taskmanager.memory.process.size: 1024m',
            'taskmanager.memory.network.min: 64m', 'taskmanager.memory.network.max: 128m',
            'state.checkpoints.dir: file:///validation-checkpoints/checkpoints',
            'state.savepoints.dir: file:///validation-checkpoints/savepoints',
            'restart-strategy.type: fixed-delay', 'restart-strategy.fixed-delay.attempts: 20',
            'restart-strategy.fixed-delay.delay: 1s',
        ))
        for role in ('jobmanager', 'taskmanager'):
            network=self.local['network_name'] if self.local else 'host'
            settings=properties
            extra=[]
            if self.local:
                from tests.local_pipeline_guard import PORTS
                settings=settings.replace('jobmanager.rpc.address: localhost','jobmanager.rpc.address: xun-flink-jobmanager-'+self.token)
                settings=settings.replace('taskmanager.host: localhost','taskmanager.host: xun-flink-taskmanager-'+self.token)
                extra=['--label','xuntrade.local-run='+self.local['token']]
                if role=='jobmanager':extra+=['--publish',f'127.0.0.1:{PORTS["flink"]}:8081']
            identifier = command('docker', 'create', '--network', network, '--label',
                'xuntrade.validation-token=' + self.token, '--name', 'xun-flink-' + role + '-' + self.token,
                '--mount', f'type=bind,source={checkpoints},target=/validation-checkpoints',
                '--env', 'FLINK_PROPERTIES=' + settings, *extra, IMAGE, role)
            self.containers.append(identifier)
            command('docker', 'start', identifier)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                response = self.http.get('/overview')
                response.raise_for_status()
                if response.json()['slots-total'] >= 2:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(.5)
        raise TimeoutError('Owned Flink cluster did not become ready')

    def legacy_jar(self):
        """Compile the exact previously accepted v2 sources in a separate directory."""
        root = self.directory / 'legacy'
        prefix = 'backend/jobs/flink/normalize-bars/'
        names = command('git', 'ls-tree', '--full-tree', '-r', '--name-only', LEGACY_COMMIT, '--', prefix).splitlines()
        for name in names:
            relative = name.removeprefix(prefix)
            if relative != 'pom.xml' and not relative.startswith('src/main/'):
                continue
            destination = root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            result = subprocess.run(['git', 'show', LEGACY_COMMIT + ':' + name], cwd=BACKEND,
                                    check=True, capture_output=True, timeout=15)
            destination.write_bytes(result.stdout)
        if not (root / 'pom.xml').is_file() or not (root / 'src/main/java/com/xuntradeagent/jobs/flink/MarketBarNormalizer.java').is_file():
            raise RuntimeError('Pinned legacy Flink sources are unavailable')
        output = command('mvn', '-B', '-ntp', '-f', str(root / 'pom.xml'), '-DskipTests', 'package')
        (self.directory / 'legacy-build.log').write_text(output, encoding='utf-8')
        return root / 'target/normalize-bars.jar'

    def run(self, jar, *, group, savepoint=None, legacy=False,
            bootstrap='127.0.0.1:19094',clickhouse_url='http://127.0.0.1:18123'):
        if self.local:
            from tests.local_pipeline_guard import PORTS,container_endpoint
            if bootstrap=='127.0.0.1:19094':bootstrap=f'127.0.0.1:{PORTS["kafka"]}'
            if clickhouse_url=='http://127.0.0.1:18123':clickhouse_url=f'http://127.0.0.1:{PORTS["clickhouse"]}'
            bootstrap=container_endpoint(self.local,'kafka' if bootstrap.endswith(':'+str(PORTS['kafka'])) else 'case-kafka')
            clickhouse_url='http://'+container_endpoint(self.local,'clickhouse' if clickhouse_url.endswith(':'+str(PORTS['clickhouse'])) else 'case-clickhouse')
        with Path(jar).open('rb') as stream:
            response = self.http.post('/jars/upload', files={'jarfile': (Path(jar).name, stream, 'application/java-archive')}, timeout=60)
        response.raise_for_status()
        identifier = response.json()['filename'].replace('\\', '/').rsplit('/', 1)[-1]
        arguments = ['--bootstrap-servers', bootstrap, '--clickhouse-http-url', clickhouse_url,
                     '--clickhouse-user', 'default', '--clickhouse-password', 'test-only', '--group-id', group]
        if not legacy:
            arguments += ['--checkpoint-interval-ms', '1000', '--retain-checkpoints', 'true']
        request = {'programArgsList': arguments, 'parallelism': 1, 'allowNonRestoredState': False}
        if savepoint:
            request['savepointPath'] = savepoint
        response = self.http.post('/jars/' + identifier + '/run', json=request, timeout=30)
        response.raise_for_status()
        job = response.json()['jobid']
        self.jobs.append(job)
        self.wait_running(job)
        return job

    def wait_running(self, job):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            response = self.http.get('/jobs/' + job)
            response.raise_for_status()
            state = response.json()['state']
            if state == 'RUNNING':
                return
            if state in {'FAILED', 'CANCELED', 'FINISHED'}:
                raise RuntimeError('Flink job became ' + state)
            time.sleep(.25)
        raise TimeoutError('Flink job did not enter RUNNING')

    def stop_with_savepoint(self, job):
        response = self.http.post('/jobs/' + job + '/stop', json={
            'drain': False, 'targetDirectory': 'file:///validation-checkpoints/savepoints'})
        response.raise_for_status()
        trigger = response.json()['request-id']
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            response = self.http.get('/jobs/' + job + '/savepoints/' + trigger)
            response.raise_for_status()
            result = response.json()
            if result['status']['id'] == 'COMPLETED':
                location = result.get('operation', {}).get('location')
                if not location:
                    raise RuntimeError('Savepoint operation failed')
                return location
            time.sleep(.25)
        raise TimeoutError('Flink savepoint did not complete')

    def close(self):
        failures = []
        try:
            for job in self.jobs:
                for endpoint in ('', '/checkpoints', '/exceptions'):
                    try:
                        response = self.http.get('/jobs/' + job + endpoint)
                        (self.directory / (job + (endpoint.replace('/', '-') or '-job') + '.json')).write_text(
                            response.text, encoding='utf-8')
                    except httpx.HTTPError:
                        pass
            for identifier in reversed(self.containers):
                try:
                    details = json.loads(command('docker', 'inspect', identifier))[0]
                    if details['Config']['Labels'].get('xuntrade.validation-token') != self.token:
                        raise RuntimeError('Container ownership changed; no container was removed')
                    logs = subprocess.run(['docker', 'logs', identifier], capture_output=True, text=True, timeout=10)
                    (self.directory / (identifier[:12] + '.log')).write_text(logs.stdout + logs.stderr, encoding='utf-8')
                    command('docker', 'rm', '--force', '--volumes', identifier, timeout=15)
                except Exception as error:
                    failures.append(type(error).__name__)
        finally:
            self.http.close()
        if failures:
            raise RuntimeError('Owned cluster cleanup failed: ' + ', '.join(failures))
