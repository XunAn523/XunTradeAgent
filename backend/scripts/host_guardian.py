"""Local host control plane: recorded release only, no business task polling.

The private configuration lives under backend/var/deployments. It contains
owned Docker IDs, a reviewed backup helper and budgets, never model secrets.
"""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import math
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import time
from uuid import uuid4

import httpx
import psutil

from platforms.shared.adapters.object_store.publication_lock import publication_lock


def read(path):return json.loads(Path(path).read_text(encoding='utf-8'))


def write(path,value):
    temporary=path.with_suffix(path.suffix+'.tmp')
    with temporary.open('w',encoding='utf-8') as stream:
        json.dump(value,stream,ensure_ascii=True,indent=2);stream.flush();os.fsync(stream.fileno())
    os.replace(temporary,path)


def contained(root,value):
    path=Path(value).resolve()
    if not path.is_relative_to(root.resolve()):raise ValueError('Unregistered control path')
    return path


def process_owned(record):
    if record['created']<psutil.boot_time():return False
    try:
        process=psutil.Process(record['pid'])
        if abs(process.create_time()-record['created'])>=.001:return False
        return process.cmdline()==record['arguments'] and Path(process.cwd()).resolve()==Path(record['cwd']).resolve()
    except (psutil.NoSuchProcess,psutil.AccessDenied):return False


def disk_budget(path,minimum):
    free=shutil.disk_usage(path).free
    if free<minimum:raise OSError('Disk budget unavailable')
    return free


class Guardian:
    def __init__(self,configuration):
        self.path=Path(configuration).resolve();self.config=read(self.path)
        self.root=Path(self.config['control_root']).resolve()
        contained(self.root,self.path)
        self.state=contained(self.root,self.config['state_directory']);self.state.mkdir(exist_ok=True,parents=True)
        self.minimum=int(self.config.get('minimum_free_bytes',2*1024**3))
        if self.minimum<64*1024**2:raise ValueError('Invalid disk reserve')
        self.backup_policy=self.config.get('backup_policy','helper-v1')
        self.interval=int(self.config.get('backup_interval_seconds',86400))
        if self.backup_policy not in {'manifest-v1','helper-v1'} or self.interval<=0:
            raise ValueError('Invalid backup policy')
        self.backup_status={}
        self.retry_after=0

    def event(self,state,reasons):
        # Fixed codes only. Never include errors, request bodies or credentials.
        value={'checked_at':datetime.now(timezone.utc).isoformat(),'state':state,'reasons':sorted(set(reasons))}
        value['backup']=self.backup_status
        previous=read(self.state/'status.json') if (self.state/'status.json').is_file() else None
        write(self.state/'status.json',value)
        if previous is None or (previous['state'],previous['reasons'])!=(state,value['reasons']):
            path=self.state/'events.jsonl'
            if path.exists() and path.stat().st_size>1024**2:
                os.replace(path,self.state/'events.previous.jsonl')
            with path.open('a',encoding='utf-8') as stream:stream.write(json.dumps(value)+'\n')
        return value

    def dependencies(self):
        if self.config.get('runtime_manifest'):
            from scripts.runtime_isolation import verify_runtime
            verify_runtime(read(contained(self.root,self.config['runtime_manifest'])),running=False)
        for item in self.config.get('containers',[]):
            result=subprocess.run(['docker','inspect',item['id']],capture_output=True,timeout=10,check=True)
            row=json.loads(result.stdout)[0]
            if row['Id']!=item['id'] or any(row['Config']['Labels'].get(k)!=v for k,v in item['labels'].items()):
                raise ValueError('Container ownership changed')
            if not row['State']['Running']:
                subprocess.run(['docker','start',item['id']],capture_output=True,timeout=30,check=True)

    def release(self):
        metadata=read(contained(self.root,self.config['active_release']))
        profile_path=contained(self.root,metadata['profile']);profile=read(profile_path)
        operator=contained(self.root,metadata['operator'])
        if operator.name!='operate.py':raise ValueError('Unknown release operator')
        release=contained(self.root,metadata['release_root'])
        if not (release/'backend/scripts/worker_runtime.py').is_file():raise ValueError('Missing pinned release')
        return metadata,profile,operator

    def ensure_release(self):
        metadata,profile,operator=self.release()
        names=tuple(self.config.get('release_processes',('api','frontend','supervisor')))
        if not names or set(names)-{'api','frontend','supervisor','feed'}:raise ValueError('Unknown release process')
        if all(name in metadata and process_owned(metadata[name]) for name in names):return 'RUNNING'
        # A mismatched live current-boot PID is never killed or adopted.
        for name in names:
            record=metadata.get(name)
            if (record and record['created']>=psutil.boot_time() and psutil.pid_exists(record['pid'])
                    and not process_owned(record)):raise ValueError('Release ownership changed')
        sys.path.insert(0,str(operator.parent))
        try:module=runpy.run_path(str(operator))
        finally:sys.path.remove(str(operator.parent))
        for name in names:
            if name in metadata and metadata[name]['created']<psutil.boot_time():metadata.pop(name)
        # A partial current-boot release must first pass its quiet-work guard.
        if any(process_owned(metadata[name]) for name in names if name in metadata):
            module['quiet'](profile);module['stop'](metadata,profile)
        else:
            # Worker ownership checks handle surviving children or preboot PIDs.
            module['stop'](metadata,profile)
        module['start'](metadata,profile);return 'RESTORED'

    def _backup_age(self):
        receipt=self.state/'last-backup.json'
        if not receipt.is_file():return None
        try:
            last=read(receipt)
            age=time.time()-float(last['completed_epoch'])
            if not math.isfinite(age) or age<0 or last['helper_sha256']!=self.config['backup_helper_sha256']:
                return None
            if self.backup_policy!=last.get('policy','helper-v1'):return None
            if self.backup_policy=='manifest-v1':
                if last['source_sha']!=self.release()[0]['source_sha']:return None
                manifest=contained(self.state,self.state/'manifests'/(last['backup_id']+'.json'))
                if hashlib.sha256(manifest.read_bytes()).hexdigest()!=last['manifest_sha256']:return None
            return int(age)
        except (OSError,ValueError,TypeError,KeyError,OverflowError,AttributeError):
            return None

    def backup(self):
        reserve=int(self.config.get('backup_reserve_bytes',512*1024**2))
        if reserve<0:raise ValueError('Invalid backup reserve')
        disk_budget(self.root,self.minimum+reserve)
        helper=contained(self.root,self.config['backup_helper'])
        if hashlib.sha256(helper.read_bytes()).hexdigest()!=self.config['backup_helper_sha256']:raise ValueError('Backup helper changed')
        environment=dict(os.environ);environment.update(self.config.get('backup_environment',{}))
        evidence={'policy':self.backup_policy,'helper_sha256':self.config['backup_helper_sha256']}
        if self.backup_policy=='manifest-v1':
            from scripts.backup_manifest import verify_manifest
            release=self.release()[0]['source_sha']
            identity=str(uuid4())
            directory=contained(self.state,self.state/'manifests')
            directory.mkdir(exist_ok=True)
            manifest=directory/(identity+'.json')
            environment.update(XUNTRADE_BACKUP_MANIFEST=str(manifest),XUNTRADE_BACKUP_ID=identity,
                               XUNTRADE_BACKUP_RELEASE=release)
        # Helper reports only after an owned, isolated restore and comparison.
        result=subprocess.run([sys.executable,str(helper)],cwd=self.root.parent,env=environment,
            capture_output=True,timeout=600)
        if result.returncode:raise RuntimeError('Backup restore check failed')
        if self.backup_policy=='manifest-v1':
            verified=verify_manifest(manifest,self.root,release)
            if verified['backup_id']!=identity or self.release()[0]['source_sha']!=release:
                raise ValueError('Backup identity changed')
            evidence.update(verified,source_sha=release)
        write(self.state/'last-backup.json',dict(evidence,completed_epoch=time.time()))

    def _schedule_backup(self,enabled,reasons):
        age=self._backup_age()
        due=age is None or age>=self.interval
        self.backup_status={'policy':self.backup_policy,'age_seconds':age,'interval_seconds':self.interval,
                            'state':'DISABLED' if not enabled else 'CURRENT'}
        if not enabled or not due:return
        # Historical market collection errors are advisory for backups only.
        # Keep them visible in the overall health and do not relax safety checks.
        if set(reasons)-{'COLLECTION_REQUIRES_REVIEW'}:
            self.backup_status['state']='BLOCKED'
        elif time.monotonic()<self.retry_after:
            self.backup_status['state']='RETRY_WAIT'
            reasons.append('BACKUP_RESTORE_FAILED')
        else:
            try:
                self.backup()
                self.backup_status.update(state='COMPLETED',age_seconds=0)
                return
            except Exception:
                self.retry_after=time.monotonic()+300
                reasons.append('BACKUP_RESTORE_FAILED')
                self.backup_status['state']='FAILED'
        if age is not None or 'backup_helper' in self.config:
            reasons.append('BACKUP_OVERDUE')

    def tick(self,*,backup=True):
        reasons=[]
        try:disk_budget(self.root,self.minimum)
        except OSError:reasons.append('DISK_RESERVE_LOW')
        if reasons:
            self._schedule_backup(backup,reasons)
            return self.event('DEGRADED',reasons)
        try:self.dependencies()
        except Exception:reasons.append('DEPENDENCY_START_FAILED')
        if not reasons and self.config.get('flink'):
            try:
                from scripts.flink_checkpoint_guard import reconcile
                _,profile,_=self.release()
                reconcile(self.config['flink'],profile,self.state)
            except Exception:reasons.append('FLINK_CHECKPOINT_RECOVERY_FAILED')
        if not reasons:
            try:self.ensure_release()
            except Exception:reasons.append('RELEASE_RECOVERY_FAILED')
        with httpx.Client(trust_env=False,timeout=5) as client:
            try:
                response=client.get(self.config['readiness_url']);response.raise_for_status()
                if response.json()['status']!='ready':reasons.append('READINESS_DEGRADED')
                collection=client.get(self.config['collection_health_url']);collection.raise_for_status();value=collection.json()
                if value['state']!='KNOWN':reasons.append('COLLECTION_OBSERVATION_UNAVAILABLE')
                if any(row['unresolved_dead'] or row['lineage_unknown'] for row in value['sources']):reasons.append('COLLECTION_REQUIRES_REVIEW')
                if value['projections']['oldest_pending_seconds']>300:reasons.append('PROJECTION_LAG_HIGH')
            except Exception:reasons.append('READINESS_UNAVAILABLE')
        self._schedule_backup(backup,reasons)
        if self.config.get('observe_synthetic_paper'):
            try:
                from scripts.paper_trial_monitor import capture
                _,profile,_=self.release()
                if capture(profile['DATABASE_URL'],self.state)['state']=='RECONCILIATION_FAILED':reasons.append('PAPER_RECONCILIATION_FAILED')
            except Exception:reasons.append('PAPER_OBSERVATION_UNAVAILABLE')
        return self.event('DEGRADED' if reasons else 'READY',reasons)

    def run(self,*,once=False,backup=True):
        # OS file lock releases on crash and host reboot; no PID-based adoption.
        with publication_lock(self.state/'guardian',timeout=.2):
            write(self.state/'process.json',{'pid':os.getpid(),'created':psutil.Process().create_time()})
            while True:
                result=self.tick(backup=backup)
                if once:return result
                time.sleep(30)


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--config',type=Path,required=True)
    parser.add_argument('--once',action='store_true');parser.add_argument('--no-backup',action='store_true');args=parser.parse_args()
    try:
        value=Guardian(args.config).run(once=args.once,backup=not args.no_backup)
        if value:print(json.dumps(value))
    except TimeoutError:print(json.dumps({'state':'ALREADY_RUNNING'}))
    except Exception as error:
        print(json.dumps({'state':'FAILED','error_class':type(error).__name__}));raise SystemExit(1) from None


if __name__=='__main__':main()
