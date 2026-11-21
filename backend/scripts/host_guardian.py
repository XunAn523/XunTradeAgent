"""Local host control plane: recorded release only, no business task polling.

The private configuration lives under backend/var/deployments. It contains
owned Docker IDs, a reviewed backup helper and budgets, never model secrets.
"""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import time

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

    def event(self,state,reasons):
        # Fixed codes only. Never include errors, request bodies or credentials.
        value={'checked_at':datetime.now(timezone.utc).isoformat(),'state':state,'reasons':sorted(set(reasons))}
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

    def backup(self):
        receipt=self.state/'last-backup.json'
        if receipt.is_file() and time.time()-read(receipt)['completed_epoch']<self.config.get('backup_interval_seconds',86400):return
        disk_budget(self.root,self.minimum+int(self.config.get('backup_reserve_bytes',512*1024**2)))
        helper=contained(self.root,self.config['backup_helper'])
        if hashlib.sha256(helper.read_bytes()).hexdigest()!=self.config['backup_helper_sha256']:raise ValueError('Backup helper changed')
        environment=dict(os.environ);environment.update(self.config.get('backup_environment',{}))
        # Helper reports only after an owned, isolated restore and comparison.
        result=subprocess.run([sys.executable,str(helper)],cwd=self.root.parent,env=environment,
            capture_output=True,timeout=600)
        if result.returncode:raise RuntimeError('Backup restore check failed')
        write(receipt,{'completed_epoch':time.time(),'helper_sha256':self.config['backup_helper_sha256']})

    def tick(self,*,backup=True):
        reasons=[]
        try:disk_budget(self.root,self.minimum)
        except OSError:reasons.append('DISK_RESERVE_LOW')
        if reasons:return self.event('DEGRADED',reasons)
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
        if backup and not reasons:
            try:self.backup()
            except Exception:reasons.append('BACKUP_RESTORE_FAILED')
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
