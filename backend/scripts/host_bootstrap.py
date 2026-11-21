"""Current-user logon: wait for Docker Desktop, then run the recorded guardian."""
import argparse,hashlib,json,os,subprocess,time
from pathlib import Path
import psutil
from scripts.host_guardian import Guardian,contained,read,write
from platforms.shared.adapters.object_store.publication_lock import publication_lock

def wait_docker(timeout=300,*,run=subprocess.run,sleep=time.sleep,clock=time.monotonic):
    deadline=clock()+timeout;requested=False
    while clock()<deadline:
        try:
            result=run(['docker','info','--format','{{.OSType}}'],capture_output=True,timeout=10)
            if result.returncode==0 and result.stdout.strip()==b'linux':return
            if not requested:
                run(['docker','desktop','start','--detach'],capture_output=True,timeout=30,creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
                requested=True
        except (OSError,subprocess.TimeoutExpired):pass
        sleep(2)
    raise TimeoutError('DOCKER_STARTUP_TIMEOUT')

class StartupGuardian(Guardian):
    def __init__(self,configuration,startup):
        super().__init__(configuration);self.startup=startup;self.boot_recorded=False

    def event(self,state,reasons):
        result=super().event(state,reasons)
        if state=='READY' and not self.boot_recorded:
            metadata,_,_=self.release()
            receipt={'state':'READY','boot_time':psutil.boot_time(),'pid':os.getpid(),'source_sha':metadata['source_sha'],
                'checked_at':result['checked_at'],'trigger':'CURRENT_USER_LOGON','host_reboot_verified':False}
            if self.startup.get('reboot_acceptance'):
                plan_path=contained(self.root,self.startup['reboot_acceptance'])
                if plan_path.exists():
                    plan=read(plan_path)
                    if psutil.boot_time()>plan['previous_boot_time'] and metadata['source_sha']==plan['source_sha']:
                        try:
                            helper=contained(self.root,plan['helper'])
                            if hashlib.sha256(helper.read_bytes()).hexdigest()!=plan['helper_sha256']:raise ValueError('REBOOT_ACCEPTANCE_HELPER_CHANGED')
                            check=subprocess.run([__import__('sys').executable,str(helper)],cwd=self.root.parent,capture_output=True,timeout=120)
                            receipt['host_reboot_verified']=check.returncode==0
                        except Exception as error:receipt['acceptance_error_class']=type(error).__name__
            write(contained(self.root,self.startup['receipt']),receipt);self.boot_recorded=True
        return result

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--config',type=Path,required=True);args=parser.parse_args()
    config=read(args.config);root=Path(config['control_root']).resolve();contained(root,args.config)
    state=contained(root,config['state_directory']);state.mkdir(parents=True,exist_ok=True)
    try:
        with publication_lock(state/'bootstrap',timeout=.2):
            write(state/'bootstrap-state.json',{'state':'WAITING_FOR_DOCKER','boot_time':psutil.boot_time()})
            try:wait_docker(int(config.get('docker_timeout_seconds',300)))
            except TimeoutError:
                write(state/'bootstrap-state.json',{'state':'DOCKER_STARTUP_TIMEOUT','boot_time':psutil.boot_time()});raise SystemExit(1) from None
            StartupGuardian(contained(root,config['guardian_config']),config).run()
    except TimeoutError:
        write(state/'bootstrap-state.json',{'state':'ALREADY_RUNNING','boot_time':psutil.boot_time()})
    except Exception as error:
        write(state/'bootstrap-state.json',{'state':'FAILED','error_class':type(error).__name__});raise SystemExit(1) from None

if __name__=='__main__':main()
