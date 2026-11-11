"""Owned real API/Vite processes for browser acceptance on an isolated database."""
import asyncio
from contextlib import asynccontextmanager
import os
import multiprocessing
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time
from types import SimpleNamespace
from urllib.request import ProxyHandler,build_opener

import psutil


def free_port():
    with socket.socket() as stream:
        stream.bind(("127.0.0.1",0))
        return stream.getsockname()[1]


def ready(url,process):
    client=build_opener(ProxyHandler({}))
    deadline=time.monotonic()+25
    while time.monotonic()<deadline:
        if process.poll() is not None:
            raise AssertionError("acceptance service exited before readiness")
        try:
            with client.open(url,timeout=1) as response:
                if response.status==200:
                    return
        except (OSError,TimeoutError):
            time.sleep(0.1)
    raise AssertionError("acceptance service did not become ready")


def stop(process):
    if process is None or process.poll() is not None:
        return
    from platforms.factor_hub.adapters.mining_process import _kill_owned
    members=_kill_owned(psutil.Process(process.pid))
    process.wait(timeout=5)
    _,alive=psutil.wait_procs(members,timeout=5)
    if alive:
        raise AssertionError("acceptance service process tree did not exit")


def serve_api(listener,environment,log_path,app_target):
    """Spawn-safe target; retain the same owned listener across API restarts."""
    os.environ.clear()
    os.environ.update(environment)
    import uvicorn
    with Path(log_path).open('a',encoding='utf-8') as log:
        sys.stdout=sys.stderr=log
        # The retained Windows socket cannot be rebound to a replacement IOCP.
        # Use Uvicorn's supported custom selector loop for this test supervisor.
        loop='asyncio:SelectorEventLoop' if os.name=='nt' else 'auto'
        uvicorn.Server(uvicorn.Config(app_target,loop=loop)).run(sockets=[listener])


class ApiProcess:
    def __init__(self,listener,environment,log_path,app_target):
        self.process=multiprocessing.get_context('spawn').Process(target=serve_api,args=(listener,environment,str(log_path),app_target))
        self.process.start()
        self.pid=self.process.pid

    def poll(self):
        return self.process.exitcode

    def wait(self,timeout):
        self.process.join(timeout)
        if self.process.exitcode is None:
            raise TimeoutError('acceptance API did not exit')
        return self.process.exitcode


@asynccontextmanager
async def browser_app(database_url,artifact_dir,directory,*,production=False,app_target='apps.api.src.main:app',frontend_root=None):
    backend=Path(__file__).resolve().parents[1]
    frontend=backend.parent/"frontend"
    if frontend_root is not None:
        frontend=Path(frontend_root).resolve()
        assert frontend.is_relative_to((backend/'var/validation').resolve()) and (frontend/'package.json').is_file()
    directory.mkdir(parents=True,exist_ok=True)
    listener=socket.socket()
    listener.bind(('127.0.0.1',0))
    listener.listen(128)
    api_url,web_url="http://127.0.0.1:"+str(listener.getsockname()[1]),"http://127.0.0.1:"+str(free_port())
    environment={**os.environ,"XUNTRADE_LOAD_LOCAL_CONFIG":"0","DATABASE_URL":database_url,
        "MVP_RESEARCH_BACKEND":"postgres","STRATEGY_STATE_BACKEND":"postgres","FACTOR_MINING_ENABLED":"1",
        "ARTIFACT_STORE":"filesystem","ARTIFACT_LOCAL_DIR":str(artifact_dir),"CORS_ALLOWED_ORIGINS":web_url,"VITE_API_BASE_URL":api_url}
    flags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0
    api=web=None
    api_log=directory/'api.log'
    api_log.write_bytes(b'')
    with (directory/"web.log").open("wb") as web_log:
        async def restart_api():
            nonlocal api
            await asyncio.to_thread(stop,api)
            api=ApiProcess(listener,environment,api_log,app_target)
            await asyncio.to_thread(ready,api_url+"/healthz",api)
        try:
            await restart_api()
            web=subprocess.Popen([shutil.which("node"),str(frontend/"node_modules/vite/bin/vite.js"),*(['preview'] if production else []),"--host","127.0.0.1",
                "--port",web_url.rsplit(":",1)[1],"--strictPort"],cwd=frontend,env=environment,stdin=subprocess.DEVNULL,
                stdout=web_log,stderr=subprocess.STDOUT,creationflags=flags)
            await asyncio.to_thread(ready,web_url,web)
            yield SimpleNamespace(api_url=api_url,web_url=web_url,restart_api=restart_api)
        finally:
            await asyncio.to_thread(stop,web)
            await asyncio.to_thread(stop,api)
            listener.close()
