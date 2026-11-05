"""Owned real API/Vite processes for browser acceptance on an isolated database."""
import asyncio
from contextlib import asynccontextmanager
import os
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


@asynccontextmanager
async def browser_app(database_url,artifact_dir,directory):
    backend=Path(__file__).resolve().parents[1]
    frontend=backend.parent/"frontend"
    directory.mkdir(parents=True,exist_ok=True)
    api_url,web_url="http://127.0.0.1:"+str(free_port()),"http://127.0.0.1:"+str(free_port())
    environment={**os.environ,"XUNTRADE_LOAD_LOCAL_CONFIG":"0","DATABASE_URL":database_url,
        "MVP_RESEARCH_BACKEND":"postgres","STRATEGY_STATE_BACKEND":"postgres","FACTOR_MINING_ENABLED":"1",
        "ARTIFACT_STORE":"filesystem","ARTIFACT_LOCAL_DIR":str(artifact_dir),"CORS_ALLOWED_ORIGINS":web_url,"VITE_API_BASE_URL":api_url}
    flags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0
    api=web=None
    with (directory/"api.log").open("wb") as api_log,(directory/"web.log").open("wb") as web_log:
        async def restart_api():
            nonlocal api
            await asyncio.to_thread(stop,api)
            api=subprocess.Popen([sys.executable,"-m","uvicorn","apps.api.src.main:app","--host","127.0.0.1","--port",api_url.rsplit(":",1)[1]],
                cwd=backend,env=environment,stdin=subprocess.DEVNULL,stdout=api_log,stderr=subprocess.STDOUT,creationflags=flags)
            await asyncio.to_thread(ready,api_url+"/healthz",api)
        try:
            await restart_api()
            web=subprocess.Popen([shutil.which("node"),str(frontend/"node_modules/vite/bin/vite.js"),"--host","127.0.0.1",
                "--port",web_url.rsplit(":",1)[1],"--strictPort"],cwd=frontend,env=environment,stdin=subprocess.DEVNULL,
                stdout=web_log,stderr=subprocess.STDOUT,creationflags=flags)
            await asyncio.to_thread(ready,web_url,web)
            yield SimpleNamespace(api_url=api_url,web_url=web_url,restart_api=restart_api)
        finally:
            await asyncio.to_thread(stop,web)
            await asyncio.to_thread(stop,api)
