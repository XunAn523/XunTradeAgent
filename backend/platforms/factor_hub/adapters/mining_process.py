"""Watch a separately owned process; no compute work runs in the API loop."""
from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import psutil


@dataclass(frozen=True)
class ProcessOutcome:
    state: str
    reason: str | None
    return_code: int
    maximum_rss_bytes: int
    elapsed_ms: int


def _kill_owned(process: psutil.Process):
    try:
        children=process.children(recursive=True)
    except psutil.NoSuchProcess:
        children=[]
    for child in reversed(children):
        try:
            child.kill()
        except psutil.NoSuchProcess:
            pass
    try:
        process.kill()
    except psutil.NoSuchProcess:
        pass
    return [*children,process]


async def run_process(command: list[str], *, cwd: Path, environment: dict, directory: Path,
                      seconds: float, memory_mb: int, grace_seconds=0.25, heartbeat=None,
                      progress=None, output_limit=128*1024**2) -> ProcessOutcome:
    """Heartbeat exceptions propagate after killing the owned process tree.

    The deadline includes interpreter startup. Polling grace is explicit and
    bounded; progress is drained even after a kill so started trials are counted.
    """
    if seconds<=0 or memory_mb<=0 or not 0.01<=grace_seconds<=1:
        raise ValueError("invalid process resource budget")
    directory.mkdir(parents=True,exist_ok=True)
    log=directory/"process.log"
    journal=directory/"progress.ndjson"
    result=directory/"result.json"
    if any(path.exists() for path in (log,journal,result)):
        raise ValueError("a compute attempt must use a fresh output directory")
    start=time.monotonic()
    cursor=0
    peak=0
    state,reason="SUCCEEDED",None
    async def drain():
        nonlocal cursor
        if progress is None or not journal.exists():
            return
        if journal.stat().st_size>4*1024**2:
            raise ValueError("compute progress exceeds its byte budget")
        with journal.open("rb") as stream:
            stream.seek(cursor)
            while True:
                line=stream.readline(65537)
                if not line:
                    break
                if len(line)>65536:
                    raise ValueError("compute progress record exceeds its byte budget")
                if not line.endswith(b"\n"):
                    break
                await progress(json.loads(line))
                cursor=stream.tell()
    async def service():
        await drain()
        return await heartbeat() if heartbeat else None
    with log.open("wb") as logs:
        child=subprocess.Popen([sys.executable,'-m','platforms.shared.runtime.process_guardian','--',*command],
            cwd=cwd,env=environment,stdin=subprocess.PIPE,close_fds=True,
            stdout=logs,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
        owned=psutil.Process(child.pid)
        servicing=None
        terminated=[]
        try:
            while True:
                try:
                    # Windows venv python.exe may be a launcher whose actual
                    # interpreter is a child. Account for the entire owned tree.
                    members=[owned,*owned.children(recursive=True)]
                    total=0
                    for member in members:
                        try:
                            memory=member.memory_info()
                            total+=max(memory.rss,getattr(memory,"peak_wset",0))
                        except psutil.NoSuchProcess:
                            pass
                    peak=max(peak,total)
                except psutil.NoSuchProcess:
                    pass
                # Database/service IO must not hold up memory/deadline checks.
                if servicing is None:
                    servicing=asyncio.create_task(service())
                if servicing.done():
                    action=servicing.result()
                    servicing=None
                    if action=="CANCELLED":
                        state,reason="CANCELLED","CANCEL_REQUESTED"
                    elif action=="LEASE_LOST":
                        state,reason="LEASE_LOST","LEASE_LOST"
                if state=="SUCCEEDED":
                    if peak>memory_mb*1024**2:
                        state,reason="BUDGET_EXHAUSTED","MEMORY_LIMIT"
                    elif time.monotonic()-start>=seconds:
                        state,reason="BUDGET_EXHAUSTED","WALL_TIME_LIMIT"
                    elif log.stat().st_size>1024**2 or (result.exists() and result.stat().st_size>output_limit):
                        state,reason="BUDGET_EXHAUSTED","OUTPUT_LIMIT"
                if state!="SUCCEEDED":
                    terminated.extend(_kill_owned(owned))
                    break
                if child.poll() is not None:
                    if child.returncode:
                        state,reason="FAILED","COMPUTE_PROCESS_EXIT"
                    break
                await asyncio.sleep(min(grace_seconds,0.05))
        finally:
            child.stdin.close()
            if child.poll() is None:
                terminated.extend(_kill_owned(owned))
            if servicing is not None:
                servicing.cancel()
                with suppress(asyncio.CancelledError):
                    await servicing
            # Reap without blocking the API/event loop on an unbounded wait.
            await asyncio.to_thread(child.wait,timeout=5)
            if terminated:
                _,alive=await asyncio.to_thread(psutil.wait_procs,terminated,timeout=5)
                if alive:
                    raise RuntimeError("owned compute process tree did not exit after termination")
            await drain()
    return ProcessOutcome(state,reason,child.returncode,peak,int((time.monotonic()-start)*1000))
