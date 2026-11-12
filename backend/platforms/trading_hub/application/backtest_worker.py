"""Owned leases survive restarts; independent processes enforce calculation budgets."""
import asyncio
from contextlib import suppress
import hashlib
import json
from pathlib import Path
import sys
from uuid import uuid4

from platforms.factor_hub.adapters.mining_process import run_process
from platforms.factor_hub.adapters.phase_capabilities import compute_environment,read_packet,write_packet
from platforms.factor_hub.domain.mining_contracts import canonical_hash


class ReplayStopped(Exception):
    def __init__(self,state,reason):
        self.state,self.reason = state,reason


class BacktestWorker:
    def __init__(self, repository, *, preparation_environment, directory, worker_id=None, compute_seconds=30, prepare_seconds=15):
        self.repository,self.environment,self.directory = repository,preparation_environment,Path(directory)
        self.worker_id = worker_id or "backtest-"+uuid4().hex
        self.compute_seconds,self.prepare_seconds = compute_seconds,prepare_seconds

    async def run_once(self,run_id=None):
        grant = await self.repository.lease(self.worker_id,run_id=run_id) if run_id is not None else await self.repository.lease(self.worker_id)
        if grant is None:
            return False
        run_id,token = str(grant["run_id"]),str(grant["lease_token"])
        status = {"action":None}
        usage = {"maximum_rss_bytes":0,"elapsed_ms":0}
        async def keep():
            while True:
                try:
                    row = await self.repository.heartbeat(run_id,token)
                except Exception:
                    status["action"] = "LEASE_LOST"
                    return
                if row is None:
                    status["action"] = "LEASE_LOST"
                    return
                if row["cancel_requested"]:
                    status["action"] = "CANCELLED"
                    return
                await asyncio.sleep(.5)
        async def heartbeat():
            return status["action"]
        async def phase(role,payload,label):
            directory = (self.directory/run_id/token/label).resolve()
            directory.mkdir(parents=True,exist_ok=False)
            input_file = directory/"input.json"
            digest = write_packet(input_file,role="backtest."+role,run_id=run_id,request_hash=grant["request_hash"],payload=payload)
            outcome = await run_process([sys.executable,"-m","apps.backtest_service.phase","--role",role,
                "--input",str(input_file),"--input-sha256",digest,"--directory",str(directory)],
                cwd=Path(__file__).resolve().parents[3],environment=self.environment if role=="prepare" else compute_environment(),
                directory=directory,seconds=self.prepare_seconds if role=="prepare" else self.compute_seconds,
                memory_mb=512,heartbeat=heartbeat,output_limit=32*1024**2)
            usage["maximum_rss_bytes"] = max(usage["maximum_rss_bytes"],outcome.maximum_rss_bytes)
            usage["elapsed_ms"] += outcome.elapsed_ms
            if outcome.state != "SUCCEEDED":
                raise ReplayStopped(outcome.state,outcome.reason)
            file = directory/"result.json"
            packet = read_packet(file,role="backtest."+role,expected_hash=hashlib.sha256(file.read_bytes()).hexdigest(),max_bytes=32*1024**2)
            if packet["run_id"] != run_id or packet["request_hash"] != grant["request_hash"]:
                raise ValueError("backtest phase output identity mismatch")
            value = packet["payload"]
            usage["maximum_rss_bytes"] = max(usage["maximum_rss_bytes"],value["usage"]["maximum_rss_bytes"])
            if usage["maximum_rss_bytes"]>512*1024**2:
                raise ReplayStopped("BUDGET_EXHAUSTED","MEMORY_LIMIT")
            if "error" in value:
                raise ReplayStopped(**value["error"])
            return value["result"]
        keeper = asyncio.create_task(keep())
        try:
            request = json.loads(grant["request_json"]) if isinstance(grant["request_json"],str) else grant["request_json"]
            prepared = await phase("prepare",{"request":request},"input")
            report = await phase("compute",prepared,"replay")
            current = await phase("prepare",{"request":request},"reauthorize")
            if canonical_hash(current) != canonical_hash(prepared):
                raise ReplayStopped("FAILED","BACKTEST_INPUT_CHANGED_BEFORE_COMMIT")
            await self.repository.finish(run_id,token,state="SUCCEEDED",report=report,usage=usage)
        except ReplayStopped as exc:
            if exc.state != "LEASE_LOST":
                await self.repository.finish(run_id,token,state=exc.state,reason=exc.reason,usage=usage)
        except Exception:
            await self.repository.finish(run_id,token,state="FAILED",reason="BACKTEST_STAGE_FAILED",usage=usage)
        finally:
            keeper.cancel()
            with suppress(asyncio.CancelledError):
                await keeper
        return True
