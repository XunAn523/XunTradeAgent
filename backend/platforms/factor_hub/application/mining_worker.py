"""Durable F1 phase orchestration. The API never starts this worker implicitly."""
import asyncio
import logging
import traceback
from contextlib import suppress
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from platforms.data_hub.domain.data_use import DataUse
from platforms.factor_hub.adapters.mining_finalizer import MiningFinalizer
from platforms.factor_hub.adapters.phase_executor import execute_phase
from platforms.factor_hub.adapters.postgres_mining_repository import LeaseLost,CancellationRequested,decoded
from platforms.factor_hub.domain.mining_contracts import MiningRequest,RUNTIME_POLICY,canonical_hash
from platforms.factor_hub.domain.registry import registry_manifest


class PhaseStopped(RuntimeError):
    def __init__(self,state,reason):
        self.state,self.reason=state,reason


def evidence_ref(artifact,role):
    return {"artifact_id":artifact.artifact_id,"sha256":artifact.sha256,"role":role}


class MiningWorker:
    def __init__(self,*,repository,artifacts,snapshots,preparation_environment,directory:Path,worker_id=None,enabled=False):
        self.repository,self.artifacts,self.snapshots=repository,artifacts,snapshots
        self.preparation_environment=preparation_environment
        self.directory=directory.resolve()
        self.worker_id=worker_id or "f1-worker-"+uuid4().hex
        self.enabled=enabled

    async def verify_combination(self,request,prepared,manifest):
        if request.engine_id!='factor_combination_v1':return
        from platforms.factor_hub.application.factor_library import FactorLibrary
        library=FactorLibrary(self.repository,self.artifacts,self.snapshots)
        first=datetime.fromisoformat(prepared['snapshot']['start_at'])
        lookup={(r['factor_id'],r['revision']):r for r in manifest}
        for ref in request.combination.factors:
            frozen=lookup.get((str(ref.factor_id),ref.revision))
            if frozen is None:raise PhaseStopped('FAILED','COMBINATION_REFERENCE_MISSING')
            row,proof=await library.load_reference(str(ref.factor_id),ref.revision)
            if proof['formula_hash']!=frozen['formula_hash'] or decoded(row['execution_definition'])!=frozen['definition']:
                raise PhaseStopped('FAILED','COMBINATION_REFERENCE_CHANGED')
            source,rows=await self.snapshots.read_rows(str(row['dataset_snapshot_id']),DataUse.FACTOR)
            from platforms.factor_hub.domain.factor_combination import compatible_sources
            try:compatible_sources(source,prepared['snapshot'])
            except ValueError as exc:raise PhaseStopped('FAILED','COMBINATION_COMPONENT_SOURCE_INCOMPATIBLE') from exc
            if any(datetime.fromisoformat(b['close_time'])>=first for b in rows):
                raise PhaseStopped('FAILED','COMPONENT_STUDY_MUST_PRECEDE_COMBINATION_INPUT')

    async def run_once(self,run_id=None):
        if not self.enabled:
            return False
        grant=await self.repository.lease(self.worker_id,run_id=run_id) if run_id is not None else await self.repository.lease(self.worker_id)
        if grant is None:
            return False
        run_id,token=str(grant["run_id"]),str(grant["lease_token"])
        status={"action":None}
        async def keep():
            while True:
                try:
                    row=await self.repository.heartbeat(run_id,token)
                except Exception:
                    status["action"]="LEASE_LOST"
                    return
                if row is None:
                    status["action"]="LEASE_LOST"
                    return
                if row["cancel_requested"]:
                    status["action"]="CANCELLED"
                    return
                await asyncio.sleep(0.5)
        keeper=asyncio.create_task(keep())
        async def heartbeat():
            return status["action"]
        try:
            await self._run(grant,heartbeat)
        except (LeaseLost,):
            # A replacement worker owns recovery. This worker cannot write a result.
            pass
        except CancellationRequested:
            with suppress(LeaseLost):
                await self.repository.terminal(run_id,token,"CANCELLED",error={"reason":"CANCEL_REQUESTED"})
        except PhaseStopped as exc:
            if exc.state!="LEASE_LOST":
                with suppress(LeaseLost,CancellationRequested):
                    await self.repository.terminal(run_id,token,exc.state,error={"reason":exc.reason})
        except Exception as exc:
            # Do not copy connection strings, provider payloads or credentials into errors.
            logging.getLogger(__name__).error("mining stage failed: %s; frames=%s",type(exc).__name__,
                [(Path(frame.filename).name,frame.lineno,frame.name) for frame in traceback.extract_tb(exc.__traceback__)])
            with suppress(LeaseLost,CancellationRequested):
                await self.repository.terminal(run_id,token,"FAILED",error={"reason":"MINING_STAGE_FAILED","error_class":type(exc).__name__})
        finally:
            keeper.cancel()
            with suppress(asyncio.CancelledError):
                await keeper
        return True

    async def _run(self,grant,heartbeat):
        run_id,token=str(grant["run_id"]),str(grant["lease_token"])
        request=MiningRequest.model_validate(grant["request_json"])
        if request.request_hash()!=grant['request_hash'] or canonical_hash(grant['request_json'])!=grant['request_hash']:
            raise PhaseStopped('FAILED','REQUEST_HASH_MISMATCH')
        if grant["registry_manifest"]!=registry_manifest(request.engine_id):
            raise PhaseStopped("FAILED","REGISTRY_IMPLEMENTATION_CHANGED")
        async def put(role,payload):
            return await self.artifacts.put(run_id,grant["request_hash"],role,payload)
        async def read(reference):
            return await self.artifacts.get(reference["artifact_id"],run_id=run_id,request_hash=grant["request_hash"],
                role=reference["role"],expected_hash=reference["sha256"])
        async def checkpoint(stage,artifact,*,summary=None,snapshot_id=None):
            await self.repository.checkpoint(run_id,token,stage=stage,artifact_id=artifact.artifact_id,
                artifact_hash=artifact.sha256,summary=summary,snapshot_id=snapshot_id)
        async def execute(role,payload):
            seconds=await self.repository.remaining_seconds(run_id,token,role)
            if seconds<=0:
                raise PhaseStopped("FAILED" if role=="prepare" else "BUDGET_EXHAUSTED",
                    "DATA_WAIT_TIMEOUT" if role=="prepare" else "WALL_TIME_LIMIT")
            async def progress(item):
                await self.repository.trial_progress(run_id,token,item)
            outcome,result=await execute_phase(role=role,run_id=run_id,request_hash=grant["request_hash"],payload=payload,
                directory=self.directory/run_id/(str(grant["attempt_count"])+"-"+role+"-"+uuid4().hex),
                seconds=seconds,memory_mb=request.budget.max_memory_mb,grace_seconds=request.budget.watchdog_grace_seconds,
                heartbeat=heartbeat,progress=progress if role=="search" else None,
                preparation_environment=self.preparation_environment if role=="prepare" else None)
            if outcome.state!="LEASE_LOST":
                await self.repository.usage(run_id,token,maximum_rss_bytes=outcome.maximum_rss_bytes,elapsed_ms=outcome.elapsed_ms)
            if outcome.state!="SUCCEEDED":
                raise PhaseStopped(outcome.state,outcome.reason)
            if role!='prepare' and await self.repository.remaining_seconds(run_id,token,role)<=0:
                raise PhaseStopped('BUDGET_EXHAUSTED','WALL_TIME_LIMIT')
            return result
        stage=grant["stage"]
        if stage!='PREPARING' and decoded(grant['summary_json']).get('runtime_policy')!=RUNTIME_POLICY:
            raise PhaseStopped('FAILED','UNVERIFIED_PRIOR_ADMISSION_POLICY')
        checkpoint_ref={"artifact_id":str(grant["checkpoint_artifact_id"]),"sha256":grant["checkpoint_hash"],
            "role":{"SEARCHING":"prepared","FREEZING":"freeze","VALIDATING":"freeze","FINALIZING":"final"}.get(stage,"prepared")}
        saved=None
        if grant["checkpoint_artifact_id"]:
            try:
                saved=await read(checkpoint_ref)
            except Exception:
                if stage in {"FREEZING","VALIDATING","FINALIZING"}:
                    raise PhaseStopped("FAILED","FROZEN_CHECKPOINT_UNAVAILABLE")
                await self.repository.restart(run_id,token,reason="PRESEARCH_CHECKPOINT_UNAVAILABLE")
                stage="PREPARING"
        if stage in {"PREPARING","SEARCHING"}:
            if stage=="SEARCHING" and saved is not None:
                # Explicit restart retains the snapshot, start clock and all consumed trials.
                await self.repository.restart(run_id,token,reason="SEARCH_PROCESS_LOST")
                prepared=saved
                prepared_ref=checkpoint_ref
            else:
                prepared=await execute("prepare",{"request":request.canonical(),
                    "snapshot_id":str(grant["dataset_snapshot_id"]) if grant["dataset_snapshot_id"] else None})
                if prepared["state"]=="WAITING_FOR_DATA":
                    await self.repository.wait_for_data(run_id,token,reason=prepared["reason"])
                    return
                artifact=await put("prepared",prepared)
                prepared_ref=evidence_ref(artifact,"prepared")
            if prepared["state"]!="READY":
                raise PhaseStopped("FAILED","INPUT_PREFLIGHT_FAILED")
            await self.verify_combination(request,prepared,grant['reference_manifest'])
            artifact=await self.artifacts._catalog.find(prepared_ref["artifact_id"])
            await checkpoint("SEARCHING",artifact,snapshot_id=prepared["snapshot"]["snapshot_id"],
                summary={"preflight_ready":True,"prepared_artifact_id":artifact.artifact_id,'runtime_policy':RUNTIME_POLICY,
                    'prepared_samples':{'bars':prepared['preflight']['bar_count'],**{name:segment['effective_samples']
                        for name,segment in prepared['preflight']['segments'].items()}}})
            end=datetime.fromisoformat(prepared["preflight"]["segments"]["validation"]["end_exclusive"])
            search_bars=[bar for bar in prepared["bars"] if datetime.fromisoformat(bar["open_time"])<end]
            searched=await execute("search",{"configuration":request.search_configuration().canonical(),"bars":search_bars,
                "expected_opens":[value for value in prepared["expected_opens"] if datetime.fromisoformat(value)<end],
                "split":{key:prepared["preflight"]["segments"][key] for key in ("train","validation")},
                "reference_manifest":grant["reference_manifest"],"previous_attempts":grant["trial_count"]})
            if searched["state"]!="SUCCEEDED":
                raise PhaseStopped(searched["state"],searched["reason"])
            artifact=await put("search",searched)
            search_ref=evidence_ref(artifact,"search")
            saved={"prepared":prepared_ref,"search":search_ref}
            artifact=await put("freeze",saved)
            await checkpoint("FREEZING",artifact,summary={"selection_hash":searched["selection_hash"],"selected_count":len(searched["selected"]),
                "search_artifact_id":search_ref["artifact_id"],"search_artifact_sha256":search_ref["sha256"]})
            stage="FREEZING"
        if stage in {"FREEZING","VALIDATING"}:
            prepared,searched=await read(saved["prepared"]),await read(saved["search"])
            await self.verify_combination(request,prepared,grant['reference_manifest'])
            snapshot=prepared["snapshot"]
            await self.snapshots.authorize(snapshot["snapshot_id"],DataUse.FACTOR)
            if searched["selected"]:
                segment=prepared["preflight"]["segments"]["holdout"]
                access=await self.repository.holdout_access(run_id,token,selection_hash=searched["selection_hash"],
                    instrument_id=snapshot["members"][0]["instrument_id"],timeframe="1d",
                    start_at=datetime.fromisoformat(segment["start"]),end_at=datetime.fromisoformat(snapshot["end_at"]))
                artifact=await put("freeze",saved)
                await checkpoint("VALIDATING",artifact)
                if access["state"] in {"GRANTED","READ"}:
                    await self.repository.mark_holdout_read(run_id,token,access["access_id"])
                pool=await self.repository.pool()
                trials=await pool.fetchval("select trial_count from factor.mining_runs where run_id=$1::uuid",run_id)
                validated=await execute("validate",{"configuration":request.search_configuration().canonical(),"bars":prepared["bars"],
                    "split":prepared["preflight"]["segments"],"expected_opens":prepared["expected_opens"],
                    "snapshot_hash":snapshot["snapshot_hash"],"preflight_ready":prepared["preflight"]["formal_ready"],
                    "trial_count":trials,"selected":searched["selected"],"selection_hash":searched["selection_hash"],"holdout_access":access})
            else:
                validated={"state":"SUCCEEDED","reports":[],"selection_hash":searched["selection_hash"]}
            artifact=await put("validation",validated)
            evidence={}
            for item in validated["reports"]:
                sequence=str(item["sequence"])
                report=await put("report."+sequence,item["report"])
                values=await put("values."+sequence,{"definition":item["definition"],"values":item["values"],"snapshot_hash":snapshot["snapshot_hash"]})
                evidence[sequence]={"report_artifact_id":report.artifact_id,"report_sha256":report.sha256,
                    "values_artifact_id":values.artifact_id,"values_sha256":values.sha256,
                    "selection_artifact_id":saved["search"]["artifact_id"]}
            saved={**saved,"validation":evidence_ref(artifact,"validation"),"evidence":evidence}
            artifact=await put("final",saved)
            await checkpoint("FINALIZING",artifact,summary={"independent_validation_state":validated["state"]})
        prepared,searched,validated=await read(saved["prepared"]),await read(saved["search"]),await read(saved["validation"])
        await self.verify_combination(request,prepared,grant['reference_manifest'])
        await self.snapshots.authorize(prepared["snapshot"]["snapshot_id"],DataUse.FACTOR)
        artifact=await put("result",saved)
        await MiningFinalizer(self.repository,self.artifacts).finalize(run_id,token,request=request,prepared=prepared,
            searched=searched,validated=validated,result_artifact=artifact,evidence=saved["evidence"])
