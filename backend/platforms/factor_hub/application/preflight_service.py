"""Bounded preview of the exact mining input protocol, without search or scores."""
import asyncio
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from platforms.factor_hub.adapters.phase_executor import execute_phase
from platforms.factor_hub.domain.mining_contracts import MiningRequest,canonical_hash
from platforms.factor_hub.domain.template_search import template_count
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7


class FactorPreflightService:
    def __init__(self,repository,*,environment,directory):
        self.repository,self.environment,self.directory = repository,environment,Path(directory)
        self.guard = asyncio.Semaphore(1)

    async def inspect(self,request):
        if self.guard.locked():
            return {"state":"BUSY","reason":"PREFLIGHT_BUSY","can_create":False}
        async with self.guard:
            root=self.directory.resolve()
            root.mkdir(parents=True,exist_ok=True)
            with TemporaryDirectory(prefix="preview-",dir=root) as owned:
                directory=Path(owned).resolve()
                if directory.parent!=root:
                    raise ValueError("preflight temporary directory escaped its owned root")
                outcome,prepared = await execute_phase(role="prepare",run_id=new_uuid7(),request_hash=request.request_hash(),
                    payload={"request":request.canonical()},directory=directory,seconds=15,memory_mb=512,
                    preparation_environment=self.environment)
        if outcome.state != "SUCCEEDED":
            return {"state":outcome.state,"reason":outcome.reason,"can_create":False}
        if prepared["state"] == "WAITING_FOR_DATA":
            return {"state":"WAITING_FOR_DATA","reason":prepared["reason"],"can_create":True,
                    "frozen_request":request.canonical(),"message":"创建任务后将持久化等待；当前尚无可搜索输入。"}
        snapshot,report = prepared["snapshot"],prepared["preflight"]
        if request.engine_id=='factor_combination_v1':
            wanted=[str(r.factor_id)+':'+str(r.revision) for r in request.combination.factors]
            pool=await self.repository.pool()
            rows=await pool.fetch("""select distinct fr.factor_id,fr.revision,s.end_at
                from factor.factor_revisions fr join factor.factor_definitions fd using(factor_id)
                join factor.factor_publications p on p.factor_id=fr.factor_id and p.factor_revision=fr.revision
                join factor.factor_validation_reports v on v.validation_id=p.validation_id
                join market.dataset_snapshots s on s.snapshot_id=fr.dataset_snapshot_id
                join market.dataset_snapshot_members m on m.snapshot_id=s.snapshot_id
                where fd.tenant_id=$1::uuid and fd.factor_id::text||':'||fr.revision::text=any($2::text[])
                and fd.engine_id in ('template_search_v1','alpha_master_rl_qualified_v1')
                and fr.state='PUBLISHED' and p.state='PUBLISHED' and p.channel='RESEARCH'
                and v.passed and v.report_scope='FORMAL_RESEARCH' and m.instrument_id=$3 and m.timeframe='1d'""",
                LOCAL_TENANT_ID,wanted,snapshot['members'][0]['instrument_id'])
            if len(rows)!=len(wanted) or any(r['end_at']>=datetime.fromisoformat(snapshot['start_at']) for r in rows):
                return {'state':'REJECTED','reason':'COMBINATION_REQUIRES_PUBLISHED_COMPONENTS_STUDIED_BEFORE_THIS_INPUT',
                    'can_create':False,'snapshot':snapshot}
        report = {**report,"segments":{name:{key:value for key,value in segment.items() if key!="samples"}
                                      for name,segment in report["segments"].items()}}
        frozen = MiningRequest.model_validate({**request.canonical(),"snapshot_id":snapshot["snapshot_id"],"source":None})
        warnings = []
        segment = report["segments"].get("holdout",{})
        if report["formal_ready"] and segment.get("start"):
            pool = await self.repository.pool()
            member = snapshot["members"][0]
            seen = await pool.fetchval("""select exists(select 1 from factor.holdout_accesses where tenant_id=$1::uuid
                and instrument_id=$2 and timeframe=$3 and state in ('GRANTED','READ') and start_at<$5 and end_at>$4)""",
                LOCAL_TENANT_ID,member["instrument_id"],member["timeframe"],datetime.fromisoformat(segment["start"]),
                datetime.fromisoformat(segment["end_exclusive"] or snapshot["end_at"]))
            if seen:
                warnings.append("HOLDOUT_PREVIOUSLY_SEEN")
        return {"state":prepared["state"],"can_create":report["formal_ready"] and not warnings,"snapshot":snapshot,
                "preflight":report,"warnings":warnings,"frozen_request":frozen.canonical(),
                "request_hash":frozen.request_hash(),"configured_attempts":template_count(request),
                "preview_hash":canonical_hash(report),"contains_label_values":False}
