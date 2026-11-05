"""Immutable, run-scoped JSON evidence with verified object-store reads."""
import json

from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7


class MiningArtifacts:
    def __init__(self,database_url,store):
        self._catalog=PostgresArtifactRepository(database_url)
        self._store=store

    async def close(self):
        await self._catalog.close()

    async def put(self,run_id,request_hash,role,payload):
        envelope={"schema_version":"factor-mining-artifact-v1","run_id":run_id,
                  "request_hash":request_hash,"role":role,"payload":payload}
        raw=json.dumps(envelope,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode("utf-8")
        saved=await self._store.put_immutable(raw,tenant_id=LOCAL_TENANT_ID,artifact_id=new_uuid7(),
            kind="factor_mining."+role,content_type="application/json",retention_class="research-audit")
        return await self._catalog.register(saved,metadata={"run_id":run_id,"request_hash":request_hash,"role":role})

    async def get(self,artifact_id,*,run_id,request_hash,role=None,expected_hash=None,max_bytes=128*1024**2):
        artifact=await self._catalog.find(artifact_id)
        if artifact is None or artifact.tenant_id!=LOCAL_TENANT_ID:
            raise ValueError("mining evidence artifact is unavailable")
        if expected_hash is not None and artifact.sha256!=expected_hash:
            raise ValueError("mining checkpoint hash does not match its registered evidence")
        if artifact.byte_size>max_bytes:
            raise ValueError("mining evidence exceeds the configured read budget")
        raw=await self._store.open_verified(artifact)
        envelope=json.loads(raw)
        if (envelope.get("schema_version")!="factor-mining-artifact-v1" or envelope.get("run_id")!=run_id
                or envelope.get("request_hash")!=request_hash or (role and envelope.get("role")!=role)):
            raise ValueError("mining evidence scope or role does not match the run")
        return envelope["payload"]
