"""F1 contract preview; durable execution is enabled after worker acceptance."""
from fastapi import APIRouter

from platforms.data_hub.domain.data_use import DataUse, require_data_use
from platforms.factor_hub.domain.mining_contracts import MiningRequest, PublishRevision, CONTRACT_VERSION
from platforms.factor_hub.domain.registry import registry_manifest
from platforms.factor_hub.domain.template_search import template_count


router = APIRouter(prefix="/v1/factor-mining", tags=["factor-mining"])


@router.get("/capabilities")
async def capabilities() -> dict:
    return {"contract_version": CONTRACT_VERSION, "formal_mining_enabled": False,
            "modes": ["TIMESERIES_SINGLE"], "engines": [{"engine_id": "template_search_v1",
            "runtime_status": "READY", "protocol_status": "IMPLEMENTING"},
            {"engine_id": "deterministic_baseline_v1", "runtime_status": "READY", "protocol_status": "LEGACY_COMPATIBILITY"},
            {"engine_id": "alpha_master_rl_v1", "protocol_status": "NOT_ENABLED"}],
            "registry": registry_manifest(), "publication_schema": PublishRevision.model_json_schema()}


@router.post("/validate-request")
async def validate_request(request: MiningRequest) -> dict:
    if request.source:
        require_data_use(request.source.provider_id, DataUse.FACTOR)
    return {"contract_version": CONTRACT_VERSION, "request": request.canonical(),
            "request_hash": request.request_hash(), "configured_attempts": template_count(request),
            "registry": registry_manifest(), "formal_mining_enabled": False,
            "message": "配置已校验；完整搜索、独立评价和发布仍待任务服务联合验收。"}
