import httpx
import pytest

from apps.api.src.main import create_app
from platforms.factor_hub.domain.mining_contracts import MiningRequest


@pytest.mark.integration
async def test_mining_api_has_durable_pending_identity_conflicts_paging_and_cancellation(fresh_database_url,monkeypatch):
    monkeypatch.setenv("DATABASE_URL",fresh_database_url)
    monkeypatch.setenv("MVP_RESEARCH_BACKEND","postgres")
    monkeypatch.setenv("FACTOR_MINING_ENABLED","1")
    app=create_app()
    config=MiningRequest(source={"provider_id":"eastmoney_public","instrument_id":"EQUITY:CN.SSE:600519"},research_series_id="api-fixture")
    headers={"Idempotency-Key":"queue-api-stable"}
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as client:
            first=await client.post("/v1/factor-mining/runs",json=config.canonical(),headers=headers)
            assert first.status_code==201
            run=first.json()["run"]
            assert run["state"]=="PENDING"
            repeat=await client.post("/v1/factor-mining/runs",json=config.canonical(),headers=headers)
            assert repeat.json()["run"]["run_id"]==run["run_id"]
            changed=config.canonical()
            changed["seed"]=1
            conflict=await client.post("/v1/factor-mining/runs",json=changed,headers=headers)
            assert conflict.status_code==409 and conflict.json()["error"]["code"]=="FACTOR_MINING_CONFLICT"
            page=(await client.get("/v1/factor-mining/runs?limit=1")).json()
            assert page["total"]==1 and "request" not in page["items"][0]
            run_id=run["run_id"]
            assert (await client.get(f"/v1/factor-mining/runs/{run_id}")).json()["run"]["state"]=="PENDING"
            assert (await client.get(f"/v1/factor-mining/runs/{run_id}/events")).json()["events"][0]["type"]=="CREATED"
            cancelled=await client.post(f"/v1/factor-mining/runs/{run_id}/cancel")
            assert cancelled.json()["run"]["state"]=="CANCELLED"
            app.state.factor_mining_services.enabled=False
            assert not (await client.get('/v1/factor-mining/capabilities')).json()['formal_mining_enabled']
            assert (await client.post("/v1/factor-mining/runs",json=config.canonical(),headers={"Idempotency-Key":"disabled-new-key"})).status_code==409
            assert (await client.get(f"/v1/factor-mining/runs/{run_id}")).status_code==200
    restarted=create_app()
    async with restarted.router.lifespan_context(restarted):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=restarted),base_url="http://test") as client:
            recovered=(await client.get(f"/v1/factor-mining/runs/{run_id}")).json()["run"]
            assert recovered["state"]=="CANCELLED" and recovered["request_hash"]==config.request_hash()


@pytest.mark.integration
async def test_mining_api_cannot_bypass_data_uses_or_claim_other_markets(fresh_database_url,monkeypatch):
    monkeypatch.setenv("DATABASE_URL",fresh_database_url)
    monkeypatch.setenv("MVP_RESEARCH_BACKEND","postgres")
    monkeypatch.setenv("FACTOR_MINING_ENABLED","1")
    app=create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as client:
            request=MiningRequest(source={"provider_id":"unknown","instrument_id":"EQUITY:CN.SSE:600519"},research_series_id="denied-fixture")
            response=await client.post("/v1/factor-mining/runs",json=request.canonical(),headers={"Idempotency-Key":"denied-source-key"})
            assert response.status_code==403 and response.json()["error"]["code"]=="DATA_USE_DENIED"
            request=MiningRequest(source={"provider_id":"sina_public","instrument_id":"FX_SPOT:OTC:USDCNY"},research_series_id="unsupported-market")
            response=await client.post("/v1/factor-mining/runs",json=request.canonical(),headers={"Idempotency-Key":"unsupported-market-key"})
            assert response.status_code==422
            assert (await client.get("/v1/factor-mining/runs")).json()["total"]==0
            capabilities=(await client.get("/v1/factor-mining/capabilities")).json()
            assert capabilities["durable_queue_enabled"] and capabilities["formal_mining_enabled"]
