from datetime import datetime, timedelta, timezone

import pytest

from platforms.data_hub.domain.data_use import (
    DataUse, DataUseDeniedError, POLICY_VERSION, require_data_use, source_policy,
)


@pytest.mark.parametrize("provider", ["eastmoney_public", "tencent_us_public", "sina_public", "parquet_replay", "unknown"])
@pytest.mark.parametrize("use", list(DataUse))
def test_source_use_matrix(provider, use):
    expected = provider == "parquet_replay" or (provider != "unknown" and use in {DataUse.OBSERVE, DataUse.FACTOR, DataUse.BACKTEST})
    if expected:
        assert require_data_use(provider, use).provider_id == provider
    else:
        with pytest.raises(DataUseDeniedError) as exc:
            require_data_use(provider, use)
        assert exc.value.code == "DATA_USE_DENIED" and exc.value.status_code == 403


def test_quality_label_cannot_expand_current_or_frozen_uses():
    profile = dict(policy_version=POLICY_VERSION, review_state="APPROVED", allow_research=True,
                   allow_paper=True, quality_tier="EXECUTION_ELIGIBLE")
    with pytest.raises(DataUseDeniedError):
        require_data_use("eastmoney_public", DataUse.PAPER, profile=profile)
    require_data_use("eastmoney_public", DataUse.FACTOR, profile=profile)
    profile["allow_research"] = False
    with pytest.raises(DataUseDeniedError, match="CURRENT_PROFILE_RESTRICTED"):
        require_data_use("eastmoney_public", DataUse.FACTOR, profile=profile)
    profile["allow_research"] = True
    with pytest.raises(DataUseDeniedError, match="SNAPSHOT_PROOF_INSUFFICIENT"):
        require_data_use("eastmoney_public", DataUse.FACTOR, profile=profile, frozen={})
    profile["effective_to"] = datetime.now(timezone.utc) - timedelta(seconds=1)
    with pytest.raises(DataUseDeniedError, match="PROFILE_EXPIRED"):
        require_data_use("eastmoney_public", DataUse.FACTOR, profile=profile)


def test_unknown_legacy_profile_requires_review():
    with pytest.raises(DataUseDeniedError, match="PROFILE_REQUIRES_REVIEW"):
        require_data_use("parquet_replay", DataUse.PAPER, profile={"allow_paper": True})


def test_factor_api_rejects_unknown_source_before_market_access():
    from fastapi.testclient import TestClient
    from apps.api.src.main import create_app
    with TestClient(create_app()) as client:
        response = client.post("/v1/factor-runs", json={"provider_id": "unknown",
            "instrument_id": "EQUITY:CN.SSE:600519", "timeframe": "1d", "bar_limit": 300})
        assert response.status_code == 403
        assert response.json()["error"]["code"] == "DATA_USE_DENIED"
        providers = client.get("/v1/market/providers").json()["providers"]
        public = next(provider for provider in providers if provider["provider_id"] == "eastmoney_public")
        assert public["data_use"]["allowed_uses"] == ["BACKTEST", "FACTOR", "OBSERVE"]
