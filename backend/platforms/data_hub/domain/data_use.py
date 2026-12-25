"""Explicit source uses; quality labels never confer execution permission."""
from dataclasses import dataclass
from enum import StrEnum
from typing import Mapping, Any
from datetime import datetime, timezone

from platforms.shared.kernel.errors import DataHubError


POLICY_VERSION = "data-use-v1"


class DataUse(StrEnum):
    OBSERVE = "OBSERVE"
    FACTOR = "FACTOR"
    BACKTEST = "BACKTEST"
    PAPER = "PAPER"
    ORDER_INTENT = "ORDER_INTENT"


class DataUseDeniedError(DataHubError):
    code = "DATA_USE_DENIED"
    status_code = 403


@dataclass(frozen=True)
class SourcePolicy:
    provider_id: str
    uses: frozenset[DataUse]
    quality_tier: str
    version: str = POLICY_VERSION

    def to_dict(self) -> dict:
        return {"provider_id": self.provider_id, "policy_version": self.version,
                "quality_tier": self.quality_tier, "allowed_uses": sorted(self.uses)}


_RESEARCH = frozenset({DataUse.OBSERVE, DataUse.FACTOR, DataUse.BACKTEST})
_PUBLIC = {"eastmoney_public", "tencent_us_public", "tencent_cn_public", "sina_public"}


def source_policy(provider_id: str) -> SourcePolicy:
    if provider_id in _PUBLIC:
        return SourcePolicy(provider_id, _RESEARCH, "DISPLAY_ONLY")
    if provider_id == "parquet_replay":
        return SourcePolicy(provider_id, frozenset(DataUse), "RESEARCH")
    return SourcePolicy(provider_id, frozenset(), "UNKNOWN")


def require_data_use(provider_id: str, use: DataUse, *,
                     profile: Mapping[str, Any] | None = None,
                     frozen: Mapping[str, Any] | None = None) -> SourcePolicy:
    policy = source_policy(provider_id)
    reason = None
    if use not in policy.uses:
        reason = "SOURCE_USE_NOT_ALLOWED"
    if profile is not None:
        flag = {DataUse.OBSERVE: "allow_observe", DataUse.FACTOR: "allow_research",
                DataUse.BACKTEST: "allow_research", DataUse.PAPER: "allow_paper",
                DataUse.ORDER_INTENT: "allow_order_intent"}[use]
        if profile.get("policy_version") != POLICY_VERSION or profile.get("review_state") != "APPROVED":
            reason = "PROFILE_REQUIRES_REVIEW"
        elif not profile.get(flag, False) or profile.get("provider_state", "ENABLED") != "ENABLED":
            reason = "CURRENT_PROFILE_RESTRICTED"
        # PostgreSQL effective times must use the same authority's clock. A
        # newly inserted valid profile can be milliseconds ahead of a host's
        # coarser clock; the inverse skew can incorrectly permit expired rights.
        checked_at = profile.get("authorization_checked_at") or datetime.now(timezone.utc)
        if ((profile.get("effective_from") and profile["effective_from"] > checked_at)
                or (profile.get("effective_to") and profile["effective_to"] <= checked_at)):
            reason = "PROFILE_EXPIRED_OR_NOT_EFFECTIVE"
    if frozen is not None:
        if frozen.get("policy_version") != POLICY_VERSION or use.value not in frozen.get("allowed_uses", []):
            reason = "SNAPSHOT_PROOF_INSUFFICIENT"
    if reason:
        raise DataUseDeniedError(f"{provider_id} cannot be used for {use.value}: {reason}",
                                 details={"provider_id": provider_id, "use": use.value, "reason": reason})
    return policy
