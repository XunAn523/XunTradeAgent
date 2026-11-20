"""Single PostgreSQL profile resolver shared by snapshot and research services."""
from typing import Any

from platforms.data_hub.domain.data_use import DataUse, POLICY_VERSION, source_policy
from platforms.shared.kernel.ids import new_uuid7


async def read_profile(connection: Any, provider_id: str, asset_class: str) -> dict | None:
    row = await connection.fetchrow("""
        select dp.*, pd.state as provider_state,clock_timestamp() as authorization_checked_at from market.data_profiles dp
        join market.provider_definitions pd using (provider_id)
        where dp.provider_id=$1 and dp.asset_class=$2
          and dp.effective_from <= now() and (dp.effective_to is null or dp.effective_to > now())
        order by effective_from desc, profile_version desc limit 1
    """, provider_id, asset_class)
    return dict(row) if row is not None else None


async def resolve_profile(connection: Any, provider_id: str, asset_class: str) -> dict:
    policy = source_policy(provider_id)
    await connection.execute("""
        insert into market.provider_definitions (provider_id, source_kind, quality_tier)
        values ($1, $2, $3) on conflict (provider_id) do nothing
    """, provider_id, "REPLAY" if provider_id == "parquet_replay" else "PUBLIC", policy.quality_tier)
    # Serialize default creation; the database unique key also protects concurrency.
    await connection.execute("select pg_advisory_xact_lock(hashtextextended($1, 0))", f"profile:{provider_id}:{asset_class}")
    row = await read_profile(connection, provider_id, asset_class)
    if row is not None:
        return dict(row)
    await connection.execute("""
        insert into market.data_profiles (
            data_profile_id, provider_id, asset_class, profile_version, quality_tier,
            allow_observe, allow_research, allow_paper, allow_order_intent,
            policy_version, review_state, effective_from
        ) values ($1::uuid,$2,$3,$4,$5,$6,$7,$8,$9,$4,$10,now())
        on conflict (provider_id,asset_class,profile_version) do nothing
    """, new_uuid7(), provider_id, asset_class, POLICY_VERSION, policy.quality_tier,
        DataUse.OBSERVE in policy.uses, DataUse.FACTOR in policy.uses,
        DataUse.PAPER in policy.uses, DataUse.ORDER_INTENT in policy.uses,
        "APPROVED" if policy.uses else "PENDING")
    row = await connection.fetchrow("""
        select dp.*, pd.state as provider_state,clock_timestamp() as authorization_checked_at from market.data_profiles dp
        join market.provider_definitions pd using (provider_id)
        where dp.provider_id=$1 and dp.asset_class=$2 and dp.profile_version=$3
    """, provider_id, asset_class, POLICY_VERSION)
    return dict(row)


def profile_proof(profile: dict) -> dict:
    from platforms.data_hub.domain.data_use import require_data_use, DataUseDeniedError
    uses = []
    for use in DataUse:
        try:
            require_data_use(profile["provider_id"], use, profile=profile)
            uses.append(use.value)
        except DataUseDeniedError:
            pass
    return {"policy_version": profile["policy_version"], "data_profile_id": str(profile["data_profile_id"]),
            "profile_version": profile["profile_version"], "allowed_uses": uses,
            "adjustment_policy": profile["adjustment_policy"], "quality_tier": profile["quality_tier"]}


async def authorize_source(database_url: str, provider_id: str, asset_class: str, use: DataUse) -> None:
    from platforms.data_hub.domain.data_use import require_data_use
    require_data_use(provider_id, use)
    if database_url:
        import asyncpg
        connection = await asyncpg.connect(database_url)
        try:
            async with connection.transaction():
                profile = await resolve_profile(connection, provider_id, asset_class)
                require_data_use(provider_id, use, profile=profile)
        finally:
            await connection.close()
