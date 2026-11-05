"""Resolve immutable versions and calendar facts without fitting any model."""
from datetime import datetime, timezone

from platforms.data_hub.domain.data_use import DataUse
from platforms.factor_hub.adapters.postgres_mining_repository import decoded
from platforms.strategy_hub.domain.factor_references import factor_references
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


def compatible_factor_input(snapshot, original):
    if (snapshot["members"] != original["members"] and
            [(m["instrument_id"],m["timeframe"]) for m in snapshot["members"]] !=
            [(m["instrument_id"],m["timeframe"]) for m in original["members"]]):
        raise ValueError("factor replay instrument or timeframe differs from its frozen input")
    if any(snapshot["provenance"].get(key) != original["provenance"].get(key)
           for key in ("provider_id","adjustment","price_currency","price_basis","volume_unit")):
        raise ValueError("factor replay source, adjustment or units differ from its frozen input")
    if snapshot["provenance"]["data_use"]["data_profile_id"] != original["provenance"]["data_use"]["data_profile_id"]:
        raise ValueError("factor replay data profile differs from its frozen input")


async def prepare_backtest(request, *, snapshots, library, authoring, connection):
    snapshot, bars = await snapshots.read_rows(str(request.snapshot_id), DataUse.BACKTEST)
    if (len(snapshot["members"]) != 1 or snapshot["members"][0]["timeframe"] != "1d"
            or not 2 <= len(bars) <= 10000):
        raise ValueError("backtest requires one daily series with 2 to 10000 bars")
    provenance = snapshot["provenance"]
    if any(datetime.fromisoformat(bar["close_time"]) > datetime.now(timezone.utc) for bar in bars):
        raise ValueError("backtest cannot consume a bar that has not closed at preparation time")
    if (provenance.get("adjustment") != "RAW" or provenance.get("price_currency") != ["CNY"]
            or provenance.get("price_basis") != ["LAST"] or provenance.get("volume_unit") != ["SHARE"]):
        raise ValueError("CN cash-equity replay requires RAW CNY/LAST/SHARE inputs")
    calendar = provenance.get("calendar",{})
    sessions = await connection.fetch("""select min(open_at) as open_at,max(close_at) as close_at
        from market.market_calendar_sessions where calendar_id=$1 and calendar_version=$2 and is_trading_day
        and trading_date between $3::timestamptz::date-1 and $4::timestamptz::date+1
        group by trading_date order by open_at""",calendar.get("market_calendar_id","UNKNOWN"),calendar.get("version","UNKNOWN"),
        datetime.fromisoformat(bars[0]["open_time"]),datetime.fromisoformat(bars[-1]["open_time"]))
    first,last = (datetime.fromisoformat(bars[i]["open_time"]) for i in (0,-1))
    sessions = [row for row in sessions if row["open_at"] is not None and first <= row["open_at"] <= last]
    if (len(sessions) != len(bars) or any(datetime.fromisoformat(bar["open_time"]) != session["open_at"]
            or datetime.fromisoformat(bar["close_time"]) != session["close_at"] for bar,session in zip(bars,sessions))):
        raise ValueError("VERIFIED_CALENDAR_REQUIRED_OR_SCOPE_MISMATCH")
    indices = list(range(len(bars)))
    factors = {}
    reference_cost = None
    execution = request.execution or ExecutionConfig()
    scope_proof = {"scope":request.scope,"independent_test":False,"interpretation":"EXPLORATORY_REPLAY"}
    if request.mode == "FACTOR":
        row, proof = await library.load_reference(str(request.resource_id),request.revision)
        original = await snapshots.get(str(row["dataset_snapshot_id"]))
        compatible_factor_input(snapshot,original)
        resource = {"factor":proof,"definition":decoded(row["execution_definition"]),"mapping":decoded(row["mapping_json"])}
        if request.scope == "FACTOR_HOLDOUT_REPLAY":
            if snapshot["snapshot_id"] != str(row["dataset_snapshot_id"]):
                raise ValueError("holdout replay requires the original independently validated snapshot")
            run = await library.repository.get(proof["run_id"])
            original_execution = ExecutionConfig.model_validate(run["request"]["execution"])
            if request.execution is not None and request.execution != original_execution:
                raise ValueError("holdout reproduction requires the original frozen execution configuration")
            execution = original_execution
            prepared = await library.artifacts.get(run["summary"]["prepared_artifact_id"],run_id=run["run_id"],
                request_hash=run["request_hash"],role="prepared")
            if prepared["snapshot"]["snapshot_hash"] != snapshot["snapshot_hash"] or prepared["bars"] != list(bars):
                raise ValueError("holdout input differs from the original frozen study")
            segment = prepared["preflight"]["segments"]["holdout"]
            start = datetime.fromisoformat(segment["start"])
            end = datetime.fromisoformat(segment["end_exclusive"]) if segment.get("end_exclusive") else None
            indices = [i for i,bar in enumerate(bars) if datetime.fromisoformat(bar["open_time"]) >= start
                       and (end is None or datetime.fromisoformat(bar["open_time"]) < end)]
            reference_cost = decoded(row["report_metrics"])["costs"]["holdout"]
            scope_proof.update(interpretation="REPLAY_OF_ALREADY_EXPOSED_HOLDOUT",segment=segment,
                               independent_report_id=str(row["validation_id"]))
    else:
        strategy = await authoring.get(str(request.resource_id))
        published = next((item for item in (strategy or {}).get("revisions",[]) if item["revision"] == request.revision),None)
        if published is None or published["state"] != "PUBLISHED":
            raise ValueError("published strategy revision was not found")
        if published["compiler_version"] not in {"python_strategy.v1","python_strategy.v2","python_strategy.v3"}:
            raise ValueError("unsupported strategy compiler version")
        definition = published["canonical_definition"]
        if definition.get("runtime_contract",{}).get("expression_version","strategy-expression-v2") not in {
                "strategy-expression-v1","strategy-expression-v2"}:
            raise ValueError("unsupported strategy expression version")
        scope = definition["scope"]
        if (scope["data_profile_id"] != provenance["data_use"]["data_profile_id"]
                or scope["asset_class"] != provenance["asset_class"]
                or any(bar["instrument_id"] not in scope["instrument_ids"] or bar["timeframe"] != scope["timeframe"] for bar in bars)):
            raise ValueError("strategy scope does not match the frozen snapshot")
        if definition["portfolio"]["allow_short"]:
            raise ValueError("cash-equity backtest does not support a short-enabled strategy")
        if definition["order_template"]["time_in_force"] != "DAY":
            raise ValueError("this replay requires DAY orders; GTC requires persistent remaining quantities")
        references = factor_references(definition) if published["compiler_version"] == "python_strategy.v3" else {}
        frozen = definition.get("runtime_contract",{}).get("factor_references",{})
        if set(references) != set(frozen):
            raise ValueError("strategy factor references lack immutable publication evidence")
        for alias,reference in references.items():
            row, proof = await library.load_reference(reference["factor_id"],reference["revision"])
            if proof != frozen[alias]:
                raise ValueError("strategy factor reference differs from its frozen publication")
            compatible_factor_input(snapshot,await snapshots.get(str(row["dataset_snapshot_id"])))
            factors[alias] = {"reference":proof,"definition":decoded(row["execution_definition"])}
        resource = {"strategy_id":str(request.resource_id),"revision":request.revision,"revision_hash":published["revision_hash"],
                    "compiler_version":published["compiler_version"],"definition":definition}
    if len(indices) < 2:
        raise ValueError("backtest segment requires at least two complete sessions")
    return {"request":request.model_dump(mode="json"),"snapshot":snapshot,"bars":list(bars),"indices":indices,
            "expected_opens":[bars[i]["open_time"] for i in indices],"execution":execution.model_dump(mode="json"),
            "resource":resource,"factors":factors,"scope_proof":scope_proof,"reference_cost":reference_cost}
