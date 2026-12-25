from fastapi import FastAPI
from fastapi.testclient import TestClient

from apps.api.src.routers import workflows
from apps.api.src.workflow_overview import action, describe


def test_dashboard_handles_disabled_services_and_missing_run():
    app = FastAPI()
    app.include_router(workflows.router)
    with TestClient(app) as client:
        response = client.get("/v1/quant-workflows/overview")
    assert response.status_code == 200
    assert all(x["state"] == "DISABLED" for x in response.json()["flows"])
    assert not response.json()["live_supported"]
    assert describe("PA", True, None)["state"] == "NO_RUN"


def test_status_reports_only_reason_codes_and_does_not_elevate_waits():
    row = dict(state="WAITING", stage="FACTOR_SEARCH", reason="private matter", updated_at=None, run_id=None)
    assert "private" not in str(describe("A", True, row))
    assert "预算" in action("A", "WAITING", "FACTOR_SEARCH", "MODEL_BUDGET_REQUIRED")
    assert "观望" in action("PA", "OBSERVING", "RECONCILIATION", "PA_NO_TRADE")
    assert "观望" in action("PA", "STOPPED", "RECONCILIATION", "PA_NO_TRADE")
    assert "阻断" in action("PA", "STOPPED", "RECONCILIATION", None)
    assert "投影" in action("A", "WAITING", "FACTOR_SEARCH", "ROLE_PROJECTION_PENDING")
    assert "人工复核" in action("A", "WAITING", "FACTOR_SEARCH", "ROLE_COMPUTE_REVIEW_REQUIRED")
    assert "不代表" in action("A", "COMPLETED", "RECONCILIATION", None)
