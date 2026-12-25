"""Mechanical retrieval metrics never imply that a generated answer is correct."""
from unittest.mock import AsyncMock

import pytest

from scripts import check_chat_retrieval as check


def test_handbook_suites_are_disjoint_and_cover_every_section():
    suites = list(check.load_suites())
    assert len(suites) == 2
    for _, _, cases in suites:
        assert {s for case in cases for s in case["expected"]} == set(check.kb.SECTIONS)


@pytest.mark.parametrize("hits,false_hits,passed", [(9, 1, True), (8, 0, False), (10, 2, False)])
async def test_thresholds_are_separate_and_inclusive(monkeypatch, hits, false_hits, passed):
    cases = [{"question": "x", "expected": ["tick"]}] * 10 + [{"question": "y", "expected": []}] * 20
    responses = [[("pit", .5), ("tick", .3)]] * hits + [[]] * (10 - hits)
    responses += [[("tick", .4)]] * false_hits + [[]] * (20 - false_hits)
    monkeypatch.setattr(check, "search", AsyncMock(side_effect=responses))
    report = await check.evaluate(None, cases)
    assert report["passed"] is passed
    assert report["top1_hits"] == 0 and report["top3_hits"] == hits
    assert report["false_hits"] == false_hits


async def test_invalid_citations_cannot_pass(monkeypatch):
    monkeypatch.setattr(check, "search", AsyncMock(return_value=[("unknown", .4)]))
    with pytest.raises(ValueError, match="approved citations"):
        await check.evaluate(None, [{"question": "x", "expected": []}])
