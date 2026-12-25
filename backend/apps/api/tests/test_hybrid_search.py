"""Offline ranking contracts with reviewed handbook text and synthetic scores."""
import math

import pytest

from platforms.agent_trading_hub.application import chat_knowledge as kb
from platforms.agent_trading_hub.application.hybrid_search import MIN_DENSE, fuse


def test_bm25_can_promote_a_lower_cosine_without_changing_the_reported_score():
    question = "想让聊天助手直接替两条流程做决策，行吗？"
    sparse = [("paper", 0.261), ("routes", 0.249)]
    assert fuse(question, sparse) == [("routes", 0.249), ("paper", 0.261)]
    assert fuse(question, sparse[::-1], [], {}) == fuse(question, sparse)
    # A third vote can break the sparse/BM25 tie. Keep the SQL cosine on both hits.
    assert fuse(question, sparse, [("paper", 0.82), ("routes", 0.73)]) == sparse


def test_dense_recall_needs_local_evidence_and_a_real_similarity():
    question = "只有盘口快照的时候能不能推算出逐笔成交记录来补缺？"
    assert fuse(question, []) == []
    assert fuse(question, [], [("tick", MIN_DENSE - 0.001)]) == []
    hits = fuse(question, [], [("paper", 1.0), ("tick", MIN_DENSE), ("unknown", 0.99)])
    assert hits == [("tick", MIN_DENSE)]
    assert kb.citations(hits)[0]["chunk_id"] == "tick"


@pytest.mark.parametrize("question", [
    "", "火星有没有海", "如何做意大利面", "我想了解中国历史",
    "数据库自动备份每天几点开始，保留多少天？",
    "Kafka 集群的分区数和副本数分别设成了多少？",
])
def test_high_dense_and_rerank_scores_alone_cannot_create_an_answer(question):
    noisy = {key: 0.99 for key in kb.SECTIONS}
    assert fuse(question, [], list(noisy.items()), noisy) == []


def test_precise_rerank_preserves_unscored_positions_and_ignores_new_ids():
    question = "回测结果怎么做归因"
    sparse = [("attribution", 0.237), ("close", 0.228), ("workflow-a", 0.213)]
    assert fuse(question, sparse) == sparse
    scores = {"workflow-a": 1.0, "close": math.nan, "attribution": 0.0, "tick": 1.0, "new": 1.0}
    assert fuse(question, sparse, rerank=scores) == sparse[::-1]
    assert fuse(question, sparse, rerank={k: 0.5 for k, _ in sparse}) == sparse


def test_truncate_only_after_reranking_and_never_vote_twice_for_duplicates():
    question = "两条工作流有什么区别"
    sparse = [("routes", 0.35), ("workflow-a", 0.34), ("workflow-b", 0.33), ("paper", 0.32)]
    assert "paper" not in dict(fuse(question, sparse))
    scores = {k: 0.8 if k == "paper" else 0.3 for k, _ in sparse}
    hits = fuse(question, sparse + [("paper", 0.25)] * 10, rerank=scores)
    assert hits[0] == ("paper", 0.32)
    assert len(dict(hits)) == len(hits) == kb.TOP_K


def test_invalid_scores_and_unreviewed_ids_never_enter_rank_lists():
    question = "成交 Tick 和报价 Tick 有什么区别？"
    bad = [("tick", n) for n in (math.nan, math.inf, -0.1, 1.01, True, kb.MIN_SCORE - 0.001)]
    bad += [("unknown", 1.0), ("paper", 0.97)]
    assert fuse(question, bad, bad) == []
    assert fuse(question, bad + [("tick", kb.MIN_SCORE)], bad) == [("tick", kb.MIN_SCORE)]
