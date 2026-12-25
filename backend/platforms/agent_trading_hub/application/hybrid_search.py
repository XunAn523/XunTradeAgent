"""Rank the reviewed handbook only. No model, database or user state lives here."""
from collections.abc import Iterable
import math

from . import chat_knowledge as kb


# Derived exclusively from the frozen handbook release, never from requests.
_DOCS = {key: kb.features(text) for key, text in kb.TEXTS.items()}
_TITLE_ALIASES = {
    key: {term for term in kb.features(section.title) if term.startswith("@")}
    for key, section in kb.SECTIONS.items()
}
_AVG_LENGTH = sum(doc.total() for doc in _DOCS.values()) / len(_DOCS)
_IDF = {t: math.log((len(_DOCS) + 1) / (df + 0.5)) for t, df in kb.FREQUENCY.items()}
_K1, _B = 1.2, 0.5
_RRF_K = 8  # Short rank lists (13 sections).
MIN_DENSE = 0.65  # Conservative BGE admission floor, not a confidence probability.


def _bm25(key: str, terms: set[str]) -> float:
    doc = _DOCS[key]
    norm = _K1 * (1 - _B + _B * doc.total() / _AVG_LENGTH)
    return math.fsum(_IDF[t] * doc[t] * (_K1 + 1) / (doc[t] + norm) for t in terms)


def _scores(
    rows: Iterable[tuple[str, float]], floor: float, *, cosine: bool = False,
) -> dict[str, float]:
    # A normalised dot product can exceed one by a few ulps. Cross-encoder
    # probabilities have no such allowance.
    ceiling = 1.0 + 1e-12 if cosine else 1.0
    scores = {}
    for key, score in rows:
        if key not in kb.SECTIONS or isinstance(score, bool) or not isinstance(score, (int, float)):
            continue
        if floor <= score <= ceiling:  # Also excludes NaN and infinities.
            scores[key] = max(scores.get(key, 0.0), min(1.0, float(score)))
    return scores


def _reciprocal_rank(key: str, scores: dict[str, float]) -> float:
    # Equal scores share rank. A missing hit ties at last+1, so a truncated
    # dense list cannot swamp two agreeing retrievers with a single vote.
    value = scores.get(key, -1.0)
    rank = 1 + sum(other > value for other in scores.values())
    return 1.0 / (_RRF_K + rank)


def _evidence(question: str) -> tuple[dict[str, set[str]], set[str], set[str]]:
    query = kb.features(question)
    overlap = {key: query.keys() & doc.keys() for key, doc in _DOCS.items()}
    primary = {key for key, terms in overlap.items() if terms & _TITLE_ALIASES[key]}
    # Dense rescue requires a title concept or three distinct shared features.
    eligible = primary | {key for key, terms in overlap.items() if len(terms) >= 3}
    return overlap, primary, eligible


def can_match_dense(question: str) -> bool:
    """False only if no reviewed section can pass fusion's dense evidence gate."""
    _, _, eligible = _evidence(question)
    return bool(eligible)


def fuse(
    question: str,
    sparse: list[tuple[str, float]],
    dense: list[tuple[str, float]] | None = None,
    rerank: dict[str, float] | None = None,
) -> list[tuple[str, float]]:
    """Fuse all SQL hits and optional BGE hits, then rerank the scored subset.

    List order conveys rank. Each returned score is the original sparse cosine
    when available, otherwise the dense cosine. Do not re-sort by that field.
    """
    overlap, primary, eligible = _evidence(question)
    # Mirror the SQL evidence check.
    lexical = {
        key: score for key, score in _scores(sparse, kb.MIN_SCORE, cosine=True).items()
        if len(overlap[key]) >= 2 or any(t.startswith("@") for t in overlap[key])
    }
    semantic = {
        key: score for key, score in _scores(dense or [], MIN_DENSE, cosine=True).items()
        if key in eligible
    }
    cosines = semantic | lexical
    if not cosines:
        return []
    # Rank BM25 over the full release. Only hits backed by an actual cosine
    # can be cited, so a raw BM25 score never has to be converted to [0, 1].
    bm25 = {key: _bm25(key, terms) for key, terms in overlap.items() if terms}
    votes = tuple(lane for lane in (lexical, bm25, semantic) if lane)
    fused = {key: math.fsum(_reciprocal_rank(key, lane) for lane in votes) for key in cosines}
    # In two-way ties, prefer an explicit title alias over a mention in the body.
    ranked = sorted(cosines, key=lambda k: (-fused[k], k not in primary, -bm25[k], k))
    if rerank:
        scores = _scores(rerank.items(), 0.0)
        # A partial cross-encoder batch can only reorder its own positions.
        subset = (k for k in ranked if k in scores)
        rescored = iter(sorted(subset, key=scores.__getitem__, reverse=True))
        ranked = [next(rescored) if k in scores else k for k in ranked]
    return [(key, cosines[key]) for key in ranked[:kb.TOP_K]]
