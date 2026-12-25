"""Bounded, extractive continuity for a single ordinary chat segment."""
import hashlib
import json
import re
import unicodedata


POLICY = "questions-v2"
RECENT = 8
HIGHLIGHTS = 6
SUMMARY_LIMIT = 1200
_TOOLS = {"market", "ticks", "watchlist", "factors", "backtests", "knowledge"}
PRIVATE = re.compile(
    r"sk-[\w-]{8,}|bearer\s+\S+|passw(?:or)?d|api[_\s-]*key|token|secret|"
    r"密[钥码]|口令|凭据|[账帐]号|(?:account|order)[_\s-]*id|"
    r"(?:[账帐]户|订单|委托)\s*(?:号|编号|id|#|[:=是为]\s*[a-z0-9_-]+|\d{4,})|"
    r"(?<![0-9a-f])[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}(?![0-9a-f])|"
    r"(?<![\w.+-])[\w.+-]+@[\w.-]+\.\w+|(?<!\d)(?:\d{11,}|1[3-9]\d[ -]?\d{4}[ -]?\d{4})(?!\d)|"
    r"-----BEGIN [\w ]*PRIVATE KEY|://[^\s/]+:[^\s/]+@",
    re.I,
)


def contains_private(text):
    """Check the same normal form before persistence and before assembling prompts."""
    normalized = unicodedata.normalize("NFKC", text)
    visible = "".join(ch for ch in normalized if unicodedata.category(ch) != "Cf")
    return "\x00" in visible or bool(PRIVATE.search(visible))


def _routing(sources, *, recall):
    # Tool payloads, citations, summaries, private run IDs and paths are never cached.
    result = []
    for item in sources:
        tool = item.get("tool")
        if not isinstance(tool, str) or tool not in _TOOLS:
            continue
        if recall and tool not in {"market", "ticks", "knowledge"}:
            continue
        hint = {"tool": tool, "status": "ok" if item.get("status") == "ok" else "failed"}
        instrument, name = item.get("instrument_id"), item.get("name")
        if (tool in {"market", "ticks"} and isinstance(instrument, str) and isinstance(name, str)
                and re.fullmatch(r"[a-zA-Z0-9_.:-]{1,120}", instrument)
                and 0 < len(name) <= 80 and not contains_private(instrument + " " + name)):
            hint.update(instrument_id=instrument, name=name)
        result.append(hint)
        if len(result) == len(_TOOLS):
            break
    return result


def ordinary_turn(row):
    """Project a PG turn into the only fields the planner and model may inherit."""
    if row.get("is_review") or row["state"] != "completed" or row["engine"] != "openai":
        return None
    sources = row["sources"]
    if isinstance(sources, str):
        try:
            sources = json.loads(sources)
        except (ValueError, RecursionError):
            return None
    if not isinstance(sources, list) or any(not isinstance(item, dict) for item in sources):
        return None
    if any(item.get("tool") == "memory" for item in sources):
        return None
    question = row["question"].strip()
    recall = any(item.get("tool") == "recall" for item in sources)
    answer = "" if recall else row["answer"].strip()
    # Filter before clipping, even if a secret occurs near the end of a long answer.
    if not question or (not recall and not answer) or contains_private(question) or contains_private(answer):
        return None
    # A preference can be present on every turn. Keep public routing hints so
    # a follow-up resolves the current instrument without inheriting note text.
    return {"question": question[:1000], "answer": answer[:1400],
            "state": "completed", "engine": "openai", "sources": _routing(sources, recall=recall)}


def summarize(first, earlier):
    """Keep the first goal and a rolling tail of user questions, never generated claims."""
    if not first or not earlier:
        return ""
    goal = " ".join(first["question"].split())[:200]
    points = []
    for turn in reversed(earlier):
        question = " ".join(turn["question"].split())[:150]
        if question and question != goal[:150] and question not in points:
            points.append(question)
            if len(points) == HIGHLIGHTS:
                break
    lines = ["本段最初提问：" + goal]
    if points:
        lines.append("较早的追问（按时间顺序）")
        lines.extend("· " + point for point in reversed(points))
    return "\n".join(lines)[:SUMMARY_LIMIT]


def digest(scope, recent):
    """The trusted fingerprint stays in PG, separate from the disposable Redis payload."""
    raw = json.dumps([scope, recent], ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                     allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()
