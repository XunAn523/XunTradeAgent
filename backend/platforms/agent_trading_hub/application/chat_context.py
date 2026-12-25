"""Bounded, extractive continuity for a single ordinary chat segment."""
import hashlib
import json
import re
import unicodedata


POLICY = "questions-v1"
RECENT = 8
HIGHLIGHTS = 6
SUMMARY_LIMIT = 1200
_TOOLS = {"market", "ticks", "watchlist", "factors", "backtests", "knowledge"}
_PRIVATE = re.compile(
    r"sk-[\w-]{8,}|bearer\s+\S+|password|passwd|api[_ -]?key|token|secret|"
    r"密[钥码]|口令|账[号户]号?|帐号|订单号|委托号|凭据|(?:account|order)[_ -]?id|"
    r"\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b|"
    r"(?<![\w.+-])[\w.+-]+@[\w.-]+\.\w+|(?<!\d)\d{11,19}(?!\d)|"
    r"-----BEGIN [\w ]*PRIVATE KEY|://[^\s/]+:[^\s/]+@",
    re.I,
)


def _unsafe(text):
    return _PRIVATE.search(unicodedata.normalize("NFKC", text))


def _routing(sources):
    # Tool payloads, citations, summaries, private run IDs and paths are never cached.
    result = []
    for item in sources:
        tool = item.get("tool")
        if not isinstance(tool, str) or tool not in _TOOLS:
            continue
        hint = {"tool": tool, "status": "ok" if item.get("status") == "ok" else "failed"}
        instrument, name = item.get("instrument_id"), item.get("name")
        if (tool in {"market", "ticks"} and isinstance(instrument, str) and isinstance(name, str)
                and re.fullmatch(r"[a-zA-Z0-9_.:-]{1,120}", instrument)
                and 0 < len(name) <= 80 and not _unsafe(instrument + " " + name)):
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
    if not question or (not recall and not answer) or _unsafe(question) or _unsafe(answer):
        return None
    return {"question": question[:1000], "answer": answer[:1400],
            "state": "completed", "engine": "openai", "sources": [] if recall else _routing(sources)}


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
