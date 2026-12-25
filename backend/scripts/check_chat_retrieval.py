"""Run the handbook benchmark against the current, read-only PostgreSQL release."""
import argparse
import asyncio
from collections import Counter
from hashlib import sha256
import json
import math
from pathlib import Path
from time import perf_counter
import unicodedata

import asyncpg

from platforms.agent_trading_hub.adapters.repositories.chat_knowledge import search, last_pipeline
from platforms.agent_trading_hub.adapters.local_bge import SPACE as DENSE_SPACE
from platforms.agent_trading_hub.adapters.repositories.chat_semantic import HandbookReader
from platforms.agent_trading_hub.application import chat_knowledge as kb
from platforms.shared.runtime.database import resolve_database_url

FIXTURES = Path(__file__).resolve().parents[1] / "tests" / "fixtures"
SUITES = ("handbook_retrieval", "handbook_holdout")


def load_suites():
    seen = set()
    for name in SUITES:
        raw = (FIXTURES / f"{name}.json").read_text(encoding="utf-8")
        cases = json.loads(raw)
        positive = 0
        for case in cases:
            question, expected = case["question"], case["expected"]
            key = unicodedata.normalize("NFKC", question).strip().casefold()
            if not key or key in seen or not isinstance(expected, list) or len(expected) > 1:
                raise ValueError(f"Duplicate or invalid case in {name}")
            seen.add(key)
            if expected:
                if expected[0] not in kb.SECTIONS:
                    raise ValueError(f"Unknown section in {name}")
                positive += 1
        if (len(cases), positive) != (100, 80):
            raise ValueError(f"Unexpected suite composition in {name}")
        yield name, sha256(raw.encode()).hexdigest(), cases


async def evaluate(pool, cases, *, reader=None, force_dense=False):
    started = []
    pipelines = Counter()
    first = top3 = positive = negative = false_hit = 0
    for case in cases:
        before = perf_counter()
        hits = await search(pool, case["question"], reader=reader, force_dense=force_dense)
        pipelines[last_pipeline.get()] += 1
        started.append((perf_counter() - before) * 1000)
        keys = [key for key, _ in hits]
        evidence = kb.citations(hits)
        cited = [item["chunk_id"] for item in evidence if item["status"] == "ok"]
        if keys != cited or len(keys) > 3 or len(keys) != len(set(keys)):
            raise ValueError("Search result does not match approved citations")
        if case["expected"]:
            target = case["expected"][0]
            positive += 1
            first += target in keys[:1]
            top3 += target in keys[:3]
        else:
            negative += 1
            false_hit += bool(keys)
    if not positive or not negative:
        raise ValueError("Both answerable and unanswerable questions are required")
    return {
        "pipelines": dict(pipelines),
        "answerable": positive, "top1_hits": first, "top3_hits": top3, "recall_at_3": top3 / positive,
        "unanswerable": negative, "false_hits": false_hit, "false_hit_rate": false_hit / negative,
        "p50_ms": round(sorted(started)[math.ceil(len(started) * .5) - 1], 2),
        "p95_ms": round(sorted(started)[math.ceil(len(started) * .95) - 1], 2),
        "passed": top3 / positive >= .90 and false_hit / negative <= .05,
    }


async def main(require_hybrid=False):
    suites = list(load_suites())
    report = {"space": kb.SPACE, "revision": kb.REVISION, "suites": {}, "external_model_calls": 0,
              "dense_space": DENSE_SPACE, "require_hybrid": require_hybrid}
    async with asyncpg.create_pool(resolve_database_url(), min_size=1, max_size=1,
                                   server_settings={"default_transaction_read_only": "on"},
                                   command_timeout=15) as pool:
        reader = HandbookReader()
        try:
            for name, digest, cases in suites:
                result = await evaluate(pool, cases, reader=reader, force_dense=require_hybrid)
                if require_hybrid:
                    counts = result["pipelines"]
                    result["passed"] &= (set(counts) <= {"hybrid", "reranked"} and counts.get("reranked", 0) > 0)
                report["suites"][name] = {"sha256": digest, **result}
        finally:
            await reader.close()
    print(json.dumps(report, indent=2))
    if not all(row["passed"] for row in report["suites"].values()):
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--require-hybrid", action="store_true")
    asyncio.run(main(parser.parse_args().require_hybrid))
