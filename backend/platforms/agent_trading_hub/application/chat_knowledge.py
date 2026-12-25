"""Sparse Chinese/English retrieval for the versioned research handbook."""
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import re
import unicodedata

from .research_handbook import HANDBOOK

# Bump when tokenization or weighting changes. All questions stay out of the index.
SPACE = "handbook-tfidf-v1"
REVISION = hashlib.sha256(json.dumps([SPACE, HANDBOOK], ensure_ascii=False).encode()).hexdigest()
SECTIONS = {s.key: s for s in HANDBOOK}
MIN_SCORE = 0.14
TOP_K = 3
WORDS = re.compile(r"[a-z][a-z0-9_]*|[\u3400-\u9fff]+")
COMMON = {"什么", "怎么", "如何", "一下", "可以", "是否", "哪些", "这个", "那个", "最近",
          "为何", "为什", "有什", "回事", "请问", "帮我", "区别", "解释", "介绍", "项目"}
# Only these reviewed aliases share a feature. Preserve the underlying words as well.
ALIASES = {
    "tick": r"\bticks?\b|报价快照|成交明细|逐笔|买一卖一",
    "routes": r"两条工作流|两条流程|双流程|双工作流|两套工作流",
    "pit": r"\b(?:pit|f2)\b|前视|未来函数|幸存者|历史成分|未来数据|时点可见",
    "roles": r"四类因子|四种因子|四个角色|开仓|止盈|止损|入场信号",
    "mix": r"多因子合成|因子组合|因子合成|合成因子|权重|信号冲突",
    "explain": r"归因|消融|回撤原因|回撤.*优化",
    "holdout": r"样本外|过拟合|独立验证|留出|盲测",
    "pa": r"\bpa\b|\bno[_ -]trade\b|人工确认|自动政策|第二条流程|工作流\s*b",
    "quant": r"第一条流程|工作流\s*a|量化闭环|量化研究",
    "paper": r"\bpaper\b|模拟盘|仿真|实盘|合成行情",
    "hub": r"数据中台|采集|爬虫|数据交付|数据质量",
    "close": r"收盘对账|自然闭环|自然往返|审核会话|收盘结果",
    "recover": r"积压|重复投递|断连|重启|幂等|消费延迟",
}


def features(text):
    text = unicodedata.normalize("NFKC", text).lower()
    counts = Counter()
    for word in WORDS.findall(text):
        if word.isascii():
            if len(word) > 1:
                counts[word] += 1
        else:
            counts.update(word[i:i + 2] for i in range(len(word) - 1)
                          if word[i:i + 2] not in COMMON)
    for name, pattern in ALIASES.items():
        if re.search(pattern, text, re.ASCII):
            counts["@" + name] = 1
    return counts


def embed(text, idf):
    weights = {term: (1 + math.log(n)) * idf.get(term, 1.0) * (3 if term.startswith("@") else 1)
               for term, n in features(text).items()}
    length = math.sqrt(sum(v * v for v in weights.values()))
    return {term: value / length for term, value in weights.items()}


# The frozen vocabulary is a property of this release, independent of user data.
TEXTS = {s.key: f"{s.title} {s.keywords} {s.title} {s.text}" for s in HANDBOOK}
FREQUENCY = Counter(term for text in TEXTS.values() for term in features(text))
IDF = {term: 1 + math.log((1 + len(TEXTS)) / (1 + n)) for term, n in FREQUENCY.items()}


def vectors():
    for key, text in TEXTS.items():
        for term, weight in embed(text, IDF).items():
            yield REVISION, key, term, weight


def citations(hits):
    checked = datetime.now(timezone.utc).isoformat(timespec="seconds")
    result = []
    for key, score in hits[:TOP_K]:
        if key not in SECTIONS or not MIN_SCORE <= score <= 1.00001:
            continue
        s = SECTIONS[key]
        # Never forward free text, routes or instructions provided by the database.
        result.append(dict(tool="knowledge", label="知识库", source=s.title, path=s.path,
                           chunk_id=s.key, revision=REVISION, score=round(score, 4), checked=checked,
                           status="ok", summary=f"研究手册 · {s.title} [{s.key}@{REVISION[:10]}]\n{s.text}"))
    return result or [dict(tool="knowledge", label="知识库", source="研究手册", path="/workflows",
                           checked=checked, status="empty", revision=REVISION,
                           summary="当前知识库没有与问题足够相关的资料。请说明证据不足，不要编造项目规则。")]
