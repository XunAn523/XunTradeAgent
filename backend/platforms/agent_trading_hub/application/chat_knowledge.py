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
SPACE = "handbook-tfidf-v2"
SECTIONS = {s.key: s for s in HANDBOOK}
MIN_SCORE = 0.12
TOP_K = 3
WORDS = re.compile(r"[a-z][a-z0-9_]*|[\u3400-\u9fff]+")
COMMON = {"什么", "怎么", "如何", "一下", "可以", "是否", "哪些", "这个", "那个", "最近",
          "为何", "为什", "有什", "回事", "请问", "帮我", "区别", "解释", "介绍", "项目"}
# Only these reviewed aliases share a feature. Preserve the underlying words as well.
ALIASES = {
    "tick": r"\bticks?\b|盘口|报价快照|成交明细|逐笔|买一|卖一|报价.{0,12}成交|成交.{0,12}报价",
    "routes": r"(?:两条|两套|两种|双)(?:工作流|流程|链路|路径)|第一条.{0,40}第二条|共用环节|共享账户|独立账户",
    "pit": r"\b(?:pit|f2)\b|前视|未来函数|幸存者|退市|历史(?:成分|成员)|未来数据|时点可见|发布(?:时间|时点)|"
           r"可见时间|截面研究|已公开.{0,24}(?:收到|入库)|当时可见",
    "roles": r"四[类种个](?:因子|角色)|开仓|止盈|止损|入场信号|因子表达式|挖(?:掘)?因子|因子挖掘|候选因子",
    "mix": r"多因子合成|因子组合|因子合成|合成因子|策略装配|权重|去冗余|因子相关|冲突.{0,10}信号|信号.{0,10}冲突",
    "explain": r"归因|消融|回撤|对照实验|执行假设|角色.{0,6}失效|回测.{0,12}(?:反馈|迭代|改进|优化|改动|分析)",
    "holdout": r"\bholdout\b|样本外|过拟合|独立(?:验证|样本)|留出|盲测|开封|验证资格|测试集|验证集",
    "pa": r"\bpa\b|\bno[_ -]trade\b|人工确认|自动政策|第二条(?:流程|链路)|工作流\s*b\b|\bb\s*流程|诊断.{0,12}决策",
    "quant": r"第一条(?:流程|链路)|工作流\s*a\b|\ba\s*流程|量化闭环|量化研究|策略闭环|策略部署|收盘反馈|版本交接",
    "paper": r"\bpaper\b|模拟盘|仿真|实盘|合成行情|券商|真实交易",
    "hub": r"数据中台|采集|爬虫|数据交付|数据质量|冻结快照|数据缺口|来源许可|用途授权|数据新鲜度",
    "close": r"收盘(?:对账|闭环|结果)|自然(?:闭环|往返|交易日)|审核会话|模拟时钟|合成时钟|闭环验收|资金核对",
    "recover": r"积压|重复(?:投递|处理|消费)|断连|重启|幂等|消费延迟|消费进度|超时|重试|断线恢复",
}
REVISION = hashlib.sha256(json.dumps(
    [SPACE, HANDBOOK, WORDS.pattern, sorted(COMMON), ALIASES, MIN_SCORE, TOP_K],
    ensure_ascii=False, sort_keys=True,
).encode()).hexdigest()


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
