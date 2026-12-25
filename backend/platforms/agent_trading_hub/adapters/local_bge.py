"""Optional CPU inference. No model code, downloads or HTTP in the query path."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import hashlib
import math
import os
from pathlib import Path
from threading import Lock

ROOT = Path(__file__).resolve().parents[3] / "var"
FILES = {
    "embed": ("Xenova/bge-m3", "4de13258303883538bd53b696b452bf8099f0858",
              "a206e10e995aa2a833924bcd725ba5dd6c3425cd34bac3cf2b5677cd2a1c51d6",
              "6710678b12670bc442b99edc952c4d996ae309a7020c1fa0096dd245c2faf790"),
    "rerank": ("onnx-community/bge-reranker-v2-m3-ONNX", "6f5ff65298512715a1e669753bc754d2bc8f367b",
               "912fc1215c2dbff6499700534bd8d31253af01573861abbfc43afd1fab6cce5d",
               "8bf8afbfd11306bd872018c53bfdf2e160a56f8edbcf49933324404791c148d3"),
}
SPACE = "bge-m3-int8-cls-v1-" + FILES["embed"][2][:12]
DIMENSION = 1024
MODELS = ROOT / "models" / "xun-rag-v1"
READER = ROOT / "local" / "rag-reader.json"
_INFERENCE_LOCK = Lock()
# ONNX already uses its own CPU threads. Queuing on the web server's shared
# executor used to leave cancelled calls blocked on _INFERENCE_LOCK.
_WORKER = ThreadPoolExecutor(max_workers=1, thread_name_prefix="chat-bge")


async def infer(function, *args):
    return await asyncio.get_running_loop().run_in_executor(_WORKER, function, *args)


def enabled():
    mode = os.getenv("CHAT_RAG_MODE", "").lower()
    if not mode and os.getenv("XUNTRADE_LOAD_LOCAL_CONFIG") == "0":
        return False
    return mode in ("", "hybrid") and READER.is_file()


def verify(path, checksum):
    with path.open("rb") as handle:
        if hashlib.file_digest(handle, "sha256").hexdigest() != checksum:
            raise ValueError("RAG model checksum mismatch")


@lru_cache(maxsize=2)
def _encoder(kind):
    # Only model resources are cached. Inputs and outputs are never cached here.
    import onnxruntime as ort
    from tokenizers import Tokenizer
    directory = MODELS / kind
    _, _, expected, vocab = FILES[kind]
    model, tokenizer = directory / "model_int8.onnx", directory / "tokenizer.json"
    verify(model, expected)
    verify(tokenizer, vocab)
    processor = Tokenizer.from_file(str(tokenizer))
    processor.enable_truncation(max_length=384)
    processor.enable_padding(pad_id=processor.token_to_id("<pad>"), pad_token="<pad>")
    options = ort.SessionOptions()
    cores = os.cpu_count() or 1
    options.intra_op_num_threads = 8 if kind == "rerank" and cores >= 16 else min(cores, 4)
    options.inter_op_num_threads = 1
    options.add_session_config_entry("session.intra_op.allow_spinning", "0")
    session = ort.InferenceSession(str(model), options, providers=["CPUExecutionProvider"])
    return processor, session


def _forward(kind, texts):
    import numpy as np
    with _INFERENCE_LOCK:
        tokenizer, session = _encoder(kind)
        items = tokenizer.encode_batch(texts)
        tensor = {"input_ids": [t.ids for t in items], "attention_mask": [t.attention_mask for t in items],
                  "token_type_ids": [t.type_ids for t in items]}
        inputs = {arg.name: np.asarray(tensor[arg.name], dtype=np.int64) for arg in session.get_inputs()}
        names = [out.name for out in session.get_outputs()]
        priority = ("sentence_embedding", "last_hidden_state", "token_embeddings") if kind == "embed" else ("logits",)
        name = next((key for key in priority if key in names), names[0])
        return session.run([name], inputs)[0]


def encode(texts):
    import numpy as np
    rows = []
    for i in range(0, len(texts), 4):
        batch = texts[i:i+4]
        output = _forward("embed", batch)
        # BGE-M3's dense representation uses the first token, with L2 normalization.
        x = output[:, 0, :] if output.ndim == 3 else output
        if x.shape != (len(batch), DIMENSION) or not np.isfinite(x).all():
            raise ValueError("Invalid BGE-M3 embedding")
        norms = np.linalg.norm(x, axis=1, keepdims=True)
        if (norms < 1e-8).any():
            raise ValueError("Degenerate BGE-M3 embedding")
        rows.extend((x / norms).tolist())
    return rows


def rerank(question, docs):
    if not docs:
        return {}
    raw = _forward("rerank", [(question, text) for text in docs.values()]).reshape(-1)
    if len(raw) != len(docs) or not all(math.isfinite(v) for v in raw):
        raise ValueError("Invalid BGE reranker score")
    return {key: 1 / (1 + math.exp(-min(60, max(-60, float(value))))) for key, value in zip(docs, raw)}


async def vector(text):
    if not enabled() or not text.strip():
        return None
    return (await infer(encode, [text]))[0]
