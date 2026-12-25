"""Explicit operator command. No credentials, remote Python or pickle loading."""
from pathlib import Path
import time

import httpx

from platforms.agent_trading_hub.adapters.local_bge import FILES, MODELS, verify


def download(url: str, path: Path, checksum: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        verify(path, checksum)
        return
    part = path.with_suffix(path.suffix + ".download")
    for attempt in range(6):
        offset = part.stat().st_size if part.exists() else 0
        try:
            with httpx.stream("GET", url, follow_redirects=True, timeout=90,
                              headers={"Range": f"bytes={offset}-"} if offset else {}) as response:
                response.raise_for_status()
                if response.status_code == 206 and not response.headers.get("content-range", "").startswith(
                        f"bytes {offset}-"):
                    raise ValueError("Invalid model content range")
                with part.open("ab" if response.status_code == 206 else "wb") as out:
                    for chunk in response.iter_bytes(1024 * 1024):
                        out.write(chunk)
            break
        except httpx.TransportError:
            if attempt == 5:
                raise
            time.sleep(2 ** attempt)
    verify(part, checksum)
    part.replace(path)


def main():
    for name, (model, revision, weights, vocab) in FILES.items():
        for file, checksum in (("tokenizer.json", vocab), ("onnx/model_int8.onnx", weights)):
            download(f"https://huggingface.co/{model}/resolve/{revision}/{file}",
                     MODELS / name / Path(file).name, checksum)
        print(name, "verified", revision)


if __name__ == "__main__":
    main()
