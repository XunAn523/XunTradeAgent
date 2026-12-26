"""Serve only the built acceptance page and its read-only local snapshot."""
from pathlib import Path
import re

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse, Response
from starlette.middleware.trustedhost import TrustedHostMiddleware

DIST = Path(__file__).resolve().parents[2] / "frontend" / "dist"
MARKER = '<meta name="xun-acceptance-preview" content="1">'
app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None, redirect_slashes=False)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"], www_redirect=False)


@app.middleware("http")
async def local_headers(request, call_next):
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Cross-Origin-Resource-Policy"] = "same-origin"
    return response


def _file(path: Path) -> Path:
    # Reject redirects through symlinks or Windows junctions, including assets/ itself.
    try:
        if path.resolve(strict=True) == path and path.is_file():
            return path
    except (OSError, RuntimeError):
        pass
    raise HTTPException(status_code=404)


@app.get("/")
def home():
    return RedirectResponse("/acceptance")


@app.get("/acceptance")
def acceptance():
    html = _file(DIST / "index.html").read_text(encoding="utf-8")
    if "<head>" not in html:
        raise HTTPException(status_code=503, detail="Unsupported preview build")
    return HTMLResponse(html.replace("<head>", "<head>" + MARKER, 1),
                        headers={"Content-Security-Policy": "connect-src 'self'; base-uri 'none'; form-action 'none'"})


@app.get("/assets/{name}")
def asset(name: str):
    if not re.fullmatch(r"[A-Za-z0-9_-]+\.(js|css|woff2?|png|svg|webp)", name):
        raise HTTPException(status_code=404)
    path = _file(DIST / "assets" / name)
    return FileResponse(path, media_type={"js": "text/javascript", "css": "text/css"}.get(path.suffix[1:]))


@app.get("/favicon.ico")
def favicon():
    path = DIST / "favicon.ico"
    return FileResponse(_file(path), media_type="image/x-icon") if path.is_file() else Response(status_code=204)


@app.get("/v1/quant-workflows/acceptance")
def report(request: Request):
    from apps.api.src.acceptance_center import require_local, snapshot

    require_local(request)
    return snapshot()


def main():
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=5198, proxy_headers=False, access_log=False)


if __name__ == "__main__":
    main()
