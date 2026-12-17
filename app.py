import time
from typing import Dict, Tuple
from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
import httpx

app = FastAPI(title="Vault Music Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

PIPED_INSTANCES = [
    "https://pipedapi.kavin.rocks",
    "https://pipedapi.adminforge.de",
    "https://api.piped.private.coffee",
    "https://pipedapi.leptons.xyz",
]

INVIDIOUS_INSTANCES = [
    "https://inv.nadeko.net",
    "https://invidious.nerdvpn.de",
    "https://yewtu.be",
]

_url_cache: Dict[str, Tuple[str, float]] = {}
CACHE_TTL = 1800  # 30 minutes


async def _fetch_audio_url(video_id: str) -> str:
    now = time.time()
    cached = _url_cache.get(video_id)
    if cached and cached[1] > now:
        return cached[0]

    async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
        # 1. Try Piped API instances
        for base in PIPED_INSTANCES:
            try:
                r = await client.get(f"{base}/streams/{video_id}")
                if r.status_code != 200:
                    continue
                data = r.json()
                streams = data.get("audioStreams") or []
                if not streams:
                    continue
                # Prefer m4a/mp4 for Android ExoPlayer/just_audio
                mp4 = [s for s in streams if "mp4" in (s.get("mimeType") or "")]
                pool = mp4 if mp4 else streams
                pool.sort(key=lambda s: s.get("bitrate") or 0, reverse=True)
                url = pool[0].get("url")
                if url:
                    _url_cache[video_id] = (url, now + CACHE_TTL)
                    return url
            except Exception:
                continue

        # 2. Fallback to Invidious API instances
        for base in INVIDIOUS_INSTANCES:
            try:
                r = await client.get(f"{base}/api/v1/videos/{video_id}")
                if r.status_code != 200:
                    continue
                data = r.json()
                formats = data.get("adaptiveFormats") or []
                audio = [f for f in formats if (f.get("type") or "").startswith("audio/")]
                if not audio:
                    continue
                mp4 = [f for f in audio if "mp4" in (f.get("type") or "")]
                pool = mp4 if mp4 else audio
                pool.sort(key=lambda f: int(f.get("bitrate") or 0), reverse=True)
                url = pool[0].get("url")
                if url:
                    _url_cache[video_id] = (url, now + CACHE_TTL)
                    return url
            except Exception:
                continue

    raise ValueError("All Piped/Invidious instances failed to resolve audio")


@app.api_route("/", methods=["GET", "HEAD"])
def health():
    return {"status": "ok", "service": "Vault Music Backend"}


@app.get("/stream/{video_id}")
async def stream_audio(video_id: str, request: Request):
    try:
        audio_url = await _fetch_audio_url(video_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    headers = {
        "User-Agent": "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 Chrome/126.0.0.0 Mobile Safari/537.36"
    }
    if "range" in request.headers:
        headers["Range"] = request.headers["range"]

    client = httpx.AsyncClient(follow_redirects=True, timeout=30.0)
    req = client.build_request("GET", audio_url, headers=headers)
    upstream = await client.send(req, stream=True)

    resp_headers = {
        "Accept-Ranges": "bytes",
        "Content-Type": upstream.headers.get("content-type", "audio/mp4"),
    }
    for key in ("content-length", "content-range"):
        if key in upstream.headers:
            resp_headers[key] = upstream.headers[key]

    async def iter_stream():
        try:
            async for chunk in upstream.aiter_bytes(chunk_size=65536):
                yield chunk
        finally:
            await upstream.aclose()
            await client.aclose()

    return StreamingResponse(
        iter_stream(),
        status_code=upstream.status_code,
        headers=resp_headers,
    )