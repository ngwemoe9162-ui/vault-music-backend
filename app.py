import os
import shutil
import time
from typing import Dict, Tuple
from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
import httpx
import yt_dlp

app = FastAPI(title="Vault Music Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

_url_cache: Dict[str, Tuple[str, float]] = {}
CACHE_TTL = 3600
COOKIE_FILE = "/etc/secrets/cookies.txt"


def _extract_audio_url(video_id: str) -> str:
    now = time.time()
    cached = _url_cache.get(video_id)
    if cached and cached[1] > now:
        return cached[0]

    ydl_opts = {
        "format": "bestaudio[ext=m4a]/bestaudio/best",
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True, "extractor_args": {"youtube": {"player_client": ["tv", "mweb", "web"]}},
    }
    if os.path.exists(COOKIE_FILE):
        shutil.copyfile(COOKIE_FILE, "/tmp/cookies.txt"); ydl_opts["cookiefile"] = "/tmp/cookies.txt"

    url = f"https://www.youtube.com/watch?v={video_id}"
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=False)
        audio_url = info.get("url")
        if not audio_url:
            raise ValueError("Audio URL not found")
        _url_cache[video_id] = (audio_url, now + CACHE_TTL)
        return audio_url


@app.api_route("/", methods=["GET", "HEAD"])
def health():
    return {
        "status": "ok",
        "cookies_loaded": os.path.exists(COOKIE_FILE), "yt_dlp_version": yt_dlp.version.__version__,
    }


@app.get("/stream/{video_id}")
async def stream_audio(video_id: str, request: Request):
    try:
        audio_url = _extract_audio_url(video_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Extract failed: {e}")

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