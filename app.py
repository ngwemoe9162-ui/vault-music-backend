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

# In-memory cache: video_id -> (audio_url, expire_timestamp)
_url_cache: Dict[str, Tuple[str, float]] = {}
CACHE_TTL = 3600  # 1 hour


def _extract_audio_url(video_id: str) -> str:
    now = time.time()
    cached = _url_cache.get(video_id)
    if cached and cached[1] > now:
        return cached[0]

    ydl_opts = {
        "format": "bestaudio[ext=m4a]/bestaudio/best",
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True, "extractor_args": {"youtube": {"player_client": ["android_vr", "tv", "ios"]}},
    }
    url = f"https://www.youtube.com/watch?v={video_id}"
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=False)
        audio_url = info.get("url")
        if not audio_url:
            raise ValueError("Audio URL not found")
        _url_cache[video_id] = (audio_url, now + CACHE_TTL)
        return audio_url


@app.get("/")
def health():
    return {"status": "ok", "service": "Vault Music Backend"}


@app.get("/search")
def search_songs(q: str, limit: int = 15):
    query = q.strip()
    if not query:
        return {"items": []}

    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "extract_flat": True,
        "skip_download": True,
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(f"ytsearch{limit}:{query}", download=False)
        entries = info.get("entries") or []

    items = []
    for e in entries:
        vid = e.get("id")
        if not vid:
            continue
        items.append({
            "id": vid,
            "title": e.get("title") or "Unknown",
            "artist": e.get("channel") or e.get("uploader") or "Unknown Artist",
            "duration": int(e.get("duration") or 0),
            "thumbnail": f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
        })
    return {"items": items}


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