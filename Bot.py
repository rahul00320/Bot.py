#!/usr/bin/env python3
"""
Telegram media downloader bot.

Accepts links (video posts, reels, shorts, TikTok, Instagram stories, X, ...),
downloads the best available quality with yt-dlp, then sends the file back.

Requirements:
    pip install "python-telegram-bot>=21" yt-dlp
    ffmpeg on PATH (or set FFMPEG_LOCATION)

Environment:
    BOT_TOKEN              required
    COOKIES_FILE           path to a Netscape cookies.txt (needed for IG stories,
                           private accounts, age-gated posts)
    COOKIES_FROM_BROWSER   alternative: "chrome", "firefox:default", ...
    FFMPEG_LOCATION        directory containing ffmpeg/ffprobe
    DOWNLOAD_DIR           default ./downloads
    MAX_FILESIZE_MB        default 50 (cloud Bot API). Set to 2000 with a local
                           Bot API server.
    MAX_CONCURRENT         parallel jobs, default 2
    MAX_PLAYLIST_ITEMS     cap on entries per link, default 10
    COMPRESS_IF_LARGER     "1" to re-encode oversized files (default "1")
    ALLOWED_USER_IDS       comma separated whitelist (empty = everyone)
    PROXY                  optional proxy URL for yt-dlp
"""

from __future__ import annotations

import asyncio
import contextlib
import html
import logging
import math
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import yt_dlp
from telegram import InputFile, LinkPreviewOptions, Update
from telegram.constants import ChatAction, ParseMode
from telegram.error import BadRequest, TelegramError
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
COOKIES_FILE = os.getenv("COOKIES_FILE", "")
COOKIES_FROM_BROWSER = os.getenv("COOKIES_FROM_BROWSER", "")
FFMPEG_LOCATION = os.getenv("FFMPEG_LOCATION", "")
DOWNLOAD_DIR = Path(os.getenv("DOWNLOAD_DIR", "./downloads"))
MAX_FILESIZE_MB = int(os.getenv("MAX_FILESIZE_MB", "50"))
MAX_CONCURRENT = max(1, int(os.getenv("MAX_CONCURRENT", "2")))
MAX_PLAYLIST_ITEMS = max(1, int(os.getenv("MAX_PLAYLIST_ITEMS", "10")))
COMPRESS_IF_LARGER = os.getenv("COMPRESS_IF_LARGER", "1") == "1"
PROXY = os.getenv("PROXY", "")
ALLOWED_USER_IDS = {
    int(x) for x in os.getenv("ALLOWED_USER_IDS", "").replace(" ", "").split(",") if x
}

MAX_BYTES = MAX_FILESIZE_MB * 1024 * 1024
FFMPEG = shutil.which("ffmpeg", path=FFMPEG_LOCATION or None) or "ffmpeg"
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

URL_RE = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
VIDEO_EXTS = {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi"}
MEDIA_EXTS = VIDEO_EXTS | {".mp3", ".m4a", ".opus", ".ogg", ".jpg", ".jpeg", ".png", ".webp"}

SEM = asyncio.Semaphore(MAX_CONCURRENT)

logging.basicConfig(
    format="%(asctime)s %(levelname)-8s %(name)s: %(message)s", level=logging.INFO
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("dlbot")


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #

def format_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return f"{n:.1f} GB"


def format_duration(seconds: float) -> str:
    seconds = int(seconds or 0)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def ffmpeg(*args: str) -> None:
    cmd = [FFMPEG, "-hide_banner", "-loglevel", "error", "-y", *args]
    subprocess.run(cmd, check=True, capture_output=True)


# --------------------------------------------------------------------------- #
# yt-dlp plumbing (runs in a worker thread)
# --------------------------------------------------------------------------- #

def build_opts(outdir: Path, state: dict) -> dict:
    opts: dict = {
        "outtmpl": str(outdir / "%(title).100s-%(id)s.%(ext)s"),
        "paths": {"home": str(outdir)},
        # Best video + best audio, preferring mp4/h264/aac so Telegram plays it.
        "format": "bv*[ext=mp4]+ba[ext=m4a]/bv*+ba/b",
        "format_sort": ["res", "vcodec:h264", "acodec:aac", "ext:mp4:m4a"],
        "merge_output_format": "mp4",
        "noplaylist": False,
        "playlist_items": f"1-{MAX_PLAYLIST_ITEMS}",
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "restrictfilenames": True,
        "windowsfilenames": True,
        "trim_file_name": 120,
        "concurrent_fragment_downloads": 4,
        "retries": 5,
        "fragment_retries": 5,
        "socket_timeout": 30,
        "overwrites": True,
        "ignore_no_formats_error": True,
        "http_headers": {"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"},
        "progress_hooks": [make_hook(state)],
    }
    if FFMPEG_LOCATION:
        opts["ffmpeg_location"] = FFMPEG_LOCATION
    if COOKIES_FILE and Path(COOKIES_FILE).is_file():
        opts["cookiefile"] = COOKIES_FILE
    elif COOKIES_FROM_BROWSER:
        opts["cookiesfrombrowser"] = tuple(COOKIES_FROM_BROWSER.split(":"))
    if PROXY:
        opts["proxy"] = PROXY
    return opts


def make_hook(state: dict):
    def hook(d: dict) -> None:
        if d.get("status") == "downloading":
            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            done = d.get("downloaded_bytes") or 0
            state.update(
                stage="download",
                pct=(done / total * 100) if total else 0.0,
                speed=d.get("speed") or 0,
                eta=d.get("eta"),
                done=done,
                total=total,
            )
        elif d.get("status") == "finished":
            state.update(stage="postprocess", pct=100.0)

    return hook


def download_blocking(url: str, outdir: Path, state: dict) -> tuple[dict, list[Path]]:
    with yt_dlp.YoutubeDL(build_opts(outdir, state)) as ydl:
        info = ydl.extract_info(url, download=True)
    if not info:
        raise RuntimeError("Nothing could be extracted from that link.")

    files = sorted(
        p
        for p in outdir.iterdir()
        if p.is_file() and p.suffix.lower() in MEDIA_EXTS and not p.name.endswith(".part")
    )
    if not files:
        raise RuntimeError("The download finished but produced no media file.")
    return info, files


# --------------------------------------------------------------------------- #
# Post-processing
# --------------------------------------------------------------------------- #

def compress_to_fit(src: Path, dst: Path, duration: float, limit: int) -> Path:
    """Re-encode to roughly fit under `limit` bytes."""
    audio_kbps = 96
    budget_kbps = int((limit * 8 * 0.88) / max(duration, 1) / 1000)
    video_kbps = max(budget_kbps - audio_kbps, 180)
    ffmpeg(
        "-i", str(src),
        "-vf", "scale='min(1280,iw)':-2",
        "-c:v", "libx264", "-preset", "veryfast", "-profile:v", "main",
        "-b:v", f"{video_kbps}k", "-maxrate", f"{video_kbps}k",
        "-bufsize", f"{video_kbps * 2}k",
        "-c:a", "aac", "-b:a", f"{audio_kbps}k", "-ac", "2",
        "-movflags", "+faststart", str(dst),
    )
    return dst


def split_video(src: Path, outdir: Path, limit: int, duration: float) -> list[Path]:
    """Stream-copy split into parts under `limit` (no quality loss)."""
    size = src.stat().st_size
    parts = math.ceil(size / (limit * 0.94))
    if parts < 2 or duration <= 0:
        return [src]
    outdir.mkdir(parents=True, exist_ok=True)
    pattern = outdir / f"{src.stem}-part%03d{src.suffix}"
    ffmpeg(
        "-i", str(src), "-c", "copy", "-map", "0",
        "-f", "segment", "-segment_time", f"{max(1.0, duration / parts):.3f}",
        "-reset_timestamps", "1", str(pattern),
    )
    return sorted(outdir.glob(f"{src.stem}-part*{src.suffix}"))


# --------------------------------------------------------------------------- #
# Status message rendering
# --------------------------------------------------------------------------- #

def render_status(state: dict) -> str:
    stage = state.get("stage")
    if stage == "download":
        bits = [f"Downloading {state.get('pct', 0):.0f}%"]
        if state.get("total"):
            bits.append(f"{format_bytes(state['done'])} / {format_bytes(state['total'])}")
        if state.get("speed"):
            bits.append(f"{format_bytes(state['speed'])}/s")
        if state.get("eta") is not None:
            bits.append(f"ETA {format_duration(state['eta'])}")
        return " | ".join(bits)
    if stage == "postprocess":
        return "Merging video and audio..."
    if stage == "compress":
        return "Above the upload limit - compressing..."
    if stage == "split":
        return "Still too large - splitting into parts..."
    if stage == "upload":
        return "Uploading..."
    return "Starting download..."


async def progress_loop(status_msg, state: dict) -> None:
    last = ""
    while True:
        await asyncio.sleep(3.5)
        text = render_status(state)
        if text == last:
            continue
        last = text
        with contextlib.suppress(BadRequest, TelegramError):
            await status_msg.edit_text(
                text, link_preview_options=LinkPreviewOptions(is_disabled=True)
            )


# --------------------------------------------------------------------------- #
# Sending
# --------------------------------------------------------------------------- #

def build_caption(info: dict, part: int | None, total: int | None) -> str:
    title = (info.get("title") or info.get("description") or "media").strip()
    if len(title) > 900:
        title = title[:897] + "..."
    lines = [f"<b>{html.escape(title)}</b>"]
    meta = []
    if info.get("uploader"):
        meta.append(html.escape(str(info["uploader"])))
    if info.get("duration"):
        meta.append(format_duration(info["duration"]))
    if meta:
        lines.append(" - ".join(meta))
    if part and total:
        lines.append(f"Part {part}/{total}")
    if info.get("webpage_url"):
        lines.append(f'<a href="{html.escape(info["webpage_url"], quote=True)}">source</a>')
    return "\n".join(lines)


async def send_file(msg, path: Path, caption: str, info: dict, state: dict) -> None:
    state["stage"] = "upload"
    is_video = path.suffix.lower() in VIDEO_EXTS
    await msg.chat.send_chat_action(
        ChatAction.UPLOAD_VIDEO if is_video else ChatAction.UPLOAD_DOCUMENT
    )
    kwargs = dict(
        caption=caption,
        parse_mode=ParseMode.HTML,
        read_timeout=120,
        write_timeout=1800,
        connect_timeout=30,
    )
    duration = int(info.get("duration") or 0) or None
    width, height = info.get("width"), info.get("height")

    with path.open("rb") as fh:
        if is_video:
            try:
                await msg.reply_video(
                    video=InputFile(fh, filename=path.name),
                    supports_streaming=True,
                    duration=duration,
                    width=width,
                    height=height,
                    **kwargs,
                )
                return
            except BadRequest as exc:
                log.warning("video upload rejected (%s), falling back to document", exc)
                fh.seek(0)
        await msg.reply_document(document=InputFile(fh, filename=path.name), **kwargs)


async def prepare_files(files: list[Path], outdir: Path, duration: float, state: dict) -> list[Path]:
    ready: list[Path] = []
    for f in files:
        if f.stat().st_size <= MAX_BYTES:
            ready.append(f)
            continue

        if not COMPRESS_IF_LARGER or duration <= 0 or f.suffix.lower() not in VIDEO_EXTS:
            state["stage"] = "split"
            ready.extend(await asyncio.to_thread(split_video, f, outdir / "parts", MAX_BYTES, duration))
            continue

        state["stage"] = "compress"
        target = outdir / f"{f.stem}-compressed.mp4"
        try:
            await asyncio.to_thread(compress_to_fit, f, target, duration, MAX_BYTES)
            if target.exists() and 0 < target.stat().st_size <= MAX_BYTES:
                ready.append(target)
                continue
        except subprocess.CalledProcessError as exc:
            log.warning("compression failed: %s", exc)

        state["stage"] = "split"
        source = target if target.exists() else f
        ready.extend(await asyncio.to_thread(split_video, source, outdir / "parts", MAX_BYTES, duration))
    return ready


# --------------------------------------------------------------------------- #
# Job
# --------------------------------------------------------------------------- #

async def process_url(msg, url: str) -> None:
    async with SEM:
        outdir = Path(tempfile.mkdtemp(dir=DOWNLOAD_DIR, prefix="job-"))
        state: dict = {"stage": "start", "pct": 0.0, "speed": 0, "eta": None, "done": 0, "total": 0}
        status = await msg.reply_text(
            "Starting download...", link_preview_options=LinkPreviewOptions(is_disabled=True)
        )
        task = asyncio.create_task(progress_loop(status, state))
        try:
            info, files = await asyncio.to_thread(download_blocking, url, outdir, state)
            task.cancel()

            duration = float(info.get("duration") or 0)
            ready = await prepare_files(files, outdir, duration, state)

            for i, path in enumerate(ready, start=1):
                caption = build_caption(
                    info,
                    part=i if len(ready) > 1 else None,
                    total=len(ready) if len(ready) > 1 else None,
                )
                await send_file(msg, path, caption, info, state)

        except yt_dlp.utils.DownloadError as exc:
            task.cancel()
            await safe_edit(status, friendly_error(exc))
        except RuntimeError as exc:
            task.cancel()
            await safe_edit(status, f"Failed: {html.escape(str(exc))}")
        except Exception:
            task.cancel()
            log.exception("job failed for %s", url)
            await safe_edit(status, "Something broke while handling that link.")
        else:
            with contextlib.suppress(BadRequest, TelegramError):
                await status.delete()
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            shutil.rmtree(outdir, ignore_errors=True)


async def safe_edit(status_msg, text: str) -> None:
    with contextlib.suppress(BadRequest, TelegramError):
        await status_msg.edit_text(
            text, parse_mode=ParseMode.HTML, link_preview_options=LinkPreviewOptions(is_disabled=True)
        )


def friendly_error(exc: Exception) -> str:
    raw = str(exc)
    low = raw.lower()
    if "login" in low or "cookies" in low or "private" in low or "rate-limit" in low:
        return (
            "That link needs a logged-in session. Add a cookies.txt via <code>COOKIES_FILE</code> "
            "and try again."
        )
    if "unsupported url" in low:
        return "yt-dlp does not support that site."
    if "not available" in low or "404" in low:
        return "That post is gone, region-locked or private."
    return f"Download failed:\n<code>{html.escape(raw[:600])}</code>"


# --------------------------------------------------------------------------- #
# Handlers
# --------------------------------------------------------------------------- #

def authorized(update: Update) -> bool:
    if not ALLOWED_USER_IDS:
        return True
    user = update.effective_user
    return bool(user and user.id in ALLOWED_USER_IDS)


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.effective_message.reply_text(
        "Send me a link and I'll send the video back in the best quality available.\n\n"
        f"Up to {MAX_PLAYLIST_ITEMS} items per link, {MAX_FILESIZE_MB} MB per file "
        "(oversized files get compressed or split)."
    )


async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    msg = update.effective_message
    if not msg or not authorized(update):
        return

    text = msg.text or msg.caption or ""
    urls = list(dict.fromkeys(URL_RE.findall(text)))
    if not urls:
        await msg.reply_text("No link found. Send a URL to a post, reel, short or story.")
        return
    if len(urls) > 5:
        await msg.reply_text("That's a lot - I'll take the first 5.")
        urls = urls[:5]

    for url in urls:
        await process_url(msg, url)


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    log.exception("unhandled error", exc_info=context.error)


async def post_init(app: Application) -> None:
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    if not shutil.which(FFMPEG):
        log.warning("ffmpeg not found - merging, compression and splitting will fail")


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN is not set")

    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .read_timeout(60)
        .write_timeout(1800)
        .media_write_timeout(1800)
        .connect_timeout(30)
        .post_init(post_init)
        .build()
    )
    app.add_handler(CommandHandler(["start", "help"], cmd_start))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))
    app.add_error_handler(on_error)
    log.info("bot up - limit %s MB, concurrency %s", MAX_FILESIZE_MB, MAX_CONCURRENT)
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()