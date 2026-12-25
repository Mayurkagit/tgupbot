import asyncio
import contextvars
import copy
import re
import gc
import json
import logging
from collections import deque
from logging.handlers import RotatingFileHandler
import math
import os
import tempfile
import time
import aiohttp
from telethon import Button, TelegramClient, events
from telethon.network import MTProtoSender
from telethon.sessions import StringSession
from telethon.tl.functions.auth import ExportAuthorizationRequest, ImportAuthorizationRequest
from telethon.tl.alltlobjects import LAYER
from telethon.tl.functions import InvokeWithLayerRequest
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import Document, DocumentAttributeVideo, InputDocumentFileLocation


def require_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        raise RuntimeError(f"Missing required environment variable / GitHub Secret: {name}")
    return val


# --- 1. LOAD SECRETS FROM ENVIRONMENT (GITHUB ACTIONS SECRETS) ---
TG_API_ID = int(require_env("TG_API_ID"))
TG_API_HASH = require_env("TG_API_HASH")
TG_BOT_TOKEN = require_env("TG_BOT_TOKEN")
TG_SESSION_STRING = require_env("TG_SESSION_STRING")

API_BASE_URL = require_env("API_BASE_URL").rstrip("/")
INGEST_API_KEY = require_env("INGEST_API_KEY")

BUNNY_STREAM_LIBRARY_ID = require_env("BUNNY_STREAM_LIBRARY_ID")
BUNNY_STREAM_API_KEY = require_env("BUNNY_STREAM_API_KEY")

ALLOWED_USER_ID = int(os.environ["ALLOWED_USER_ID"]) if os.environ.get("ALLOWED_USER_ID", "").strip() else None
DOWNLOAD_CONNECTIONS = int(os.environ.get("DOWNLOAD_CONNECTIONS") or "4")
TEMP_DIR = "/kaggle/tmp" if os.path.isdir("/kaggle/tmp") else "/tmp/tg_ingest_work"
STATE_FILE = os.path.join(TEMP_DIR, "ingest_state.json")
# ----------------------------------------------------------------

LOG_BOT_TOKEN = os.environ.get("LOG_BOT_TOKEN", "").strip()
LOG_CHAT_ID = os.environ.get("LOG_CHAT_ID", "").strip() or ALLOWED_USER_ID
LOG_FILE = os.path.join(TEMP_DIR, "bot.log")
SECRETS = [v for v in (TG_API_HASH, TG_BOT_TOKEN, TG_SESSION_STRING, INGEST_API_KEY, BUNNY_STREAM_API_KEY, LOG_BOT_TOKEN) if len(v) > 5]
log_buffer: deque = deque(maxlen=3000)


class Redact(logging.Formatter):
    def format(self, record):
        text = super().format(record)
        for secret in SECRETS:
            text = text.replace(secret, "***")
        return text


class Relay(logging.Handler):
    def emit(self, record):
        log_buffer.append(self.format(record))


os.makedirs(TEMP_DIR, exist_ok=True)
for handler in (RotatingFileHandler(LOG_FILE, maxBytes=5_000_000, backupCount=1, encoding="utf-8"), Relay()):
    handler.setFormatter(Redact("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.getLogger().addHandler(handler)
logging.getLogger().setLevel(logging.INFO)
log = logging.getLogger("ingest")


async def flush_logs():
    if not (LOG_BOT_TOKEN and LOG_CHAT_ID and log_buffer):
        return
    text = ""
    while log_buffer and len(text) + len(log_buffer[0][:3500]) < 3800:
        text += log_buffer.popleft()[:3500] + "\n"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(f"https://api.telegram.org/bot{LOG_BOT_TOKEN}/sendMessage",
                                    json={"chat_id": LOG_CHAT_ID, "text": text}, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                if resp.status != 200:
                    print(f"Log bot send failed: {resp.status}")
    except Exception as e:
        print(f"Log bot unreachable: {type(e).__name__}")


async def log_relay():
    while True:
        await asyncio.sleep(4)
        await flush_logs()


user_client = TelegramClient(
    StringSession(TG_SESSION_STRING),
    TG_API_ID,
    TG_API_HASH,
)

bot_client = TelegramClient(
    StringSession(),
    TG_API_ID,
    TG_API_HASH,
)

active_selection = {
    "course": None,
    "subject": None,
    "section": None,
    "subsection": None,
    "mode": "video",
    "_flat_subs": [],
}

pending_queue: list[dict] = []
failed_items: list[dict] = []
seen_keys: set[str] = set()
tree_cache: list[dict] = []
owner_user_id = ALLOWED_USER_ID
worker_running = False
worker_lock = asyncio.Lock()
status_chat_id: int | None = None

PARALLEL_FILES = int(os.environ.get("PARALLEL_FILES") or "2")
_current = contextvars.ContextVar("current")


class LiveStatus:
    def __setitem__(self, key, value):
        d = _current.get()
        if key == "stage" and d.get("stage") != value:
            d["since"] = time.time()
            log.info("%s: %s", d.get("name"), value)
        d[key] = value


live_status = LiveStatus()
running: dict = {}  # task -> (item, progress)
done_keys: list[str] = []
recent: list[dict] = []
held: list[dict] = []  # duplicates waiting for confirmation
results = {"ok": 0, "failed": []}
dash_msg = None
dash_lock = asyncio.Lock()
refresh_task = None
stopping = False


def is_authorized(sender_id: int) -> bool:
    return owner_user_id is not None and sender_id == owner_user_id


def node_label(node: dict | None, fallback: str = "") -> str:
    if not node:
        return fallback
    return str(node.get("title") or node.get("name") or node.get("id") or fallback)


def save_state():
    try:
        os.makedirs(TEMP_DIR, exist_ok=True)
        serializable_queue = [
            {k: v for k, v in item.items() if k != "message"}
            for item in [i for i, _ in running.values()] + pending_queue
        ]
        serializable_failed = [
            {k: v for k, v in item.items() if k != "message"}
            for item in failed_items
        ]
        payload = {
            "status_chat_id": status_chat_id,
            "mode": active_selection.get("mode", "video"),
            "course": active_selection.get("course"),
            "subject": active_selection.get("subject"),
            "section": active_selection.get("section"),
            "subsection": active_selection.get("subsection"),
            "pending_queue": serializable_queue,
            "failed_items": serializable_failed,
            "done_keys": done_keys[-2000:],
            "recent": recent,
        }
        tmp_state = STATE_FILE + ".tmp"
        with open(tmp_state, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        os.replace(tmp_state, STATE_FILE)
    except Exception:
        pass


def load_state():
    global status_chat_id, pending_queue, failed_items
    if not os.path.exists(STATE_FILE):
        return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        status_chat_id = data.get("status_chat_id", status_chat_id)
        active_selection["mode"] = data.get("mode", "video")
        if data.get("course"):
            active_selection["course"] = data["course"]
        if data.get("subject"):
            active_selection["subject"] = data["subject"]
        if data.get("section"):
            active_selection["section"] = data["section"]
        if data.get("subsection"):
            active_selection["subsection"] = data["subsection"]
        pending_queue = data.get("pending_queue") or []
        failed_items = data.get("failed_items") or []
        done_keys[:] = data.get("done_keys") or []
        recent[:] = data.get("recent") or []
    except Exception:
        pass


def format_live_box() -> str:
    lines = []
    for item, d in running.values():
        dl = d.get("ul_pct", 0) == 0
        pct = d.get("dl_pct" if dl else "ul_pct", 0)
        eta = ""
        if 1 < pct < 100:
            left = int((time.time() - d.get("since", time.time())) * (100 - pct) / pct)
            eta = f" | {left // 60}m {left % 60:02d}s left"
        bar = "█" * int(pct // 10) + "░" * (10 - int(pct // 10))
        lines.append(f"`{item['filename'][:40]}`\n{d.get('stage', 'Waiting')}\n{bar} {pct:.0f}% | {d.get('speed_mb', 0):.1f} MB/s{eta}")
    return "\n\n".join(lines) or "Idle"


def friendly(err) -> str:
    t = str(err)
    for key, text in (("401", "Key rejected. Check your API keys."), ("403", "Access denied. Check your API keys."),
                      ("Bunny", "Bunny upload failed."), ("API registration", "Your website API refused it."),
                      ("Download", "Telegram download failed.")):
        if key in t:
            return f"{text} ({t[:400]})"
    return t[:120]


def format_path(st: dict) -> str:
    parts = []
    if st.get("course"):
        parts.append(f"Course: {node_label(st['course'])}")
    if st.get("subject"):
        parts.append(f"Subject: {node_label(st['subject'])}")
    if st.get("section"):
        parts.append(f"Section: {node_label(st['section'])}")
    if st.get("subsection"):
        parts.append(f"Sub-section: {node_label(st['subsection'])}")
    mode_label = "Videos" if st.get("mode") == "video" else "Notes / PDFs"
    path_str = " -> ".join(parts) if parts else "Not selected yet"
    state_label = "Uploading..." if worker_running else "Collecting"
    return (
        f"**Active Target:** {path_str}\n"
        f"**Mode:** {mode_label}\n"
        f"**Queued:** `{len(pending_queue)}` | **Failed:** `{len(failed_items)}` | **Worker:** `{state_label}`"
    )


INGEST_CHATS: set[int] = set()


async def read_json(resp):
    text = await resp.text()
    try:
        return json.loads(text)
    except ValueError:
        if resp.status < 400:
            raise RuntimeError(f"Expected JSON, got: {text[:200]}")
        return text[:200]


async def with_retries(label, fn, attempts=4):
    n = waits = 0
    while True:
        try:
            return await fn()
        except Exception as e:
            wait = getattr(e, "seconds", None)
            if wait is not None and waits < 100:
                waits += 1
                log.warning("%s: Telegram asked to wait %ss", label, wait)
                await asyncio.sleep(wait + 1)
                continue
            n += 1
            log.warning("%s: attempt %s/%s failed", label, n, attempts, exc_info=True)
            if n >= attempts:
                raise RuntimeError(f"{label}: {e!r}") from e
            await asyncio.sleep(2 ** n)


async def check_bunny() -> str:
    url = f"https://video.bunnycdn.com/library/{BUNNY_STREAM_LIBRARY_ID}/videos?itemsPerPage=1"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers={"AccessKey": BUNNY_STREAM_API_KEY}, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                if resp.status == 200:
                    return "Bunny: connected"
                return f"Bunny: FAILED ({resp.status}). Check the Stream library ID and API key secrets."
    except Exception as e:
        return f"Bunny: unreachable ({e!r})"


def api_headers() -> dict:
    return {
        "x-ingest-key": INGEST_API_KEY,
        "Authorization": f"Bearer {INGEST_API_KEY}",
    }


async def fetch_curriculum_tree() -> list[dict]:
    global tree_cache
    url = f"{API_BASE_URL}/api/ingest/curriculum"
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=api_headers(), timeout=aiohttp.ClientTimeout(total=30)) as resp:
            data = await read_json(resp)
            if resp.status >= 400:
                raise RuntimeError(f"Curriculum fetch failed ({resp.status}): {data}")
            if isinstance(data, list):
                tree_cache = data
            elif isinstance(data, dict):
                tree_cache = data.get("courses") or data.get("data") or data.get("tree") or []
            else:
                tree_cache = []
            return tree_cache


def get_subjects(course: dict) -> list[dict]:
    return course.get("subjects") or course.get("children") or []


def get_sections(subject: dict) -> list[dict]:
    return subject.get("sections") or subject.get("children") or []


def flatten_subsections(node: dict, depth: int = 0) -> list[dict]:
    out = []
    subs = node.get("subsections") or node.get("sub_sections") or node.get("children") or []
    for s in subs:
        label = node_label(s, f"Item {s.get('id')}")
        prefix = ("— " * depth) if depth > 0 else ""
        out.append({"node": s, "display": f"{prefix}{label}"})
        out.extend(flatten_subsections(s, depth + 1))
    return out


def extract_media_filename_and_title(message) -> tuple[str, str]:
    if message.file and message.file.name:
        exact_name = message.file.name
        return exact_name, exact_name

    if message.raw_text and message.raw_text.strip():
        exact_caption = message.raw_text.strip().splitlines()[0]
        return exact_caption, exact_caption

    fallback = f"telegram_upload_{message.id}"
    return fallback, fallback


def extract_video_duration_seconds(message) -> int | None:
    file_duration = getattr(getattr(message, "file", None), "duration", None)
    if file_duration is not None:
        try:
            duration = int(round(float(file_duration)))
            if duration > 0:
                return duration
        except (TypeError, ValueError):
            pass

    doc = getattr(message.media, "document", None)
    if isinstance(doc, Document):
        for attr in getattr(doc, "attributes", []) or []:
            if isinstance(attr, DocumentAttributeVideo):
                raw_duration = getattr(attr, "duration", None)
                if raw_duration is not None:
                    try:
                        duration = int(round(float(raw_duration)))
                        if duration > 0:
                            return duration
                    except (TypeError, ValueError):
                        pass
    return None


def format_duration_tag(seconds: int | None) -> str:
    if seconds is None or seconds <= 0:
        return ""
    total_sec = int(seconds)
    hours = total_sec // 3600
    minutes = (total_sec % 3600) // 60
    secs = total_sec % 60
    if hours:
        return f"[{hours}:{minutes:02d}:{secs:02d}]"
    return f"[{minutes:02d}:{secs:02d}]"


def apply_duration_to_title(title: str, duration_sec: int | None, is_note: bool) -> str:
    if is_note or not duration_sec:
        return title

    tag = format_duration_tag(duration_sec)
    if not tag or tag in title:
        return title

    # Avoid adding a second duration tag if one is already present.
    import re
    if re.search(r"\[\d{1,2}:\d{2}(?::\d{2})?\]", title):
        return title

    base, ext = os.path.splitext(title)
    if ext:
        return f"{base} {tag}{ext}"
    return f"{title} {tag}"


async def resolve_telegram_message(item: dict):
    msg = item.get("message")
    if msg is not None:
        return msg
    chat_id = item.get("source_chat_id")
    msg_id = item.get("source_message_id")
    if chat_id is not None and msg_id is not None:
        fetched = await user_client.get_messages(chat_id, ids=msg_id)
        if fetched:
            item["message"] = fetched
            return fetched
    raise RuntimeError(f"Could not locate Telegram message ({chat_id}/{msg_id}) after restart.")


async def _create_dc_sender(client: TelegramClient, dc_id: int) -> MTProtoSender:
    dc = await client._get_dc(dc_id)
    if dc_id != client.session.dc_id:
        exported = await client(ExportAuthorizationRequest(dc_id))
        sender = MTProtoSender(None, loggers=client._log)
        await sender.connect(client._connection(dc.ip_address, dc.port, dc.id, loggers=client._log, proxy=client._proxy))
        init = copy.copy(client._init_request)
        init.query = ImportAuthorizationRequest(id=exported.id, bytes=exported.bytes)
        await sender.send(InvokeWithLayerRequest(LAYER, init))
    else:
        sender = MTProtoSender(client.session.auth_key, loggers=client._log)
        await sender.connect(client._connection(dc.ip_address, dc.port, dc.id, loggers=client._log, proxy=client._proxy))
    return sender


async def fast_download_media(client: TelegramClient, message, dest_path: str, status_cb=None, label: str = ""):
    doc = getattr(message.media, "document", None)
    if not isinstance(doc, Document) or not doc.size:
        live_status["stage"] = "Downloading media"
        await client.download_media(message, file=dest_path)
        live_status["dl_pct"] = 100.0
        return

    file_size = doc.size
    part_size = 512 * 1024
    part_count = math.ceil(file_size / part_size)
    dc_id = doc.dc_id
    location = InputDocumentFileLocation(
        id=doc.id,
        access_hash=doc.access_hash,
        file_reference=doc.file_reference,
        thumb_size="",
    )

    with open(dest_path, "wb") as f:
        f.truncate(file_size)

    conn_count = min(max(1, DOWNLOAD_CONNECTIONS), max(1, part_count))
    senders = []
    try:
        for _ in range(conn_count):
            senders.append(await _create_dc_sender(client, dc_id))
    except Exception as e:
        log.warning(f"Fast download unavailable, using single stream: {e!r}")
        for s in senders:
            try:
                await s.disconnect()
            except Exception:
                pass
        live_status["stage"] = "Downloading (fallback stream)"
        await client.download_media(message, file=dest_path)
        live_status["dl_pct"] = 100.0
        return

    queue = asyncio.Queue()
    for part_idx in range(part_count):
        queue.put_nowait(part_idx)

    downloaded_bytes = 0
    start_t = time.time()
    last_edit = 0.0
    write_lock = asyncio.Lock()
    live_status["stage"] = f"Downloading ({conn_count} streams)"
    live_status["dl_pct"] = 0.0

    async def worker(sender: MTProtoSender):
        nonlocal downloaded_bytes, last_edit
        while not queue.empty():
            try:
                part_idx = queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            offset = part_idx * part_size
            async def get_part():
                return await asyncio.wait_for(sender.send(GetFileRequest(location=location, offset=offset, limit=part_size)), 60)

            res = await with_retries(f"part {part_idx}", get_part, attempts=3)
            chunk = res.bytes
            async with write_lock:
                with open(dest_path, "r+b") as f:
                    f.seek(offset)
                    f.write(chunk)
                downloaded_bytes += len(chunk)
                now = time.time()
                pct = min(100.0, (downloaded_bytes / file_size) * 100)
                speed_mb = (downloaded_bytes / (1024 * 1024)) / max(0.1, now - start_t)
                live_status["dl_pct"] = pct
                live_status["speed_mb"] = speed_mb
                if status_cb and (now - last_edit >= 3.0 or downloaded_bytes >= file_size):
                    last_edit = now
                    await status_cb(
                        f"**Downloading** `{label}`\n"
                        f"DL: `{pct:.1f}%` ({downloaded_bytes / (1024*1024):.1f} / {file_size / (1024*1024):.1f} MB) • `{speed_mb:.2f} MB/s`"
                    )
            queue.task_done()

    tasks = [asyncio.create_task(worker(s)) for s in senders]
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for s in senders:
            try:
                await s.disconnect()
            except Exception:
                pass


async def upload_video_to_bunny(file_path: str, title: str, status_cb=None) -> str:
    live_status["stage"] = "Creating Bunny Stream entry"
    live_status["ul_pct"] = 0.0
    create_url = f"https://video.bunnycdn.com/library/{BUNNY_STREAM_LIBRARY_ID}/videos"
    headers = {
        "AccessKey": BUNNY_STREAM_API_KEY,
        "Content-Type": "application/json",
    }
    connector = aiohttp.TCPConnector(limit=16, force_close=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        async with session.post(create_url, headers=headers, json={"title": title}, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            body = await read_json(resp)
            log.info("Bunny create -> %s %s", resp.status, body)
            if resp.status >= 400:
                raise RuntimeError(f"Bunny create video failed ({resp.status}): {body}")
            video_id = body.get("guid") or body.get("videoId") or body.get("id")
            if not video_id:
                raise RuntimeError(f"Bunny did not return video ID: {body}")

        upload_url = f"https://video.bunnycdn.com/library/{BUNNY_STREAM_LIBRARY_ID}/videos/{video_id}"
        file_size = os.path.getsize(file_path)
        live_status["stage"] = "Uploading to Bunny Stream"

        async def file_sender():
            sent = 0
            start_t = time.time()
            last_edit = 0.0
            with open(file_path, "rb") as f:
                while True:
                    chunk = f.read(1024 * 1024 * 16)
                    if not chunk:
                        break
                    sent += len(chunk)
                    now = time.time()
                    pct = min(100.0, (sent / max(1, file_size)) * 100)
                    speed_mb = (sent / (1024 * 1024)) / max(0.1, now - start_t)
                    live_status["ul_pct"] = pct
                    live_status["speed_mb"] = speed_mb
                    if status_cb and (now - last_edit >= 3.0 or sent >= file_size):
                        last_edit = now
                        await status_cb(
                            f"**Uploading to Bunny** `{title}`\n"
                            f"DL: `100.0%` | UL: `{pct:.1f}%` ({sent / (1024*1024):.1f} / {file_size / (1024*1024):.1f} MB) • `{speed_mb:.2f} MB/s`"
                        )
                    yield chunk

        put_headers = {
            "AccessKey": BUNNY_STREAM_API_KEY,
            "Content-Length": str(file_size),
            "Content-Type": "application/octet-stream",
        }
        try:
            async with session.put(upload_url, headers=put_headers, data=file_sender(), timeout=aiohttp.ClientTimeout(total=None, sock_read=600)) as put_resp:
                if put_resp.status >= 400:
                    raise RuntimeError(f"Bunny binary upload failed ({put_resp.status}): {await put_resp.text()}")
        except BaseException:
            try:
                async with session.delete(upload_url, headers=headers):
                    pass
            except Exception:
                pass
            raise

    live_status["ul_pct"] = 100.0
    return str(video_id)


async def register_video_in_api(item: dict, bunny_video_id: str, final_title: str | None = None) -> dict:
    live_status["stage"] = "Registering video in API"
    payload = {
        "title": final_title if final_title is not None else item["title"],
        "filename": final_title or item["filename"],
        "bunnyVideoId": bunny_video_id,
        "bunny_video_id": bunny_video_id,
        "libraryId": BUNNY_STREAM_LIBRARY_ID,
        "bunny_library_id": BUNNY_STREAM_LIBRARY_ID,
        "courseId": item["course_id"],
        "subjectId": item["subject_id"],
        "sectionId": item["section_id"],
        "subsectionId": item["subsection_id"],
        "course_id": item["course_id"],
        "subject_id": item["subject_id"],
        "section_id": item["section_id"],
        "subsection_id": item["subsection_id"],
    }
    payload = {k: v for k, v in payload.items() if v is not None}
    url = f"{API_BASE_URL}/api/ingest/videos"
    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers={**api_headers(), "Content-Type": "application/json"}, json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            data = await read_json(resp)
            log.info("POST %s sent=%s -> %s %s", url, payload, resp.status, data)
            if resp.status >= 400:
                raise RuntimeError(f"API /api/ingest/videos failed ({resp.status}): {data}")
            return data


async def register_note_in_api(item: dict, file_path: str) -> dict:
    live_status["stage"] = "Uploading note to API"
    live_status["ul_pct"] = 0.0
    url = f"{API_BASE_URL}/api/ingest/notes"
    form = aiohttp.FormData()
    form.add_field("title", item["title"])
    form.add_field("filename", item["filename"])
    if item.get("course_id") is not None:
        form.add_field("courseId", str(item["course_id"]))
        form.add_field("course_id", str(item["course_id"]))
    if item.get("subject_id") is not None:
        form.add_field("subjectId", str(item["subject_id"]))
        form.add_field("subject_id", str(item["subject_id"]))
    if item.get("section_id") is not None:
        form.add_field("sectionId", str(item["section_id"]))
        form.add_field("section_id", str(item["section_id"]))
    if item.get("subsection_id") is not None:
        form.add_field("subsectionId", str(item["subsection_id"]))
        form.add_field("subsection_id", str(item["subsection_id"]))

    with open(file_path, "rb") as fh:
        form.add_field("file", fh, filename=item["filename"], content_type="application/octet-stream")
        async with aiohttp.ClientSession() as session:
            async with session.post(url, headers=api_headers(), data=form, timeout=aiohttp.ClientTimeout(total=900)) as resp:
                data = await read_json(resp)
                log.info("POST %s sent=%s -> %s %s", url, item["filename"], resp.status, data)
                if resp.status >= 400:
                    raise RuntimeError(f"API /api/ingest/notes failed ({resp.status}): {data}")
                live_status["ul_pct"] = 100.0
                return data


def cleanup_temp_file(temp_path: str | None):
    live_status["stage"] = "Cleaning temp file & RAM"
    if temp_path and os.path.exists(temp_path):
        try:
            os.remove(temp_path)
        except OSError:
            pass
    gc.collect()


def build_queue_text() -> str:
    lines = []
    if pending_queue:
        lines.append("**Pending Queue:**")
        for i, it in enumerate(pending_queue, start=1):
            mode_tag = "NOTE" if it.get("mode") == "note" else "VID"
            lines.append(f"`{i}.` [{mode_tag}] `{it['filename']}` -> `{it['path_label']}`")
    else:
        lines.append("**Pending Queue:** Empty")

    if failed_items:
        lines.append("\n**Failed Items (tap Retry Failed):**")
        for i, it in enumerate(failed_items, start=1):
            err_short = str(it.get("last_error", "Error"))[:90]
            lines.append(f"`F{i}.` `{it['filename']}` — `{err_short}`")

    return "\n".join(lines)


async def send_bot_menu(event, prefix_text: str = "", edit: bool = False):
    if not tree_cache:
        await fetch_curriculum_tree()
    buttons = [
        [Button.inline("1. Pick Course", b"pick_course"), Button.inline("2. Pick Subject", b"pick_subject")],
        [Button.inline("3. Pick Section", b"pick_section"), Button.inline("4. Pick Sub-section", b"pick_subsection")],
        [
            Button.inline("Mode: Videos" if active_selection.get("mode") != "video" else "Mode: Videos (Active)", b"mode_video"),
            Button.inline("Mode: Notes/PDF" if active_selection.get("mode") != "note" else "Mode: Notes/PDF (Active)", b"mode_note"),
        ],
        [Button.inline("Recent targets", b"recent"), Button.inline("Sort queue by name", b"sort")],
        [Button.inline("Stop upload", b"stop"), Button.inline("Add held duplicates", b"add_dupes")],
        [
            Button.inline("Next Section (Same Course)", b"next_section"),
            Button.inline("Pick Another Course", b"pick_course"),
        ],
        [
            Button.inline(f"Start Queue ({len(pending_queue)})", b"start_queue"),
            Button.inline("View / Remove Queue", b"view_queue"),
        ],
        [
            Button.inline(f"Retry Failed ({len(failed_items)})", b"retry_failed"),
            Button.inline("Live Progress", b"live_progress"),
        ],
        [Button.inline("Clear Queue", b"clear_queue"), Button.inline("Refresh Tree", b"refresh_tree")],
    ]
    body = (
        f"{prefix_text}\n\n{format_path(active_selection)}\n\n{format_live_box()}\n\n"
        "Forward files to queue them, switch sections anytime, then tap **Start Queue**."
    ).strip()
    if edit:
        await event.edit(body, buttons=buttons)
    else:
        await event.respond(body, buttons=buttons)


async def post_status(text: str, buttons=None):
    if status_chat_id is not None:
        try:
            await bot_client.send_message(status_chat_id, text, buttons=buttons)
        except Exception:
            pass


async def refresh_dashboard():
    global dash_msg
    if status_chat_id is None:
        return
    async with dash_lock:
        text = (f"**Dashboard**\n{format_path(active_selection)}\n\n{format_live_box()}\n\n"
                f"Done: {results['ok']} | Failed: {len(results['failed'])} | Waiting: {len(pending_queue)}")
        buttons = [[Button.inline("Stop", b"stop") if worker_running else Button.inline("Start", b"start_queue"),
                    Button.inline("Menu", b"back_menu")]]
        try:
            if dash_msg is None:
                dash_msg = await bot_client.send_message(status_chat_id, text, buttons=buttons)
            else:
                await dash_msg.edit(text, buttons=buttons)
        except Exception as e:
            if "not modified" not in str(e).lower():
                dash_msg = None


def schedule_refresh():
    global refresh_task
    async def later():
        await asyncio.sleep(1.5)
        await refresh_dashboard()
    if refresh_task is None or refresh_task.done():
        refresh_task = asyncio.create_task(later())


def dup_key(item):
    return "|".join(str(item.get(k)) for k in ("mode", "subject_id", "section_id", "subsection_id", "filename", "size"))


async def find_duration(path, bunny_id):
    try:
        if path and os.path.getsize(path):
            p = await asyncio.create_subprocess_exec(
                "ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", path,
                stdout=asyncio.subprocess.PIPE)
            out, _ = await p.communicate()
            return round(float(out)) or None
        url = f"https://video.bunnycdn.com/library/{BUNNY_STREAM_LIBRARY_ID}/videos/{bunny_id}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers={"AccessKey": BUNNY_STREAM_API_KEY}, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                return (await resp.json()).get("length") or None
    except Exception as e:
        log.warning(f"Could not read duration: {e!r}")
        return None


async def process_single_item(item: dict, progress: dict, previous, finished):
    _current.set(progress)
    temp_path = None
    try:
        os.makedirs(TEMP_DIR, exist_ok=True)
        ext = os.path.splitext(item["filename"])[1] or ".bin"
        with tempfile.NamedTemporaryFile(dir=TEMP_DIR, delete=False, suffix=ext) as tf:
            temp_path = tf.name

        async def download():
            msg_obj = await resolve_telegram_message(item)
            try:
                await fast_download_media(user_client, msg_obj, temp_path)
                expected = getattr(msg_obj.document, "size", None)
                if expected and os.path.getsize(temp_path) != expected:
                    raise RuntimeError("Downloaded size does not match")
            except Exception:
                item.pop("message", None)
                raise

        is_note = item["mode"] == "note" or (
            not item["is_video"]
            and item["filename"].lower().endswith((".pdf", ".doc", ".docx", ".ppt", ".pptx", ".txt", ".zip")))
        if not item.get("bunny_id"):
            await with_retries("Download", download)
        if not is_note and not item.get("duration_sec"):
            item["duration_sec"] = await find_duration(None if item.get("bunny_id") else temp_path, item.get("bunny_id"))
        title = apply_duration_to_title(item["title"], item.get("duration_sec"), is_note)
        if not is_note and not item.get("bunny_id"):
            item["bunny_id"] = await with_retries("Bunny upload", lambda: upload_video_to_bunny(temp_path, title))
        live_status["stage"] = "Waiting for earlier file"
        if previous:
            await previous.wait()  # register in queue order
        if is_note:
            await with_retries("Note upload", lambda: register_note_in_api(item, temp_path))
        else:
            await with_retries("API registration", lambda: register_video_in_api(item, item["bunny_id"], final_title=title))
        log.info("Uploaded: %s", item["filename"])
        results["ok"] += 1
        done_keys.append(dup_key(item))
    except Exception as e:
        log.exception("Failed: %s", item["filename"])
        item["last_error"] = str(e)
        failed_items.append({k: v for k, v in item.items() if k != "message"})
        results["failed"].append(f"`{item['filename']}`: {friendly(e)}")
    finally:
        finished.set()
        cleanup_temp_file(temp_path)


async def run_queue_worker():
    global worker_running, stopping, dash_msg
    if worker_running:
        return
    worker_running, stopping, dash_msg = True, False, None
    results.update(ok=0, failed=[])
    previous = None
    try:
        while running or (pending_queue and not stopping):
            while pending_queue and len(running) < PARALLEL_FILES and not stopping:
                item, progress, finished = pending_queue.pop(0), {}, asyncio.Event()
                progress["name"] = item["filename"]
                log.info("Starting %s", {k: v for k, v in item.items() if k != "message"})
                task = asyncio.create_task(process_single_item(item, progress, previous, finished))
                running[task], previous = (item, progress), finished
            save_state()
            await refresh_dashboard()
            done, _ = await asyncio.wait(list(running), timeout=4, return_when=asyncio.FIRST_COMPLETED)
            cancelled = [running[t][0] for t in running if t in done and t.cancelled()]
            pending_queue[:0] = cancelled
            for t in done:
                running.pop(t)
    finally:
        worker_running = False
        save_state()
        await refresh_dashboard()
        bad = "\n".join(results["failed"][:15])
        await post_status(f"**{'Stopped' if stopping else 'Finished'}**\nUploaded: {results['ok']} | Failed: {len(results['failed'])} | Waiting: {len(pending_queue)}\n{bad}",
                          buttons=[[Button.inline("Retry Failed", b"retry_failed")]] if bad else None)


@bot_client.on(events.NewMessage(pattern=r"^/start$"))
async def on_bot_start(event):
    global status_chat_id
    if not is_authorized(event.sender_id):
        return
    status_chat_id = event.chat_id
    save_state()
    try:
        await send_bot_menu(event, await check_bunny())
    except Exception as e:
        await event.respond(f"Failed to load curriculum: {e}")


@bot_client.on(events.NewMessage(pattern=r"^/upload$"))
async def on_bot_upload_cmd(event):
    global status_chat_id
    if not is_authorized(event.sender_id):
        return
    status_chat_id = event.chat_id
    if not pending_queue:
        await event.respond("Queue is empty.")
        return
    await event.respond(f"Starting sequential upload for `{len(pending_queue)}` item(s)...")
    asyncio.create_task(run_queue_worker())


@bot_client.on(events.NewMessage(pattern=r"^/logs$"))
async def on_logs(event):
    if is_authorized(event.sender_id):
        await event.respond("Full log", file=LOG_FILE)


@bot_client.on(events.NewMessage(pattern=r"^/clear$"))
async def on_bot_clear_cmd(event):
    if not is_authorized(event.sender_id):
        return
    count = len(pending_queue)
    pending_queue.clear()
    seen_keys.clear()
    save_state()
    gc.collect()
    await event.respond(f"Cleared `{count}` queued item(s).")


async def show_next(event, step):
    if step == "pick_subject":
        nodes, prefix, extra = get_subjects(active_selection["course"]), "set_subject", []
    elif step == "pick_section":
        nodes, prefix = get_sections(active_selection["subject"]), "set_section"
        extra = [[Button.inline("Upload here (Subject)", b"clear_section")]]
    else:
        active_selection["_flat_subs"] = flatten_subsections(active_selection["section"])
        nodes, prefix = [x["node"] for x in active_selection["_flat_subs"]], "set_subsection"
        extra = [[Button.inline("Upload here (Section)", b"clear_subsection")]]
    buttons = extra + [[Button.inline(node_label(n, str(i + 1)), f"{prefix}:{i}".encode())] for i, n in enumerate(nodes)]
    await event.edit("Choose:", buttons=buttons + [[Button.inline("Menu", b"back_menu")]])


@bot_client.on(events.CallbackQuery)
async def on_bot_callback(event):
    global status_chat_id
    if not is_authorized(event.sender_id):
        await event.answer("Not authorized", alert=True)
        return
    status_chat_id = event.chat_id

    data = event.data.decode("utf-8", errors="ignore")
    log.info("Button: %s", data)
    try:
        global stopping
        if data == "stop":
            stopping = bool(running)
            for t in list(running):
                t.cancel()
            await event.answer("Stopping..." if stopping else "Nothing is uploading")

        elif data == "sort":
            pending_queue.sort(key=lambda i: [int(x) if x.isdigit() else x.lower() for x in re.split(r"(\d+)", i["filename"])])
            save_state()
            await event.answer("Queue sorted")

        elif data == "add_dupes":
            await event.answer(f"Added {len(held)} duplicate(s)")
            pending_queue.extend(held)
            held.clear()
            save_state()
            schedule_refresh()

        elif data == "recent":
            buttons = [[Button.inline(r["label"][-60:], f"use:{i}".encode())] for i, r in enumerate(recent)]
            await event.edit("Recent targets:", buttons=buttons + [[Button.inline("Menu", b"back_menu")]])

        elif data.startswith("use:"):
            active_selection.update(recent[int(data[4:])]["nodes"])
            save_state()
            await send_bot_menu(event, edit=True)

        elif data == "back_menu":
            await send_bot_menu(event, edit=True)

        elif data == "live_progress":
            await event.answer("Refreshed live status")
            await event.edit(format_live_box(), buttons=[[Button.inline("Refresh", b"live_progress"), Button.inline("Back to Menu", b"back_menu")]])

        elif data == "view_queue":
            btns = []
            for idx, it in enumerate(pending_queue[:15]):
                btns.append([Button.inline(f"Remove #{idx + 1}: {it['filename'][:28]}", f"rm_q:{idx}".encode())])
            btns.append([Button.inline("Back to Menu", b"back_menu")])
            await event.edit(build_queue_text(), buttons=btns)

        elif data.startswith("rm_q:"):
            idx = int(data.split(":", 1)[1])
            if 0 <= idx < len(pending_queue):
                removed = pending_queue.pop(idx)
                save_state()
                await event.answer(f"Removed {removed['filename']}")
            else:
                await event.answer("Item already removed", alert=True)
            btns = []
            for i, it in enumerate(pending_queue[:15]):
                btns.append([Button.inline(f"Remove #{i + 1}: {it['filename'][:28]}", f"rm_q:{i}".encode())])
            btns.append([Button.inline("Back to Menu", b"back_menu")])
            await event.edit(build_queue_text(), buttons=btns)

        elif data == "retry_failed":
            if not failed_items:
                await event.answer("No failed items to retry", alert=True)
                return
            count = len(failed_items)
            while failed_items:
                item = failed_items.pop(0)
                item.pop("last_error", None)
                pending_queue.append(item)
            save_state()
            await event.answer(f"Re-queued {count} failed item(s)")
            if not worker_running:
                asyncio.create_task(run_queue_worker())
            await send_bot_menu(event, f"Re-queued `{count}` failed item(s) and started upload.", edit=True)

        elif data == "refresh_tree":
            await fetch_curriculum_tree()
            await event.answer("Curriculum refreshed")
            await send_bot_menu(event, edit=True)

        elif data == "mode_video":
            active_selection["mode"] = "video"
            save_state()
            await event.answer("Mode set to Videos")
            await send_bot_menu(event, edit=True)

        elif data == "mode_note":
            active_selection["mode"] = "note"
            save_state()
            await event.answer("Mode set to Notes / PDFs")
            await send_bot_menu(event, edit=True)

        elif data == "next_section":
            if not active_selection.get("course") or not active_selection.get("subject"):
                await event.answer("Pick a Course and Subject first", alert=True)
                return
            active_selection["section"] = None
            active_selection["subsection"] = None
            sections = get_sections(active_selection["subject"])
            if not sections:
                await event.answer("No sections under this subject", alert=True)
                return
            btns = [
                [Button.inline(node_label(sec, f"Section {i}"), f"set_section:{i}".encode())]
                for i, sec in enumerate(sections)
            ]
            await event.edit(
                f"Same Course (**{node_label(active_selection['course'])}**) & Subject (**{node_label(active_selection['subject'])}**).\nSelect the next **Section**:",
                buttons=btns,
            )

        elif data == "pick_course":
            courses = tree_cache or await fetch_curriculum_tree()
            if not courses:
                await event.answer("No courses found in API", alert=True)
                return
            btns = [
                [Button.inline(node_label(c, f"Course {i}"), f"set_course:{i}".encode())]
                for i, c in enumerate(courses)
            ]
            await event.edit("Select a **Course**:", buttons=btns)

        elif data.startswith("set_course:"):
            idx = int(data.split(":", 1)[1])
            active_selection["course"] = tree_cache[idx]
            active_selection["subject"] = None
            active_selection["section"] = None
            active_selection["subsection"] = None
            save_state()
            await event.answer("Course selected")
            if get_subjects(active_selection["course"]):
                data = "pick_subject"
                await show_next(event, data)
            else:
                await send_bot_menu(event, edit=True)

        elif data == "pick_subject":
            if not active_selection.get("course"):
                await event.answer("Pick a Course first", alert=True)
                return
            subjects = get_subjects(active_selection["course"])
            if not subjects:
                await event.answer("No subjects under this course", alert=True)
                return
            btns = [
                [Button.inline(node_label(s, f"Subject {i}"), f"set_subject:{i}".encode())]
                for i, s in enumerate(subjects)
            ]
            await event.edit("Select a **Subject**:", buttons=btns)

        elif data.startswith("set_subject:"):
            idx = int(data.split(":", 1)[1])
            active_selection["subject"] = get_subjects(active_selection["course"])[idx]
            active_selection["section"] = None
            active_selection["subsection"] = None
            save_state()
            await event.answer("Subject selected")
            if get_sections(active_selection["subject"]):
                data = "pick_section"
                await show_next(event, data)
            else:
                await send_bot_menu(event, edit=True)

        elif data == "pick_section":
            if not active_selection.get("subject"):
                await event.answer("Pick a Subject first", alert=True)
                return
            sections = get_sections(active_selection["subject"])
            if not sections:
                await event.answer("No sections under this subject", alert=True)
                return
            btns = [
                [Button.inline(node_label(sec, f"Section {i}"), f"set_section:{i}".encode())]
                for i, sec in enumerate(sections)
            ]
            btns.insert(0, [Button.inline("Upload directly to Subject", b"clear_section")])
            await event.edit("Select a **Section**:", buttons=btns)

        elif data.startswith("set_section:"):
            idx = int(data.split(":", 1)[1])
            active_selection["section"] = get_sections(active_selection["subject"])[idx]
            active_selection["subsection"] = None
            save_state()
            await event.answer("Section selected")
            if flatten_subsections(active_selection["section"]):
                data = "pick_subsection"
                await show_next(event, data)
            else:
                await send_bot_menu(event, edit=True)

        elif data == "pick_subsection":
            if not active_selection.get("section"):
                await event.answer("Pick a Section first", alert=True)
                return
            flat_subs = flatten_subsections(active_selection["section"])
            btns = [[Button.inline("Use Section Directly (No Sub-section)", b"clear_subsection")]]
            for i, item in enumerate(flat_subs):
                btns.append([Button.inline(item["display"], f"set_subsection:{i}".encode())])
            active_selection["_flat_subs"] = flat_subs
            await event.edit("Select a **Sub-section** (or use the Section directly):", buttons=btns)

        elif data == "clear_section":
            active_selection["section"] = active_selection["subsection"] = None
            save_state()
            await event.answer("Uploading directly to Subject")
            await send_bot_menu(event, edit=True)

        elif data == "clear_subsection":
            active_selection["subsection"] = None
            save_state()
            await event.answer("Using Section directly")
            await send_bot_menu(event, edit=True)

        elif data.startswith("set_subsection:"):
            idx = int(data.split(":", 1)[1])
            active_selection["subsection"] = active_selection.get("_flat_subs", [])[idx]["node"]
            save_state()
            await event.answer("Sub-section selected")
            await send_bot_menu(event, edit=True)

        elif data == "clear_queue":
            removed = len(pending_queue)
            pending_queue.clear()
            seen_keys.clear()
            save_state()
            gc.collect()
            await event.answer(f"Cleared {removed} item(s)")
            await send_bot_menu(event, f"Cleared `{removed}` item(s) from queue.", edit=True)

        elif data == "start_queue":
            if not pending_queue:
                await event.answer("Queue is empty", alert=True)
                return
            if worker_running:
                await event.answer("Upload worker is already running", alert=True)
                return
            await event.answer("Starting sequential queue upload")
            asyncio.create_task(run_queue_worker())

    except Exception as e:
        log.warning("Button %s", data, exc_info=True)
        if "not modified" not in str(e).lower():
            await event.respond(f"Selection error: {e}")


@user_client.on(events.NewMessage)
async def on_userbot_media(event):
    if not event.media:
        return
    if event.chat_id not in INGEST_CHATS or not is_authorized(event.sender_id):
        return

    if not active_selection.get("course") or not active_selection.get("subject"):
        await post_status("Not queued. Pick a **Course** and **Subject** first, then send the file again.")
        return

    dedup_key = f"{event.chat_id}:{event.id}"
    if dedup_key in seen_keys:
        return
    seen_keys.add(dedup_key)

    exact_name, exact_title = extract_media_filename_and_title(event.message)
    path_parts = [
        node_label(active_selection["course"]),
        node_label(active_selection["subject"]),
    ]
    if active_selection.get("section"):
        path_parts.append(node_label(active_selection["section"]))
    if active_selection.get("subsection"):
        path_parts.append(node_label(active_selection["subsection"]))

    duration_sec = extract_video_duration_seconds(event.message)
    # Telethon may expose a video as a document; duration metadata is a reliable fallback.
    is_video = bool(event.video) or duration_sec is not None
    queued_entry = {
        "message": event.message,
        "source_chat_id": event.chat_id,
        "source_message_id": event.id,
        "filename": exact_name,
        "title": exact_title,
        "is_video": is_video,
        "duration_sec": duration_sec,
        "mode": active_selection.get("mode", "video"),
        "course_id": active_selection["course"].get("id"),
        "subject_id": active_selection["subject"].get("id"),
        "section_id": (active_selection.get("section") or {}).get("id"),
        "subsection_id": active_selection["subsection"].get("id") if active_selection.get("subsection") else None,
        "path_label": " -> ".join(path_parts),
    }
    queued_entry["size"] = getattr(event.message.file, "size", None)
    nodes = {k: active_selection.get(k) for k in ("course", "subject", "section", "subsection")}
    label = queued_entry["path_label"]
    recent[:] = ([{"label": label, "nodes": nodes}] + [r for r in recent if r["label"] != label])[:5]
    key = dup_key(queued_entry)
    if key in done_keys or any(dup_key(i) == key for i in pending_queue + [i for i, _ in running.values()]):
        held.append(queued_entry)
        await post_status(f"Duplicate, not queued: `{exact_name}`", buttons=[[Button.inline("Add held duplicates", b"add_dupes")]])
        return
    log.info("Queued %s -> %s (duration=%s size=%s)", exact_name, label, duration_sec, queued_entry["size"])
    pending_queue.append(queued_entry)
    save_state()
    schedule_refresh()


async def main():
    global owner_user_id, LOG_CHAT_ID
    load_state()
    await user_client.start(bot_token=None)
    me = await user_client.get_me()
    if owner_user_id is None:
        owner_user_id = me.id
    LOG_CHAT_ID = LOG_CHAT_ID or me.id
    relay = asyncio.create_task(log_relay())
    log.info("Bot starting")
    await bot_client.start(bot_token=TG_BOT_TOKEN)
    bot_me = await bot_client.get_me()

    INGEST_CHATS.update({me.id, bot_me.id})
    print(await check_bunny())
    print(f"Userbot logged in as {me.first_name} ({me.id})")
    print(f"Button bot logged in as @{bot_me.username}")
    print(f"Temp directory: {TEMP_DIR} | Download connections: {DOWNLOAD_CONNECTIONS}")
    if pending_queue:
        print(f"Restored {len(pending_queue)} queued item(s) from {STATE_FILE}")
    print(f"Open @{bot_me.username} in Telegram and send /start.")

    await asyncio.gather(
        user_client.run_until_disconnected(),
        bot_client.run_until_disconnected(),
    )


if __name__ == "__main__":
    async def run():
        try:
            await main()
        except BaseException:
            log.exception("Bot stopped")
            raise
        finally:
            for _ in range(5):
                await flush_logs()

    asyncio.run(run())
