import asyncio
import gc
import json
import math
import os
import tempfile
import time
import aiohttp
from telethon import Button, TelegramClient, events
from telethon.network import MTProtoSender
from telethon.sessions import StringSession
from telethon.tl.functions.auth import ExportAuthorizationRequest, ImportAuthorizationRequest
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
DOWNLOAD_CONNECTIONS = int(os.environ.get("DOWNLOAD_CONNECTIONS", "8"))
TEMP_DIR = "/kaggle/tmp" if os.path.isdir("/kaggle/tmp") else "/tmp/tg_ingest_work"
STATE_FILE = os.path.join(TEMP_DIR, "ingest_state.json")
# ----------------------------------------------------------------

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

live_status = {
    "active": False,
    "index": 0,
    "total": 0,
    "filename": "",
    "stage": "Idle",
    "dl_pct": 0.0,
    "ul_pct": 0.0,
    "speed_mb": 0.0,
    "target": "",
}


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
            for item in pending_queue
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
    except Exception:
        pass


def format_live_box() -> str:
    if not live_status["active"]:
        return "**Current Activity:** Idle (waiting for queue start or new files)"
    return (
        f"**Current Activity:** `{live_status['stage']}` ([{live_status['index']}/{live_status['total']}])\n"
        f"**File:** `{live_status['filename']}`\n"
        f"**Destination:** `{live_status['target']}`\n"
        f"**Download:** `{live_status['dl_pct']:.1f}%` | **Upload:** `{live_status['ul_pct']:.1f}%` | **Speed:** `{live_status['speed_mb']:.2f} MB/s`"
    )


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
            data = await resp.json()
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
        await sender.send(ImportAuthorizationRequest(id=exported.id, bytes=exported.bytes))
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
    except Exception:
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
            res = await sender.send(GetFileRequest(location=location, offset=offset, limit=part_size))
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

    try:
        await asyncio.gather(*(worker(s) for s in senders))
    finally:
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
            body = await resp.json()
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
        async with session.put(upload_url, headers=put_headers, data=file_sender(), timeout=aiohttp.ClientTimeout(total=None)) as put_resp:
            if put_resp.status >= 400:
                err_txt = await put_resp.text()
                raise RuntimeError(f"Bunny binary upload failed ({put_resp.status}): {err_txt}")

    live_status["ul_pct"] = 100.0
    return str(video_id)


async def register_video_in_api(item: dict, bunny_video_id: str, final_title: str | None = None) -> dict:
    live_status["stage"] = "Registering video in API"
    payload = {
        "title": final_title if final_title is not None else item["title"],
        "filename": item["filename"],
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
    url = f"{API_BASE_URL}/api/ingest/videos"
    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers={**api_headers(), "Content-Type": "application/json"}, json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            data = await resp.json()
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
            async with session.post(url, headers=api_headers(), data=form, timeout=aiohttp.ClientTimeout(total=120)) as resp:
                data = await resp.json()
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
    await fetch_curriculum_tree()
    buttons = [
        [Button.inline("1. Pick Course", b"pick_course"), Button.inline("2. Pick Subject", b"pick_subject")],
        [Button.inline("3. Pick Section", b"pick_section"), Button.inline("4. Pick Sub-section", b"pick_subsection")],
        [
            Button.inline("Mode: Videos" if active_selection.get("mode") != "video" else "Mode: Videos (Active)", b"mode_video"),
            Button.inline("Mode: Notes/PDF" if active_selection.get("mode") != "note" else "Mode: Notes/PDF (Active)", b"mode_note"),
        ],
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


async def post_status(text: str):
    if status_chat_id is not None:
        try:
            await bot_client.send_message(status_chat_id, text)
        except Exception:
            pass


async def process_single_item(item: dict, idx: int, total: int):
    temp_path = None
    last_msg = None
    live_status.update({
        "active": True,
        "index": idx,
        "total": total,
        "filename": item["filename"],
        "stage": "Preparing",
        "dl_pct": 0.0,
        "ul_pct": 0.0,
        "speed_mb": 0.0,
        "target": item["path_label"],
    })

    async def update_prog(msg_text: str):
        nonlocal last_msg
        if status_chat_id is None:
            return
        try:
            header = f"[{idx}/{total}] `{item['path_label']}`\n"
            if last_msg is None:
                last_msg = await bot_client.send_message(status_chat_id, header + msg_text)
            else:
                await last_msg.edit(header + msg_text)
        except Exception:
            pass

    try:
        os.makedirs(TEMP_DIR, exist_ok=True)
        ext = os.path.splitext(item["filename"])[1] or ".bin"
        with tempfile.NamedTemporaryFile(dir=TEMP_DIR, delete=False, suffix=ext) as tf:
            temp_path = tf.name

        msg_obj = await resolve_telegram_message(item)
        await update_prog(f"**Downloading** `{item['filename']}`...")
        await fast_download_media(
            user_client,
            msg_obj,
            temp_path,
            status_cb=update_prog,
            label=item["filename"],
        )

        is_note = item["mode"] == "note" or (
            not item["is_video"]
            and item["filename"].lower().endswith((".pdf", ".doc", ".docx", ".ppt", ".pptx", ".txt", ".zip"))
        )

        if is_note:
            await update_prog(f"**Uploading note** `{item['title']}` to API...")
            await register_note_in_api(item, temp_path)
            await update_prog(f"**Done (Note):** `{item['title']}` • DL `100.0%` | UL `100.0%`")
        else:
            final_title = apply_duration_to_title(
                item["title"], item.get("duration_sec"), is_note=False
            )
            await update_prog(f"**Uploading video** `{final_title}` to Bunny Stream...")
            bunny_id = await upload_video_to_bunny(temp_path, final_title, status_cb=update_prog)
            await update_prog(f"**Registering video** `{final_title}` (`{bunny_id}`)...")
            await register_video_in_api(item, bunny_id, final_title=final_title)
            await update_prog(f"**Done (Video):** `{final_title}` (`{bunny_id}`) • DL `100.0%` | UL `100.0%`")

    except Exception as e:
        item["last_error"] = str(e)
        failed_items.append({k: v for k, v in item.items() if k != "message"})
        save_state()
        await post_status(f"[{idx}/{total}] **Failed** `{item['filename']}`:\n`{e}`")
    finally:
        cleanup_temp_file(temp_path)


async def run_queue_worker():
    global worker_running
    async with worker_lock:
        if worker_running:
            return
        worker_running = True
        try:
            total_initial = len(pending_queue)
            done_count = 0
            while pending_queue:
                next_item = pending_queue.pop(0)
                save_state()
                done_count += 1
                await process_single_item(next_item, done_count, max(total_initial, done_count))
            live_status["active"] = False
            live_status["stage"] = "Completed"
            save_state()
            await post_status(
                f"Batch complete: `{done_count}` processed, `{len(failed_items)}` failed. Temp files and RAM cleaned."
            )
        finally:
            worker_running = False
            live_status["active"] = False
            gc.collect()


@bot_client.on(events.NewMessage(pattern=r"^/start$"))
async def on_bot_start(event):
    global status_chat_id
    if not is_authorized(event.sender_id):
        return
    status_chat_id = event.chat_id
    save_state()
    try:
        await send_bot_menu(event, "Bot ready and synced with curriculum.")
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


@bot_client.on(events.CallbackQuery)
async def on_bot_callback(event):
    global status_chat_id
    if not is_authorized(event.sender_id):
        await event.answer("Not authorized", alert=True)
        return
    status_chat_id = event.chat_id

    data = event.data.decode("utf-8", errors="ignore")
    try:
        if data == "back_menu":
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
            await event.edit("Select a **Section**:", buttons=btns)

        elif data.startswith("set_section:"):
            idx = int(data.split(":", 1)[1])
            active_selection["section"] = get_sections(active_selection["subject"])[idx]
            active_selection["subsection"] = None
            save_state()
            await event.answer("Section selected")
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
            await send_bot_menu(event, f"Started uploading `{len(pending_queue)}` item(s) one by one.", edit=True)

    except Exception as e:
        await event.respond(f"Selection error: {e}")


@user_client.on(events.NewMessage)
async def on_userbot_media(event):
    if not event.media:
        return
    if not is_authorized(event.sender_id):
        return

    if not active_selection.get("course") or not active_selection.get("subject") or not active_selection.get("section"):
        await event.respond("Pick a **Course**, **Subject**, and **Section** using your bot buttons first.")
        return

    dedup_key = f"{event.chat_id}:{event.id}"
    if dedup_key in seen_keys:
        return
    seen_keys.add(dedup_key)

    exact_name, exact_title = extract_media_filename_and_title(event.message)
    path_parts = [
        node_label(active_selection["course"]),
        node_label(active_selection["subject"]),
        node_label(active_selection["section"]),
    ]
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
        "section_id": active_selection["section"].get("id"),
        "subsection_id": active_selection["subsection"].get("id") if active_selection.get("subsection") else None,
        "path_label": " -> ".join(path_parts),
    }
    pending_queue.append(queued_entry)
    save_state()
    display_title = apply_duration_to_title(
        exact_title, duration_sec, is_note=queued_entry["mode"] == "note"
    )
    await event.respond(
        f"Queued (`#{len(pending_queue)}`): `{display_title}`\n"
        f"Target: `{queued_entry['path_label']}`"
    )


async def main():
    global owner_user_id
    load_state()
    await user_client.start(bot_token=None)
    me = await user_client.get_me()
    if owner_user_id is None:
        owner_user_id = me.id
    await bot_client.start(bot_token=TG_BOT_TOKEN)
    bot_me = await bot_client.get_me()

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
    asyncio.run(main())
