import os
import re
import time
import shutil
import asyncio
import random
import threading
from datetime import datetime, timezone
from flask import Flask
from pymongo import MongoClient
from telethon import TelegramClient, events, Button
from telethon.sessions import StringSession
from telethon.errors import (
    FloodWaitError,
    MessageIdInvalidError,
    MessageNotModifiedError,
    FileReferenceExpiredError,
    ChannelPrivateError,
    ChatWriteForbiddenError,
)
from telethon.tl.functions.bots import SetBotCommandsRequest
from telethon.tl.types import (
    DocumentAttributeVideo,
    DocumentAttributeAnimated,
    InputMediaUploadedDocument,
    InputMediaUploadedPhoto,
    BotCommand,
    BotCommandScopeDefault,
)

# --- Environment Variables ---
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
SESSION_STRING = os.environ.get("SESSION_STRING", "")
MONGO_URI = os.environ.get("MONGO_URI", "")
ADMIN_ID = int(os.environ.get("ADMIN_ID", "0"))
BACKUP_CHANNEL_ID_RAW = os.environ.get("BACKUP_CHANNEL_ID", "").strip()
BACKUP_CHANNEL_ID = int(BACKUP_CHANNEL_ID_RAW) if BACKUP_CHANNEL_ID_RAW.lstrip("-").isdigit() else None

# --- Fixed Safety Defaults ---
TRANSFER_TIMEOUT_SEC = 600
HEARTBEAT_INTERVAL = 15
HEARTBEAT_STALE_SEC = 40
DAILY_SYNC_INTERVAL_SEC = 86400  # 24 hours
SKIPPED_TTL_SEC = 86400          # 24 hours auto-delete for skipped_logs
DOWNLOAD_DIR = "/tmp/tg_media"

# --- Safe Backup / Restore Rate-Limit Defaults ---
BACKUP_DELAY_MIN = 4             # Seconds between each backup copy
BACKUP_DELAY_MAX = 6
BACKUP_BATCH_SIZE = 50           # Pause after every 50 items
BACKUP_COOLDOWN_SEC = 120        # 2 min cooldown per batch

PROMO_KEYWORDS = [
    "http://", "https://", "t.me/", "www.", "@",
    "join", "vip", "offer", "discount", "buy", "price",
    "whatsapp", "inbox", "dm", "contact", "order", "pay",
    "rs.", "lkr", "promo", "channel", "link", "subscribe",
]

DEFAULT_SETTINGS = {
    "daily_cap": 300,  # 0 means Unlimited (∞)
    "delay_min": 6,
    "delay_max": 14,
    "batch_size": 50,
    "batch_cooldown_min": 5,
    "max_size_mb": 450,
}

# --- MongoDB Setup & Indexes ---
mongo_client = MongoClient(MONGO_URI)
db = mongo_client["tg_cloner_db"]
routes_col = db["routes"]
hashes_col = db["uploaded_hashes"]
skipped_col = db["skipped_logs"]
state_col = db["system_state"]
backup_col = db["backup_logs"]

# Performance Indexes
routes_col.create_index([("status", 1), ("order", 1), ("created_at", 1)])
routes_col.create_index([("status", 1), ("last_sync_check_ts", 1)])
skipped_col.create_index([("route_id", 1), ("ts", -1)])
skipped_col.create_index([("ts", -1)])
backup_col.create_index([("route_id", 1), ("target_msg_id", 1)])

# 24h TTL Index (Auto-clean skipped_logs older than 24h using UTC date field)
skipped_col.create_index("expire_at", expireAfterSeconds=SKIPPED_TTL_SEC)

INSTANCE_ID = f"{os.getpid()}_{random.randint(1000, 9999)}"

# --- Runtime State ---
admin_wizard = {}
# step: "source" | "target" | "set_start_id" | "restore_target"
panel_msg_id = None
is_paused = False
last_sync_ts = None
current_transfer_label = "Idle"
is_maintenance_running = False

# --- Download Queue State (Link & .s Reply) ---
dl_queue_sem = asyncio.Semaphore(1)
dl_waiting_count = 0


# --- Helpers ---
def get_today_str():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def get_system_state():
    doc = state_col.find_one({"_id": "global"})
    if not doc:
        doc = {
            "_id": "global",
            "daily_date": get_today_str(),
            "daily_count": 0,
            "is_paused": False,
            "backup_enabled": False,
            "panel_msg_id": None,
            "last_sync_ts": None,
            "heartbeat_ts": 0,
            "instance_id": None,
            "settings": DEFAULT_SETTINGS.copy(),
        }
        state_col.insert_one(doc)
    else:
        updates = {}
        if "settings" not in doc:
            doc["settings"] = DEFAULT_SETTINGS.copy()
            updates["settings"] = doc["settings"]
        if "backup_enabled" not in doc:
            doc["backup_enabled"] = False
            updates["backup_enabled"] = False
        if updates:
            state_col.update_one({"_id": "global"}, {"$set": updates})
    return doc


def is_backup_enabled():
    return bool(BACKUP_CHANNEL_ID and get_system_state().get("backup_enabled", False))


def get_settings():
    st = get_system_state()
    s = DEFAULT_SETTINGS.copy()
    s.update(st.get("settings", {}))
    return s


def update_setting(key, value):
    state_col.update_one({"_id": "global"}, {"$set": {f"settings.{key}": value}})


def inc_daily_count(amount=1):
    today = get_today_str()
    st = get_system_state()
    if st.get("daily_date") != today:
        state_col.update_one(
            {"_id": "global"},
            {"$set": {"daily_date": today, "daily_count": amount}},
        )
    else:
        state_col.update_one({"_id": "global"}, {"$inc": {"daily_count": amount}})


def get_daily_count():
    st = get_system_state()
    if st.get("daily_date") != get_today_str():
        return 0
    return st.get("daily_count", 0)


def clean_temp_dir():
    if os.path.exists(DOWNLOAD_DIR):
        shutil.rmtree(DOWNLOAD_DIR, ignore_errors=True)
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)


def safe_remove(path):
    if path and os.path.exists(path):
        try:
            os.remove(path)
        except OSError:
            pass


def format_ago(ts):
    if not ts:
        return "Never"
    diff = int(time.time() - ts)
    if diff < 60:
        return f"{diff}s ago"
    if diff < 3600:
        return f"{diff // 60}m ago"
    return f"{diff // 3600}h ago"


def make_channel_tag(title):
    clean = re.sub(r"[^A-Za-z0-9]+", "_", (title or "Channel").strip()).strip("_")
    return f"#{clean}" if clean else "#Channel"


def is_real_video(message):
    if message.video:
        return True
    if message.document and message.document.mime_type:
        if message.document.mime_type.startswith("video/"):
            attrs = message.document.attributes or []
            if any(isinstance(a, DocumentAttributeAnimated) for a in attrs):
                return False
            return True
    return False


def is_real_photo(message):
    if message.photo:
        return True
    if message.document and message.document.mime_type:
        if message.document.mime_type.startswith("image/"):
            if message.document.mime_type == "image/gif":
                return False
            return True
    return False


def is_promo_caption(message):
    text = (message.message or "").lower()
    if not text:
        return False
    return any(kw in text for kw in PROMO_KEYWORDS)


def get_video_attributes(message):
    duration, w, h = 0, 0, 0
    if message.document and message.document.attributes:
        for attr in message.document.attributes:
            if isinstance(attr, DocumentAttributeVideo):
                duration = attr.duration
                w = attr.w
                h = attr.h
                break
    return [
        DocumentAttributeVideo(duration=duration, w=w, h=h, supports_streaming=True)
    ], duration


def get_video_mime(message):
    if message.document and message.document.mime_type and message.document.mime_type.startswith("video/"):
        return message.document.mime_type
    return "video/mp4"


def make_fingerprint(route_id, file_size, duration, media_type="video"):
    if media_type == "photo":
        return f"{route_id}:{file_size}:{duration}:photo"
    return f"{route_id}:{file_size}:{duration}"


def add_skipped(route_id, msg_id, reason, matched_msg_id=None):
    doc = {
        "route_id": str(route_id),
        "message_id": msg_id,
        "reason": str(reason)[:100],
        "ts": time.time(),
        "expire_at": datetime.now(timezone.utc),  # Used by MongoDB 24h TTL index
    }
    if matched_msg_id is not None:
        doc["matched_msg_id"] = matched_msg_id
    skipped_col.insert_one(doc)
    routes_col.update_one({"_id": route_id}, {"$inc": {"skipped_count": 1}})


def make_msg_link(chat_id, msg_id):
    cid = str(chat_id)
    if cid.startswith("-100"):
        cid = cid[4:]
    elif cid.startswith("-"):
        cid = cid[1:]
    return f"https://t.me/c/{cid}/{msg_id}"


def build_skipped_text():
    logs = list(skipped_col.find().sort("ts", -1).limit(15))
    if not logs:
        return "📋 **SKIPPED (Last 15)**\n\nNo skipped videos in the last 24h."

    lines = ["📋 **SKIPPED (Last 15)**\n"]
    for idx, log in enumerate(logs, 1):
        route_id = log.get("route_id", "")
        src_id = route_id.split("_to_")[0] if "_to_" in route_id else None
        msg_id = log.get("message_id")
        reason = log.get("reason", "unknown")
        matched_id = log.get("matched_msg_id")

        ico = "🔁" if reason == "duplicate" else "⚠️"

        if src_id and msg_id:
            skip_link = f"[#{msg_id}]({make_msg_link(src_id, msg_id)})"
            if reason == "duplicate" and matched_id:
                orig_link = f"[#{matched_id}]({make_msg_link(src_id, matched_id)})"
                lines.append(f"**{idx}.** {ico} {skip_link} ↔ {orig_link} — {reason}")
            else:
                lines.append(f"**{idx}.** {ico} {skip_link} — {reason}")
        else:
            lines.append(f"**{idx}.** {ico} #{msg_id} — {reason}")

    return "\n".join(lines).strip()


def parse_chat_input(text):
    text = text.strip()
    if re.fullmatch(r"-100\d+", text):
        return int(text)
    if re.fullmatch(r"-\d+", text):
        raw = text.lstrip("-")
        return int(f"-100{raw}")
    if re.fullmatch(r"\d+", text):
        return int(f"-100{text}")
    m = re.search(r"t\.me/c/(\d+)", text)
    if m:
        return int(f"-100{m.group(1)}")
    m = re.search(r"t\.me/([A-Za-z0-9_]+)", text)
    if m:
        return m.group(1)
    return text


def parse_post_link(text):
    """Parse private (t.me/c/123456/789) or public (t.me/channel/789) post links."""
    text = (text or "").strip()
    m_priv = re.search(r"t\.me/c/(\d+)/(\d+)", text)
    if m_priv:
        return int(f"-100{m_priv.group(1)}"), int(m_priv.group(2))
    m_pub = re.search(r"t\.me/([A-Za-z0-9_]+)/(\d+)", text)
    if m_pub and m_pub.group(1).lower() != "c":
        return m_pub.group(1), int(m_pub.group(2))
    return None, None


def get_next_order():
    last = routes_col.find_one(sort=[("order", -1)])
    return (last.get("order", 0) + 1) if last else 1


def split_messages_by_size(messages, max_bytes):
    chunks = []
    current = []
    current_size = 0
    for msg in messages:
        fsize = msg.file.size if msg.file else 0
        if current and (current_size + fsize > max_bytes):
            chunks.append(current)
            current = [msg]
            current_size = fsize
        else:
            current.append(msg)
            current_size += fsize
    if current:
        chunks.append(current)
    return chunks


# --- Backup Helpers ---
async def copy_msg_to_backup(route, sent_msg):
    if not BACKUP_CHANNEL_ID or not sent_msg or not sent_msg.media:
        return
    rid = route["_id"]
    if backup_col.find_one({"route_id": rid, "target_msg_id": sent_msg.id}):
        return
    tag = make_channel_tag(route.get("target_title", ""))
    try:
        b_msg = await user_client.send_file(
            BACKUP_CHANNEL_ID,
            sent_msg.media,
            caption=tag,
        )
        backup_col.insert_one(
            {
                "route_id": rid,
                "target_msg_id": sent_msg.id,
                "backup_msg_id": b_msg.id,
                "order_ts": time.time(),
            }
        )
    except FloodWaitError as e:
        await asyncio.sleep(e.seconds + 10)
    except Exception as e:
        print(f"Backup copy error ({rid} #{sent_msg.id}): {e}")


async def run_backup_all():
    global is_maintenance_running, current_transfer_label
    if not BACKUP_CHANNEL_ID:
        await send_alert("⚠️ BACKUP_CHANNEL_ID not set in environment variables.")
        return
    if is_maintenance_running:
        await send_alert("⚠️ Backup or Restore is already running.")
        return

    is_maintenance_running = True
    try:
        routes = list(routes_col.find().sort([("order", 1), ("created_at", 1)]))
        total_backed = 0
        in_batch = 0

        for r in routes:
            rid = r["_id"]
            tgt_id = r["target_id"]
            tag = make_channel_tag(r.get("target_title", ""))
            last_doc = backup_col.find_one({"route_id": rid}, sort=[("target_msg_id", -1)])
            min_id = last_doc["target_msg_id"] if last_doc else 0
            count = backup_col.count_documents({"route_id": rid})

            async for msg in user_client.iter_messages(tgt_id, min_id=min_id, reverse=True):
                if not msg.media or not (is_real_video(msg) or is_real_photo(msg)):
                    continue
                if backup_col.find_one({"route_id": rid, "target_msg_id": msg.id}):
                    continue
                while True:
                    try:
                        b_msg = await user_client.send_file(
                            BACKUP_CHANNEL_ID,
                            msg.media,
                            caption=tag,
                        )
                        backup_col.insert_one(
                            {
                                "route_id": rid,
                                "target_msg_id": msg.id,
                                "backup_msg_id": b_msg.id,
                                "order_ts": time.time(),
                            }
                        )
                        count += 1
                        total_backed += 1
                        in_batch += 1
                        current_transfer_label = f"Backing up {r['target_title'][:15]} ({count})..."

                        if in_batch >= BACKUP_BATCH_SIZE:
                            in_batch = 0
                            current_transfer_label = f"Backup cooldown ({BACKUP_COOLDOWN_SEC // 60}m)..."
                            await asyncio.sleep(BACKUP_COOLDOWN_SEC)
                        else:
                            await asyncio.sleep(random.uniform(BACKUP_DELAY_MIN, BACKUP_DELAY_MAX))
                        break
                    except FloodWaitError as e:
                        wait_s = e.seconds + 10
                        current_transfer_label = f"Backup FloodWait {wait_s}s"
                        if wait_s >= 300:
                            await send_alert(
                                f"⚠️ /backupall FloodWait: sleeping {wait_s // 60}m. "
                                f"Backed up so far: {total_backed}"
                            )
                        await asyncio.sleep(wait_s)
                    except Exception as err:
                        print(f"BackupAll skip {rid} #{msg.id}: {err}")
                        break

        state_col.update_one({"_id": "global"}, {"$set": {"backup_enabled": True}})
        current_transfer_label = "Idle (Daily Sync)"
        await send_alert(f"✅ /backupall completed!\nNew items backed up: {total_backed}\nAuto-Backup is now ON.")
        await update_panel()
    finally:
        is_maintenance_running = False


async def run_restore_route(route_id, new_target_id, new_target_title):
    global is_maintenance_running, current_transfer_label
    if not BACKUP_CHANNEL_ID:
        await send_alert("⚠️ BACKUP_CHANNEL_ID not set.")
        return
    if is_maintenance_running:
        await send_alert("⚠️ Backup or Restore is already running.")
        return

    is_maintenance_running = True
    try:
        logs = list(backup_col.find({"route_id": route_id}).sort("target_msg_id", 1))
        total = len(logs)
        if total == 0:
            await send_alert("⚠️ No backup records found for this route.")
            return

        restored = 0
        in_batch = 0
        for idx, log in enumerate(logs, 1):
            b_id = log.get("backup_msg_id")
            try:
                b_msg = await user_client.get_messages(BACKUP_CHANNEL_ID, ids=b_id)
                if not b_msg or not b_msg.media:
                    continue
                while True:
                    try:
                        await user_client.send_file(
                            new_target_id,
                            b_msg.media,
                            caption="",
                        )
                        restored += 1
                        in_batch += 1
                        current_transfer_label = f"Restoring {new_target_title[:14]} ({idx}/{total})..."
                        if in_batch >= BACKUP_BATCH_SIZE:
                            in_batch = 0
                            current_transfer_label = f"Restore cooldown ({BACKUP_COOLDOWN_SEC // 60}m)..."
                            await asyncio.sleep(BACKUP_COOLDOWN_SEC)
                        else:
                            await asyncio.sleep(random.uniform(BACKUP_DELAY_MIN, BACKUP_DELAY_MAX))
                        break
                    except FloodWaitError as e:
                        wait_s = e.seconds + 10
                        current_transfer_label = f"Restore FloodWait {wait_s}s"
                        await asyncio.sleep(wait_s)
                    except Exception as err:
                        print(f"Restore skip #{b_id}: {err}")
                        break
            except Exception as fetch_err:
                print(f"Restore fetch error #{b_id}: {fetch_err}")

        routes_col.update_one(
            {"_id": route_id},
            {"$set": {"target_id": new_target_id, "target_title": new_target_title}},
        )
        current_transfer_label = "Idle (Daily Sync)"
        await send_alert(
            f"✅ Restore completed: {new_target_title}\n"
            f"Restored: {restored}/{total}\n"
            "Route target updated automatically."
        )
        await update_panel()
    finally:
        is_maintenance_running = False


# --- Restricted Media Downloader with Queue & Auto-Retry (Link & .s Reply -> Admin Bot Chat) ---
async def download_and_send_to_admin(msg):
    global dl_waiting_count
    if not msg or not msg.media:
        await send_alert("⚠️ No media found in that message.")
        return

    s = get_settings()
    max_bytes = s["max_size_mb"] * 1024 * 1024
    fsize = msg.file.size if msg.file else 0
    if fsize > max_bytes:
        mb = fsize / (1024 * 1024)
        await send_alert(f"⚠️ File too large ({mb:.0f} MB > {s['max_size_mb']} MB limit).")
        return

    dl_waiting_count += 1
    pos = dl_waiting_count
    if dl_queue_sem.locked():
        status_msg = await bot_client.send_message(ADMIN_ID, f"⏳ Queued (#{pos})...")
    else:
        status_msg = await bot_client.send_message(ADMIN_ID, "⏳ Downloading...")

    async with dl_queue_sem:
        is_vid = is_real_video(msg)
        is_pho = (not is_vid) and is_real_photo(msg)
        ext = "mp4" if is_vid else ("jpg" if is_pho else "")
        mpath = None
        tpath = None
        max_retries = 3

        try:
            filename = f"dl_{msg.id}.{ext}" if ext else f"dl_{msg.id}"
            target_path = os.path.join(DOWNLOAD_DIR, filename)

            # Download with auto-retry for FLOOD_PREMIUM_WAIT / FloodWaitError
            for attempt in range(1, max_retries + 1):
                try:
                    await status_msg.edit("⏳ Downloading...")
                    mpath = await asyncio.wait_for(
                        msg.download_media(file=target_path),
                        timeout=TRANSFER_TIMEOUT_SEC,
                    )
                    if mpath:
                        break
                    if attempt == max_retries:
                        await status_msg.edit("⚠️ Download failed after retries.")
                        return
                except FloodWaitError as e:
                    wait_sec = e.seconds + 3
                    await status_msg.edit(f"⏳ FloodWait {wait_sec}s (retry {attempt}/{max_retries})...")
                    await asyncio.sleep(wait_sec)
                except Exception as e:
                    err_str = str(e)
                    m_wait = re.search(r"FLOOD_PREMIUM_WAIT_(\d+)", err_str)
                    if m_wait and attempt < max_retries:
                        wait_sec = int(m_wait.group(1)) + 3
                        await status_msg.edit(f"⏳ Waiting {wait_sec}s (retry {attempt}/{max_retries})...")
                        await asyncio.sleep(wait_sec)
                        continue
                    if attempt == max_retries:
                        raise
                    await status_msg.edit(f"⏳ Retrying ({attempt}/{max_retries})...")
                    await asyncio.sleep(3)

            if not mpath:
                await status_msg.edit("⚠️ Download failed.")
                return

            await status_msg.edit("⬆️ Uploading...")

            # Upload with auto-retry
            for attempt in range(1, max_retries + 1):
                try:
                    if is_vid:
                        attrs, _ = get_video_attributes(msg)
                        if not tpath:
                            try:
                                tpath = await asyncio.wait_for(
                                    msg.download_media(
                                        file=os.path.join(DOWNLOAD_DIR, f"dl_thumb_{msg.id}.jpg"),
                                        thumb=-1,
                                    ),
                                    timeout=60,
                                )
                            except Exception:
                                tpath = None

                        await asyncio.wait_for(
                            bot_client.send_file(
                                ADMIN_ID,
                                mpath,
                                caption="",
                                thumb=tpath if tpath else None,
                                attributes=attrs,
                                supports_streaming=True,
                            ),
                            timeout=TRANSFER_TIMEOUT_SEC,
                        )
                    else:
                        await asyncio.wait_for(
                            bot_client.send_file(
                                ADMIN_ID,
                                mpath,
                                caption="",
                            ),
                            timeout=TRANSFER_TIMEOUT_SEC,
                        )
                    break
                except FloodWaitError as e:
                    wait_sec = e.seconds + 3
                    await status_msg.edit(f"⏳ Upload FloodWait {wait_sec}s (retry {attempt}/{max_retries})...")
                    await asyncio.sleep(wait_sec)
                except Exception as e:
                    err_str = str(e)
                    m_wait = re.search(r"FLOOD_PREMIUM_WAIT_(\d+)", err_str)
                    if m_wait and attempt < max_retries:
                        wait_sec = int(m_wait.group(1)) + 3
                        await status_msg.edit(f"⏳ Upload waiting {wait_sec}s (retry {attempt}/{max_retries})...")
                        await asyncio.sleep(wait_sec)
                        continue
                    if attempt == max_retries:
                        raise
                    await asyncio.sleep(3)

            try:
                await status_msg.delete()
            except Exception:
                pass
        except Exception as e:
            try:
                await status_msg.edit(f"⚠️ Download/Upload error: {str(e)[:120]}")
            except Exception:
                await send_alert(f"⚠️ Download/Upload error: {str(e)[:120]}")
        finally:
            safe_remove(mpath)
            safe_remove(tpath)
            dl_waiting_count = max(0, dl_waiting_count - 1)


# --- Flask Keep-Alive Server ---
app = Flask(__name__)


@app.route("/")
@app.route("/health")
def health():
    return "OK", 200


def run_flask():
    port = int(os.environ.get("PORT", "10000"))
    app.run(host="0.0.0.0", port=port, use_reloader=False)


# --- Clients (Python 3.14 Event Loop Fix) ---
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)
user_client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH, loop=loop)
bot_client = TelegramClient("bot_session", API_ID, API_HASH, loop=loop)


# --- Option 1 Clean UI Builders ---
def build_dashboard_text():
    active = routes_col.find_one({"status": "active"})
    waiting_count = routes_col.count_documents({"status": "pending"})
    daily = get_daily_count()
    s = get_settings()
    ts = last_sync_ts or get_system_state().get("last_sync_ts")

    total_uploaded = sum(
        r.get("total_uploaded", 0) for r in routes_col.find({}, {"total_uploaded": 1})
    )
    skipped_count = active.get("skipped_count", 0) if active else 0
    route_str = (
        f"{active['source_title']} ➔ {active['target_title']}"
        if active
        else "No active route"
    )

    cap = s["daily_cap"]
    today_str = f"{daily} (∞)" if cap == 0 else f"{daily} / {cap}"
    backup_str = "ON" if is_backup_enabled() else "Waiting.."

    lines = [
        "**CLONER DASHBOARD**\n",
        route_str,
        "",
        f"📅 Today: **{today_str}** | ✅ Uploaded: **{total_uploaded}**",
        f"❌ Skipped: **{skipped_count}** | 🕒 Sync: **{format_ago(ts)}**",
        f"💾 Backup: **{backup_str}**",
        "",
        f"⚡ {current_transfer_label}",
    ]

    if waiting_count > 0:
        lines.append(f"\n⏳ Queue: {waiting_count} waiting")

    return "\n".join(lines)


def build_dashboard_buttons():
    active = routes_col.find_one({"status": "active"})
    if is_paused:
        status_btn = Button.inline("🟡 Paused", b"toggle_pause")
    elif active:
        status_btn = Button.inline("🟢 Running", b"toggle_pause")
    else:
        status_btn = Button.inline("⚪ Idle", b"toggle_pause")

    return [
        [status_btn, Button.inline("➕ Add Route", b"add_route")],
        [Button.inline("📋 Routes", b"list_routes"), Button.inline("⚙️ Settings", b"settings")],
        [Button.inline("🔄 Refresh", b"refresh")],
    ]


# --- Settings Main Menu & Sub-Menus ---
def build_settings_menu():
    s = get_settings()
    cap_label = "Unlimited (∞)" if s["daily_cap"] == 0 else f"{s['daily_cap']} videos"
    text = (
        "⚙️ **SETTINGS**\n\n"
        f"• Daily Cap: {cap_label}\n"
        f"• Upload Delay: {s['delay_min']}-{s['delay_max']}s\n"
        f"• Batch Cooldown: {s['batch_size']} vids / {s['batch_cooldown_min']} min\n"
        f"• Max Size Limit: {s['max_size_mb']} MB\n\n"
        "Select a category to edit:"
    )
    btns = [
        [Button.inline("📅 Daily Cap", b"setmenu:cap"), Button.inline("⏱ Upload Delay", b"setmenu:delay")],
        [Button.inline("🔄 Batch Cooldown", b"setmenu:batch"), Button.inline("📦 Max Size", b"setmenu:size")],
        [Button.inline("⬅ Back", b"home")],
    ]
    return text, btns


def build_settings_submenu(category):
    s = get_settings()
    if category == "cap":
        cur = s["daily_cap"]
        cur_str = "Unlimited (∞)" if cur == 0 else f"{cur} videos"
        text = (
            f"📅 **DAILY CAP**\n\nCurrent: **{cur_str}**\n"
            "_Selecting Unlimited auto-sets Safe delay (10-20s) & Batch 30/3m._"
        )
        btns = [
            [
                Button.inline("✅ 150" if cur == 150 else "150", b"setval:cap:150"),
                Button.inline("✅ 300" if cur == 300 else "300", b"setval:cap:300"),
            ],
            [
                Button.inline("✅ 500" if cur == 500 else "500", b"setval:cap:500"),
                Button.inline("✅ 1000" if cur == 1000 else "1000", b"setval:cap:1000"),
            ],
            [Button.inline("✅ ♾ Unlimited" if cur == 0 else "♾ Unlimited", b"setval:cap:0")],
            [Button.inline("⬅ Back", b"settings")],
        ]
    elif category == "delay":
        cur = f"{s['delay_min']}-{s['delay_max']}"
        text = f"⏱ **UPLOAD DELAY**\n\nCurrent: **{cur}s**"
        btns = [
            [Button.inline("✅ Fast (3-7s)" if cur == "3-7" else "Fast (3-7s)", b"setval:delay:3-7")],
            [Button.inline("✅ Normal (6-14s)" if cur == "6-14" else "Normal (6-14s)", b"setval:delay:6-14")],
            [Button.inline("✅ Safe (10-20s)" if cur == "10-20" else "Safe (10-20s)", b"setval:delay:10-20")],
            [Button.inline("⬅ Back", b"settings")],
        ]
    elif category == "batch":
        cur = f"{s['batch_size']}-{s['batch_cooldown_min']}"
        text = f"🔄 **BATCH COOLDOWN**\n\nCurrent: **{s['batch_size']} vids / {s['batch_cooldown_min']} min**"
        btns = [
            [
                Button.inline("✅ 30/3m" if cur == "30-3" else "30/3m", b"setval:batch:30-3"),
                Button.inline("✅ 50/5m" if cur == "50-5" else "50/5m", b"setval:batch:50-5"),
            ],
            [Button.inline("⬅ Back", b"settings")],
        ]
    else:  # size
        cur = s["max_size_mb"]
        text = f"📦 **MAX SIZE LIMIT**\n\nCurrent: **{cur} MB**"
        btns = [
            [
                Button.inline("✅ 250 MB" if cur == 250 else "250 MB", b"setval:size:250"),
                Button.inline("✅ 350 MB" if cur == 350 else "350 MB", b"setval:size:350"),
                Button.inline("✅ 450 MB" if cur == 450 else "450 MB", b"setval:size:450"),
            ],
            [Button.inline("⬅ Back", b"settings")],
        ]
    return text, btns


async def update_panel(text=None, buttons=None, force_new=False):
    global panel_msg_id
    if text is None:
        text = build_dashboard_text()
    if buttons is None:
        buttons = build_dashboard_buttons()

    st = get_system_state()
    if panel_msg_id is None:
        panel_msg_id = st.get("panel_msg_id")

    if panel_msg_id and not force_new:
        try:
            await bot_client.edit_message(
                ADMIN_ID, panel_msg_id, text, buttons=buttons, parse_mode="md"
            )
            return
        except MessageNotModifiedError:
            return
        except Exception:
            pass

    msg = await bot_client.send_message(
        ADMIN_ID, text, buttons=buttons, parse_mode="md"
    )
    panel_msg_id = msg.id
    state_col.update_one({"_id": "global"}, {"$set": {"panel_msg_id": msg.id}})


async def send_alert(text):
    try:
        await bot_client.send_message(ADMIN_ID, text)
    except Exception as e:
        print(f"Alert error: {e}")


async def resolve_channel_info(peer_ref):
    entity = await user_client.get_entity(peer_ref)
    chat_id = entity.id
    if not str(chat_id).startswith("-100"):
        chat_id = int(f"-100{chat_id}")
    title = getattr(entity, "title", str(chat_id))
    return chat_id, title


async def register_bot_commands():
    try:
        commands = [
            BotCommand(command="start", description="Open Cloner Dashboard"),
            BotCommand(command="skipped", description="View skipped & duplicate links"),
            BotCommand(command="syncnames", description="Sync latest channel names"),
            BotCommand(command="backupall", description="Backup all old target media & enable auto-backup"),
        ]
        await bot_client(
            SetBotCommandsRequest(
                scope=BotCommandScopeDefault(),
                lang_code="",
                commands=commands,
            )
        )
    except Exception as e:
        print(f"Command register error: {e}")


# --- Bot Event Handlers ---
@bot_client.on(events.NewMessage(pattern=r"^/start$"))
async def handle_start(event):
    if event.sender_id != ADMIN_ID:
        return
    admin_wizard.clear()
    try:
        await event.delete()
    except Exception:
        pass
    await update_panel(force_new=True)


@bot_client.on(events.NewMessage(pattern=r"^/skipped$"))
async def handle_skipped_cmd(event):
    if event.sender_id != ADMIN_ID:
        return
    try:
        await event.delete()
    except Exception:
        pass

    await update_panel(
        text=build_skipped_text(),
        buttons=[
            [Button.inline("🔄 Refresh", b"cmd_skipped"), Button.inline("⬅ Back", b"home")]
        ],
    )


@bot_client.on(events.NewMessage(pattern=r"^/syncnames$"))
async def handle_syncnames_cmd(event):
    if event.sender_id != ADMIN_ID:
        return
    try:
        await event.delete()
    except Exception:
        pass

    for r in routes_col.find():
        updates = {}
        try:
            _, new_src = await resolve_channel_info(r["source_id"])
            if new_src != r.get("source_title"):
                updates["source_title"] = new_src
        except Exception:
            pass
        try:
            _, new_tgt = await resolve_channel_info(r["target_id"])
            if new_tgt != r.get("target_title"):
                updates["target_title"] = new_tgt
        except Exception:
            pass
        if updates:
            routes_col.update_one({"_id": r["_id"]}, {"$set": updates})

    await update_panel()


@bot_client.on(events.NewMessage(pattern=r"^/backupall$"))
async def handle_backupall_cmd(event):
    if event.sender_id != ADMIN_ID:
        return
    try:
        await event.delete()
    except Exception:
        pass
    asyncio.create_task(run_backup_all())
    await send_alert(
        "🚀 /backupall started in safe mode (4-6s delay, 2m cooldown per 50 items).\n"
        "Auto-Backup will turn ON once finished."
    )


@bot_client.on(events.CallbackQuery)
async def handle_callbacks(event):
    global is_paused
    if event.sender_id != ADMIN_ID:
        return

    data = event.data.decode("utf-8")

    if data == "home":
        await event.answer()
        await update_panel()

    elif data == "refresh":
        await event.answer("Refreshed")
        await update_panel()

    elif data == "cmd_skipped":
        await event.answer("Refreshed")
        await update_panel(
            text=build_skipped_text(),
            buttons=[
                [Button.inline("🔄 Refresh", b"cmd_skipped"), Button.inline("⬅ Back", b"home")]
            ],
        )

    elif data == "toggle_pause":
        is_paused = not is_paused
        state_col.update_one({"_id": "global"}, {"$set": {"is_paused": is_paused}})
        await event.answer("Paused" if is_paused else "Running")
        await update_panel()

    elif data == "settings":
        await event.answer()
        text, btns = build_settings_menu()
        await update_panel(text=text, buttons=btns)

    elif data.startswith("setmenu:"):
        cat = data.split(":", 1)[1]
        await event.answer()
        text, btns = build_settings_submenu(cat)
        await update_panel(text=text, buttons=btns)

    elif data.startswith("setval:"):
        _, key, val = data.split(":", 2)
        if key == "cap":
            cap_val = int(val)
            update_setting("daily_cap", cap_val)
            # Auto-Preset Safe Mode when Unlimited (0) is selected
            if cap_val == 0:
                update_setting("delay_min", 10)
                update_setting("delay_max", 20)
                update_setting("batch_size", 30)
                update_setting("batch_cooldown_min", 3)
                await event.answer("Unlimited + Safe Preset saved")
            else:
                await event.answer("Saved")
        elif key == "delay":
            mn, mx = val.split("-")
            update_setting("delay_min", int(mn))
            update_setting("delay_max", int(mx))
            await event.answer("Saved")
        elif key == "batch":
            bs, cd = val.split("-")
            update_setting("batch_size", int(bs))
            update_setting("batch_cooldown_min", int(cd))
            await event.answer("Saved")
        elif key == "size":
            update_setting("max_size_mb", int(val))
            await event.answer("Saved")

        text, btns = build_settings_submenu(key)
        await update_panel(text=text, buttons=btns)

    elif data == "add_route":
        admin_wizard.clear()
        admin_wizard["step"] = "source"
        await event.answer()
        await update_panel(
            text=(
                "➕ **ADD ROUTE (1/2)**\n\n"
                "Send the Source Channel ID or post link.\n"
                "Example: -1001234567890"
            ),
            buttons=[[Button.inline("✖ Cancel", b"cancel_wizard")]],
        )

    elif data == "cancel_wizard":
        admin_wizard.clear()
        await event.answer("Cancelled")
        await update_panel()

    elif data == "list_routes":
        routes = list(routes_col.find().sort([("order", 1), ("created_at", 1)]))
        if not routes:
            await event.answer()
            await update_panel(
                text="📋 **ROUTES QUEUE**\n\nNo routes added yet.",
                buttons=[[Button.inline("⬅ Back", b"home")]],
            )
            return

        lines = ["📋 **ROUTES QUEUE**\n"]
        btns = []
        for idx, r in enumerate(routes, 1):
            st = r.get("status", "pending")
            ico = {"active": "🟢", "pending": "⏳", "paused": "🟡", "completed": "✅"}.get(st, "⚪")
            lines.append(
                f"{idx}. {ico} {r['source_title']} ➔ {r['target_title']} ({r.get('total_uploaded', 0)} done)"
            )
            btns.append([Button.inline(f"{idx}. {r['source_title'][:22]}", f"route:{r['_id']}".encode())])
        btns.append([Button.inline("⬅ Back", b"home")])
        await event.answer()
        await update_panel(text="\n".join(lines), buttons=btns)

    elif data.startswith("route:"):
        rid = data.split(":", 1)[1]
        r = routes_col.find_one({"_id": rid})
        if not r:
            await event.answer("Not found")
            return
        st = r.get("status")
        backed_count = backup_col.count_documents({"route_id": rid})
        txt = (
            "📌 **ROUTE DETAILS**\n\n"
            f"• Source: {r['source_title']}\n"
            f"• Target: {r['target_title']}\n"
            f"• Status: {st}\n"
            f"• Uploaded: {r.get('total_uploaded', 0)}\n"
            f"• Skipped: {r.get('skipped_count', 0)}\n"
            f"• Backed up: {backed_count}\n"
            f"• Last ID: {r.get('last_message_id', 0)}"
        )
        btns = []
        row1 = []
        if st in ("active", "pending"):
            row1.append(Button.inline("⏸ Pause", f"rpause:{rid}".encode()))
        elif st == "paused":
            row1.append(Button.inline("▶ Resume", f"rresume:{rid}".encode()))
        elif st == "completed":
            row1.append(Button.inline("🔄 Sync Now", f"rsync:{rid}".encode()))
        row1.append(Button.inline("✏️ Set Start ID", f"rstart:{rid}".encode()))
        btns.append(row1)

        btns.append([Button.inline("♻️ Restore Backup", f"rrestore:{rid}".encode())])

        row2 = []
        if st == "pending":
            row2.append(Button.inline("⬆ Move Up", f"rup:{rid}".encode()))
        row2.append(Button.inline("🗑 Delete", f"rdel:{rid}".encode()))
        btns.append(row2)
        btns.append([Button.inline("⬅ Back", b"list_routes")])
        await event.answer()
        await update_panel(text=txt, buttons=btns)

    elif data.startswith("rsync:"):
        rid = data.split(":", 1)[1]
        routes_col.update_one({"_id": rid}, {"$set": {"last_sync_check_ts": 0}})
        await event.answer("Queued for immediate sync check!")
        await update_panel()

    elif data.startswith("rrestore:"):
        rid = data.split(":", 1)[1]
        admin_wizard.clear()
        admin_wizard["step"] = "restore_target"
        admin_wizard["route_id"] = rid
        await event.answer()
        await update_panel(
            text=(
                "♻️ **RESTORE BACKUP**\n\n"
                "Send the new Target Channel ID or link to restore into.\n"
                "Example: -1001234567890"
            ),
            buttons=[[Button.inline("✖ Cancel", b"cancel_wizard")]],
        )

    elif data.startswith("rpause:"):
        rid = data.split(":", 1)[1]
        routes_col.update_one({"_id": rid}, {"$set": {"status": "paused"}})
        await event.answer("Route paused")
        await update_panel()

    elif data.startswith("rresume:"):
        rid = data.split(":", 1)[1]
        has_active = routes_col.find_one({"status": "active"})
        new_status = "pending" if has_active else "active"
        routes_col.update_one({"_id": rid}, {"$set": {"status": new_status}})
        await event.answer(f"Set to {new_status}")
        await update_panel()

    elif data.startswith("rstart:"):
        rid = data.split(":", 1)[1]
        admin_wizard.clear()
        admin_wizard["step"] = "set_start_id"
        admin_wizard["route_id"] = rid
        await event.answer()
        await update_panel(
            text=(
                "✏️ **SET START MESSAGE ID**\n\n"
                "Send the message ID to start cloning from.\n"
                "Example: 500 (starts after msg 500)"
            ),
            buttons=[[Button.inline("✖ Cancel", b"cancel_wizard")]],
        )

    elif data.startswith("rup:"):
        rid = data.split(":", 1)[1]
        r = routes_col.find_one({"_id": rid})
        if r:
            first_pending = routes_col.find_one(
                {"status": "pending"}, sort=[("order", 1), ("created_at", 1)]
            )
            if first_pending and first_pending["_id"] != rid:
                new_order = first_pending.get("order", 1) - 1
                routes_col.update_one({"_id": rid}, {"$set": {"order": new_order}})
                await event.answer("Moved to top")
            else:
                await event.answer("Already at top")
        await update_panel()

    elif data.startswith("rdel:"):
        rid = data.split(":", 1)[1]
        routes_col.delete_one({"_id": rid})
        await event.answer("Route deleted")
        await update_panel()


@bot_client.on(events.NewMessage)
async def handle_wizard_input(event):
    if event.sender_id != ADMIN_ID:
        return
    if event.raw_text in ("/start", "/skipped", "/syncnames", "/backupall"):
        return

    # Delete any stray admin message to keep chat clean
    try:
        await event.delete()
    except Exception:
        pass

    text = (event.raw_text or "").strip()

    # If not inside any wizard, check if it's a Telegram post link for restricted download
    if "step" not in admin_wizard:
        chat_ref, msg_id = parse_post_link(text)
        if chat_ref and msg_id:
            try:
                msg = await user_client.get_messages(chat_ref, ids=msg_id)
                if not msg:
                    await send_alert("⚠️ Message not found or inaccessible.")
                    return
                asyncio.create_task(download_and_send_to_admin(msg))
            except Exception as e:
                await send_alert(f"⚠️ Cannot fetch link: {str(e)[:100]}")
        return

    step = admin_wizard["step"]

    if step == "set_start_id":
        if not text.isdigit():
            await update_panel(
                text="⚠️ Invalid ID. Send a number only (Example: 500).",
                buttons=[[Button.inline("✖ Cancel", b"cancel_wizard")]],
            )
            return
        rid = admin_wizard["route_id"]
        routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": int(text)}})
        admin_wizard.clear()
        await update_panel()
        return

    chosen_id = parse_chat_input(text)
    try:
        chat_id, title = await resolve_channel_info(chosen_id)
    except Exception as e:
        await update_panel(
            text=f"⚠️ Cannot access channel.\n{str(e)[:80]}\n\nSend a valid Channel ID or link:",
            buttons=[[Button.inline("✖ Cancel", b"cancel_wizard")]],
        )
        return

    if step == "restore_target":
        rid = admin_wizard["route_id"]
        admin_wizard.clear()
        asyncio.create_task(run_restore_route(rid, chat_id, title))
        await send_alert(f"♻️ Restore started into **{title}** in background.")
        await update_panel()
        return

    if step == "source":
        admin_wizard["source_id"] = chat_id
        admin_wizard["source_title"] = title
        admin_wizard["step"] = "target"
        await update_panel(
            text=(
                "➕ **ADD ROUTE (2/2)**\n\n"
                f"Source: {title}\n\n"
                "Now send the Destination Channel ID or post link."
            ),
            buttons=[[Button.inline("✖ Cancel", b"cancel_wizard")]],
        )

    elif step == "target":
        src_id = admin_wizard["source_id"]
        src_title = admin_wizard["source_title"]
        rid = f"{src_id}_to_{chat_id}"

        if not routes_col.find_one({"_id": rid}):
            has_active = routes_col.find_one({"status": "active"})
            routes_col.insert_one(
                {
                    "_id": rid,
                    "source_id": src_id,
                    "source_title": src_title,
                    "target_id": chat_id,
                    "target_title": title,
                    "status": "pending" if has_active else "active",
                    "last_message_id": 0,
                    "total_uploaded": 0,
                    "skipped_count": 0,
                    "order": get_next_order(),
                    "created_at": time.time(),
                    "initial_done_alerted": False,
                }
            )
        admin_wizard.clear()
        await update_panel()


# --- Userbot Event Listeners: .s Reply Saver & Instant Source Sync ---
@user_client.on(events.NewMessage(outgoing=True, pattern=r"^\.s$"))
async def handle_dot_s_save(event):
    if not event.is_reply:
        return
    try:
        replied = await event.get_reply_message()
        try:
            await event.delete()
        except Exception:
            pass
        if replied and replied.media:
            asyncio.create_task(download_and_send_to_admin(replied))
    except Exception as e:
        print(f".s save error: {e}")


@user_client.on(events.NewMessage)
async def on_new_source_message(event):
    if is_paused or is_maintenance_running:
        return
    if not event.message or not event.message.media:
        return
    if not (is_real_video(event.message) or is_real_photo(event.message)):
        return

    chat_id = event.chat_id
    if not chat_id:
        return

    route = routes_col.find_one({"source_id": chat_id, "status": "completed"})
    if route:
        routes_col.update_one(
            {"_id": route["_id"]},
            {"$set": {"status": "active", "last_sync_check_ts": 0}},
        )


# --- Heartbeat Loop (Deploy Overlap Guard) ---
async def heartbeat_loop():
    while True:
        state_col.update_one(
            {"_id": "global"},
            {"$set": {"heartbeat_ts": time.time(), "instance_id": INSTANCE_ID}},
            upsert=True,
        )
        await asyncio.sleep(HEARTBEAT_INTERVAL)


async def wait_for_previous_instance():
    st = get_system_state()
    last_hb = st.get("heartbeat_ts", 0)
    last_inst = st.get("instance_id")
    if last_inst and last_inst != INSTANCE_ID:
        age = time.time() - last_hb
        if age < HEARTBEAT_STALE_SEC:
            wait_s = int(HEARTBEAT_STALE_SEC - age) + 5
            print(f"Previous instance active. Waiting {wait_s}s...")
            await asyncio.sleep(wait_s)


# --- Single-Worker Finish-First Engine with Smart Album Split & Promo Photo Filter ---
async def process_video_group(route, group_msgs):
    global last_sync_ts, current_transfer_label
    rid = route["_id"]
    tgt_id = route["target_id"]
    s = get_settings()
    max_bytes = s["max_size_mb"] * 1024 * 1024

    valid_msgs = []
    max_msg_id = max(m.id for m in group_msgs)
    group_has_video = any(is_real_video(m) for m in group_msgs)

    for msg in group_msgs:
        is_vid = is_real_video(msg)
        is_pho = (not is_vid) and is_real_photo(msg)

        if not is_vid and not is_pho:
            continue

        # Smart Promo Photo Filter: skip standalone photos with promo keywords in caption
        if is_pho and not group_has_video and is_promo_caption(msg):
            add_skipped(rid, msg.id, "promo_photo")
            continue

        fsize = msg.file.size if msg.file else 0
        if fsize > max_bytes:
            mb = fsize / (1024 * 1024)
            add_skipped(rid, msg.id, f"too_large_{mb:.0f}MB")
            continue

        media_type = "photo" if is_pho else "video"
        duration = 0
        if is_vid:
            _, duration = get_video_attributes(msg)

        fp = make_fingerprint(rid, fsize, duration, media_type=media_type)
        existing = hashes_col.find_one({"_id": fp})
        if existing:
            add_skipped(rid, msg.id, "duplicate", matched_msg_id=existing.get("msg_id"))
            continue

        valid_msgs.append((msg, fp, media_type))

    if not valid_msgs:
        routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": max_msg_id}})
        return 0

    raw_msgs = [m for m, _, _ in valid_msgs]
    fp_map = {m.id: fp for m, fp, _ in valid_msgs}
    type_map = {m.id: mt for m, _, mt in valid_msgs}
    chunks = split_messages_by_size(raw_msgs, max_bytes)

    total_sent = 0
    for chunk in chunks:
        if is_paused:
            break

        media_paths = []
        thumb_paths = []
        try:
            if len(chunk) == 1:
                m = chunk[0]
                mtype = type_map[m.id]
                ext = "jpg" if mtype == "photo" else "mp4"
                current_transfer_label = f"Downloading #{m.id}..."
                mpath = await asyncio.wait_for(
                    m.download_media(file=os.path.join(DOWNLOAD_DIR, f"{mtype}_{m.id}.{ext}")),
                    timeout=TRANSFER_TIMEOUT_SEC,
                )
                if not mpath:
                    add_skipped(rid, m.id, "download_failed")
                    continue
                media_paths.append(mpath)

                if mtype == "video":
                    attrs, _ = get_video_attributes(m)
                    tpath = None
                    try:
                        tpath = await asyncio.wait_for(
                            m.download_media(file=os.path.join(DOWNLOAD_DIR, f"thumb_{m.id}.jpg"), thumb=-1),
                            timeout=60,
                        )
                        if tpath:
                            thumb_paths.append(tpath)
                    except Exception:
                        tpath = None

                    current_transfer_label = f"Uploading #{m.id}..."
                    sent_msg = await asyncio.wait_for(
                        user_client.send_file(
                            tgt_id,
                            mpath,
                            caption="",
                            thumb=tpath if tpath else None,
                            attributes=attrs,
                            supports_streaming=True,
                        ),
                        timeout=TRANSFER_TIMEOUT_SEC,
                    )
                else:
                    current_transfer_label = f"Uploading #{m.id}..."
                    sent_msg = await asyncio.wait_for(
                        user_client.send_file(
                            tgt_id,
                            mpath,
                            caption="",
                        ),
                        timeout=TRANSFER_TIMEOUT_SEC,
                    )

                hashes_col.insert_one({"_id": fp_map[m.id], "route_id": rid, "msg_id": m.id})
                total_sent += 1
                if is_backup_enabled() and sent_msg:
                    await copy_msg_to_backup(route, sent_msg)
            else:
                current_transfer_label = f"Downloading album ({len(chunk)} items)..."
                media_list = []
                sent_fps = []
                for m in chunk:
                    mtype = type_map[m.id]
                    ext = "jpg" if mtype == "photo" else "mp4"
                    mpath = await asyncio.wait_for(
                        m.download_media(file=os.path.join(DOWNLOAD_DIR, f"{mtype}_{m.id}.{ext}")),
                        timeout=TRANSFER_TIMEOUT_SEC,
                    )
                    if not mpath:
                        add_skipped(rid, m.id, "download_failed")
                        continue
                    media_paths.append(mpath)

                    uploaded_file = await asyncio.wait_for(
                        user_client.upload_file(mpath),
                        timeout=TRANSFER_TIMEOUT_SEC,
                    )

                    if mtype == "video":
                        attrs, _ = get_video_attributes(m)
                        uploaded_thumb = None
                        try:
                            tpath = await asyncio.wait_for(
                                m.download_media(file=os.path.join(DOWNLOAD_DIR, f"thumb_{m.id}.jpg"), thumb=-1),
                                timeout=60,
                            )
                            if tpath:
                                thumb_paths.append(tpath)
                                uploaded_thumb = await user_client.upload_file(tpath)
                        except Exception:
                            uploaded_thumb = None

                        media_obj = InputMediaUploadedDocument(
                            file=uploaded_file,
                            mime_type=get_video_mime(m),
                            attributes=attrs,
                            thumb=uploaded_thumb,
                        )
                    else:
                        media_obj = InputMediaUploadedPhoto(file=uploaded_file)

                    media_list.append(media_obj)
                    sent_fps.append((m.id, fp_map[m.id]))

                if media_list:
                    current_transfer_label = f"Uploading album ({len(media_list)} items)..."
                    sent_msgs = await asyncio.wait_for(
                        user_client.send_file(
                            tgt_id,
                            media_list,
                            caption="",
                            supports_streaming=True,
                        ),
                        timeout=TRANSFER_TIMEOUT_SEC,
                    )
                    for mid, fp in sent_fps:
                        hashes_col.insert_one({"_id": fp, "route_id": rid, "msg_id": mid})
                    total_sent += len(media_list)

                    if is_backup_enabled() and sent_msgs:
                        msg_iter = sent_msgs if isinstance(sent_msgs, list) else [sent_msgs]
                        for sm in msg_iter:
                            await copy_msg_to_backup(route, sm)

        finally:
            for p in media_paths + thumb_paths:
                safe_remove(p)

    routes_col.update_one(
        {"_id": rid},
        {"$set": {"last_message_id": max_msg_id}, "$inc": {"total_uploaded": total_sent}},
    )
    if total_sent > 0:
        inc_daily_count(total_sent)
        last_sync_ts = time.time()
        state_col.update_one(
            {"_id": "global"},
            {"$set": {"last_sync_ts": last_sync_ts}},
        )
    return total_sent


async def cloner_worker():
    global current_transfer_label, is_paused, last_sync_ts
    st = get_system_state()
    is_paused = st.get("is_paused", False)
    last_sync_ts = st.get("last_sync_ts")

    uploaded_in_batch = 0
    flood_hits = 0
    premium_wait_hits = 0

    while True:
        try:
            if is_paused or is_maintenance_running:
                if is_paused:
                    current_transfer_label = "Paused"
                await asyncio.sleep(5)
                continue

            route = routes_col.find_one({"status": "active"})
            if not route:
                next_route = routes_col.find_one(
                    {"status": "pending"}, sort=[("order", 1), ("created_at", 1)]
                )
                if next_route:
                    routes_col.update_one(
                        {"_id": next_route["_id"]}, {"$set": {"status": "active"}}
                    )
                    route = routes_col.find_one({"_id": next_route["_id"]})
                else:
                    # Daily Round-Robin Sync for completed routes (24h interval)
                    now = time.time()
                    cutoff = now - DAILY_SYNC_INTERVAL_SEC
                    due_route = routes_col.find_one(
                        {
                            "status": "completed",
                            "$or": [
                                {"last_sync_check_ts": {"$exists": False}},
                                {"last_sync_check_ts": {"$lt": cutoff}},
                            ],
                        },
                        sort=[("last_sync_check_ts", 1), ("created_at", 1)],
                    )
                    if due_route:
                        current_transfer_label = f"Checking {due_route['source_title'][:15]}..."
                        routes_col.update_one(
                            {"_id": due_route["_id"]},
                            {"$set": {"last_sync_check_ts": now}},
                        )
                        try:
                            new_msgs = await user_client.get_messages(
                                due_route["source_id"],
                                limit=5,
                                min_id=due_route.get("last_message_id", 0),
                                reverse=True,
                            )
                            if new_msgs:
                                routes_col.update_one(
                                    {"_id": due_route["_id"]},
                                    {"$set": {"status": "active"}},
                                )
                                route = routes_col.find_one({"_id": due_route["_id"]})
                            else:
                                await asyncio.sleep(5)
                                continue
                        except Exception as sync_err:
                            print(f"Daily sync check error: {sync_err}")
                            await asyncio.sleep(10)
                            continue
                    else:
                        current_transfer_label = "Idle (Daily Sync)"
                        await asyncio.sleep(60)
                        continue

            rid = route["_id"]
            src_id = route["source_id"]
            last_id = route.get("last_message_id", 0)

            s = get_settings()
            # Check Daily Cap only if not Unlimited (daily_cap > 0)
            if s["daily_cap"] > 0 and get_daily_count() >= s["daily_cap"]:
                current_transfer_label = "Daily cap reached"
                await send_alert(
                    f"⏸ Daily limit reached ({s['daily_cap']}/{s['daily_cap']}). Resumes tomorrow UTC."
                )
                today = get_today_str()
                while get_today_str() == today and not is_paused and get_settings()["daily_cap"] > 0:
                    await asyncio.sleep(600)
                continue

            msgs = await user_client.get_messages(
                src_id, limit=20, min_id=last_id, reverse=True
            )
            if not msgs:
                live_after = routes_col.find_one({"_id": rid})
                if live_after and live_after.get("status") == "active" and not is_paused:
                    already_alerted = live_after.get("initial_done_alerted", False)
                    routes_col.update_one(
                        {"_id": rid},
                        {
                            "$set": {
                                "status": "completed",
                                "last_sync_check_ts": time.time(),
                                "initial_done_alerted": True,
                            }
                        },
                    )
                    if not already_alerted:
                        await send_alert(
                            f"✅ Done: {live_after['source_title']} ➔ {live_after['target_title']} | "
                            f"Uploaded: {live_after.get('total_uploaded', 0)} | "
                            f"Skipped: {live_after.get('skipped_count', 0)}"
                        )
                await asyncio.sleep(5)
                continue

            first = msgs[0]
            if first.grouped_id:
                group = [m for m in msgs if m.grouped_id == first.grouped_id]
            else:
                group = [first]

            try:
                sent = await process_video_group(route, group)
                uploaded_in_batch += sent
                flood_hits = 0
                premium_wait_hits = 0
                current_transfer_label = "Waiting..."

                s = get_settings()
                if sent > 0:
                    await asyncio.sleep(random.randint(s["delay_min"], s["delay_max"]))
                if uploaded_in_batch >= s["batch_size"]:
                    current_transfer_label = "Batch cooldown"
                    uploaded_in_batch = 0
                    await asyncio.sleep(s["batch_cooldown_min"] * 60)

            except asyncio.TimeoutError:
                premium_wait_hits = 0
                max_id = max(m.id for m in group)
                add_skipped(rid, max_id, "timeout")
                routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": max_id}})

            except FloodWaitError as e:
                flood_hits += 1
                wait_sec = (e.seconds + 10) * min(flood_hits, 3)
                current_transfer_label = f"FloodWait {wait_sec}s"
                if wait_sec >= 600:
                    await send_alert(
                        f"⚠️ FloodWait: sleeping {wait_sec // 60} min. Last ID: {last_id}"
                    )
                await asyncio.sleep(wait_sec)

            except (ChannelPrivateError, ChatWriteForbiddenError) as crit_err:
                premium_wait_hits = 0
                routes_col.update_one({"_id": rid}, {"$set": {"status": "paused"}})
                await send_alert(
                    f"🚨 Alert: {type(crit_err).__name__}. Route paused. Last ID: {last_id}."
                )

            except (MessageIdInvalidError, FileReferenceExpiredError) as ref_err:
                premium_wait_hits = 0
                max_id = max(m.id for m in group)
                add_skipped(rid, max_id, type(ref_err).__name__)
                routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": max_id}})

            except Exception as err:
                err_str = str(err)
                m_wait = re.search(r"FLOOD_PREMIUM_WAIT_(\d+)", err_str)
                if m_wait and premium_wait_hits < 3:
                    premium_wait_hits += 1
                    wait_sec = int(m_wait.group(1)) + 3
                    current_transfer_label = f"Premium wait {wait_sec}s ({premium_wait_hits}/3)"
                    if wait_sec >= 60:
                        await send_alert(
                            f"⚠️ FLOOD_PREMIUM_WAIT: sleeping {wait_sec}s. Last ID: {last_id}"
                        )
                    await asyncio.sleep(wait_sec)
                    continue

                premium_wait_hits = 0
                max_id = max(m.id for m in group)
                add_skipped(rid, max_id, err_str)
                routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": max_id}})
                await asyncio.sleep(5)

        except Exception as outer_err:
            print(f"Worker error: {outer_err}")
            await asyncio.sleep(15)


async def main():
    clean_temp_dir()
    await wait_for_previous_instance()
    await user_client.start()
    await bot_client.start(bot_token=BOT_TOKEN)
    await register_bot_commands()
    print("Both Userbot and Admin Bot started.")

    asyncio.create_task(heartbeat_loop())
    asyncio.create_task(cloner_worker())

    await bot_client.run_until_disconnected()


if __name__ == "__main__":
    threading.Thread(target=run_flask, daemon=True).start()
    loop.run_until_complete(main())
