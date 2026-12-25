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
    FileReferenceExpiredError,
    ChannelPrivateError,
    ChatWriteForbiddenError,
)
from telethon.tl.types import (
    DocumentAttributeVideo,
    DocumentAttributeAnimated,
    KeyboardButtonRequestPeer,
    RequestPeerTypeBroadcast,
    KeyboardButtonRow,
    ReplyKeyboardMarkup,
    ReplyKeyboardHide,
    ChatAdminRights,
    MessageActionRequestedPeer,
)

# --- Environment Variables (No Hardcoded Secrets) ---
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
SESSION_STRING = os.environ.get("SESSION_STRING", "")
MONGO_URI = os.environ.get("MONGO_URI", "")
ADMIN_ID = int(os.environ.get("ADMIN_ID", "0"))

# --- Render Free Tier Safe Limits ---
MAX_FILE_SIZE_BYTES = 450 * 1024 * 1024  # 450 MB
TRANSFER_TIMEOUT_SEC = 600               # 10 min timeout per transfer
BATCH_SIZE = 50                          # Pause after 50 videos
BATCH_COOLDOWN_SEC = 300                 # 5 min cooldown
DAILY_CAP = 300                          # Max videos per UTC day
HEARTBEAT_INTERVAL = 15                  # Seconds
HEARTBEAT_STALE_SEC = 40                 # Overlap guard threshold
DOWNLOAD_DIR = "/tmp/tg_media"

# --- MongoDB Setup (4 Separate Collections) ---
mongo_client = MongoClient(MONGO_URI)
db = mongo_client["tg_cloner_db"]
routes_col = db["routes"]
hashes_col = db["uploaded_hashes"]
skipped_col = db["skipped_logs"]
state_col = db["system_state"]

INSTANCE_ID = f"{os.getpid()}_{random.randint(1000, 9999)}"

# --- Runtime UI State (in-memory for wizard) ---
admin_wizard = {}
# Keys: step ("source" | "target"), source_id, source_title, panel_msg_id
panel_msg_id = None
is_paused = False
last_sync_ts = None
current_transfer_label = "Idle"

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
            "panel_msg_id": None,
            "heartbeat_ts": 0,
            "instance_id": None,
        }
        state_col.insert_one(doc)
    return doc


def inc_daily_count():
    today = get_today_str()
    st = get_system_state()
    if st.get("daily_date") != today:
        state_col.update_one(
            {"_id": "global"},
            {"$set": {"daily_date": today, "daily_count": 1}},
        )
    else:
        state_col.update_one({"_id": "global"}, {"$inc": {"daily_count": 1}})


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


def get_video_attributes(message):
    duration = 0
    w = 0
    h = 0
    if message.document and message.document.attributes:
        for attr in message.document.attributes:
            if isinstance(attr, DocumentAttributeVideo):
                duration = attr.duration
                w = attr.w
                h = attr.h
                break
    return [
        DocumentAttributeVideo(
            duration=duration, w=w, h=h, supports_streaming=True
        )
    ], duration


def make_fingerprint(route_id, file_size, duration):
    return f"{route_id}:{file_size}:{duration}"


def add_skipped(route_id, msg_id, reason):
    skipped_col.insert_one(
        {
            "route_id": str(route_id),
            "message_id": msg_id,
            "reason": str(reason)[:100],
            "ts": time.time(),
        }
    )
    routes_col.update_one({"_id": route_id}, {"$inc": {"skipped_count": 1}})


def parse_chat_input(text):
    text = text.strip()
    if re.fullmatch(r"-100\d+", text) or re.fullmatch(r"-?\d+", text):
        return int(text)
    m = re.search(r"t\.me/c/(\d+)", text)
    if m:
        return int(f"-100{m.group(1)}")
    m = re.search(r"t\.me/([A-Za-z0-9_]+)", text)
    if m:
        return m.group(1)
    return text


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


# --- Dashboard UI Builders ---
def build_dashboard_text():
    active = routes_col.find_one({"status": "active"})
    waiting_count = routes_col.count_documents({"status": "pending"})
    daily = get_daily_count()
    status_label = "🟡 Paused" if is_paused else ("🟢 Running" if active else "⚪ Idle")

    if active:
        route_str = f"`{active['source_title']}` -> `{active['target_title']}`"
        prog = f"{active.get('total_uploaded', 0)} uploaded | {active.get('skipped_count', 0)} skipped"
        last_id = active.get("last_message_id", 0)
    else:
        route_str = "None"
        prog = "0 uploaded | 0 skipped"
        last_id = 0

    return (
        "**CLONER DASHBOARD**\n\n"
        f"• **Status:** {status_label}\n"
        f"• **Active Route:** {route_str}\n"
        f"• **Progress:** {prog}\n"
        f"• **Today:** {daily} / {DAILY_CAP}\n"
        f"• **Last Msg ID:** {last_id}\n"
        f"• **Queue:** {waiting_count} routes waiting\n"
        f"• **Last Sync:** {format_ago(last_sync_ts)}\n"
        f"• **State:** {current_transfer_label}"
    )


def build_dashboard_buttons():
    toggle_btn = (
        Button.inline("▶ Resume", b"toggle_pause")
        if is_paused
        else Button.inline("⏸ Pause", b"toggle_pause")
    )
    return [
        [toggle_btn, Button.inline("➕ Add Route", b"add_route")],
        [Button.inline("📋 Routes", b"list_routes"), Button.inline("⏭ Skipped", b"list_skipped")],
        [Button.inline("🔄 Refresh", b"refresh")],
    ]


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


def make_channel_picker_keyboard(button_id, admin_only=False):
    rights = ChatAdminRights(post_messages=True) if admin_only else None
    req_btn = KeyboardButtonRequestPeer(
        text="📂 Open Channel List",
        button_id=button_id,
        peer_type=RequestPeerTypeBroadcast(
            user_admin_rights=rights,
        ),
        max_quantity=1,
    )
    return ReplyKeyboardMarkup(
        rows=[KeyboardButtonRow(buttons=[req_btn])],
        resize=True,
        single_use=True,
    )


async def resolve_channel_info(peer_ref):
    entity = await user_client.get_entity(peer_ref)
    chat_id = entity.id
    if not str(chat_id).startswith("-100"):
        chat_id = int(f"-100{chat_id}")
    title = getattr(entity, "title", str(chat_id))
    return chat_id, title


# --- Bot Event Handlers (Admin-Only Lock) ---
@bot_client.on(events.NewMessage(pattern=r"^/start$"))
async def handle_start(event):
    if event.sender_id != ADMIN_ID:
        return
    admin_wizard.clear()
    await bot_client.send_message(
        ADMIN_ID, "Panel ready.", buttons=ReplyKeyboardHide()
    )
    await update_panel(force_new=True)


@bot_client.on(events.CallbackQuery)
async def handle_callbacks(event):
    global is_paused
    if event.sender_id != ADMIN_ID:
        return

    data = event.data.decode("utf-8")

    if data == "refresh":
        await event.answer("Refreshed")
        await update_panel()

    elif data == "toggle_pause":
        is_paused = not is_paused
        state_col.update_one({"_id": "global"}, {"$set": {"is_paused": is_paused}})
        await event.answer("Paused" if is_paused else "Resumed")
        await update_panel()

    elif data == "add_route":
        admin_wizard.clear()
        admin_wizard["step"] = "source"
        await event.answer()
        await update_panel(
            text=(
                "**ADD ROUTE (1/2)**\n\n"
                "Pick your **Source Channel** below.\n"
                "_(Or paste the channel ID / post link if not listed.)_"
            ),
            buttons=[[Button.inline("✖ Cancel", b"cancel_wizard")]],
        )
        temp_msg = await bot_client.send_message(
            ADMIN_ID,
            "Tap below to select Source Channel:",
            buttons=make_channel_picker_keyboard(button_id=101, admin_only=False),
        )
        admin_wizard["kb_msg_id"] = temp_msg.id

    elif data == "cancel_wizard":
        kb_id = admin_wizard.get("kb_msg_id")
        if kb_id:
            try:
                await bot_client.delete_messages(ADMIN_ID, kb_id)
            except Exception:
                pass
        admin_wizard.clear()
        await bot_client.send_message(
            ADMIN_ID, "Cancelled.", buttons=ReplyKeyboardHide()
        )
        await event.answer("Cancelled")
        await update_panel()

    elif data == "list_routes":
        routes = list(routes_col.find().sort("created_at", 1))
        if not routes:
            await event.answer()
            await update_panel(
                text="**ROUTES QUEUE**\n\nNo routes added yet.",
                buttons=[[Button.inline("⬅ Back", b"refresh")]],
            )
            return

        lines = ["**ROUTES QUEUE**\n"]
        btns = []
        for idx, r in enumerate(routes, 1):
            st = r.get("status", "pending")
            ico = {"active": "🟢", "pending": "⏳", "paused": "🟡", "completed": "✅"}.get(st, "⚪")
            lines.append(
                f"{idx}. {ico} `{r['source_title']}` -> `{r['target_title']}` "
                f"({r.get('total_uploaded', 0)} done)"
            )
            btns.append([Button.inline(f"{idx}. {r['source_title'][:22]}", f"route:{r['_id']}".encode())])
        btns.append([Button.inline("⬅ Back", b"refresh")])
        await event.answer()
        await update_panel(text="\n".join(lines), buttons=btns)

    elif data.startswith("route:"):
        rid = data.split(":", 1)[1]
        r = routes_col.find_one({"_id": rid})
        if not r:
            await event.answer("Not found")
            return
        st = r.get("status")
        txt = (
            f"**ROUTE DETAILS**\n\n"
            f"• **Source:** `{r['source_title']}`\n"
            f"• **Target:** `{r['target_title']}`\n"
            f"• **Status:** {st}\n"
            f"• **Uploaded:** {r.get('total_uploaded', 0)}\n"
            f"• **Skipped:** {r.get('skipped_count', 0)}\n"
            f"• **Last ID:** {r.get('last_message_id', 0)}"
        )
        btns = []
        if st in ("active", "pending"):
            btns.append([Button.inline("⏸ Pause Route", f"rpause:{rid}".encode())])
        elif st == "paused":
            btns.append([Button.inline("▶ Resume Route", f"rresume:{rid}".encode())])
        btns.append([Button.inline("🗑 Delete Route", f"rdel:{rid}".encode())])
        btns.append([Button.inline("⬅ Back", b"list_routes")])
        await event.answer()
        await update_panel(text=txt, buttons=btns)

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

    elif data.startswith("rdel:"):
        rid = data.split(":", 1)[1]
        routes_col.delete_one({"_id": rid})
        await event.answer("Route deleted")
        await update_panel()

    elif data == "list_skipped":
        logs = list(skipped_col.find().sort("ts", -1).limit(5))
        if not logs:
            txt = "**SKIPPED VIDEOS**\n\nNone yet."
        else:
            lines = ["**SKIPPED VIDEOS (Last 5)**\n"]
            for l in logs:
                lines.append(f"• `#{l['message_id']}` — {l['reason']}")
            txt = "\n".join(lines)
        await event.answer()
        await update_panel(text=txt, buttons=[[Button.inline("⬅ Back", b"refresh")]])


@bot_client.on(events.NewMessage)
async def handle_wizard_input(event):
    if event.sender_id != ADMIN_ID:
        return
    if event.raw_text == "/start":
        return
    if "step" not in admin_wizard:
        return

    step = admin_wizard["step"]
    chosen_id = None

    # Handle native request_peer action
    if event.message and event.message.action and isinstance(event.message.action, MessageActionRequestedPeer):
        peers = getattr(event.message.action, "peers", [])
        if peers:
            peer = peers[0]
            raw_id = getattr(peer, "channel_id", None) or getattr(peer, "chat_id", None)
            if raw_id:
                chosen_id = int(f"-100{raw_id}") if not str(raw_id).startswith("-100") else int(raw_id)

    # Fallback: manual ID / link input
    if chosen_id is None and event.raw_text:
        chosen_id = parse_chat_input(event.raw_text)

    # Delete user/service message & previous helper keyboard prompt
    try:
        await event.delete()
    except Exception:
        pass
    kb_id = admin_wizard.get("kb_msg_id")
    if kb_id:
        try:
            await bot_client.delete_messages(ADMIN_ID, kb_id)
        except Exception:
            pass

    if chosen_id is None:
        return

    try:
        chat_id, title = await resolve_channel_info(chosen_id)
    except Exception as e:
        await send_alert(f"⚠️ Cannot access channel: {e}")
        admin_wizard.clear()
        await update_panel()
        return

    if step == "source":
        admin_wizard["source_id"] = chat_id
        admin_wizard["source_title"] = title
        admin_wizard["step"] = "target"
        await update_panel(
            text=(
                "**ADD ROUTE (2/2)**\n\n"
                f"Source: `{title}`\n"
                "Now pick your **Destination Channel** (Admin required)."
            ),
            buttons=[[Button.inline("✖ Cancel", b"cancel_wizard")]],
        )
        temp_msg = await bot_client.send_message(
            ADMIN_ID,
            "Tap below to select Destination Channel:",
            buttons=make_channel_picker_keyboard(button_id=102, admin_only=True),
        )
        admin_wizard["kb_msg_id"] = temp_msg.id

    elif step == "target":
        src_id = admin_wizard["source_id"]
        src_title = admin_wizard["source_title"]
        rid = f"{src_id}_to_{chat_id}"

        if routes_col.find_one({"_id": rid}):
            await send_alert(f"⚠️ Route already exists: {src_title} -> {title}")
        else:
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
                    "created_at": time.time(),
                }
            )
        admin_wizard.clear()
        done_msg = await bot_client.send_message(
            ADMIN_ID, "Route saved.", buttons=ReplyKeyboardHide()
        )
        try:
            await done_msg.delete()
        except Exception:
            pass
        await update_panel()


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
            print(f"Previous instance active. Waiting {wait_s}s to avoid session overlap...")
            await asyncio.sleep(wait_s)


# --- Single-Worker Finish-First Engine ---
async def cloner_worker():
    global last_sync_ts, current_transfer_label, is_paused
    is_paused = get_system_state().get("is_paused", False)

    uploaded_in_batch = 0
    flood_hits = 0

    while True:
        try:
            if is_paused:
                current_transfer_label = "Paused"
                await asyncio.sleep(5)
                continue

            # Pick active route or promote next pending route (Finish-First)
            route = routes_col.find_one({"status": "active"})
            if not route:
                next_route = routes_col.find_one({"status": "pending"}, sort=[("created_at", 1)])
                if next_route:
                    routes_col.update_one({"_id": next_route["_id"]}, {"$set": {"status": "active"}})
                    route = routes_col.find_one({"_id": next_route["_id"]})
                else:
                    current_transfer_label = "Idle (no active route)"
                    await asyncio.sleep(10)
                    continue

            rid = route["_id"]
            src_id = route["source_id"]
            tgt_id = route["target_id"]
            last_id = route.get("last_message_id", 0)

            found_any = False
            async for message in user_client.iter_messages(src_id, min_id=last_id, reverse=True):
                if is_paused:
                    break
                # Check if route was paused/deleted externally
                live_route = routes_col.find_one({"_id": rid})
                if not live_route or live_route.get("status") != "active":
                    break

                found_any = True

                # Only real videos
                if not is_real_video(message):
                    routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": message.id}})
                    continue

                # Daily cap check
                if get_daily_count() >= DAILY_CAP:
                    current_transfer_label = "Daily cap reached"
                    await send_alert(f"⏸ Daily limit reached ({DAILY_CAP}/{DAILY_CAP}). Resumes tomorrow UTC.")
                    today = get_today_str()
                    while get_today_str() == today and not is_paused:
                        await asyncio.sleep(600)
                    continue

                # File size check
                file_size = message.file.size if message.file else 0
                if file_size > MAX_FILE_SIZE_BYTES:
                    mb = file_size / (1024 * 1024)
                    add_skipped(rid, message.id, f"too_large_{mb:.0f}MB")
                    routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": message.id}})
                    continue

                # Metadata & duplicate check
                attrs, duration = get_video_attributes(message)
                fp = make_fingerprint(rid, file_size, duration)
                if hashes_col.find_one({"_id": fp}):
                    add_skipped(rid, message.id, "duplicate")
                    routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": message.id}})
                    continue

                video_path = None
                thumb_path = None
                try:
                    current_transfer_label = f"Downloading #{message.id}"
                    clean_video_name = os.path.join(DOWNLOAD_DIR, f"video_{message.id}.mp4")

                    video_path = await asyncio.wait_for(
                        message.download_media(file=clean_video_name),
                        timeout=TRANSFER_TIMEOUT_SEC,
                    )
                    if not video_path:
                        add_skipped(rid, message.id, "download_failed")
                        routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": message.id}})
                        continue

                    # Optional thumbnail
                    try:
                        thumb_target = os.path.join(DOWNLOAD_DIR, f"thumb_{message.id}.jpg")
                        thumb_path = await asyncio.wait_for(
                            message.download_media(file=thumb_target, thumb=-1),
                            timeout=60,
                        )
                    except Exception:
                        thumb_path = None

                    current_transfer_label = f"Uploading #{message.id}"
                    await asyncio.wait_for(
                        user_client.send_file(
                            tgt_id,
                            video_path,
                            caption="",
                            thumb=thumb_path if thumb_path else None,
                            attributes=attrs,
                            supports_streaming=True,
                        ),
                        timeout=TRANSFER_TIMEOUT_SEC,
                    )

                    # Save progress & fingerprint immediately
                    hashes_col.insert_one({"_id": fp, "route_id": rid, "msg_id": message.id})
                    routes_col.update_one(
                        {"_id": rid},
                        {"$set": {"last_message_id": message.id}, "$inc": {"total_uploaded": 1}},
                    )
                    inc_daily_count()
                    last_sync_ts = time.time()
                    uploaded_in_batch += 1
                    flood_hits = 0
                    current_transfer_label = "Waiting"

                    await asyncio.sleep(random.randint(6, 14))

                    if uploaded_in_batch >= BATCH_SIZE:
                        current_transfer_label = "Batch cooldown"
                        uploaded_in_batch = 0
                        await asyncio.sleep(BATCH_COOLDOWN_SEC)

                except asyncio.TimeoutError:
                    add_skipped(rid, message.id, "timeout")
                    routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": message.id}})

                except FloodWaitError as e:
                    flood_hits += 1
                    wait_sec = (e.seconds + 10) * min(flood_hits, 3)
                    current_transfer_label = f"FloodWait {wait_sec}s"
                    if wait_sec >= 600:
                        await send_alert(f"⚠️ FloodWait alert: sleeping {wait_sec // 60} min. Last ID: {last_id}")
                    await asyncio.sleep(wait_sec)

                except (ChannelPrivateError, ChatWriteForbiddenError) as crit_err:
                    routes_col.update_one({"_id": rid}, {"$set": {"status": "paused"}})
                    await send_alert(
                        f"🚨 Alert: {type(crit_err).__name__}. Route paused. Last ID: {last_id}."
                    )
                    break

                except (MessageIdInvalidError, FileReferenceExpiredError) as ref_err:
                    add_skipped(rid, message.id, type(ref_err).__name__)
                    routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": message.id}})

                except Exception as err:
                    add_skipped(rid, message.id, str(err))
                    routes_col.update_one({"_id": rid}, {"$set": {"last_message_id": message.id}})
                    await asyncio.sleep(5)

                finally:
                    safe_remove(video_path)
                    safe_remove(thumb_path)

            # Check if route finished naturally
            live_after = routes_col.find_one({"_id": rid})
            if live_after and live_after.get("status") == "active" and not is_paused and not found_any:
                routes_col.update_one({"_id": rid}, {"$set": {"status": "completed"}})
                await send_alert(
                    f"✅ Done: {live_after['source_title']} -> {live_after['target_title']} | "
                    f"Uploaded: {live_after.get('total_uploaded', 0)} | "
                    f"Skipped: {live_after.get('skipped_count', 0)}"
                )

            await asyncio.sleep(5)

        except Exception as outer_err:
            print(f"Worker error: {outer_err}")
            await asyncio.sleep(15)


async def main():
    clean_temp_dir()
    await wait_for_previous_instance()
    await user_client.start()
    await bot_client.start(bot_token=BOT_TOKEN)
    print("Both Userbot and Admin Bot started.")

    asyncio.create_task(heartbeat_loop())
    asyncio.create_task(cloner_worker())

    await bot_client.run_until_disconnected()


if __name__ == "__main__":
    threading.Thread(target=run_flask, daemon=True).start()
    loop.run_until_complete(main())
