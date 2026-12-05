import asyncio
import base64
import json
import os
import re
import time
from collections import deque
from datetime import datetime
from threading import Thread
from urllib.parse import urlparse

from flask import Flask, jsonify, make_response, request

try:
    from telethon import TelegramClient, functions
    from telethon.errors import (
        FloodWaitError,
        InviteHashExpiredError,
        InviteHashInvalidError,
        PhoneCodeEmptyError,
        PhoneCodeExpiredError,
        PhoneCodeInvalidError,
        PhoneNumberInvalidError,
        SessionPasswordNeededError,
        UserAlreadyParticipantError,
    )
    from telethon.sessions import StringSession
except Exception as tele_err:
    TelegramClient = None
    functions = None
    StringSession = None
    SessionPasswordNeededError = Exception
    UserAlreadyParticipantError = Exception
    InviteHashExpiredError = Exception
    InviteHashInvalidError = Exception
    FloodWaitError = Exception
    PhoneCodeEmptyError = Exception
    PhoneCodeExpiredError = Exception
    PhoneCodeInvalidError = Exception
    PhoneNumberInvalidError = Exception
    _TELETHON_IMPORT_ERR = str(tele_err)
else:
    _TELETHON_IMPORT_ERR = ""

try:
    import psutil
except Exception:
    psutil = None

PORT = int(os.environ.get("PORT", 8080))
DEFAULT_API_ID = int(os.environ.get("TG_API_ID") or 28039994)
DEFAULT_API_HASH = (os.environ.get("TG_API_HASH") or "00877cdcd706564a4de6abf7f7d64349").strip()


def _resolve_state_dir():
    preferred = (os.environ.get("TG_PANEL_STATE_DIR") or "").strip()
    candidates = [d for d in (preferred, "/tmp/tg_panel_state", ".") if d]
    for d in candidates:
        try:
            os.makedirs(d, exist_ok=True)
            test_path = os.path.join(d, ".write_test")
            with open(test_path, "w", encoding="utf-8") as tf:
                tf.write("ok")
            os.remove(test_path)
            return d
        except Exception:
            continue
    return "."


STATE_DIR = _resolve_state_dir()


def _state_path(filename):
    return os.path.join(STATE_DIR, filename)


SESSIONS_FILE = _state_path("tg_sessions.json")
JOBS_FILE = _state_path("tg_jobs.json")
GROUPS_CACHE_FILE = _state_path("tg_groups_cache.json")

MAX_TARGETS_PER_JOB = 10
SERVER_LOG_LIMIT = 250

KICK_KEYWORDS = (
    "session_revoked",
    "auth_key_unregistered",
    "auth_key_duplicated",
    "session expired",
    "session_expired",
    "user_deactivated",
    "user_deactivated_ban",
)

app = Flask(__name__)

accounts = []
active_acc_key = ""

groups_by_acc = {}
jobs = []
clients_by_acc = {}
pending_auth_by_acc = {}
acc_conn_locks = {}
acc_send_locks = {}
peer_cache_by_acc = {}

server_logs = deque(maxlen=SERVER_LOG_LIMIT)

job_seq = 100
event_seq = 1
_refreshing_keys = set()
_last_jobs_save = 0.0

state = {
    "ping": "12 ms",
    "cpu": "4",
    "ram": "18",
    "auth_msg": "آماده ورود شماره تلگرام",
    "phone": "",
    "need_2fa": False,
    "healer_status": "مستقل روی سرور",
    "tg_connected": False,
    "kicked_out": False,
    "event_notice": "",
}

bot_loop = None


@app.after_request
def add_cors_headers(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/<path:subpath>", methods=["OPTIONS"])
def handle_options(subpath):
    return make_response("", 204)


def now_str():
    return datetime.now().strftime("%H:%M:%S")


def push_server_log(level, msg):
    line = f"[{now_str()}] [{level}] {msg}"
    server_logs.append(line)


def get_creds_from_request():
    raw_id = (request.args.get("api_id") or "").strip()
    raw_hash = (request.args.get("api_hash") or "").strip()
    try:
        api_id = int(raw_id) if raw_id.isdigit() else DEFAULT_API_ID
    except Exception:
        api_id = DEFAULT_API_ID
    api_hash = raw_hash if len(raw_hash) >= 16 else DEFAULT_API_HASH
    return api_id, api_hash


def sample_system_metrics():
    active_jobs = sum(1 for j in jobs if j.get("running"))
    base_jitter = int(abs((time.perf_counter() * 17) % 7)) - 3
    cpu_val = None
    ram_val = None

    if psutil:
        try:
            raw_cpu = float(psutil.cpu_percent(interval=None))
            cpu_val = round(raw_cpu + (active_jobs * 1.4) + (base_jitter * 0.6), 1)
            cpu_val = max(1.2, min(99.0, cpu_val))
        except Exception:
            cpu_val = None
        try:
            raw_ram = float(psutil.virtual_memory().percent)
            ram_val = round(max(1.0, min(99.0, raw_ram)), 1)
        except Exception:
            ram_val = None

    if cpu_val is None:
        cpu_val = round(max(2.0, min(88.0, 6.5 + active_jobs * 3.2 + base_jitter)), 1)
    if ram_val is None:
        ram_val = round(max(5.0, min(92.0, 22.0 + len(jobs) * 0.8 + (base_jitter * 0.5))), 1)

    state["cpu"] = f"{cpu_val:g}"
    state["ram"] = f"{ram_val:g}"


def get_conn_lock(acc_key):
    if acc_key not in acc_conn_locks:
        acc_conn_locks[acc_key] = asyncio.Lock()
    return acc_conn_locks[acc_key]


def get_send_lock(acc_key):
    if acc_key not in acc_send_locks:
        acc_send_locks[acc_key] = asyncio.Lock()
    return acc_send_locks[acc_key]


def emit_event(notice_text=""):
    global event_seq
    event_seq += 1
    if notice_text:
        state["event_notice"] = notice_text
    return event_seq


def norm_acc_key(val):
    s = str(val or "").strip().replace("\u200f", "").replace("\u200e", "")
    s = re.sub(r"[^\d+A-Za-z_-]", "", s)
    return s


def normalize_phone(raw_phone):
    p = str(raw_phone or "").strip().replace(" ", "").replace("-", "")
    if p.startswith("00"):
        p = "+" + p[2:]
    elif p.startswith("09") and len(p) == 11:
        p = "+98" + p[1:]
    elif p and not p.startswith("+") and p.isdigit():
        p = "+" + p
    return p


def get_active_account():
    global active_acc_key
    if active_acc_key:
        for a in accounts:
            if a.get("key") == active_acc_key:
                return a
    if accounts:
        active_acc_key = accounts[0]["key"]
        return accounts[0]
    return None


def resolve_acc_key(raw_key=""):
    k = norm_acc_key(raw_key)
    if k:
        for a in accounts:
            if a.get("key") == k or norm_acc_key(a.get("phone")) == k:
                return a["key"]
        return k
    act = get_active_account()
    return act["key"] if act else "default"


def get_acc_label(acc_key):
    for a in accounts:
        if a.get("key") == acc_key:
            return a.get("name") or a.get("phone") or acc_key
    return acc_key or "اکانت"


def add_log(job, text):
    logs = job.get("logs")
    if not isinstance(logs, list):
        logs = []
    line = f"[{now_str()}] {text}"
    logs.append(line)
    job["logs"] = logs[-25:]
    push_server_log("JOB#" + str(job.get("id", "")), text)


def parse_multi_texts(raw_val):
    if isinstance(raw_val, list):
        return [str(x).strip() for x in raw_val if str(x).strip()]
    s = str(raw_val or "").strip()
    if not s:
        return []
    if s.startswith("["):
        try:
            arr = json.loads(s)
            if isinstance(arr, list):
                return [str(x).strip() for x in arr if str(x).strip()]
        except Exception:
            pass
    parts = [p.strip() for p in re.split(r"\n?\|\|\|\n?", s) if p.strip()]
    return parts if parts else [s]


def parse_delay_seconds(raw_sec, raw_ms=None):
    if raw_sec is not None and str(raw_sec).strip() != "":
        try:
            val = float(str(raw_sec).strip())
            if val > 0:
                return max(0.2, min(3600.0, val))
        except Exception:
            pass
    if raw_ms is not None and str(raw_ms).strip() != "":
        try:
            ms_val = float(str(raw_ms).strip())
            if ms_val > 0:
                return max(0.2, min(3600.0, ms_val / 1000.0))
        except Exception:
            pass
    return 2.0


def _atomic_write_json(filepath, data):
    tmp = filepath + ".tmp"
    bak = filepath + ".bak"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        if os.path.exists(filepath):
            try:
                with open(filepath, "r", encoding="utf-8") as src, open(bak, "w", encoding="utf-8") as dst:
                    dst.write(src.read())
            except Exception:
                pass
        os.replace(tmp, filepath)
    except Exception:
        try:
            with open(filepath, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        except Exception:
            pass


def _read_json_with_fallback(filepath, default_val):
    for cand in (filepath, filepath + ".bak"):
        if os.path.exists(cand):
            try:
                with open(cand, "r", encoding="utf-8") as f:
                    parsed = json.load(f)
                    if parsed is not None:
                        return parsed
            except Exception:
                continue
    return default_val


def save_sessions():
    payload = {
        "active_acc_key": active_acc_key,
        "accounts": [
            {
                "key": a.get("key", ""),
                "phone": a.get("phone", ""),
                "name": a.get("name", ""),
                "avatar": a.get("avatar", ""),
                "session": a.get("session", ""),
                "api_id": a.get("api_id", DEFAULT_API_ID),
                "api_hash": a.get("api_hash", DEFAULT_API_HASH),
            }
            for a in accounts
            if a.get("session")
        ],
    }
    _atomic_write_json(SESSIONS_FILE, payload)


def load_sessions():
    global active_acc_key
    loaded = []
    data = _read_json_with_fallback(SESSIONS_FILE, {})
    if isinstance(data, dict):
        active_acc_key = norm_acc_key(data.get("active_acc_key") or "")
        for item in data.get("accounts") or []:
            if not isinstance(item, dict):
                continue
            sess = str(item.get("session") or "").strip()
            phone = str(item.get("phone") or "").strip()
            key = norm_acc_key(item.get("key") or phone)
            if key and sess:
                loaded.append({
                    "key": key,
                    "phone": phone or key,
                    "name": str(item.get("name") or phone or key),
                    "avatar": str(item.get("avatar") or ""),
                    "session": sess,
                    "api_id": int(item.get("api_id") or DEFAULT_API_ID),
                    "api_hash": str(item.get("api_hash") or DEFAULT_API_HASH),
                    "connected": False,
                    "kicked": False,
                })
    if not active_acc_key and loaded:
        active_acc_key = loaded[0]["key"]
    return loaded


def save_jobs(force=False):
    global _last_jobs_save
    now_m = time.monotonic()
    if not force and (now_m - _last_jobs_save) < 2.0:
        return
    _last_jobs_save = now_m
    _atomic_write_json(JOBS_FILE, jobs)


def load_jobs():
    global job_seq
    cleaned = []
    max_num = 100
    default_key = resolve_acc_key("")
    arr = _read_json_with_fallback(JOBS_FILE, [])
    if isinstance(arr, list):
        for j in arr:
            if not isinstance(j, dict):
                continue
            jid_str = str(j.get("id") or "").strip()
            if jid_str.isdigit() and int(jid_str) > max_num:
                max_num = int(jid_str)
            mode = j.get("mode") if j.get("mode") in ("spam", "forward", "reply") else "spam"
            j["mode"] = mode
            j["acc_key"] = norm_acc_key(j.get("acc_key") or "") or default_key
            j["targets"] = (j.get("targets") or [])[:MAX_TARGETS_PER_JOB]
            texts = parse_multi_texts(j.get("texts") or j.get("payload") or "")
            j["texts"] = texts
            j["payload"] = texts[0] if texts else str(j.get("payload") or "")
            j.setdefault("text_idx", 0)
            j.setdefault("t_idx", 0)
            j.setdefault("sent_burst", 0)

            delay_sec = parse_delay_seconds(j.get("delay_sec"), j.get("speed_ms"))
            j["delay_sec"] = delay_sec
            j["speed_ms"] = int(round(delay_sec * 1000))
            j.setdefault("last_step_ms", 0)
            j.setdefault("effective_delay_ms", int(round(delay_sec * 1000)))

            max_c = max(0, int(j.get("max_count") or 0))
            j["max_count"] = max_c
            ok_c = max(0, int(j.get("ok") or 0))
            j["ok"] = ok_c
            fail_c = max(0, int(j.get("fail") or 0))
            j["fail"] = fail_c
            j["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0

            j.setdefault("heal_state", "running-server" if j.get("running") else "paused")
            j.setdefault("last_error", "")
            j.setdefault("logs", [])
            if j.get("running"):
                add_log(j, f"RESUME -> ادامه مستقیم روی سرور (هر {delay_sec:g} ثانیه)")
            cleaned.append(j)
    job_seq = max(max_num, 100 + len(cleaned))
    return cleaned


def save_groups_cache():
    _atomic_write_json(GROUPS_CACHE_FILE, groups_by_acc)


def load_groups_cache():
    data = _read_json_with_fallback(GROUPS_CACHE_FILE, {})
    return data if isinstance(data, dict) else {}


def parse_tg_target(raw):
    if isinstance(raw, (list, tuple, dict)):
        raw = raw[0] if isinstance(raw, (list, tuple)) and raw else ""
    s = str(raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return ""
    if s.lstrip("-").isdigit():
        return int(s)
    if s.startswith("@"):
        return s[1:].strip()
    if "t.me/" in s or "telegram.me/" in s or "telegram.dog/" in s:
        url = s if s.startswith("http") else "https://" + s
        try:
            parsed = urlparse(url)
            parts = [p for p in parsed.path.split("/") if p]
            if not parts:
                return ""
            if parts[0] == "s" and len(parts) >= 2:
                parts = parts[1:]
            if parts[0].startswith("+") or parts[0] == "joinchat":
                return url
            if parts[0] == "c" and len(parts) >= 2 and parts[1].isdigit():
                return int(f"-100{parts[1]}")
            if len(parts) >= 2 and parts[-1].isdigit():
                return parts[0]
            return parts[0]
        except Exception:
            pass
    return s


def parse_tg_link(link_raw):
    s = str(link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    url = s if s.startswith("http") else "https://" + s
    try:
        parsed = urlparse(url)
        parts = [p for p in parsed.path.split("/") if p]
        if parts and parts[0] == "s":
            parts = parts[1:]
        if len(parts) >= 3 and parts[0] == "c" and parts[1].isdigit() and parts[2].isdigit():
            return int(f"-100{parts[1]}"), int(parts[2]), s
        if len(parts) >= 2 and parts[-1].isdigit():
            return parts[0].lstrip("@"), int(parts[-1]), s
    except Exception:
        pass
    return "", 0, s


def parse_tg_invite_link(link_raw):
    s = str(link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return "", ""
    if s.startswith("@"):
        return "username", s[1:].strip()
    url = s if s.startswith("http") else "https://" + s
    try:
        parsed = urlparse(url)
        parts = [p for p in parsed.path.split("/") if p]
        if not parts:
            return "", ""
        if parts[0] == "s" and len(parts) >= 2:
            parts = parts[1:]
        if parts[0].startswith("+"):
            return "hash", parts[0][1:].strip()
        if parts[0] == "joinchat" and len(parts) >= 2:
            return "hash", parts[1].strip()
        if parts[0] not in ("c", "addstickers", "proxy", "socks"):
            return "username", parts[0].lstrip("@").strip()
    except Exception:
        pass
    if re.fullmatch(r"[A-Za-z0-9_]{4,64}", s):
        return "username", s
    return "", ""


def extract_message_content(msg_obj):
    if not msg_obj:
        return ""
    txt = (getattr(msg_obj, "message", None) or getattr(msg_obj, "text", None) or "").strip()
    if txt:
        return txt
    media = getattr(msg_obj, "media", None)
    if media is not None:
        if getattr(msg_obj, "photo", None):
            return "[عکس]"
        if getattr(msg_obj, "video", None):
            return "[ویدیو]"
        if getattr(msg_obj, "voice", None):
            return "[پیام صوتی]"
        if getattr(msg_obj, "audio", None):
            return "[فایل صوتی]"
        if getattr(msg_obj, "sticker", None):
            emoji = getattr(msg_obj, "file", None)
            em = getattr(emoji, "emoji", "") if emoji else ""
            return f"[استیکر {em}]".strip()
        if getattr(msg_obj, "document", None):
            fname = getattr(msg_obj, "file", None)
            name = getattr(fname, "name", "") if fname else ""
            return f"[فایل: {name}]" if name else "[فایل]"
        return "[رسانه / محتوای غیرمتنی]"
    return ""


def is_kicked_error(err):
    txt = str(err or "").lower()
    return any(k in txt for k in KICK_KEYWORDS)


def mark_account_kicked(acc_key, reason="اکانت از سشن تلگرام خارج شد."):
    for a in accounts:
        if a.get("key") == acc_key:
            a["connected"] = False
            a["kicked"] = True
            a["session"] = ""
    clients_by_acc.pop(acc_key, None)
    peer_cache_by_acc.pop(acc_key, None)
    save_sessions()
    push_server_log("AUTH", f"اکانت {acc_key} از سشن تلگرام خارج شد: {reason}")

    if acc_key == active_acc_key:
        state["tg_connected"] = False
        state["kicked_out"] = True
        state["healer_status"] = "خارج شده از اکانت"
        state["auth_msg"] = f"خروج از اکانت تشخیص داده شد: {reason}"
    emit_event("وضعیت اکانت تغییر کرد")


def is_acc_ready(acc_key):
    c_info = clients_by_acc.get(acc_key)
    if not c_info or not c_info.get("ready") or c_info.get("client") is None:
        return False
    for a in accounts:
        if a.get("key") == acc_key and a.get("kicked"):
            return False
    return True


def get_acc_client(acc_key):
    c_info = clients_by_acc.get(acc_key)
    return c_info.get("client") if c_info else None


async def resolve_peer_entity(acc_key, client, raw_target):
    parsed = parse_tg_target(raw_target)
    if parsed == "":
        raise ValueError("مقصد نامعتبر است.")

    cache = peer_cache_by_acc.setdefault(acc_key, {})
    cache_key = str(parsed)
    if cache_key in cache:
        return cache[cache_key]

    try:
        ent = await asyncio.wait_for(client.get_entity(parsed), timeout=8)
        cache[cache_key] = ent
        return ent
    except Exception:
        if not cache.get("_dialogs_warmed"):
            try:
                await asyncio.wait_for(client.get_dialogs(limit=120), timeout=8)
                cache["_dialogs_warmed"] = True
                ent = await asyncio.wait_for(client.get_entity(parsed), timeout=8)
                cache[cache_key] = ent
                return ent
            except Exception:
                pass
        return parsed


def run_async(coro, timeout=35):
    if bot_loop and not bot_loop.is_closed():
        try:
            fut = asyncio.run_coroutine_threadsafe(coro, bot_loop)
            return fut.result(timeout=timeout)
        except Exception as e:
            return {"ok": False, "msg": f"خطای اجرای سرور: {type(e).__name__}: {e}"}
    return {"ok": False, "msg": "حلقه سرور هنوز آماده نیست."}


def schedule_bg(coro):
    if bot_loop and not bot_loop.is_closed():
        try:
            return asyncio.run_coroutine_threadsafe(coro, bot_loop)
        except Exception:
            return None
    return None


def pick_next_job_text(job):
    texts = parse_multi_texts(job.get("texts") or job.get("payload") or "")
    if not texts:
        return str(job.get("payload") or "")
    idx = int(job.get("text_idx") or 0) % len(texts)
    chosen = texts[idx]
    job["text_idx"] = (idx + 1) % len(texts)
    job["payload"] = chosen
    return chosen


async def try_fetch_avatar_data_url(client, me, fallback=""):
    if not client or not me:
        return fallback
    try:
        raw_bytes = await asyncio.wait_for(client.download_profile_photo(me, file=bytes), timeout=5)
        if isinstance(raw_bytes, (bytes, bytearray)) and len(raw_bytes) > 32:
            b64 = base64.b64encode(bytes(raw_bytes)).decode("ascii")
            return f"data:image/jpeg;base64,{b64}"
    except Exception:
        pass
    return fallback


async def refresh_groups(acc_key="", force_alive=True, kind="all"):
    target_key = resolve_acc_key(acc_key)
    if target_key in _refreshing_keys:
        existing = groups_by_acc.get(target_key, [])
        if kind == "group":
            return [x for x in existing if x.get("kind") == "group"]
        if kind == "private":
            return [x for x in existing if x.get("kind") == "private"]
        return existing

    _refreshing_keys.add(target_key)
    try:
        if force_alive and not is_acc_ready(target_key):
            acc_obj = next((a for a in accounts if a.get("key") == target_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)

        c = get_acc_client(target_key)
        if not c:
            existing = groups_by_acc.get(target_key, [])
            if kind == "group":
                return [x for x in existing if x.get("kind") == "group"]
            if kind == "private":
                return [x for x in existing if x.get("kind") == "private"]
            return existing

        dialogs = await asyncio.wait_for(c.get_dialogs(limit=150), timeout=8)
        items = []
        seen = set()
        cache = peer_cache_by_acc.setdefault(target_key, {})
        for d in dialogs:
            did = str(d.id)
            if d.entity is not None:
                cache[did] = d.entity
            if did in seen:
                continue
            seen.add(did)
            dkind = "group" if (d.is_group or d.is_channel) else "private"
            items.append({
                "id": did,
                "name": str(d.name or d.title or did),
                "kind": dkind,
            })
        cache["_dialogs_warmed"] = True

        if items:
            groups_by_acc[target_key] = items
            save_groups_cache()
            push_server_log("CHATS", f"دریافت {len(items)} چت تلگرام برای {get_acc_label(target_key)}")
    except Exception as e:
        if is_kicked_error(e):
            mark_account_kicked(target_key, str(e)[:80])
    finally:
        _refreshing_keys.discard(target_key)

    all_items = groups_by_acc.get(target_key, [])
    if kind == "group":
        return [x for x in all_items if x.get("kind") == "group"]
    if kind == "private":
        return [x for x in all_items if x.get("kind") == "private"]
    return all_items


async def connect_single_account(acc_obj, force_new=False):
    acc_key = acc_obj["key"]
    if not TelegramClient or not StringSession:
        return False
    sess = (acc_obj.get("session") or "").strip()
    if not sess and not force_new:
        return False

    api_id = int(acc_obj.get("api_id") or DEFAULT_API_ID)
    api_hash = (acc_obj.get("api_hash") or DEFAULT_API_HASH).strip()

    lock = get_conn_lock(acc_key)
    async with lock:
        if not force_new and is_acc_ready(acc_key):
            c_cur = get_acc_client(acc_key)
            if c_cur and c_cur.is_connected():
                return True

        prev = clients_by_acc.get(acc_key, {}).get("client")
        if prev is not None:
            try:
                await asyncio.wait_for(prev.disconnect(), timeout=3)
            except Exception:
                pass

        for attempt in range(2):
            try:
                c = TelegramClient(StringSession(sess), api_id, api_hash)
                t0 = time.perf_counter()
                await asyncio.wait_for(c.connect(), timeout=15)
                if sess:
                    if not await asyncio.wait_for(c.is_user_authorized(), timeout=10):
                        mark_account_kicked(acc_key, "نشست تلگرام منقضی یا لغو شده است")
                        return False
                    me = await asyncio.wait_for(c.get_me(), timeout=10)
                    if me:
                        full_name = f"{me.first_name or ''} {me.last_name or ''}".strip() or acc_obj.get("phone") or acc_key
                        acc_obj["name"] = full_name
                        av = await try_fetch_avatar_data_url(c, me, fallback=acc_obj.get("avatar", ""))
                        if av:
                            acc_obj["avatar"] = av

                acc_obj["connected"] = True
                acc_obj["kicked"] = False
                clients_by_acc[acc_key] = {"client": c, "ready": bool(sess)}
                if acc_key == active_acc_key:
                    state["ping"] = f"{int((time.perf_counter() - t0) * 1000)} ms"
                    state["kicked_out"] = False
                    state["tg_connected"] = bool(sess)
                    state["healer_status"] = "متصل مستقل روی سرور" if sess else "در انتظار ورود"
                if sess:
                    save_sessions()
                    push_server_log("CONN", f"اکانت {acc_obj.get('name') or acc_key} به تلگرام وصل شد")
                    if not groups_by_acc.get(acc_key):
                        asyncio.create_task(refresh_groups(acc_key, force_alive=False))
                return True
            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(acc_key, str(e)[:80])
                    return False
                push_server_log("CONN", f"تلاش {attempt + 1} اتصال {acc_key} ناموفق: {str(e)[:70]}")
                if attempt == 0:
                    await asyncio.sleep(0.4)
                    continue
                return False
        return False


async def ensure_accounts_connected():
    if not TelegramClient or not StringSession:
        return
    for a in list(accounts):
        if a.get("session") and not a.get("kicked") and not is_acc_ready(a["key"]):
            await connect_single_account(a)


async def do_send_code(raw_phone, api_id=DEFAULT_API_ID, api_hash=DEFAULT_API_HASH):
    global active_acc_key
    phone = normalize_phone(raw_phone)
    if not phone:
        msg = "شماره تلفن تلگرام معتبر نیست."
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}

    acc_key = norm_acc_key(phone) or f"acc_{len(accounts)+1}"
    active_acc_key = acc_key
    state["phone"] = phone
    state["need_2fa"] = False
    state["kicked_out"] = False
    state["auth_msg"] = f"در حال ارسال کد ورود تلگرام به {phone}..."
    push_server_log("AUTH", f"درخواست کد تلگرام برای {phone} (api_id={api_id})")

    if not any(a.get("key") == acc_key for a in accounts):
        accounts.append({
            "key": acc_key,
            "phone": phone,
            "name": phone,
            "avatar": "",
            "session": "",
            "api_id": api_id,
            "api_hash": api_hash,
            "connected": False,
            "kicked": False,
        })
    else:
        for a in accounts:
            if a.get("key") == acc_key:
                a["phone"] = phone
                a["api_id"] = api_id
                a["api_hash"] = api_hash
                a["kicked"] = False

    if not TelegramClient or not StringSession:
        msg = f"کتابخانه telethon روی سرور نصب نیست ({_TELETHON_IMPORT_ERR})."
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}

    try:
        prev = clients_by_acc.get(acc_key, {}).get("client")
        if prev is not None:
            try:
                await asyncio.wait_for(prev.disconnect(), timeout=4)
            except Exception:
                pass

        c = TelegramClient(StringSession(), api_id, api_hash)
        clients_by_acc[acc_key] = {"client": c, "ready": False}
        await asyncio.wait_for(c.connect(), timeout=20)
        sent = await asyncio.wait_for(c.send_code_request(phone), timeout=20)

        code_type = type(getattr(sent, "type", None)).__name__
        pending_auth_by_acc[acc_key] = {
            "phone": phone,
            "phone_code_hash": sent.phone_code_hash,
            "api_id": api_id,
            "api_hash": api_hash,
        }
        msg = f"کد تلگرام ({code_type}) به {phone} ارسال شد؛ کد ۵ رقمی را وارد کنید."
        state["auth_msg"] = msg
        push_server_log("AUTH", f"کد ورود ({code_type}) برای {phone} ارسال شد")
        return {"ok": True, "msg": msg, "phone": phone}
    except FloodWaitError as fw:
        msg = f"تلگرام محدودیت زمانی {fw.seconds} ثانیه‌ای گذاشته است."
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}
    except PhoneNumberInvalidError:
        msg = f"شماره {phone} از نظر تلگرام نامعتبر است."
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}
    except Exception as e:
        msg = f"خطا در ارسال کد تلگرام: {type(e).__name__}: {e}"
        state["auth_msg"] = msg
        push_server_log("ERR", f"خطا در ارسال کد {phone}: {type(e).__name__}: {e}")
        return {"ok": False, "msg": msg}


async def do_verify_code(code, password=""):
    global active_acc_key
    code = str(code or "").strip()
    password = str(password or "").strip()
    acc_key = active_acc_key or norm_acc_key(state.get("phone"))
    pend = pending_auth_by_acc.get(acc_key) or {}
    phone = pend.get("phone") or normalize_phone(state.get("phone", ""))
    phone_code_hash = pend.get("phone_code_hash")
    state["auth_msg"] = "در حال تأیید کد در تلگرام..."

    try:
        c = get_acc_client(acc_key)
        if not c:
            msg = "ابتدا شماره را وارد کرده و ارسال کد را بزنید."
            state["auth_msg"] = msg
            return {"ok": False, "msg": msg}

        if not c.is_connected():
            await asyncio.wait_for(c.connect(), timeout=15)

        try:
            if code:
                await asyncio.wait_for(
                    c.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash),
                    timeout=15,
                )
            elif password:
                await asyncio.wait_for(c.sign_in(password=password), timeout=15)
        except SessionPasswordNeededError:
            state["need_2fa"] = True
            if password:
                await asyncio.wait_for(c.sign_in(password=password), timeout=15)
            else:
                msg = "این اکانت رمز دومرحله‌ای (2FA) دارد؛ رمز را وارد کنید."
                state["auth_msg"] = msg
                return {"ok": True, "need_2fa": True, "msg": msg}

        sess = c.session.save()
        clients_by_acc[acc_key] = {"client": c, "ready": True}
        pending_auth_by_acc.pop(acc_key, None)
        state["need_2fa"] = False

        name = phone
        avatar_url = ""
        try:
            me = await asyncio.wait_for(c.get_me(), timeout=8)
            if me:
                full_n = f"{me.first_name or ''} {me.last_name or ''}".strip()
                if full_n:
                    name = full_n
                avatar_url = await try_fetch_avatar_data_url(c, me, fallback="")
        except Exception:
            pass

        api_id = int(pend.get("api_id") or DEFAULT_API_ID)
        api_hash = str(pend.get("api_hash") or DEFAULT_API_HASH)

        found = False
        for a in accounts:
            if a.get("key") == acc_key:
                a["phone"] = phone
                a["name"] = name
                if avatar_url:
                    a["avatar"] = avatar_url
                a["session"] = sess
                a["api_id"] = api_id
                a["api_hash"] = api_hash
                a["connected"] = True
                a["kicked"] = False
                found = True
                break
        if not found:
            accounts.append({
                "key": acc_key,
                "phone": phone,
                "name": name,
                "avatar": avatar_url,
                "session": sess,
                "api_id": api_id,
                "api_hash": api_hash,
                "connected": True,
                "kicked": False,
            })

        active_acc_key = acc_key
        save_sessions()
        state["kicked_out"] = False
        state["tg_connected"] = True
        state["healer_status"] = "متصل مستقل روی سرور"
        msg = f"اکانت {name} به سرور متصل شد."
        state["auth_msg"] = msg
        push_server_log("AUTH", f"اکانت تلگرام {name} ({phone}) متصل شد")
        asyncio.create_task(refresh_groups(acc_key, force_alive=False))
        return {"ok": True, "msg": msg}
    except (PhoneCodeInvalidError, PhoneCodeExpiredError, PhoneCodeEmptyError):
        msg = "کد ورود نامعتبر یا منقضی شده است؛ دوباره ارسال کد بزنید."
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}
    except Exception as e:
        msg = f"خطا در تأیید ورود: {type(e).__name__}: {e}"
        state["auth_msg"] = msg
        push_server_log("ERR", f"خطا در تایید ورود {phone}: {type(e).__name__}: {e}")
        return {"ok": False, "msg": msg}


async def read_tg_message_from_link(acc_key, link_raw):
    chat_ref, msg_id, clean_link = parse_tg_link(link_raw)
    if not chat_ref or msg_id <= 0:
        return {"ok": False, "msg": "لینک پیام تلگرام معتبر نیست (مثال: https://t.me/channel/123 یا https://t.me/c/123456/123)"}

    if not is_acc_ready(acc_key):
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session"):
            await connect_single_account(acc_obj)

    c = get_acc_client(acc_key)
    if not is_acc_ready(acc_key) or c is None:
        return {"ok": False, "msg": "اکانت فعال متصل نیست."}

    try:
        entity = await resolve_peer_entity(acc_key, c, chat_ref)
        title = getattr(entity, "title", None) or getattr(entity, "first_name", None) or str(chat_ref)
        chat_id_str = str(getattr(entity, "id", chat_ref))
        if getattr(entity, "broadcast", False) or getattr(entity, "megagroup", False):
            if not chat_id_str.startswith("-100"):
                chat_id_str = f"-100{chat_id_str}"

        msg_obj = await asyncio.wait_for(c.get_messages(entity, ids=int(msg_id)), timeout=8)
        if msg_obj is None:
            return {"ok": False, "msg": f"پیام #{msg_id} در «{title}» پیدا نشد."}

        found_text = extract_message_content(msg_obj)
        return {
            "ok": True,
            "chat_id": chat_id_str,
            "channel_name": str(title),
            "msg_id": int(msg_id),
            "link": clean_link,
            "source_label": f"محتوای پیام #{msg_id} از «{title}» دریافت شد",
            "text": found_text,
        }
    except Exception as e:
        return {"ok": False, "msg": f"خطا در خواندن محتوای پیام: {e}"}


async def inspect_remote_group_link(acc_key, link_raw):
    kind, val = parse_tg_invite_link(link_raw)
    if not kind or not val:
        return {"ok": False, "msg": "لینک گروه یا کانال تلگرام معتبر نیست."}

    if not is_acc_ready(acc_key):
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session"):
            await connect_single_account(acc_obj)

    c = get_acc_client(acc_key)
    if not is_acc_ready(acc_key) or c is None:
        return {"ok": False, "msg": "حداقل یک اکانت باید به سرور متصل باشد."}

    try:
        if kind == "hash":
            res = await asyncio.wait_for(c(functions.messages.CheckChatInviteRequest(hash=val)), timeout=8)
            chat_obj = getattr(res, "chat", None)
            title = getattr(res, "title", None) or getattr(chat_obj, "title", None) or "گروه خصوصی تلگرام"
            p_count = getattr(res, "participants_count", None) or getattr(chat_obj, "participants_count", 0)
            is_channel = bool(getattr(res, "channel", False) or getattr(chat_obj, "broadcast", False))
            g_type = "کانال خصوصی" if is_channel else "گروه خصوصی"
            return {
                "ok": True,
                "title": str(title),
                "type_label": g_type,
                "members_count": int(p_count or 0),
                "link": link_raw.strip(),
                "invite_kind": kind,
                "invite_val": val,
            }
        else:
            entity = await asyncio.wait_for(c.get_entity(val), timeout=8)
            title = getattr(entity, "title", None) or getattr(entity, "first_name", None) or val
            is_broadcast = bool(getattr(entity, "broadcast", False))
            g_type = "کانال عمومی" if is_broadcast else "گروه عمومی"
            return {
                "ok": True,
                "title": str(title),
                "type_label": g_type,
                "members_count": int(getattr(entity, "participants_count", 0) or 0),
                "link": link_raw.strip(),
                "invite_kind": kind,
                "invite_val": val,
            }
    except InviteHashExpiredError:
        return {"ok": False, "msg": "لینک دعوت منقضی شده است."}
    except InviteHashInvalidError:
        return {"ok": False, "msg": "لینک دعوت نامعتبر است."}
    except Exception as e:
        return {"ok": False, "msg": f"خطا در بررسی لینک: {e}"}


async def join_single_account_to_link(acc_obj, invite_kind, invite_val):
    acc_key = acc_obj["key"]
    acc_name = acc_obj.get("name") or acc_obj.get("phone") or acc_key
    t0 = time.perf_counter()

    if not is_acc_ready(acc_key):
        if acc_obj.get("session") and not acc_obj.get("kicked"):
            await connect_single_account(acc_obj)

    c = get_acc_client(acc_key)
    if not is_acc_ready(acc_key) or c is None:
        return {
            "key": acc_key,
            "name": acc_name,
            "ok": False,
            "status": "اکانت متصل نیست",
            "ms": int((time.perf_counter() - t0) * 1000),
        }

    try:
        if invite_kind == "hash":
            await asyncio.wait_for(c(functions.messages.ImportChatInviteRequest(hash=invite_val)), timeout=8)
        else:
            await asyncio.wait_for(c(functions.channels.JoinChannelRequest(channel=invite_val)), timeout=8)

        ms = int((time.perf_counter() - t0) * 1000)
        push_server_log("REMOTE", f"عضویت موفق اکانت {acc_name} ({ms}ms)")
        return {"key": acc_key, "name": acc_name, "ok": True, "status": "عضو شد ✓", "ms": ms}
    except UserAlreadyParticipantError:
        ms = int((time.perf_counter() - t0) * 1000)
        return {"key": acc_key, "name": acc_name, "ok": True, "status": "قبلاً عضو بود ✓", "ms": ms}
    except FloodWaitError as fw:
        ms = int((time.perf_counter() - t0) * 1000)
        return {"key": acc_key, "name": acc_name, "ok": False, "status": f"محدودیت زمانی ({fw.seconds}s)", "ms": ms}
    except Exception as e:
        ms = int((time.perf_counter() - t0) * 1000)
        if is_kicked_error(e):
            mark_account_kicked(acc_key, str(e)[:80])
        push_server_log("REMOTE", f"خطا در عضویت {acc_name}: {str(e)[:60]}")
        return {"key": acc_key, "name": acc_name, "ok": False, "status": str(e)[:55], "ms": ms}


async def remote_join_all_accounts(link_raw):
    kind, val = parse_tg_invite_link(link_raw)
    if not kind or not val:
        return {"ok": False, "msg": "لینک گروه معتبر نیست.", "results": []}
    if not accounts:
        return {"ok": False, "msg": "هیچ اکانتی روی سرور ثبت نشده است.", "results": []}

    t0 = time.perf_counter()
    tasks = [join_single_account_to_link(acc, kind, val) for acc in list(accounts)]
    results = await asyncio.gather(*tasks)
    total_ms = int((time.perf_counter() - t0) * 1000)
    ok_count = sum(1 for r in results if r.get("ok"))
    push_server_log("REMOTE", f"عملیات عضویت هم‌زمان پایان یافت: {ok_count}/{len(results)} اکانت در {total_ms}ms")
    return {
        "ok": True,
        "ok_count": ok_count,
        "total": len(results),
        "total_ms": total_ms,
        "results": results,
    }


async def execute_job_step(job, raw_target, pre_text=None):
    acc_key = job.get("acc_key") or resolve_acc_key("")
    send_lock = get_send_lock(acc_key)

    async with send_lock:
        c = get_acc_client(acc_key)
        if not is_acc_ready(acc_key) or c is None or not c.is_connected():
            acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)
                c = get_acc_client(acc_key)
        if not is_acc_ready(acc_key) or c is None:
            raise RuntimeError("در حال اتصال مجدد مستقیم روی سرور...")

        mode = job.get("mode") or "spam"
        payload = str(pre_text if pre_text is not None else (job.get("payload") or ""))
        dst_peer = await resolve_peer_entity(acc_key, c, raw_target)

        if mode == "reply":
            reply_msg_id = int(job.get("msg_id") or 0)
            if reply_msg_id <= 0:
                raise ValueError("شناسه پیام برای ریپلای معتبر نیست.")
            await asyncio.wait_for(c.send_message(dst_peer, payload, reply_to=reply_msg_id), timeout=8)
            add_log(job, f"REPLY OK -> {raw_target} (#{reply_msg_id})")
            return

        if mode == "forward":
            src_raw = job.get("source_chat")
            msg_id = int(job.get("msg_id") or 0)
            if str(src_raw or "").strip() and msg_id > 0:
                src_peer = await resolve_peer_entity(acc_key, c, src_raw)
                await asyncio.wait_for(c.forward_messages(dst_peer, msg_id, from_peer=src_peer), timeout=8)
                add_log(job, f"FWD OK -> {raw_target} (#{msg_id})")
                return
            if payload.strip():
                await asyncio.wait_for(c.send_message(dst_peer, payload), timeout=8)
                add_log(job, f"FWD/MSG OK -> {raw_target}")
                return
            raise RuntimeError("اطلاعات فوروارد کامل نیست.")

        await asyncio.wait_for(c.send_message(dst_peer, payload), timeout=8)
        add_log(job, f"SEND OK -> {raw_target}")


async def run_job_worker(job):
    next_run_at = None

    while job in jobs:
        if not job.get("running"):
            next_run_at = None
            await asyncio.sleep(0.05)
            continue

        delay_sec = parse_delay_seconds(job.get("delay_sec"), job.get("speed_ms"))
        job["delay_sec"] = delay_sec
        job["speed_ms"] = int(round(delay_sec * 1000))

        max_c = max(0, int(job.get("max_count") or 0))
        ok_c = max(0, int(job.get("ok") or 0))
        if max_c > 0 and ok_c >= max_c:
            job["running"] = False
            job["remaining_count"] = 0
            job["heal_state"] = "completed"
            add_log(job, f"DONE -> تعداد تعیین‌شده ({max_c}) تکمیل شد")
            save_jobs(force=True)
            next_run_at = None
            continue

        now_m = time.monotonic()
        if next_run_at is not None and now_m < next_run_at:
            await asyncio.sleep(min(0.05, next_run_at - now_m))
            continue

        acc_key = job.get("acc_key") or resolve_acc_key("")
        if not is_acc_ready(acc_key):
            acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)
            if not is_acc_ready(acc_key):
                job["heal_state"] = "reconnecting-server"
                job["last_error"] = "تلاش خودکار سرور برای حفظ اتصال..."
                next_run_at = time.monotonic() + min(1.0, delay_sec)
                continue

        targets = [x for x in (job.get("targets") or [])[:MAX_TARGETS_PER_JOB] if str(x).strip()]
        if not targets:
            job["running"] = False
            add_log(job, "STOP -> مقصد معتبر نیست")
            save_jobs(force=True)
            continue

        idx = int(job.get("t_idx") or 0) % len(targets)
        current_target = targets[idx]
        chosen_text = pick_next_job_text(job)

        t_start = time.perf_counter()
        try:
            await execute_job_step(job, current_target, pre_text=chosen_text)
            step_ms = int((time.perf_counter() - t_start) * 1000)
            ok_c = int(job.get("ok") or 0) + 1
            job["ok"] = ok_c
            job["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0
            job["t_idx"] = (idx + 1) % len(targets)
            job["sent_burst"] = int(job.get("sent_burst") or 0) + 1
            job["last_step_ms"] = step_ms
            job["effective_delay_ms"] = max(step_ms, int(round(delay_sec * 1000)))
            job["heal_state"] = f"هر {delay_sec:g} ثانیه" + (f" | باقی‌مانده: {job['remaining_count']}" if max_c > 0 else "")
            job["last_error"] = ""
            next_run_at = time.monotonic() + delay_sec

            if max_c > 0 and ok_c >= max_c:
                job["running"] = False
                job["heal_state"] = "completed"
                add_log(job, f"DONE -> تعداد تعیین‌شده ({max_c}) تکمیل شد")
                save_jobs(force=True)
                next_run_at = None
            else:
                save_jobs(force=False)
        except FloodWaitError as fw:
            wait_s = max(1, int(getattr(fw, "seconds", 5) or 5))
            job["fail"] = int(job.get("fail") or 0) + 1
            job["last_error"] = f"FloodWait {wait_s}s (ادامه خودکار...)"
            job["heal_state"] = f"انتظار FloodWait {wait_s}s"
            add_log(job, f"FLOOD_WAIT -> {wait_s}s انتظار بدون قطع تسک")
            next_run_at = time.monotonic() + wait_s
            save_jobs(force=False)
        except Exception as e:
            step_ms = int((time.perf_counter() - t_start) * 1000)
            err_txt = str(e)
            if is_kicked_error(err_txt):
                mark_account_kicked(acc_key, err_txt[:80])
                continue
            job["fail"] = int(job.get("fail") or 0) + 1
            job["last_step_ms"] = step_ms
            job["effective_delay_ms"] = max(step_ms, int(round(delay_sec * 1000)))
            job["last_error"] = err_txt[:90]
            job["heal_state"] = f"تلاش مجدد هر {delay_sec:g}s"
            job["t_idx"] = (idx + 1) % len(targets)
            add_log(job, f"RETRY ({step_ms}ms) -> {err_txt[:70]}")
            next_run_at = time.monotonic() + max(delay_sec, 1.0)
            save_jobs(force=False)


async def watcher_loop():
    tick = 0
    try:
        await ensure_accounts_connected()
    except Exception:
        pass

    while True:
        try:
            await asyncio.sleep(1.0)
            tick += 1
            if tick % 20 == 0:
                await ensure_accounts_connected()
            if tick % 30 == 0:
                save_sessions()
                save_jobs(force=True)
                if groups_by_acc:
                    save_groups_cache()
        except Exception:
            await asyncio.sleep(1.0)


async def supervisor():
    active = {}
    asyncio.create_task(watcher_loop())
    while True:
        try:
            ids = {j["id"] for j in jobs}
            for k in list(active.keys()):
                if k not in ids or active[k].done():
                    active.pop(k, None)
            for j in list(jobs):
                if j["id"] not in active:
                    active[j["id"]] = asyncio.create_task(run_job_worker(j))
        except Exception:
            pass
        await asyncio.sleep(0.1)


async def async_main():
    global bot_loop
    bot_loop = asyncio.get_running_loop()
    push_server_log("SYS", "موتور صف و اتصال تلگرام روی سرور راه‌اندازی شد")
    asyncio.create_task(supervisor())
    while True:
        await asyncio.sleep(5)


def start_bot_thread():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    while True:
        try:
            loop.run_until_complete(async_main())
        except Exception as ex:
            push_server_log("ERR", f"ریست حلقه بات: {ex}")
            time.sleep(0.2)


@app.route("/")
@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": "telegram-on-server",
        "telethon": bool(TelegramClient),
        "telethon_err": _TELETHON_IMPORT_ERR,
        "bot_loop_ready": bool(bot_loop and not bot_loop.is_closed()),
    }), 200


@app.route("/api/send_phone")
def api_send_phone():
    phone = (request.args.get("phone") or "").strip()
    if not phone:
        msg = "شماره تلفن را وارد کنید."
        state["auth_msg"] = msg
        return jsonify({"ok": False, "msg": msg, "auth_msg": msg})
    api_id, api_hash = get_creds_from_request()
    res = run_async(do_send_code(phone, api_id=api_id, api_hash=api_hash), timeout=35)
    if not isinstance(res, dict):
        res = {"ok": False, "msg": "پاسخ نامعتبر از سرور"}
    if res.get("msg"):
        state["auth_msg"] = res["msg"]
    return jsonify({
        **res,
        "auth_msg": state["auth_msg"],
        "active_acc_key": active_acc_key,
        "event_seq": event_seq,
    })


@app.route("/api/verify_code")
def api_verify_code():
    code = (request.args.get("code") or "").strip()
    password = (request.args.get("password") or "").strip()
    if not code and not password:
        msg = "کد یا رمز عبور را وارد کنید."
        state["auth_msg"] = msg
        return jsonify({"ok": False, "msg": msg, "auth_msg": msg})
    res = run_async(do_verify_code(code, password=password), timeout=35)
    if not isinstance(res, dict):
        res = {"ok": False, "msg": "پاسخ نامعتبر از سرور"}
    if res.get("msg"):
        state["auth_msg"] = res["msg"]
    return jsonify({
        **res,
        "auth_msg": state["auth_msg"],
        "need_2fa": state["need_2fa"],
        "active_acc_key": active_acc_key,
        "event_seq": event_seq,
    })


@app.route("/api/switch_account")
def api_switch_account():
    global active_acc_key
    key = norm_acc_key(request.args.get("key") or "")
    for a in accounts:
        if a.get("key") == key:
            active_acc_key = key
            state["phone"] = a.get("phone", "")
            state["kicked_out"] = bool(a.get("kicked"))
            state["tg_connected"] = is_acc_ready(key)
            state["auth_msg"] = f"اکانت فعال: {a.get('name') or a.get('phone')}"
            push_server_log("ACC", f"تغییر اکانت فعال به {a.get('name') or a.get('phone')}")
            save_sessions()
            if not groups_by_acc.get(key):
                schedule_bg(refresh_groups(key))
            return jsonify({
                "ok": True,
                "active_acc_key": active_acc_key,
                "groups": groups_by_acc.get(key, []),
                "event_seq": event_seq,
            })
    return jsonify({"ok": False, "msg": "اکانت پیدا نشد."})


@app.route("/api/del_account")
def api_del_account():
    global active_acc_key
    idx = int(request.args.get("index", -1))
    removed = None
    if 0 <= idx < len(accounts):
        removed = accounts.pop(idx)
    if removed:
        rkey = removed["key"]
        clients_by_acc.pop(rkey, None)
        peer_cache_by_acc.pop(rkey, None)
        groups_by_acc.pop(rkey, None)
        save_groups_cache()
        jobs[:] = [j for j in jobs if j.get("acc_key") != rkey]
        save_jobs(force=True)
        push_server_log("ACC", f"اکانت {removed.get('name') or rkey} حذف شد")
    active_acc_key = accounts[0]["key"] if accounts else ""
    save_sessions()
    state["tg_connected"] = is_acc_ready(active_acc_key) if active_acc_key else False
    state["kicked_out"] = False
    return jsonify({"ok": True, "active_acc_key": active_acc_key, "event_seq": event_seq})


@app.route("/api/groups")
def api_groups():
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    kind = (request.args.get("kind") or "all").strip().lower()
    if kind not in ("all", "group", "private"):
        kind = "all"
    schedule_bg(refresh_groups(acc_key, kind=kind))
    cached = groups_by_acc.get(acc_key, [])
    if kind == "group":
        return jsonify([x for x in cached if x.get("kind") == "group"])
    if kind == "private":
        return jsonify([x for x in cached if x.get("kind") == "private"])
    return jsonify(cached)


@app.route("/api/fetch_msg")
def api_fetch_msg():
    link = (request.args.get("link") or "").strip()
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not link:
        return jsonify({"ok": False, "msg": "لینک پیام تلگرام را وارد کنید."})
    res = run_async(read_tg_message_from_link(acc_key, link), timeout=14)
    return jsonify(res)


@app.route("/api/remote_inspect")
def api_remote_inspect():
    link = (request.args.get("link") or "").strip()
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not link:
        return jsonify({"ok": False, "msg": "لینک گروه یا کانال تلگرام را وارد کنید."})
    res = run_async(inspect_remote_group_link(acc_key, link), timeout=14)
    return jsonify(res)


@app.route("/api/remote_join_all")
def api_remote_join_all():
    link = (request.args.get("link") or "").strip()
    if not link:
        return jsonify({"ok": False, "msg": "ابتدا لینک گروه را وارد و تایید کنید."})
    res = run_async(remote_join_all_accounts(link), timeout=20)
    return jsonify(res)


@app.route("/api/add_job")
def api_add_job():
    global job_seq
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not is_acc_ready(acc_key):
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
            run_async(connect_single_account(acc_obj), timeout=12)
        if not is_acc_ready(acc_key):
            return jsonify({"ok": False, "msg": "اکانت انتخاب‌شده به تلگرام متصل نیست."})

    mode = (request.args.get("mode") or "spam").strip().lower()
    if mode not in ("spam", "forward", "reply"):
        mode = "spam"

    texts = parse_multi_texts(request.args.get("texts") or request.args.get("payload") or "")
    payload = texts[0] if texts else (request.args.get("payload") or "")
    raw_link = (request.args.get("link") or "").strip()
    raw_targets = (request.args.get("targets") or "").strip()

    parsed_chat, parsed_msg_id, _ = parse_tg_link(raw_link) if raw_link else ("", 0, "")
    msg_id = int(request.args.get("msg_id") or parsed_msg_id or 0)
    src_chat = str(request.args.get("source_chat") or parsed_chat or "").strip()

    if mode == "reply":
        reply_target_raw = raw_targets or src_chat
        targets = [x.strip() for x in re.split(r"[,\n]+", reply_target_raw) if x.strip()][:MAX_TARGETS_PER_JOB]
        if not targets:
            return jsonify({"ok": False, "msg": "چت مقصد ریپلای یافت نشد."})
        if msg_id <= 0:
            return jsonify({"ok": False, "msg": "شناسه پیام برای ریپلای معتبر نیست."})
        if not payload.strip():
            return jsonify({"ok": False, "msg": "متن ریپلای را وارد یا تایید کنید."})
    elif mode == "forward":
        targets = [x.strip() for x in re.split(r"[,\n]+", raw_targets) if x.strip()][:MAX_TARGETS_PER_JOB]
        if not targets:
            return jsonify({"ok": False, "msg": "مقصد معتبر وارد کنید."})
        if not payload.strip() and msg_id <= 0:
            return jsonify({"ok": False, "msg": "ابتدا لینک پیام را خوانده و تأیید کنید."})
    else:
        targets = [x.strip() for x in re.split(r"[,\n]+", raw_targets) if x.strip()][:MAX_TARGETS_PER_JOB]
        if not targets:
            return jsonify({"ok": False, "msg": "مقصد معتبر وارد کنید."})
        if not payload.strip():
            return jsonify({"ok": False, "msg": "متن پیام خالی است."})

    job_seq += 1
    acc_label = get_acc_label(acc_key)
    delay_sec = parse_delay_seconds(request.args.get("delay_sec"), request.args.get("speed_ms"))
    speed_ms = int(round(delay_sec * 1000))
    max_count = max(0, int(request.args.get("max_count") or 0))

    job = {
        "id": str(job_seq),
        "acc_key": acc_key,
        "acc_label": acc_label,
        "mode": mode,
        "source_chat": src_chat,
        "msg_id": msg_id,
        "link": raw_link,
        "texts": texts if texts else ([payload] if payload else []),
        "payload": payload,
        "text_idx": 0,
        "targets": targets,
        "t_idx": 0,
        "sent_burst": 0,
        "delay_sec": delay_sec,
        "speed_ms": speed_ms,
        "last_step_ms": 0,
        "effective_delay_ms": speed_ms,
        "max_count": max_count,
        "remaining_count": max_count,
        "running": True,
        "heal_state": f"هر {delay_sec:g} ثانیه" + (f" | باقی‌مانده: {max_count}" if max_count > 0 else ""),
        "last_error": "",
        "ok": 0,
        "fail": 0,
        "logs": [f"[{now_str()}] registered ({mode}) | interval={delay_sec:g}s | count={max_count or '∞'}"],
    }
    jobs.append(job)
    save_jobs(force=True)
    push_server_log("JOB", f"تسک #{job['id']} ({mode}) با فاصله {delay_sec:g}s روی سرور ثبت شد")
    return jsonify({"ok": True, "msg": f"تسک #{job['id']} روی سرور ثبت شد و هر {delay_sec:g} ثانیه اجرا می‌شود."})


@app.route("/api/job_ctrl")
def api_job_ctrl():
    jid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for j in jobs:
        if j["id"] == jid:
            if act == "toggle":
                if not j.get("running"):
                    max_c = max(0, int(j.get("max_count") or 0))
                    ok_c = max(0, int(j.get("ok") or 0))
                    if max_c > 0 and ok_c >= max_c:
                        j["max_count"] = ok_c + max_c
                        j["remaining_count"] = max_c
                    j_acc = j.get("acc_key") or resolve_acc_key("")
                    if not is_acc_ready(j_acc):
                        acc_obj = next((a for a in accounts if a.get("key") == j_acc), None)
                        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                            schedule_bg(connect_single_account(acc_obj))
                j["running"] = not j.get("running", False)
                d_sec = parse_delay_seconds(j.get("delay_sec"), j.get("speed_ms"))
                rem = max(0, int(j.get("max_count") or 0) - int(j.get("ok") or 0)) if int(j.get("max_count") or 0) > 0 else 0
                j["heal_state"] = (f"هر {d_sec:g} ثانیه" + (f" | باقی‌مانده: {rem}" if int(j.get("max_count") or 0) > 0 else "")) if j["running"] else "paused"
                push_server_log("JOB", f"وضعیت تسک #{jid}: {'فعال' if j['running'] else 'متوقف'}")
            elif act == "delete":
                jobs.remove(j)
                push_server_log("JOB", f"تسک #{jid} حذف شد")
            break
    save_jobs(force=True)
    return jsonify({"ok": True})


@app.route("/api/clear_logs")
def api_clear_logs():
    server_logs.clear()
    push_server_log("SYS", "ترمینال سرور پاک‌سازی شد")
    return jsonify({"ok": True})


@app.route("/api/state")
def api_state():
    sample_system_metrics()

    cur_acc = get_active_account()
    cur_key = cur_acc["key"] if cur_acc else ""
    cur_ready = is_acc_ready(cur_key) if cur_key else False
    cur_kicked = bool(cur_acc.get("kicked")) if cur_acc else False
    cur_groups = groups_by_acc.get(cur_key, [])

    if cur_key and not cur_ready and not cur_kicked:
        schedule_bg(ensure_accounts_connected())
    if cur_key and not cur_groups and cur_ready:
        schedule_bg(refresh_groups(cur_key, force_alive=False))

    acc_list_out = [
        {
            "key": a["key"],
            "name": a["name"],
            "phone": a["phone"],
            "avatar": a.get("avatar", ""),
            "connected": is_acc_ready(a["key"]),
            "kicked": bool(a.get("kicked")),
            "active": a["key"] == cur_key,
        }
        for a in accounts
    ]

    jobs_clean = []
    for j in jobs:
        item = {k: v for k, v in j.items() if not str(k).startswith("_")}
        max_c = max(0, int(item.get("max_count") or 0))
        ok_c = max(0, int(item.get("ok") or 0))
        d_sec = parse_delay_seconds(item.get("delay_sec"), item.get("speed_ms"))
        item["delay_sec"] = d_sec
        item["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0
        jobs_clean.append(item)

    return jsonify({
        "ping": state["ping"],
        "cpu": state["cpu"],
        "ram": state["ram"],
        "healer_status": state["healer_status"],
        "tg_connected": cur_ready,
        "kicked_out": cur_kicked,
        "need_2fa": state["need_2fa"],
        "auth_msg": state["auth_msg"],
        "event_seq": event_seq,
        "event_notice": state["event_notice"],
        "active_acc_key": cur_key,
        "accounts": acc_list_out,
        "groups": cur_groups,
        "jobs": jobs_clean,
        "server_logs": list(server_logs),
    })


accounts[:] = load_sessions()
groups_by_acc.update(load_groups_cache())
loaded_jobs = load_jobs()
jobs[:] = loaded_jobs if isinstance(loaded_jobs, list) else []
if psutil:
    try:
        psutil.cpu_percent(interval=None)
    except Exception:
        pass
push_server_log("SYS", f"سرور تلگرام آماده است | اکانت‌ها: {len(accounts)} | تسک‌ها: {len(jobs)}")

Thread(target=start_bot_thread, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
