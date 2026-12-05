import asyncio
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

PORT = int(os.environ.get("PORT", 8080))
DEFAULT_API_ID = int(os.environ.get("TG_API_ID") or 28039994)
DEFAULT_API_HASH = (os.environ.get("TG_API_HASH") or "00877cdcd706564a4de6abf7f7d64349").strip()


def _resolve_state_dir():
    preferred = (os.environ.get("TG_PANEL_STATE_DIR") or "").strip()
    for d in (preferred, "/tmp/tg_panel_state", "."):
        if not d:
            continue
        try:
            os.makedirs(d, exist_ok=True)
            tp = os.path.join(d, ".wtest")
            with open(tp, "w", encoding="utf-8") as f:
                f.write("1")
            os.remove(tp)
            return d
        except Exception:
            continue
    return "."


STATE_DIR = _resolve_state_dir()


def _p(name):
    return os.path.join(STATE_DIR, name)


SESSIONS_FILE = _p("tg_sessions.json")
JOBS_FILE = _p("tg_jobs.json")
GROUPS_CACHE_FILE = _p("tg_groups_cache.json")

MAX_TARGETS_PER_JOB = 10
SERVER_LOG_LIMIT = 120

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
acc_send_locks = {}
peer_cache_by_acc = {}
server_logs = deque(maxlen=SERVER_LOG_LIMIT)

job_seq = 100
event_seq = 1
_refreshing_keys = set()
_last_jobs_save = 0.0

state = {
    "ping": "14 ms",
    "cpu": "5",
    "ram": "24",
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
    server_logs.append(f"[{now_str()}] [{level}] {msg}")


def get_creds():
    raw_id = (request.args.get("api_id") or "").strip()
    raw_hash = (request.args.get("api_hash") or "").strip()
    api_id = int(raw_id) if raw_id.isdigit() else DEFAULT_API_ID
    api_hash = raw_hash if len(raw_hash) >= 16 else DEFAULT_API_HASH
    return api_id, api_hash


def sample_metrics():
    active_jobs = sum(1 for j in jobs if j.get("running"))
    jitter = int((time.perf_counter() * 13) % 5) - 2
    cpu_v = max(2.0, min(85.0, round(6.0 + active_jobs * 3.0 + jitter, 1)))
    ram_v = max(12.0, min(90.0, round(24.0 + len(accounts) * 4.0 + len(jobs) * 0.5 + jitter * 0.4, 1)))
    state["cpu"] = f"{cpu_v:g}"
    state["ram"] = f"{ram_v:g}"


def get_send_lock(acc_key):
    if acc_key not in acc_send_locks:
        acc_send_locks[acc_key] = asyncio.Lock()
    return acc_send_locks[acc_key]


def emit_event(notice=""):
    global event_seq
    event_seq += 1
    if notice:
        state["event_notice"] = notice
    return event_seq


def norm_acc_key(val):
    s = str(val or "").strip().replace("\u200f", "").replace("\u200e", "")
    return re.sub(r"[^\d+A-Za-z_-]", "", s)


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
    logs = job.get("logs") if isinstance(job.get("logs"), list) else []
    logs.append(f"[{now_str()}] {text}")
    job["logs"] = logs[-20:]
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
            v = float(str(raw_sec).strip())
            if v > 0:
                return max(0.2, min(3600.0, v))
        except Exception:
            pass
    if raw_ms is not None and str(raw_ms).strip() != "":
        try:
            ms_v = float(str(raw_ms).strip())
            if ms_v > 0:
                return max(0.2, min(3600.0, ms_v / 1000.0))
        except Exception:
            pass
    return 2.0


def _write_json(path, obj):
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except Exception:
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(obj, f, ensure_ascii=False, indent=2)
        except Exception:
            pass


def _read_json(path, default):
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                d = json.load(f)
                if d is not None:
                    return d
        except Exception:
            pass
    return default


def save_sessions():
    _write_json(SESSIONS_FILE, {
        "active_acc_key": active_acc_key,
        "accounts": [
            {
                "key": a.get("key", ""),
                "phone": a.get("phone", ""),
                "name": a.get("name", ""),
                "session": a.get("session", ""),
                "api_id": a.get("api_id", DEFAULT_API_ID),
                "api_hash": a.get("api_hash", DEFAULT_API_HASH),
            }
            for a in accounts
            if a.get("session")
        ],
    })


def load_sessions():
    global active_acc_key
    loaded = []
    data = _read_json(SESSIONS_FILE, {})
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
    _write_json(JOBS_FILE, jobs)


def load_jobs():
    global job_seq
    cleaned = []
    max_num = 100
    default_key = resolve_acc_key("")
    arr = _read_json(JOBS_FILE, [])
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
            delay_sec = parse_delay_seconds(j.get("delay_sec"), j.get("speed_ms"))
            j["delay_sec"] = delay_sec
            j["speed_ms"] = int(round(delay_sec * 1000))
            max_c = max(0, int(j.get("max_count") or 0))
            ok_c = max(0, int(j.get("ok") or 0))
            j["max_count"] = max_c
            j["ok"] = ok_c
            j["fail"] = max(0, int(j.get("fail") or 0))
            j["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0
            j.setdefault("heal_state", "running-server" if j.get("running") else "paused")
            j.setdefault("last_error", "")
            j.setdefault("logs", [])
            cleaned.append(j)
    job_seq = max(max_num, 100 + len(cleaned))
    return cleaned


def save_groups_cache():
    _write_json(GROUPS_CACHE_FILE, groups_by_acc)


def load_groups_cache():
    d = _read_json(GROUPS_CACHE_FILE, {})
    return d if isinstance(d, dict) else {}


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
    if getattr(msg_obj, "media", None) is not None:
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
    if acc_key == active_acc_key:
        state["tg_connected"] = False
        state["kicked_out"] = True
        state["auth_msg"] = f"خروج از اکانت: {reason}"
    emit_event("وضعیت اکانت تغییر کرد")


def is_acc_ready(acc_key):
    info = clients_by_acc.get(acc_key)
    if not info or not info.get("ready") or info.get("client") is None:
        return False
    for a in accounts:
        if a.get("key") == acc_key and a.get("kicked"):
            return False
    return True


def get_acc_client(acc_key):
    info = clients_by_acc.get(acc_key)
    return info.get("client") if info else None


async def resolve_peer_entity(acc_key, client, raw_target):
    parsed = parse_tg_target(raw_target)
    if parsed == "":
        raise ValueError("مقصد نامعتبر است.")
    cache = peer_cache_by_acc.setdefault(acc_key, {})
    ck = str(parsed)
    if ck in cache:
        return cache[ck]
    try:
        ent = await asyncio.wait_for(client.get_entity(parsed), timeout=6)
        cache[ck] = ent
        return ent
    except Exception:
        return parsed


def run_async(coro, timeout=18):
    if bot_loop and not bot_loop.is_closed():
        try:
            fut = asyncio.run_coroutine_threadsafe(coro, bot_loop)
            return fut.result(timeout=timeout)
        except Exception as e:
            return {"ok": False, "msg": f"خطای اجرای سرور: {type(e).__name__}: {e}"}
    return {"ok": False, "msg": "حلقه سرور در حال راه‌اندازی است؛ چند ثانیه صبر کنید."}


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


async def refresh_groups(acc_key="", force_alive=True, kind="all"):
    target_key = resolve_acc_key(acc_key)
    if target_key in _refreshing_keys:
        existing = groups_by_acc.get(target_key, [])
        if kind in ("group", "private"):
            return [x for x in existing if x.get("kind") == kind]
        return existing

    _refreshing_keys.add(target_key)
    try:
        if force_alive and not is_acc_ready(target_key):
            acc_obj = next((a for a in accounts if a.get("key") == target_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)

        c = get_acc_client(target_key)
        if not c:
            return groups_by_acc.get(target_key, [])

        dialogs = await asyncio.wait_for(c.get_dialogs(limit=80), timeout=7)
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
            items.append({"id": did, "name": str(d.name or d.title or did), "kind": dkind})

        if items:
            groups_by_acc[target_key] = items
            save_groups_cache()
    except Exception as e:
        if is_kicked_error(e):
            mark_account_kicked(target_key, str(e)[:80])
    finally:
        _refreshing_keys.discard(target_key)

    all_items = groups_by_acc.get(target_key, [])
    if kind in ("group", "private"):
        return [x for x in all_items if x.get("kind") == kind]
    return all_items


async def _close_client_safely(acc_key):
    old = clients_by_acc.pop(acc_key, None)
    if old and old.get("client") is not None:
        try:
            await asyncio.wait_for(old["client"].disconnect(), timeout=2.5)
        except Exception:
            pass


async def connect_single_account(acc_obj, force_new=False):
    acc_key = acc_obj["key"]
    if not TelegramClient or not StringSession:
        return False
    sess = (acc_obj.get("session") or "").strip()
    if not sess and not force_new:
        return False

    if not force_new and is_acc_ready(acc_key):
        c_cur = get_acc_client(acc_key)
        if c_cur and c_cur.is_connected():
            return True

    await _close_client_safely(acc_key)
    api_id = int(acc_obj.get("api_id") or DEFAULT_API_ID)
    api_hash = (acc_obj.get("api_hash") or DEFAULT_API_HASH).strip()

    try:
        c = TelegramClient(StringSession(sess), api_id, api_hash)
        t0 = time.perf_counter()
        await asyncio.wait_for(c.connect(), timeout=10)
        if sess:
            if not await asyncio.wait_for(c.is_user_authorized(), timeout=7):
                mark_account_kicked(acc_key, "نشست تلگرام منقضی شده است")
                return False
            me = await asyncio.wait_for(c.get_me(), timeout=7)
            if me:
                acc_obj["name"] = f"{me.first_name or ''} {me.last_name or ''}".strip() or acc_obj.get("phone") or acc_key

        acc_obj["connected"] = True
        acc_obj["kicked"] = False
        clients_by_acc[acc_key] = {"client": c, "ready": bool(sess)}
        if acc_key == active_acc_key:
            state["ping"] = f"{int((time.perf_counter() - t0) * 1000)} ms"
            state["kicked_out"] = False
            state["tg_connected"] = bool(sess)
        if sess:
            save_sessions()
            push_server_log("CONN", f"متصل شد: {acc_obj.get('name') or acc_key}")
        return True
    except Exception as e:
        if is_kicked_error(e):
            mark_account_kicked(acc_key, str(e)[:80])
            return False
        push_server_log("CONN", f"خطای اتصال {acc_key}: {str(e)[:65]}")
        return False


async def do_send_code(raw_phone, api_id=DEFAULT_API_ID, api_hash=DEFAULT_API_HASH):
    global active_acc_key
    phone = normalize_phone(raw_phone)
    if not phone:
        msg = "شماره تلفن تلگرام معتبر نیست."
        state["auth_msg"] = msg
        return {"ok": False, "msg": msg}

    acc_key = norm_acc_key(phone) or f"acc_{len(accounts) + 1}"
    active_acc_key = acc_key
    state["phone"] = phone
    state["need_2fa"] = False
    state["kicked_out"] = False
    state["auth_msg"] = f"در حال ارسال کد ورود تلگرام به {phone}..."
    push_server_log("AUTH", f"ارسال کد به {phone}")

    if not any(a.get("key") == acc_key for a in accounts):
        accounts.append({
            "key": acc_key,
            "phone": phone,
            "name": phone,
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
        msg = f"Telethon در دسترس نیست: {_TELETHON_IMPORT_ERR}"
        state["auth_msg"] = msg
        return {"ok": False, "msg": msg}

    try:
        await _close_client_safely(acc_key)
        c = TelegramClient(StringSession(), api_id, api_hash)
        clients_by_acc[acc_key] = {"client": c, "ready": False}
        await asyncio.wait_for(c.connect(), timeout=11)
        sent = await asyncio.wait_for(c.send_code_request(phone), timeout=11)

        code_type = type(getattr(sent, "type", None)).__name__
        pending_auth_by_acc[acc_key] = {
            "phone": phone,
            "phone_code_hash": sent.phone_code_hash,
            "api_id": api_id,
            "api_hash": api_hash,
        }
        msg = f"کد ({code_type}) برای {phone} ارسال شد؛ کد ۵ رقمی را وارد کنید."
        state["auth_msg"] = msg
        push_server_log("AUTH", f"کد ارسال شد ({code_type}) -> {phone}")
        return {"ok": True, "msg": msg, "phone": phone}
    except FloodWaitError as fw:
        msg = f"محدودیت زمانی تلگرام: {fw.seconds} ثانیه صبر کنید."
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}
    except PhoneNumberInvalidError:
        msg = f"شماره {phone} از نظر تلگرام نامعتبر است."
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}
    except asyncio.TimeoutError:
        msg = "اتصال به سرورهای تلگرام طول کشید (Timeout). دوباره امتحان کنید."
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}
    except Exception as e:
        msg = f"خطا در ارسال کد: {type(e).__name__}: {e}"
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}


async def do_verify_code(code, password=""):
    global active_acc_key
    code = str(code or "").strip()
    password = str(password or "").strip()
    acc_key = active_acc_key or norm_acc_key(state.get("phone"))
    pend = pending_auth_by_acc.get(acc_key) or {}
    phone = pend.get("phone") or normalize_phone(state.get("phone", ""))
    phone_code_hash = pend.get("phone_code_hash")
    state["auth_msg"] = "در حال تأیید کد..."

    try:
        c = get_acc_client(acc_key)
        if not c:
            msg = "ابتدا شماره را وارد کرده و ارسال کد را بزنید."
            state["auth_msg"] = msg
            return {"ok": False, "msg": msg}

        if not c.is_connected():
            await asyncio.wait_for(c.connect(), timeout=10)

        try:
            if code:
                await asyncio.wait_for(
                    c.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash),
                    timeout=11,
                )
            elif password:
                await asyncio.wait_for(c.sign_in(password=password), timeout=11)
        except SessionPasswordNeededError:
            state["need_2fa"] = True
            if password:
                await asyncio.wait_for(c.sign_in(password=password), timeout=11)
            else:
                msg = "این اکانت رمز دومرحله‌ای دارد؛ رمز را وارد کنید."
                state["auth_msg"] = msg
                return {"ok": True, "need_2fa": True, "msg": msg}

        sess = c.session.save()
        clients_by_acc[acc_key] = {"client": c, "ready": True}
        pending_auth_by_acc.pop(acc_key, None)
        state["need_2fa"] = False

        name = phone
        try:
            me = await asyncio.wait_for(c.get_me(), timeout=7)
            if me:
                name = f"{me.first_name or ''} {me.last_name or ''}".strip() or phone
        except Exception:
            pass

        api_id = int(pend.get("api_id") or DEFAULT_API_ID)
        api_hash = str(pend.get("api_hash") or DEFAULT_API_HASH)

        found = False
        for a in accounts:
            if a.get("key") == acc_key:
                a.update({
                    "phone": phone,
                    "name": name,
                    "session": sess,
                    "api_id": api_id,
                    "api_hash": api_hash,
                    "connected": True,
                    "kicked": False,
                })
                found = True
                break
        if not found:
            accounts.append({
                "key": acc_key,
                "phone": phone,
                "name": name,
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
        msg = f"اکانت {name} متصل شد."
        state["auth_msg"] = msg
        push_server_log("AUTH", f"متصل شد: {name} ({phone})")
        return {"ok": True, "msg": msg}
    except (PhoneCodeInvalidError, PhoneCodeExpiredError, PhoneCodeEmptyError):
        msg = "کد ورود نامعتبر یا منقضی شده است."
        state["auth_msg"] = msg
        return {"ok": False, "msg": msg}
    except Exception as e:
        msg = f"خطا در تأیید کد: {type(e).__name__}: {e}"
        state["auth_msg"] = msg
        push_server_log("ERR", msg)
        return {"ok": False, "msg": msg}


async def read_tg_message_from_link(acc_key, link_raw):
    chat_ref, msg_id, clean_link = parse_tg_link(link_raw)
    if not chat_ref or msg_id <= 0:
        return {"ok": False, "msg": "لینک پیام تلگرام معتبر نیست."}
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
        msg_obj = await asyncio.wait_for(c.get_messages(entity, ids=int(msg_id)), timeout=7)
        if msg_obj is None:
            return {"ok": False, "msg": f"پیام #{msg_id} پیدا نشد."}
        return {
            "ok": True,
            "source_label": f"پیام #{msg_id} از «{title}» دریافت شد",
            "text": extract_message_content(msg_obj),
        }
    except Exception as e:
        return {"ok": False, "msg": f"خطا در خواندن پیام: {e}"}


async def inspect_remote_group_link(acc_key, link_raw):
    kind, val = parse_tg_invite_link(link_raw)
    if not kind or not val:
        return {"ok": False, "msg": "لینک گروه یا کانال معتبر نیست."}
    if not is_acc_ready(acc_key):
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session"):
            await connect_single_account(acc_obj)
    c = get_acc_client(acc_key)
    if not is_acc_ready(acc_key) or c is None:
        return {"ok": False, "msg": "حداقل یک اکانت باید متصل باشد."}
    try:
        if kind == "hash":
            res = await asyncio.wait_for(c(functions.messages.CheckChatInviteRequest(hash=val)), timeout=7)
            chat_obj = getattr(res, "chat", None)
            title = getattr(res, "title", None) or getattr(chat_obj, "title", None) or "گروه خصوصی"
            p_count = getattr(res, "participants_count", None) or getattr(chat_obj, "participants_count", 0)
            return {"ok": True, "title": str(title), "type_label": "لینک دعوت", "members_count": int(p_count or 0)}
        entity = await asyncio.wait_for(c.get_entity(val), timeout=7)
        title = getattr(entity, "title", None) or getattr(entity, "first_name", None) or val
        return {"ok": True, "title": str(title), "type_label": "چت عمومی", "members_count": int(getattr(entity, "participants_count", 0) or 0)}
    except (InviteHashExpiredError, InviteHashInvalidError):
        return {"ok": False, "msg": "لینک دعوت نامعتبر یا منقضی است."}
    except Exception as e:
        return {"ok": False, "msg": f"خطا در بررسی لینک: {e}"}


async def join_single_account_to_link(acc_obj, invite_kind, invite_val):
    acc_key = acc_obj["key"]
    acc_name = acc_obj.get("name") or acc_obj.get("phone") or acc_key
    t0 = time.perf_counter()
    if not is_acc_ready(acc_key) and acc_obj.get("session") and not acc_obj.get("kicked"):
        await connect_single_account(acc_obj)
    c = get_acc_client(acc_key)
    if not is_acc_ready(acc_key) or c is None:
        return {"key": acc_key, "name": acc_name, "ok": False, "status": "متصل نیست", "ms": int((time.perf_counter() - t0) * 1000)}
    try:
        if invite_kind == "hash":
            await asyncio.wait_for(c(functions.messages.ImportChatInviteRequest(hash=invite_val)), timeout=7)
        else:
            await asyncio.wait_for(c(functions.channels.JoinChannelRequest(channel=invite_val)), timeout=7)
        return {"key": acc_key, "name": acc_name, "ok": True, "status": "عضو شد ✓", "ms": int((time.perf_counter() - t0) * 1000)}
    except UserAlreadyParticipantError:
        return {"key": acc_key, "name": acc_name, "ok": True, "status": "قبلاً عضو بود ✓", "ms": int((time.perf_counter() - t0) * 1000)}
    except FloodWaitError as fw:
        return {"key": acc_key, "name": acc_name, "ok": False, "status": f"محدودیت {fw.seconds}s", "ms": int((time.perf_counter() - t0) * 1000)}
    except Exception as e:
        return {"key": acc_key, "name": acc_name, "ok": False, "status": str(e)[:50], "ms": int((time.perf_counter() - t0) * 1000)}


async def remote_join_all_accounts(link_raw):
    kind, val = parse_tg_invite_link(link_raw)
    if not kind or not val:
        return {"ok": False, "msg": "لینک گروه معتبر نیست.", "results": []}
    if not accounts:
        return {"ok": False, "msg": "هیچ اکانتی ثبت نشده است.", "results": []}
    t0 = time.perf_counter()
    results = await asyncio.gather(*(join_single_account_to_link(a, kind, val) for a in list(accounts)))
    return {
        "ok": True,
        "ok_count": sum(1 for r in results if r.get("ok")),
        "total": len(results),
        "total_ms": int((time.perf_counter() - t0) * 1000),
        "results": results,
    }


async def execute_job_step(job, raw_target, pre_text=None):
    acc_key = job.get("acc_key") or resolve_acc_key("")
    async with get_send_lock(acc_key):
        c = get_acc_client(acc_key)
        if not is_acc_ready(acc_key) or c is None or not c.is_connected():
            acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)
                c = get_acc_client(acc_key)
        if not is_acc_ready(acc_key) or c is None:
            raise RuntimeError("اکانت متصل نیست.")

        mode = job.get("mode") or "spam"
        payload = str(pre_text if pre_text is not None else (job.get("payload") or ""))
        dst_peer = await resolve_peer_entity(acc_key, c, raw_target)

        if mode == "reply":
            reply_msg_id = int(job.get("msg_id") or 0)
            if reply_msg_id <= 0:
                raise ValueError("شناسه پیام نامعتبر است.")
            await asyncio.wait_for(c.send_message(dst_peer, payload, reply_to=reply_msg_id), timeout=7)
            return

        if mode == "forward":
            src_raw = job.get("source_chat")
            msg_id = int(job.get("msg_id") or 0)
            if str(src_raw or "").strip() and msg_id > 0:
                src_peer = await resolve_peer_entity(acc_key, c, src_raw)
                await asyncio.wait_for(c.forward_messages(dst_peer, msg_id, from_peer=src_peer), timeout=7)
                return

        await asyncio.wait_for(c.send_message(dst_peer, payload), timeout=7)


async def run_job_worker(job):
    next_run_at = 0.0
    while job in jobs:
        if not job.get("running"):
            await asyncio.sleep(0.15)
            continue

        delay_sec = parse_delay_seconds(job.get("delay_sec"), job.get("speed_ms"))
        max_c = max(0, int(job.get("max_count") or 0))
        ok_c = max(0, int(job.get("ok") or 0))
        if max_c > 0 and ok_c >= max_c:
            job["running"] = False
            job["remaining_count"] = 0
            job["heal_state"] = "completed"
            save_jobs(force=True)
            continue

        now_m = time.monotonic()
        if now_m < next_run_at:
            await asyncio.sleep(min(0.1, next_run_at - now_m))
            continue

        targets = [x for x in (job.get("targets") or [])[:MAX_TARGETS_PER_JOB] if str(x).strip()]
        if not targets:
            job["running"] = False
            save_jobs(force=True)
            continue

        idx = int(job.get("t_idx") or 0) % len(targets)
        current_target = targets[idx]
        chosen_text = pick_next_job_text(job)

        try:
            await execute_job_step(job, current_target, pre_text=chosen_text)
            ok_c += 1
            job["ok"] = ok_c
            job["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0
            job["t_idx"] = (idx + 1) % len(targets)
            job["last_error"] = ""
            job["heal_state"] = f"هر {delay_sec:g} ثانیه"
            next_run_at = time.monotonic() + delay_sec
            save_jobs(force=False)
        except FloodWaitError as fw:
            wait_s = max(1, int(getattr(fw, "seconds", 5) or 5))
            job["fail"] = int(job.get("fail") or 0) + 1
            job["last_error"] = f"FloodWait {wait_s}s"
            next_run_at = time.monotonic() + wait_s
        except Exception as e:
            job["fail"] = int(job.get("fail") or 0) + 1
            job["last_error"] = str(e)[:80]
            job["t_idx"] = (idx + 1) % len(targets)
            next_run_at = time.monotonic() + max(delay_sec, 1.0)


async def supervisor():
    active = {}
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
        await asyncio.sleep(0.25)


def start_bot_thread():
    global bot_loop
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    bot_loop = loop
    push_server_log("SYS", "موتور سبک سرور آماده شد")
    loop.create_task(supervisor())
    loop.run_forever()


@app.route("/")
@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": "telegram-on-server",
        "telethon": bool(TelegramClient),
        "loop_ready": bool(bot_loop and not bot_loop.is_closed()),
    }), 200


@app.route("/api/send_phone")
def api_send_phone():
    phone = (request.args.get("phone") or "").strip()
    if not phone:
        msg = "شماره تلفن را وارد کنید."
        state["auth_msg"] = msg
        return jsonify({"ok": False, "msg": msg, "auth_msg": msg})
    api_id, api_hash = get_creds()
    res = run_async(do_send_code(phone, api_id=api_id, api_hash=api_hash), timeout=24)
    if not isinstance(res, dict):
        res = {"ok": False, "msg": "پاسخ نامعتبر از سرور"}
    if res.get("msg"):
        state["auth_msg"] = res["msg"]
    return jsonify({**res, "auth_msg": state["auth_msg"], "active_acc_key": active_acc_key, "event_seq": event_seq})


@app.route("/api/verify_code")
def api_verify_code():
    code = (request.args.get("code") or "").strip()
    password = (request.args.get("password") or "").strip()
    if not code and not password:
        msg = "کد یا رمز عبور را وارد کنید."
        state["auth_msg"] = msg
        return jsonify({"ok": False, "msg": msg, "auth_msg": msg})
    res = run_async(do_verify_code(code, password=password), timeout=24)
    if not isinstance(res, dict):
        res = {"ok": False, "msg": "پاسخ نامعتبر از سرور"}
    if res.get("msg"):
        state["auth_msg"] = res["msg"]
    return jsonify({**res, "auth_msg": state["auth_msg"], "need_2fa": state["need_2fa"], "active_acc_key": active_acc_key, "event_seq": event_seq})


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
            save_sessions()
            return jsonify({"ok": True, "active_acc_key": active_acc_key, "groups": groups_by_acc.get(key, [])})
    return jsonify({"ok": False, "msg": "اکانت پیدا نشد."})


@app.route("/api/del_account")
def api_del_account():
    global active_acc_key
    idx = int(request.args.get("index", -1))
    removed = accounts.pop(idx) if 0 <= idx < len(accounts) else None
    if removed:
        rkey = removed["key"]
        schedule_bg(_close_client_safely(rkey))
        peer_cache_by_acc.pop(rkey, None)
        groups_by_acc.pop(rkey, None)
        save_groups_cache()
        jobs[:] = [j for j in jobs if j.get("acc_key") != rkey]
        save_jobs(force=True)
    active_acc_key = accounts[0]["key"] if accounts else ""
    save_sessions()
    state["tg_connected"] = is_acc_ready(active_acc_key) if active_acc_key else False
    return jsonify({"ok": True, "active_acc_key": active_acc_key})


@app.route("/api/groups")
def api_groups():
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    kind = (request.args.get("kind") or "all").strip().lower()
    schedule_bg(refresh_groups(acc_key, kind=kind))
    cached = groups_by_acc.get(acc_key, [])
    if kind in ("group", "private"):
        return jsonify([x for x in cached if x.get("kind") == kind])
    return jsonify(cached)


@app.route("/api/fetch_msg")
def api_fetch_msg():
    link = (request.args.get("link") or "").strip()
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not link:
        return jsonify({"ok": False, "msg": "لینک پیام را وارد کنید."})
    return jsonify(run_async(read_tg_message_from_link(acc_key, link), timeout=14))


@app.route("/api/remote_inspect")
def api_remote_inspect():
    link = (request.args.get("link") or "").strip()
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not link:
        return jsonify({"ok": False, "msg": "لینک گروه را وارد کنید."})
    return jsonify(run_async(inspect_remote_group_link(acc_key, link), timeout=14))


@app.route("/api/remote_join_all")
def api_remote_join_all():
    link = (request.args.get("link") or "").strip()
    if not link:
        return jsonify({"ok": False, "msg": "لینک گروه را وارد کنید."})
    return jsonify(run_async(remote_join_all_accounts(link), timeout=20))


@app.route("/api/add_job")
def api_add_job():
    global job_seq
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not is_acc_ready(acc_key):
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
            run_async(connect_single_account(acc_obj), timeout=12)
        if not is_acc_ready(acc_key):
            return jsonify({"ok": False, "msg": "اکانت متصل نیست."})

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
    targets = [x.strip() for x in re.split(r"[,\n]+", raw_targets or src_chat) if x.strip()][:MAX_TARGETS_PER_JOB]
    if not targets:
        return jsonify({"ok": False, "msg": "مقصد معتبر وارد کنید."})
    if not payload.strip() and msg_id <= 0:
        return jsonify({"ok": False, "msg": "متن یا لینک معتبر وارد کنید."})

    job_seq += 1
    delay_sec = parse_delay_seconds(request.args.get("delay_sec"), request.args.get("speed_ms"))
    max_count = max(0, int(request.args.get("max_count") or 0))
    jobs.append({
        "id": str(job_seq),
        "acc_key": acc_key,
        "acc_label": get_acc_label(acc_key),
        "mode": mode,
        "source_chat": src_chat,
        "msg_id": msg_id,
        "link": raw_link,
        "texts": texts if texts else ([payload] if payload else []),
        "payload": payload,
        "text_idx": 0,
        "targets": targets,
        "t_idx": 0,
        "delay_sec": delay_sec,
        "speed_ms": int(round(delay_sec * 1000)),
        "max_count": max_count,
        "remaining_count": max_count,
        "running": True,
        "heal_state": f"هر {delay_sec:g} ثانیه",
        "last_error": "",
        "ok": 0,
        "fail": 0,
        "logs": [f"[{now_str()}] ثبت شد ({mode})"],
    })
    save_jobs(force=True)
    return jsonify({"ok": True, "msg": f"تسک #{job_seq} ثبت شد."})


@app.route("/api/job_ctrl")
def api_job_ctrl():
    jid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for j in jobs:
        if j["id"] == jid:
            if act == "toggle":
                j["running"] = not j.get("running", False)
                j["heal_state"] = f"هر {parse_delay_seconds(j.get('delay_sec')):g} ثانیه" if j["running"] else "paused"
            elif act == "delete":
                jobs.remove(j)
            break
    save_jobs(force=True)
    return jsonify({"ok": True})


@app.route("/api/clear_logs")
def api_clear_logs():
    server_logs.clear()
    push_server_log("SYS", "لاگ پاک شد")
    return jsonify({"ok": True})


@app.route("/api/state")
def api_state():
    sample_metrics()
    cur_acc = get_active_account()
    cur_key = cur_acc["key"] if cur_acc else ""
    cur_ready = is_acc_ready(cur_key) if cur_key else False
    cur_kicked = bool(cur_acc.get("kicked")) if cur_acc else False
    acc_list_out = [
        {
            "key": a["key"],
            "name": a["name"],
            "phone": a["phone"],
            "connected": is_acc_ready(a["key"]),
            "kicked": bool(a.get("kicked")),
            "active": a["key"] == cur_key,
        }
        for a in accounts
    ]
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
        "groups": groups_by_acc.get(cur_key, []),
        "jobs": jobs,
        "server_logs": list(server_logs),
    })


accounts[:] = load_sessions()
groups_by_acc.update(load_groups_cache())
loaded_jobs = load_jobs()
jobs[:] = loaded_jobs if isinstance(loaded_jobs, list) else []
Thread(target=start_bot_thread, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
