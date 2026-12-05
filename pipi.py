import asyncio
import json
import os
import re
from threading import Thread
from urllib.parse import urlparse

from flask import Flask, jsonify, request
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

API_ID = int(os.environ.get("TG_API_ID") or 28039994)
API_HASH = (os.environ.get("TG_API_HASH") or "00877cdcd706564a4de6abf7f7d64349").strip()
PORT = int(os.environ.get("PORT") or 8080)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SESSION_FILE = os.path.join(BASE_DIR, "tg_session.txt")
STATE_FILE = os.path.join(BASE_DIR, "tg_panel_state.json")

app = Flask(__name__)

loop = None
client = None
pending_phone = ""
pending_hash = ""
need_2fa = False
connected_user = ""
auth_status = "شماره تلفن را وارد کنید و «ارسال کد» را بزنید."

cached_chats = []
jobs = []
job_seq = 1


def load_session() -> str:
    if os.path.exists(SESSION_FILE):
        try:
            with open(SESSION_FILE, "r", encoding="utf-8") as f:
                return f.read().strip()
        except OSError:
            return ""
    return ""


def save_session(s: str) -> None:
    if not s:
        return
    with open(SESSION_FILE, "w", encoding="utf-8") as f:
        f.write(s.strip())


def save_panel_data() -> None:
    payload = {
        "job_seq": job_seq,
        "jobs": [
            {k: v for k, v in j.items() if not str(k).startswith("_")}
            for j in jobs
        ],
    }
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
    except OSError:
        pass


def load_panel_data() -> None:
    global job_seq
    if not os.path.exists(STATE_FILE):
        return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            job_seq = int(d.get("job_seq") or 1)
            for item in d.get("jobs") or []:
                if isinstance(item, dict):
                    item["running"] = False
                    item["state"] = "متوقف (آماده ادامه)"
                    jobs.append(item)
    except Exception:
        pass


def normalize_phone(p: str) -> str:
    s = re.sub(r"[\s\-]+", "", (p or "").strip())
    if s.startswith("00"):
        s = "+" + s[2:]
    elif s.startswith("09") and len(s) == 11:
        s = "+98" + s[1:]
    elif s and not s.startswith("+") and s.isdigit():
        s = "+" + s
    return s


def parse_target(raw: str):
    s = (raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return ""
    if s.lstrip("-").isdigit():
        return int(s)
    if s.startswith("@"):
        return s[1:].strip()
    if "t.me/" in s or "telegram.me/" in s or "telegram.dog/" in s:
        u = s if s.startswith("http") else "https://" + s
        parts = [p for p in urlparse(u).path.split("/") if p]
        if parts:
            if parts[0] == "s" and len(parts) >= 2:
                parts = parts[1:]
            if parts[0] == "c" and len(parts) >= 2 and parts[1].isdigit():
                return int(f"-100{parts[1]}")
            if not parts[0].startswith("+"):
                return parts[0]
    return s


def parse_msg_link(link_raw: str):
    s = (link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    u = s if s.startswith("http") else "https://" + s
    parts = [p for p in urlparse(u).path.split("/") if p]
    if parts and parts[0] == "s":
        parts = parts[1:]
    if len(parts) >= 3 and parts[0] == "c" and parts[1].isdigit() and parts[2].isdigit():
        return int(f"-100{parts[1]}"), int(parts[2])
    if len(parts) >= 2 and parts[-1].isdigit():
        return parts[0].lstrip("@"), int(parts[-1])
    return "", 0


def parse_invite_link(link_raw: str):
    s = (link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return "", ""
    if s.startswith("@"):
        return "username", s[1:].strip()
    u = s if s.startswith("http") else "https://" + s
    parts = [p for p in urlparse(u).path.split("/") if p]
    if parts:
        if parts[0] == "s" and len(parts) >= 2:
            parts = parts[1:]
        if parts[0].startswith("+"):
            return "hash", parts[0][1:].strip()
        if parts[0] == "joinchat" and len(parts) >= 2:
            return "hash", parts[1].strip()
        if parts[0] not in ("c", "addstickers", "proxy", "socks"):
            return "username", parts[0].lstrip("@").strip()
    if re.fullmatch(r"[A-Za-z0-9_]{4,64}", s):
        return "username", s
    return "", ""


def run_coro(coro, timeout=30):
    if not loop or loop.is_closed():
        return {"ok": False, "msg": "حلقه سرور هنوز آماده نیست."}
    fut = asyncio.run_coroutine_threadsafe(coro, loop)
    try:
        return fut.result(timeout=timeout)
    except Exception as e:
        return {"ok": False, "msg": f"خطا: {e}"}


async def make_client(session_str=""):
    global client
    if client is not None:
        try:
            await client.disconnect()
        except Exception:
            pass
    client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
    await client.connect()
    return client


async def is_logged_in() -> bool:
    if client is None:
        return False
    try:
        if not client.is_connected():
            await client.connect()
        return bool(await client.is_user_authorized())
    except Exception:
        return False


async def restore_session():
    global connected_user, auth_status
    saved = load_session()
    if not saved:
        return
    try:
        c = await make_client(saved)
        if await c.is_user_authorized():
            me = await c.get_me()
            connected_user = f"{me.first_name or ''} {me.last_name or ''}".strip() or (me.phone or "متصل")
            auth_status = f"متصل به حساب: {connected_user}"
    except Exception:
        pass


async def do_send_code(raw_phone: str):
    global pending_phone, pending_hash, need_2fa, auth_status
    phone = normalize_phone(raw_phone)
    if not phone:
        auth_status = "شماره تلفن معتبر نیست."
        return {"ok": False, "msg": auth_status}

    pending_phone = phone
    need_2fa = False
    auth_status = f"در حال ارسال کد به {phone}..."
    try:
        c = await make_client("")
        sent = await c.send_code_request(phone)
        pending_hash = sent.phone_code_hash
        auth_status = f"کد به {phone} ارسال شد؛ کد را وارد کنید."
        return {"ok": True, "msg": auth_status}
    except PhoneNumberInvalidError:
        auth_status = "شماره تلفن نامعتبر است."
        return {"ok": False, "msg": auth_status}
    except FloodWaitError as fw:
        auth_status = f"محدودیت زمانی تلگرام: {fw.seconds}s"
        return {"ok": False, "msg": auth_status}
    except Exception as e:
        auth_status = f"خطا در ارسال کد: {e}"
        return {"ok": False, "msg": auth_status}


async def do_verify_code(code: str, password: str = ""):
    global connected_user, need_2fa, auth_status
    code = (code or "").strip()
    password = (password or "").strip()
    if client is None:
        auth_status = "ابتدا شماره را بزنید و «ارسال کد» را کلیک کنید."
        return {"ok": False, "msg": auth_status}
    if not code and not password:
        auth_status = "کد تایید یا رمز دومرحله‌ای را وارد کنید."
        return {"ok": False, "msg": auth_status}

    try:
        if not client.is_connected():
            await client.connect()
        try:
            if code:
                await client.sign_in(phone=pending_phone, code=code, phone_code_hash=pending_hash)
            elif password:
                await client.sign_in(password=password)
        except SessionPasswordNeededError:
            need_2fa = True
            if password:
                await client.sign_in(password=password)
            else:
                auth_status = "حساب رمز دومرحله‌ای دارد؛ رمز را وارد کنید."
                return {"ok": True, "need_2fa": True, "msg": auth_status}

        need_2fa = False
        save_session(client.session.save())
        me = await client.get_me()
        connected_user = f"{me.first_name or ''} {me.last_name or ''}".strip() or pending_phone
        auth_status = f"متصل شد به: {connected_user}"
        return {"ok": True, "msg": auth_status}
    except (PhoneCodeInvalidError, PhoneCodeExpiredError, PhoneCodeEmptyError):
        auth_status = "کد واردشده اشتباه یا منقضی شده است."
        return {"ok": False, "msg": auth_status}
    except Exception as e:
        auth_status = f"خطا در تایید کد: {e}"
        return {"ok": False, "msg": auth_status}


async def do_fetch_chats(kind: str):
    """
    kind == 'group'   -> فقط گروه‌ها (بدون کانال و بدون چت شخصی)
    kind == 'private' -> فقط چت‌های شخصی (کاربران حقیقی، بدون بات/گروه/کانال)
    """
    global cached_chats
    if not await is_logged_in():
        return {"ok": False, "msg": "ابتدا به حساب تلگرام متصل شوید.", "items": []}

    dialogs = await client.get_dialogs(limit=150)
    items = []
    seen = set()

    for d in dialogs:
        ent = d.entity
        if ent is None:
            continue
        cid = str(d.id)
        if cid in seen:
            continue

        title = str(d.name or d.title or cid).strip()
        username = str(getattr(ent, "username", "") or "").strip()

        if kind == "group":
            # فقط گروه: در Telethon گروه هم‌رسانه یا گروه عادی d.is_group=True است و broadcast=False
            is_channel_broadcast = bool(getattr(ent, "broadcast", False))
            if d.is_group and not is_channel_broadcast:
                seen.add(cid)
                items.append({
                    "id": cid,
                    "title": title,
                    "username": username,
                    "kind": "group",
                })
        elif kind == "private":
            # فقط شخصی (کاربر واقعی، نه بات و نه گروه و نه کانال)
            is_bot = bool(getattr(ent, "bot", False))
            if d.is_user and not is_bot:
                seen.add(cid)
                items.append({
                    "id": cid,
                    "title": title,
                    "username": username,
                    "kind": "private",
                })

    cached_chats = items
    return {"ok": True, "kind": kind, "items": items}


async def do_remote_inspect(link_raw: str):
    kind, val = parse_invite_link(link_raw)
    if not kind or not val:
        return {"ok": False, "msg": "لینک یا یوزرنیم گروه/کانال معتبر نیست."}
    if not await is_logged_in():
        return {"ok": False, "msg": "ابتدا به حساب تلگرام متصل شوید."}

    try:
        if kind == "hash":
            res = await client(functions.messages.CheckChatInviteRequest(hash=val))
            chat_obj = getattr(res, "chat", None)
            title = getattr(res, "title", None) or getattr(chat_obj, "title", None) or "گروه خصوصی"
            p_count = getattr(res, "participants_count", None) or getattr(chat_obj, "participants_count", 0)
            return {"ok": True, "msg": f"عنوان: {title} | اعضا: {p_count or 0}"}
        ent = await client.get_entity(val)
        title = getattr(ent, "title", None) or getattr(ent, "first_name", None) or val
        p_count = getattr(ent, "participants_count", 0) or 0
        return {"ok": True, "msg": f"عنوان: {title} | اعضا: {p_count}"}
    except (InviteHashExpiredError, InviteHashInvalidError):
        return {"ok": False, "msg": "لینک دعوت منقضی یا نامعتبر است."}
    except Exception as e:
        return {"ok": False, "msg": f"خطا در بررسی لینک: {e}"}


async def do_remote_join(link_raw: str):
    kind, val = parse_invite_link(link_raw)
    if not kind or not val:
        return {"ok": False, "msg": "لینک یا یوزرنیم گروه/کانال معتبر نیست."}
    if not await is_logged_in():
        return {"ok": False, "msg": "ابتدا به حساب تلگرام متصل شوید."}

    try:
        if kind == "hash":
            await client(functions.messages.ImportChatInviteRequest(hash=val))
        else:
            await client(functions.channels.JoinChannelRequest(channel=val))
        return {"ok": True, "msg": "عضویت با موفقیت انجام شد."}
    except UserAlreadyParticipantError:
        return {"ok": True, "msg": "اکانت از قبل عضو است."}
    except FloodWaitError as fw:
        return {"ok": False, "msg": f"محدودیت زمانی تلگرام: {fw.seconds}s"}
    except Exception as e:
        return {"ok": False, "msg": f"خطا در عضویت: {e}"}


async def job_worker(job):
    while job in jobs:
        if not job.get("running"):
            await asyncio.sleep(0.25)
            continue

        if job["max_count"] > 0 and job["sent"] >= job["max_count"]:
            job["running"] = False
            job["state"] = "تمام شد"
            save_panel_data()
            continue

        try:
            if not await is_logged_in():
                job["running"] = False
                job["state"] = "اتصال اکانت قطع است"
                continue

            targets = job["targets"]
            dst = parse_target(targets[job["t_idx"] % len(targets)])
            if dst == "":
                job["running"] = False
                job["state"] = "مقصد نامعتبر است"
                continue

            mode = job["mode"]
            if mode == "forward":
                src_chat, msg_id = parse_msg_link(job["link"])
                if not src_chat or msg_id <= 0:
                    job["running"] = False
                    job["state"] = "لینک پیام نامعتبر است"
                    continue
                await client.forward_messages(dst, msg_id, from_peer=parse_target(src_chat))

            elif mode == "reply":
                src_chat, msg_id = parse_msg_link(job["link"])
                reply_id = int(job.get("reply_msg_id") or msg_id or 0)
                if reply_id <= 0:
                    job["running"] = False
                    job["state"] = "شناسه پیام ریپلای نامعتبر است"
                    continue
                texts = job["texts"]
                msg_txt = texts[job["m_idx"] % len(texts)]
                job["m_idx"] += 1
                await client.send_message(dst, msg_txt, reply_to=reply_id)

            else:
                texts = job["texts"]
                msg_txt = texts[job["m_idx"] % len(texts)]
                job["m_idx"] += 1
                await client.send_message(dst, msg_txt)

            job["sent"] += 1
            job["t_idx"] += 1
            job["last_err"] = ""
            job["state"] = "در حال اجرا"
            await asyncio.sleep(max(0.5, float(job["delay"])))
        except FloodWaitError as fw:
            job["err"] += 1
            job["last_err"] = f"FloodWait {fw.seconds}s"
            await asyncio.sleep(min(fw.seconds, 30))
        except Exception as e:
            job["err"] += 1
            job["t_idx"] += 1
            job["last_err"] = str(e)[:80]
            await asyncio.sleep(max(1.0, float(job["delay"])))


def start_loop():
    global loop
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(restore_session())
    loop.run_forever()


HTML_UI = """<!DOCTYPE html>
<html lang="fa" dir="rtl">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>پنل مدیریت تلگرام</title>
  <style>
    body { font-family: Tahoma, sans-serif; background: #080e1a; color: #f8fafc; margin: 0; padding: 14px; }
    .card { max-width: 560px; margin: 0 auto 14px auto; background: #101a2f; border: 1px solid #22355c; border-radius: 14px; padding: 14px; }
    h3 { margin: 0 0 10px 0; font-size: 15px; }
    .row { display: flex; gap: 8px; margin-bottom: 8px; align-items: center; }
    .tabs { display: grid; grid-template-columns: repeat(4, 1fr); gap: 6px; margin-bottom: 12px; }
    .tab { padding: 9px 6px; border-radius: 10px; border: 1px solid #283c66; background: #0b1324; color: #94a3b8; font-weight: bold; cursor: pointer; font-family: inherit; font-size: 12px; }
    .tab.active { background: #2563eb; color: #fff; border-color: #3b82f6; }
    input, select, textarea { width: 100%; padding: 10px; border-radius: 10px; border: 1px solid #334155; background: #080e1a; color: #fff; font-family: inherit; box-sizing: border-box; font-size: 13px; }
    button { padding: 10px 14px; border-radius: 10px; border: none; font-family: inherit; font-weight: bold; cursor: pointer; background: #2563eb; color: #fff; font-size: 13px; }
    button.sec { background: #293548; }
    button.del { background: #dc2626; }
    .status { background: #1e293b; padding: 10px; border-radius: 10px; font-size: 12px; line-height: 1.6; }
    .search-box { position: relative; flex: 1.4; }
    .results-drop { position: absolute; top: 100%; left: 0; right: 0; z-index: 50; background: #0b1528; border: 1px solid #3b82f6; border-radius: 10px; margin-top: 4px; max-height: 210px; overflow-y: auto; display: none; }
    .res-item { padding: 9px 11px; border-bottom: 1px solid #1b2c4d; cursor: pointer; font-size: 12px; }
    .res-item:last-child { border-bottom: none; }
    .res-item:hover { background: #172a4d; }
    .res-sub { font-size: 10px; color: #94a3b8; margin-top: 2px; }
    .job { background: #080e1a; border: 1px solid #22355c; border-radius: 10px; padding: 10px; margin-top: 8px; font-size: 12px; }
    .small { font-size: 11px; color: #94a3b8; }
  </style>
</head>
<body>
  <div class="card">
    <h3>۱. اتصال به حساب تلگرام</h3>
    <div class="row">
      <input id="phone" type="tel" placeholder="+989123456789" />
      <button onclick="sendCode()">ارسال کد</button>
    </div>
    <div class="row">
      <input id="code" type="text" placeholder="کد تایید تلگرام" />
      <button class="sec" onclick="verifyCode()">تایید کد</button>
    </div>
    <div id="twoFaRow" class="row" style="display:none;">
      <input id="pass2fa" type="password" placeholder="رمز دومرحله‌ای" />
      <button class="sec" onclick="verifyCode()">تایید رمز</button>
    </div>
    <div id="authBox" class="status">در حال بررسی...</div>
  </div>

  <div class="card">
    <h3>۲. کنترل عملیات</h3>
    <div class="tabs">
      <button id="tab-spam" class="tab active" onclick="setMode('spam')">اسپم</button>
      <button id="tab-forward" class="tab" onclick="setMode('forward')">فوروارد</button>
      <button id="tab-reply" class="tab" onclick="setMode('reply')">ریپلای</button>
      <button id="tab-remote" class="tab" onclick="setMode('remote')">ریموت</button>
    </div>

    <div id="chatPickerSection">
      <div class="row">
        <button class="sec" style="flex:1;" onclick="fetchChats('group')">دریافت گروه</button>
        <button class="sec" style="flex:1;" onclick="fetchChats('private')">دریافت شخصی</button>
        <div class="search-box">
          <input id="searchInput" type="text" placeholder="جست‌وجو..." oninput="onSearchInput()" onfocus="onSearchInput()" />
          <div id="searchDrop" class="results-drop"></div>
        </div>
      </div>
      <div id="chatFilterInfo" class="small" style="margin-bottom:8px;">هنوز لیست گروه یا شخصی دریافت نشده است.</div>
    </div>

    <div id="actionPanel">
      <div class="row">
        <input id="targets" type="text" placeholder="مقصد (یوزرنیم، آیدی عددی یا لینک؛ چندتا با کاما)" />
      </div>

      <div id="linkBox" style="display:none;">
        <div class="row">
          <input id="link" type="text" placeholder="لینک پیام (مثلاً https://t.me/group_or_channel/25)" />
        </div>
      </div>

      <div id="textBox">
        <div class="row">
          <textarea id="texts" rows="2" placeholder="متن پیام (برای چند متن با ||| جدا کنید)"></textarea>
        </div>
      </div>

      <div class="row">
        <input id="delay" type="number" step="0.5" min="0.5" value="1.5" placeholder="فاصله (ثانیه)" />
        <input id="maxCount" type="number" min="0" value="0" placeholder="تعداد (0 = نامحدود)" />
      </div>

      <button style="width:100%;" onclick="startJob()">شروع عملیات</button>
    </div>

    <div id="remotePanel" style="display:none;">
      <div class="row">
        <input id="remoteLink" type="text" placeholder="لینک دعوت یا یوزرنیم گروه/کانال (https://t.me/+... یا @id)" />
      </div>
      <div class="row">
        <button class="sec" style="flex:1;" onclick="remoteInspect()">بررسی لینک</button>
        <button style="flex:1;" onclick="remoteJoin()">عضویت در گروه</button>
      </div>
    </div>

    <div id="opMsg" class="small" style="margin-top:8px;color:#93c5fd;"></div>
  </div>

  <div class="card">
    <h3>۳. تسک‌های ثبت‌شده</h3>
    <div id="jobsBox"><div class="small">تسکی وجود ندارد.</div></div>
  </div>

  <script>
    let currentMode = "spam";
    let loadedItems = [];
    let currentKind = "";

    function setMode(m) {
      currentMode = m;
      ["spam", "forward", "reply", "remote"].forEach(k => {
        document.getElementById("tab-" + k).classList.toggle("active", k === m);
      });
      document.getElementById("remotePanel").style.display = m === "remote" ? "block" : "none";
      document.getElementById("actionPanel").style.display = m === "remote" ? "none" : "block";
      document.getElementById("linkBox").style.display = (m === "forward" || m === "reply") ? "block" : "none";
      document.getElementById("textBox").style.display = (m === "spam" || m === "reply") ? "block" : "none";
    }

    async function sendCode() {
      const p = document.getElementById("phone").value.trim();
      document.getElementById("authBox").textContent = "در حال ارسال کد...";
      const r = await fetch("/api/send_code?phone=" + encodeURIComponent(p));
      const d = await r.json();
      document.getElementById("authBox").textContent = d.msg || "";
    }

    async function verifyCode() {
      const c = document.getElementById("code").value.trim();
      const pw = document.getElementById("pass2fa").value.trim();
      document.getElementById("authBox").textContent = "در حال تایید کد...";
      const r = await fetch("/api/verify_code?code=" + encodeURIComponent(c) + "&password=" + encodeURIComponent(pw));
      const d = await r.json();
      document.getElementById("authBox").textContent = d.msg || "";
      if (d.need_2fa) document.getElementById("twoFaRow").style.display = "flex";
      syncState();
    }

    async function fetchChats(kind) {
      currentKind = kind;
      document.getElementById("chatFilterInfo").textContent = kind === "group" ? "در حال دریافت فقط گروه‌ها..." : "در حال دریافت فقط چت‌های شخصی...";
      const r = await fetch("/api/chats?kind=" + encodeURIComponent(kind));
      const d = await r.json();
      if (!d.ok) {
        document.getElementById("chatFilterInfo").textContent = d.msg || "خطا در دریافت لیست.";
        return;
      }
      loadedItems = d.items || [];
      const label = kind === "group" ? "گروه" : "چت شخصی";
      document.getElementById("chatFilterInfo").textContent = `${loadedItems.length} ${label} دریافت شد. حرف اول را در «جست‌وجو» بنویسید.`;
      document.getElementById("searchInput").value = "";
      onSearchInput();
    }

    function onSearchInput() {
      const q = (document.getElementById("searchInput").value || "").trim().toLowerCase();
      const drop = document.getElementById("searchDrop");
      if (!loadedItems.length) {
        drop.style.display = "none";
        return;
      }
      const matches = q
        ? loadedItems.filter(it => {
            const title = (it.title || "").toLowerCase();
            const uname = (it.username || "").toLowerCase();
            const idStr = String(it.id || "").toLowerCase();
            return title.includes(q) || uname.includes(q) || idStr.includes(q);
          })
        : loadedItems.slice(0, 20);

      if (!matches.length) {
        drop.innerHTML = '<div class="res-item"><div class="res-sub">موردی پیدا نشد.</div></div>';
        drop.style.display = "block";
        return;
      }

      drop.innerHTML = matches.slice(0, 25).map((it, idx) => `
        <div class="res-item" onclick="pickChat(${idx})">
          <div><b>${escapeHtml(it.title)}</b></div>
          <div class="res-sub">${it.username ? "@" + escapeHtml(it.username) + " | " : ""}ID: ${escapeHtml(it.id)}</div>
        </div>
      `).join("");
      drop.style.display = "block";
      window._lastMatches = matches.slice(0, 25);
    }

    function pickChat(idx) {
      const item = (window._lastMatches || [])[idx];
      if (!item) return;
      const targetEl = document.getElementById("targets");
      const chosenVal = item.username ? "@" + item.username : String(item.id);
      const existing = targetEl.value.trim();
      if (!existing) {
        targetEl.value = chosenVal;
      } else {
        const parts = existing.split(",").map(s => s.trim()).filter(Boolean);
        if (!parts.includes(chosenVal)) parts.push(chosenVal);
        targetEl.value = parts.join(", ");
      }
      document.getElementById("searchInput").value = item.title;
      document.getElementById("searchDrop").style.display = "none";
    }

    document.addEventListener("click", (ev) => {
      if (!ev.target.closest(".search-box")) {
        document.getElementById("searchDrop").style.display = "none";
      }
    });

    async function startJob() {
      const q = new URLSearchParams({
        mode: currentMode,
        targets: document.getElementById("targets").value.trim(),
        texts: document.getElementById("texts").value,
        link: document.getElementById("link").value.trim(),
        delay: document.getElementById("delay").value || "1.5",
        max_count: document.getElementById("maxCount").value || "0",
      });
      const r = await fetch("/api/add_job?" + q.toString());
      const d = await r.json();
      document.getElementById("opMsg").textContent = d.msg || "";
      syncState();
    }

    async function remoteInspect() {
      const link = document.getElementById("remoteLink").value.trim();
      const r = await fetch("/api/remote_inspect?link=" + encodeURIComponent(link));
      const d = await r.json();
      document.getElementById("opMsg").textContent = d.msg || "";
    }

    async function remoteJoin() {
      const link = document.getElementById("remoteLink").value.trim();
      const r = await fetch("/api/remote_join?link=" + encodeURIComponent(link));
      const d = await r.json();
      document.getElementById("opMsg").textContent = d.msg || "";
    }

    async function jobCtrl(id, act) {
      await fetch("/api/job_ctrl?id=" + encodeURIComponent(id) + "&act=" + encodeURIComponent(act));
      syncState();
    }

    function escapeHtml(s) {
      return String(s || "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
    }

    async function syncState() {
      const r = await fetch("/api/state");
      const s = await r.json();
      document.getElementById("authBox").textContent = s.auth_status || "";
      const jb = document.getElementById("jobsBox");
      if (!s.jobs || !s.jobs.length) {
        jb.innerHTML = '<div class="small">تسکی وجود ندارد.</div>';
        return;
      }
      jb.innerHTML = s.jobs.map(j => `
        <div class="job">
          <div><b>#${j.id}</b> | ${j.mode} | ${j.state}</div>
          <div class="small">مقصدها: ${(j.targets || []).join(", ")} | ارسال: ${j.sent} | خطا: ${j.err} ${j.last_err ? "| " + j.last_err : ""}</div>
          <div class="row" style="margin-top:6px;margin-bottom:0;">
            <button class="sec" onclick="jobCtrl('${j.id}','toggle')">${j.running ? "توقف" : "ادامه"}</button>
            <button class="del" onclick="jobCtrl('${j.id}','del')">حذف</button>
          </div>
        </div>
      `).join("");
    }

    syncState();
    setInterval(syncState, 2500);
  </script>
</body>
</html>
"""


@app.route("/")
def home():
    return HTML_UI


@app.route("/api/send_code")
def api_send_code():
    return jsonify(run_coro(do_send_code(request.args.get("phone") or ""), timeout=30))


@app.route("/api/verify_code")
def api_verify_code():
    return jsonify(
        run_coro(
            do_verify_code(request.args.get("code") or "", request.args.get("password") or ""),
            timeout=30,
        )
    )


@app.route("/api/chats")
def api_chats():
    kind = (request.args.get("kind") or "group").strip().lower()
    if kind not in ("group", "private"):
        kind = "group"
    return jsonify(run_coro(do_fetch_chats(kind), timeout=25))


@app.route("/api/remote_inspect")
def api_remote_inspect():
    return jsonify(run_coro(do_remote_inspect(request.args.get("link") or ""), timeout=20))


@app.route("/api/remote_join")
def api_remote_join():
    return jsonify(run_coro(do_remote_join(request.args.get("link") or ""), timeout=20))


@app.route("/api/add_job")
def api_add_job():
    global job_seq
    if not run_coro(is_logged_in(), timeout=15):
        return jsonify({"ok": False, "msg": "ابتدا به حساب تلگرام متصل شوید."})

    mode = (request.args.get("mode") or "spam").strip().lower()
    if mode not in ("spam", "forward", "reply"):
        mode = "spam"

    targets = [t.strip() for t in re.split(r"[,\n]+", request.args.get("targets") or "") if t.strip()]
    texts = [t.strip() for t in (request.args.get("texts") or "").split("|||") if t.strip()]
    link = (request.args.get("link") or "").strip()
    delay = float(request.args.get("delay") or 1.5)
    max_count = int(request.args.get("max_count") or 0)

    if not targets:
        return jsonify({"ok": False, "msg": "مقصد را وارد کنید."})

    _, parsed_msg_id = parse_msg_link(link)
    if mode == "forward" and parsed_msg_id <= 0:
        return jsonify({"ok": False, "msg": "لینک پیام معتبر وارد کنید."})
    if mode == "reply" and (not texts or parsed_msg_id <= 0):
        return jsonify({"ok": False, "msg": "برای ریپلای هم لینک پیام و هم متن را وارد کنید."})
    if mode == "spam" and not texts:
        return jsonify({"ok": False, "msg": "متن پیام را وارد کنید."})

    job = {
        "id": str(job_seq),
        "mode": mode,
        "targets": targets,
        "texts": texts,
        "link": link,
        "reply_msg_id": parsed_msg_id,
        "delay": max(0.5, delay),
        "max_count": max(0, max_count),
        "t_idx": 0,
        "m_idx": 0,
        "sent": 0,
        "err": 0,
        "last_err": "",
        "running": True,
        "state": "در حال اجرا",
    }
    job_seq += 1
    jobs.append(job)
    save_panel_data()
    asyncio.run_coroutine_threadsafe(job_worker(job), loop)
    return jsonify({"ok": True, "msg": f"تسک #{job['id']} ({mode}) شروع شد."})


@app.route("/api/job_ctrl")
def api_job_ctrl():
    jid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for j in jobs:
        if j["id"] == jid:
            if act == "toggle":
                j["running"] = not j["running"]
                j["state"] = "در حال اجرا" if j["running"] else "متوقف"
                if j["running"]:
                    asyncio.run_coroutine_threadsafe(job_worker(j), loop)
            elif act == "del":
                jobs.remove(j)
            break
    save_panel_data()
    return jsonify({"ok": True})


@app.route("/api/state")
def api_state():
    return jsonify({
        "connected_user": connected_user,
        "auth_status": auth_status,
        "need_2fa": need_2fa,
        "jobs": [{k: v for k, v in j.items() if not str(k).startswith("_")} for j in jobs],
    })


if __name__ == "__main__":
    load_panel_data()
    Thread(target=start_loop, daemon=True).start()
    print(f"Panel running at: http://127.0.0.1:{PORT}")
    app.run(host="0.0.0.0", port=PORT, threaded=True)
