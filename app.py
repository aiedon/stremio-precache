import zlib
import base64
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import html
import json
import os
import re
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE_DIR = "/opt/stremio-precache"
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
DB_PATH = os.path.join(BASE_DIR, "state.db")
PORT = int(os.environ.get("PORT", "8787"))
HASH_RE = re.compile(r"(?:btih:|/|%2f)([0-9a-fA-F]{40})(?:[^0-9a-fA-F]|$)", re.I)
DIRECT_CACHE_RE = re.compile(r"(?:⚡|/play/(?:alldebrid|realdebrid|torbox|premiumize)/)", re.I)
SEASON_PACK_RE = re.compile(r"(?:\b(?:S\d{1,2}(?!E\d)|SAISON[ ._-]?\d{1,2}|SEASON[ ._-]?\d{1,2}|COMPLETE|INTEGRALE|PACK)\b)", re.I)
FR_RE = re.compile(r"(?:\b(?:MULTI|VFF|VFQ|VFI|TRUEFRENCH|FRENCH|VF|FR)\b|🇫🇷)", re.I)

STREMIO_API = "https://" + "api.strem.io" + "/api/datastoreGet"
STREMIO_LOGIN = "https://" + "api.strem.io" + "/api/login"
ALLDEBRID_UPLOAD = "https://" + "api.alldebrid.com" + "/v4/magnet/upload"
ALLDEBRID_STATUS = "https://" + "api.alldebrid.com" + "/v4.1/magnet/status"
ALLDEBRID_DELETE = "https://" + "api.alldebrid.com" + "/v4/magnet/delete"

DEFAULT_CONFIG = {
    "stremio_auth_keys": "",
    "alldebrid_api_key": "",
    "addon_urls": "",
    "proxy_url": "",
    "no_proxy": "localhost,127.0.0.1,192.168.0.0/16,10.0.0.0/8,172.16.0.0/12",
    "require_fr": False,
    "interval_minutes": 30,
    "daily_scan_time": "03:00",
    "max_items_per_scan": 10,
    "sources_per_item": 3,
    "request_delay_seconds": 0.0,
    "parallel_workers": 3,
    "batch_pause_seconds": 5.0,
}

SYNC_LOCK = threading.Lock()
ADDON_TIMEOUTS = {}
STOP_EVENT = threading.Event()
RATE_LOCK = threading.Lock()
LAST_REQ = 0.0
LAST_RUN_INFO = {"finished_at": "En attente du prochain scan", "errors": []}
LAST_LOGS = []
IS_RUNNING = False
SCAN_PROGRESS = {"done": 0, "total": 0}
CURRENT_TITLE = ""


def log(msg):
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    LAST_LOGS.append(line)
    if len(LAST_LOGS) > 250:
        del LAST_LOGS[:-250]


def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            cfg.update(json.load(f))
    return cfg


def save_config(cfg):
    tmp = CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2, ensure_ascii=False)
    os.chmod(tmp, 0o600)
    os.replace(tmp, CONFIG_PATH)


def init_db():
    conn = sqlite3.connect(DB_PATH, timeout=60, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS items (
            target_id TEXT PRIMARY KEY,
            title TEXT,
            status TEXT,
            info_hash TEXT,
            magnet_id TEXT,
            source_addon TEXT,
            tried_hashes TEXT DEFAULT '[]',
            active_magnets TEXT DEFAULT '[]',
            item_type TEXT DEFAULT 'movie',
            updated_at TEXT
        )
        """
    )
    existing_cols = {
        row[1] for row in conn.execute("PRAGMA table_info(items)").fetchall()
    }
    if "active_magnets" not in existing_cols:
        conn.execute("ALTER TABLE items ADD COLUMN active_magnets TEXT DEFAULT '[]'")
    if "item_type" not in existing_cols:
        conn.execute("ALTER TABLE items ADD COLUMN item_type TEXT DEFAULT 'movie'")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_at TEXT,
            target_id TEXT,
            title TEXT,
            addon TEXT,
            info_hash TEXT,
            magnet_id TEXT,
            event TEXT,
            detail TEXT
        )
        """
    )
    conn.commit()
    return conn


def add_history(conn, target_id, title, addon, info_hash, magnet_id, event, detail=""):
    conn.execute(
        "INSERT INTO history (created_at, target_id, title, addon, info_hash, magnet_id, event, detail) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            time.strftime("%Y-%m-%d %H:%M:%S"),
            target_id,
            title,
            addon,
            info_hash,
            magnet_id,
            event,
            detail,
        ),
    )
    conn.commit()


def normalize_addon_base(raw_url):
    u = raw_url.strip()
    if u.lower().startswith("stremio://"):
        u = "https://" + u[len("stremio://") :]
    parsed = urllib.parse.urlparse(u)
    path = parsed.path or ""
    if path.endswith("/manifest.json"):
        path = path[: -len("/manifest.json")]
    path = path.rstrip("/")
    return urllib.parse.urlunparse((parsed.scheme, parsed.netloc, path, "", "", ""))


def short_addon_name(raw_url):
    val = (raw_url or "").strip()
    if not val:
        return ""
    if "://" not in val:
        return val
    parsed = urllib.parse.urlparse(val)
    host = (parsed.hostname or "").lower()
    if not host:
        return val
    if re.fullmatch(r"\d+\.\d+\.\d+\.\d+", host) or host == "localhost":
        if "aiostreams" in parsed.path.lower() or "/stremio" in parsed.path.lower():
            return "aiostreams"
        if "aiosources" in parsed.path.lower():
            return "aiosources"
        return host
    return host.split(".")[0]


def build_openers(proxy_url, no_proxy):
    direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    proxied = (
        urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url})
        )
        if proxy_url
        else direct
    )
    bypass = [h.strip().lower() for h in no_proxy.split(",") if h.strip()]

    def pick(url):
        host = (urllib.parse.urlparse(url).hostname or "").lower()
        if any(
            host == b
            or (
                not b.endswith(("/8", "/12", "/16", "/24"))
                and host.endswith(f".{b}")
            )
            for b in bypass
        ):
            return direct
        if host.startswith(("127.", "10.", "192.168.")) or host == "localhost":
            return direct
        return proxied

    return pick


class ScanStopped(Exception):
    pass

def http_json(pick_opener, url, payload=None, form=None, headers=None, timeout=60, delay_seconds=0.0):
    if payload is None and form is None and '/stream/' in str(url):
        timeout = min(float(timeout or 25), 25.0)
    if STOP_EVENT.is_set():
        raise ScanStopped("Scan arrete")
    if delay_seconds and delay_seconds > 0:
        time.sleep(delay_seconds)
    hdrs = {"User-Agent": "stremio-precache/2.7"}
    if headers:
        hdrs.update(headers)
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    elif form is not None:
        data = urllib.parse.urlencode(form, doseq=True).encode("utf-8")
        hdrs["Content-Type"] = "application/x-www-form-urlencoded"
    if STOP_EVENT.is_set():
        raise ScanStopped('Scan arrete')
    req = urllib.request.Request(url, data=data, headers=hdrs)
    with pick_opener(url).open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_stremio_auth_key(pick_opener, email, password, delay_seconds=0.0):
    res = http_json(
        pick_opener,
        STREMIO_LOGIN,
        payload={
            "type": "Login",
            "email": email,
            "password": password,
            "facebook": False,
        },
        delay_seconds=delay_seconds,
    )
    if "error" in res:
        raise RuntimeError(str(res["error"]))
    auth_key = (res.get("result") or {}).get("authKey")
    if not auth_key:
        raise RuntimeError("Reponse Stremio sans authKey.")
    return auth_key


def parse_auth_keys(raw):
    accounts = []
    for entry in re.split(r"[\n,]+", raw or ""):
        entry = entry.strip()
        if not entry:
            continue
        if ":" in entry:
            label, key = entry.split(":", 1)
            accounts.append((label.strip(), key.strip()))
        else:
            accounts.append((f"compte-{len(accounts) + 1}", entry))
    return accounts



CINEMETA_SERIES = "https://" + "v3-cinemeta.strem.io" + "/meta/series/"

def decode_stremio_watched(watched_str, raw_videos):
    watched = set()
    if not watched_str:
        return watched
    try:
        parts = watched_str.split(":")
        b64 = parts[-1]
        pad = "=" * ((4 - len(b64) % 4) % 4)
        raw = zlib.decompress(base64.urlsafe_b64decode(b64 + pad))
        bit_len = int(parts[-2]) if len(parts) >= 2 and parts[-2].isdigit() else len(raw) * 8
        all_ids = [v.get("id") for v in raw_videos if v.get("id")]
        for idx in range(min(bit_len, len(all_ids), len(raw) * 8)):
            byte_i = idx // 8
            bit_i = idx % 8
            if raw[byte_i] & (1 << bit_i):
                watched.add(all_ids[idx])
        if len(parts) >= 3 and parts[0].startswith("tt"):
            anchor_id = ":".join(parts[:3])
            if anchor_id in all_ids:
                for vid in all_ids[: all_ids.index(anchor_id) + 1]:
                    watched.add(vid)
    except Exception:
        pass
    return watched


def expand_unwatched_episodes(pick_opener, series_id, series_name, state, delay_seconds=0.0):
    if STOP_EVENT.is_set():
        raise ScanStopped("Scan arrete")
    if series_id.startswith("tmdb:"):
        fallback_vid = (state or {}).get("video_id") or series_id
        return [("series", fallback_vid, series_name)]
    meta_base = CINEMETA_SERIES
    url = f"{meta_base}{urllib.parse.quote(series_id, safe=':')}.json"
    req_timeout = 6 if series_id.startswith("tmdb:") else 25
    try:
        data = http_json(pick_opener, url, timeout=req_timeout, delay_seconds=delay_seconds)
    except Exception as exc:
        log(f"[WARN] Cinemeta {series_name} ({series_id}): {exc}")
        fallback_vid = (state or {}).get("video_id") or series_id
        return [("series", fallback_vid, series_name)]

    videos = ((data.get("meta") or {}).get("videos") or [])
    today_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    valid_videos = []
    for v in videos:
        season = int(v.get("season") or 0)
        ep = int(v.get("episode") or v.get("number") or 0)
        vid = v.get("id") or f"{series_id}:{season}:{ep}"
        released = str(v.get("released") or "")
        if season <= 0 or ep <= 0:
            continue
        if released and released > today_iso:
            continue
        valid_videos.append((season, ep, vid))

    valid_videos.sort(key=lambda x: (x[0], x[1]))
    all_vids = [v[2] for v in valid_videos]
    watched_set = decode_stremio_watched((state or {}).get("watched", ""), videos)

    cur_vid = str((state or {}).get("video_id") or "")
    if cur_vid.count(":") == 2:
        try:
            _, vs, ve = cur_vid.split(":")
            vs_i, ve_i = int(vs), int(ve)
            for s_v, e_v, v_v in valid_videos:
                if s_v < vs_i or (s_v == vs_i and e_v <= ve_i):
                    watched_set.add(v_v)
        except Exception:
            pass
    cur_s = int((state or {}).get("season") or 0)
    cur_e = int((state or {}).get("episode") or 0)
    time_offset = int((state or {}).get("timeOffset") or 0)

    out = []
    for season, ep, vid in valid_videos:
        if vid in watched_set:
            continue
        if not watched_set and cur_s > 0:
            if season < cur_s or (season == cur_s and ep < cur_e):
                continue
            if season == cur_s and ep == cur_e and time_offset == 0 and (state or {}).get("lastWatched"):
                continue
        label = f"{series_name} - S{season:02d}E{ep:02d}"
        out.append(("series", vid, label))

    by_season = {}
    for item_t, vid, lbl in out:
        s_num = int(vid.split(":")[1])
        by_season.setdefault(s_num, []).append((item_t, vid, lbl))

    probed = []
    for s_num in sorted(by_season):
        eps = by_season[s_num]
        if len(eps) == 1:
            probed.append(eps[0])
        else:
            first_vid = eps[0][1]
            probed.append(("series", f"{first_vid}|SEASON_PROBE|{len(eps)}", f"{series_name} - S{s_num:02d} (test pack {len(eps)} ep.)"))
    return probed


TMDB_META_BASE = "https://" + "tmdb-addon.strem.fun" + "/meta/"

def resolve_tmdb_to_imdb(pick_opener, item_type, tmdb_id, name, delay_seconds=0.0):
    url = f"{TMDB_META_BASE}{item_type}/{urllib.parse.quote(tmdb_id, safe=':')}.json"
    try:
        data = http_json(pick_opener, url, timeout=25, delay_seconds=delay_seconds)
        meta = data.get("meta") or {}
        imdb_id = str(meta.get("imdb_id") or meta.get("id") or "").strip()
        if imdb_id.startswith("tt"):
            return imdb_id
    except Exception as exc:
        log(f"[WARN] Conversion TMDB->IMDb {name} ({tmdb_id}): {exc}")
    return None

def get_all_library_items(pick_opener, accounts, delay_seconds=0.0):
    merged = {}
    for label, auth_key in accounts:
        try:
            res = http_json(
                pick_opener,
                STREMIO_API,
                payload={
                    "authKey": auth_key,
                    "collection": "libraryItem",
                    "ids": [],
                    "all": True,
                },
                delay_seconds=delay_seconds,
            )
        except Exception as exc:
            log(f"[WARN] {label} inaccessible : {exc}")
            continue
        if "error" in res:
            log(f"[WARN] {label} refuse : {res['error']}")
            continue
        for entry in res.get("result", []):
            st_cw = entry.get("state") or {}
            in_cw = bool(st_cw.get("lastWatched") or (st_cw.get("timeOffset") or 0) > 0)
            if entry.get("removed") or (entry.get("temp") and not in_cw):
                continue
            item_id = entry.get("_id", "")
            item_type = entry.get("type", "")
            if item_type not in ("movie", "series"):
                continue
            if not item_id.startswith(("tt", "tmdb:")):
                continue
            state = entry.get("state") or {}
            base_name = entry.get("name", item_id)
            if item_type == "series":
                for ep_type, ep_id, ep_title in expand_unwatched_episodes(
                    pick_opener, item_id, base_name, state, delay_seconds=delay_seconds
                ):
                    if ep_id not in merged:
                        merged[ep_id] = (ep_type, ep_id, ep_title)
            else:
                if item_id not in merged:
                    merged[item_id] = (item_type, item_id, base_name)
    return list(merged.values())



ALL_AUDIO_TAGS = ("FR", "MULTI", "VOST", "VO", "UNKNOWN")
_AUDIO_VO_RE = re.compile(r"(?:\bVO\b|\bENG(?:LISH)?\b|\bEN\b|\bJAP(?:ANESE)?\b|\bJPN\b|\bKOR(?:EAN)?\b|\bSPA(?:NISH)?\b|\bESP\b|\bGER(?:MAN)?\b|\bDEU\b|\bITA(?:LIAN)?\b|🇺🇸|🇬🇧|🇯🇵|🇰🇷)", re.I)
_B0 = r"(?:^|[^A-Za-z0-9])"
_B1 = r"(?:$|[^A-Za-z0-9])"
_AUDIO_MULTI_RE = re.compile(rf"{_B0}(?:MULTI|TRUE[._ -]?FRENCH|DUAL|VF\s*/\s*VO){_B1}", re.I)
_AUDIO_VOST_RE = re.compile(rf"{_B0}(?:VOSTFR|VOST|SUB[._ -]?FRENCH|SUBFR){_B1}", re.I)
_AUDIO_FR_RE = re.compile(rf"(?:{_B0}(?:VFF|VOF|VFQ|VOQ|VFI|VF2|VF|FRENCH(?:[._ -]?AUDIO)?|FRA|FRE|FR){_B1}|🇫🇷)", re.I)
_EXTRA_PACK_RE = re.compile(rf"(?:{_B0}(?:PACK|COMPLETE|INTEGRALE|SAISON[._ -]*\d+|E0?1[._ -]*[-aà][._ -]*E?\d{{2}}){_B1})", re.I)
_BAD_RELEASE_RE = re.compile(rf"{_B0}(?:CAM|HDCAM|TS|HDTS|TC|HDTC|TELESYNC|TELECINE|SCR|SCREENER|DVDSCR|R5|SAMPLE){_B1}", re.I)
_ADDON_SPEED_MAP = {}
_ADDON_FAIL_COUNT = {}
_ADDON_SKIP_UNTIL = {}
_ADDON_CB_LOCK = threading.Lock()
ADDON_CB_THRESHOLD = 3
ADDON_CB_SECONDS = 600

def _is_local_addon(ad_url):
    low = str(ad_url).lower()
    return "127.0.0.1" in low or "localhost" in low or "//aiostreams:" in low or "//aiostreams/" in low

def _addon_in_circuit_break(ad_url):
    if _is_local_addon(ad_url):
        return False
    with _ADDON_CB_LOCK:
        until = _ADDON_SKIP_UNTIL.get(ad_url, 0.0)
        if until > time.time():
            return True
        if until:
            _ADDON_SKIP_UNTIL.pop(ad_url, None)
            _ADDON_FAIL_COUNT.pop(ad_url, None)
        return False

def _record_addon_outcome(ad_url, ok):
    if _is_local_addon(ad_url):
        return
    with _ADDON_CB_LOCK:
        if ok:
            _ADDON_FAIL_COUNT.pop(ad_url, None)
            _ADDON_SKIP_UNTIL.pop(ad_url, None)
            return
        cnt = _ADDON_FAIL_COUNT.get(ad_url, 0) + 1
        _ADDON_FAIL_COUNT[ad_url] = cnt
        if cnt >= ADDON_CB_THRESHOLD:
            _ADDON_SKIP_UNTIL[ad_url] = time.time() + ADDON_CB_SECONDS
            log(f"[WARN] Addon mis en pause {ADDON_CB_SECONDS // 60} min apres {cnt} echecs : {ad_url[:60]}")
_SEEDERS_RE = re.compile(r"(?:👤\s*(\d+)|(?:^|[^A-Za-z0-9])(?:seeders?|seeds?|S)\s*[:=]?\s*(\d+)(?:$|[^A-Za-z0-9]))", re.I)

def _extract_seeders(stream_obj):
    bh = stream_obj.get("behaviorHints") or {}
    txt = f"{stream_obj.get('name', '')} {stream_obj.get('title', '')} {stream_obj.get('description', '')} {bh.get('filename', '')}"
    m = _SEEDERS_RE.search(txt)
    if not m:
        return None
    val = m.group(1) or m.group(2)
    return int(val) if val is not None else None

def _get_audio_prefs(cfg):
    raw_order = cfg.get("audio_order")
    if isinstance(raw_order, list):
        order = [t for t in raw_order if t in ALL_AUDIO_TAGS]
    elif isinstance(raw_order, str) and raw_order.strip():
        order = [t.strip().upper() for t in raw_order.split(",") if t.strip().upper() in ALL_AUDIO_TAGS]
    else:
        order = list(ALL_AUDIO_TAGS)
    for t in ALL_AUDIO_TAGS:
        if t not in order:
            order.append(t)
    raw_enabled = cfg.get("audio_enabled")
    if isinstance(raw_enabled, list):
        enabled = [t for t in raw_enabled if t in ALL_AUDIO_TAGS]
    else:
        enabled = ["FR", "MULTI"] if cfg.get("require_fr") else list(ALL_AUDIO_TAGS)
    return order, enabled

def _classify_stream_audio(stream_obj):
    bh = stream_obj.get("behaviorHints") or {}
    txt = f"{stream_obj.get('name', '')} {stream_obj.get('title', '')} {stream_obj.get('description', '')} {bh.get('filename', '')}"
    if _AUDIO_MULTI_RE.search(txt):
        return "MULTI"
    if _AUDIO_VOST_RE.search(txt):
        return "VOST"
    if _AUDIO_FR_RE.search(txt):
        return "FR"
    if _AUDIO_VO_RE.search(txt):
        return "VO"
    return "UNKNOWN"

def _render_audio_picker(cfg):
    order, enabled = _get_audio_prefs(cfg)
    enabled_set = set(enabled)
    rows_html = []
    for tag in order:
        chk = "checked" if tag in enabled_set else ""
        rows_html.append(
            f"<div data-tag='{tag}' style='display:flex;align-items:center;gap:6px;"
            "background:#0f172a;border:1px solid #334155;border-radius:6px;padding:3px 8px'>"
            f"<input type='checkbox' name='audio_enabled' value='{tag}' {chk}>"
            f"<span style='min-width:46px;font-weight:600'>{tag}</span>"
            "<button type='button' onclick='moveAudioRow(this,-1)' style='padding:1px 6px'>↑</button>"
            "<button type='button' onclick='moveAudioRow(this,1)' style='padding:1px 6px'>↓</button></div>"
        )
    js = (
        "<script>"
        "function syncAudioOrder(){"
        "var box=document.getElementById('audio-prio-list');"
        "var inp=document.getElementById('audio-order-input');"
        "if(!box||!inp)return;"
        "inp.value=Array.from(box.children).map(function(el){return el.getAttribute('data-tag');}).join(',');"
        "}"
        "function moveAudioRow(btn,dir){"
        "var r=btn.parentNode,p=r.parentNode;"
        "if(dir<0&&r.previousElementSibling){p.insertBefore(r,r.previousElementSibling);}"
        "else if(dir>0&&r.nextElementSibling){p.insertBefore(r.nextElementSibling,r);}"
        "syncAudioOrder();"
        "}"
        "</script>"
    )
    return (
        "<div style='margin-top:6px'><label>Langues acceptees et ordre de priorite</label>"
        f"<input type='hidden' id='audio-order-input' name='audio_order' value='{','.join(order)}'>"
        f"<div id='audio-prio-list' style='display:flex;flex-wrap:wrap;gap:6px;margin-top:4px'>{''.join(rows_html)}</div>"
        f"{js}</div>"
    )


_STREAM_TLS = threading.local()
HASH_COOLDOWN_SECONDS = 3600

def _get_stream_cache():
    c = getattr(_STREAM_TLS, "cache", None)
    if c is None:
        c = {}
        _STREAM_TLS.cache = c
    return c

def _cooldown_db_exec(query, params=(), fetch=False):
    try:
        db_path = globals().get("DB_PATH", "/opt/stremio-precache/state.db")
        with sqlite3.connect(str(db_path), timeout=10.0) as _c:
            _c.execute("PRAGMA journal_mode=WAL;")
            _c.execute("PRAGMA busy_timeout=10000;")
            _c.execute(
                "CREATE TABLE IF NOT EXISTS cooldown_hashes ("
                "info_hash TEXT PRIMARY KEY, expires_at REAL NOT NULL)"
            )
            cur = _c.execute(query, params)
            return cur.fetchall() if fetch else None
    except Exception:
        return [] if fetch else None


def _purge_expired_cooldowns():
    _cooldown_db_exec("DELETE FROM cooldown_hashes WHERE expires_at <= ?", (time.time(),))

def _mark_hash_cooldown(info_hash, ttl=HASH_COOLDOWN_SECONDS):
    if info_hash:
        _cooldown_db_exec(
            "INSERT OR REPLACE INTO cooldown_hashes(info_hash, expires_at) VALUES (?, ?)",
            (str(info_hash).lower(), time.time() + float(ttl)),
        )

def _is_hash_in_cooldown(info_hash):
    if not info_hash:
        return False
    rows = _cooldown_db_exec(
        "SELECT expires_at FROM cooldown_hashes WHERE info_hash = ?",
        (str(info_hash).lower(),),
        fetch=True,
    )
    if not rows:
        return False
    if float(rows[0][0]) > time.time():
        return True
    _cooldown_db_exec("DELETE FROM cooldown_hashes WHERE info_hash = ?", (str(info_hash).lower(),))
    return False


_orig_log_for_speed = log
def log(msg, *args, **kwargs):
    _m = re.match(r"^\[SPEED\]\s+([^:]+?)\s*:\s*([0-9.]+)s", str(msg))
    if _m:
        try:
            _ADDON_SPEED_MAP[_m.group(1).strip().lower()] = float(_m.group(2))
        except ValueError:
            pass
    return _orig_log_for_speed(msg, *args, **kwargs)

def collect_candidates_by_priority(pick_opener, addons, item_type, target_id, require_fr, sources_limit, delay_seconds=0.0):
    if STOP_EVENT.is_set():
        raise ScanStopped("Scan arrete")
    _order, _enabled = _get_audio_prefs(load_config())
    active_tags = [t for t in _order if t in _enabled]
    if not active_tags:
        return []
    orig_http = globals()["http_json"]

    def _cached_http(po, url, *a, **kw):
        if kw.get("payload") is None and kw.get("form") is None and "/stream/" in str(url):
            key = (id(po), str(url))
            _sc = _get_stream_cache()
            if key in _sc:
                return _sc[key]
            res = orig_http(po, url, *a, **kw)
            _sc[key] = res
            return res
        return orig_http(po, url, *a, **kw)

    globals()["http_json"] = _cached_http
    try:
        out = []
        seen = set()
        def _addon_latency(ad_url):
            low = str(ad_url).lower()
            for k, v in _ADDON_SPEED_MAP.items():
                if k and k in low:
                    return v
            return 999.0
        addons = sorted(addons, key=_addon_latency)
        _quota = max(1, int(sources_limit or 1))
        for tag in active_tags:
            for addon in addons:
                if _addon_in_circuit_break(addon):
                    continue
                try:
                    cands = collect_candidates(
                    pick_opener,
                    addon,
                    item_type,
                    target_id,
                    require_fr,
                    delay_seconds=delay_seconds,
                    only_tag=tag,
                )
                    _record_addon_outcome(addon, True)
                except ScanStopped:
                    raise
                except Exception:
                    _record_addon_outcome(addon, False)
                    cands = []
                for h in cands:
                    if h not in seen:
                        seen.add(h)
                        out.append((addon, h))
                        if len(out) >= _quota:
                            break
                if len(out) >= _quota:
                    break
            if len(out) >= _quota:
                break
        if not out:
            log(f"[SKIP] {target_id} : 0 hash retenu (audio={','.join(active_tags) or 'aucun'})")
        return out
    finally:
        globals()["http_json"] = orig_http
        _get_stream_cache().clear()


def collect_candidates(pick_opener, addon_url, item_type, target_id, require_fr, delay_seconds=0.0, only_tag=None):
    base = normalize_addon_base(addon_url)
    _order, _enabled = _get_audio_prefs(load_config())
    _active_order = [t for t in _order if t in _enabled]
    if only_tag is not None:
        _active_order = [only_tag] if only_tag in _active_order else []
    real_tid = target_id.split("|", 1)[0]
    is_probe = "|SEASON_PROBE|" in target_id
    url = f"{base}/stream/{item_type}/{urllib.parse.quote(real_tid, safe=':')}.json"
    try:
        data = http_json(pick_opener, url, timeout=60, delay_seconds=delay_seconds)
    except Exception as exc:
        log(f"[WARN] {short_addon_name(addon_url)} -> {target_id}: {exc}")
        return []
    fr_list, other_list, seen = [], [], set()
    direct_cached_found = False
    for s in data.get("streams", []):
        ih = (s.get("infoHash") or "").lower()
        bh_file = (s.get("behaviorHints") or {}).get("filename", "")
        label = f"{s.get('name', '')} {s.get('title', '')} {s.get('description', '')} {bh_file}"
        is_fr = bool(FR_RE.search(label))
        if not ih:
            blob = f"{s.get('url', '')} {json.dumps(s.get('behaviorHints') or {})}"
            m_hash = HASH_RE.search(blob)
            if m_hash:
                ih = m_hash.group(1).lower()
        _audio_tag = _classify_stream_audio(s)
        _order, _enabled = _get_audio_prefs(load_config())
        _active_order = [t for t in _order if t in _enabled]
        if only_tag is not None:
            _active_order = [only_tag] if only_tag in _active_order else []
        if not ih:
            raw_s = f"{s.get('name', '')} {s.get('description', '')} {s.get('url', '')}"
            if DIRECT_CACHE_RE.search(raw_s) and _audio_tag in _active_order:
                direct_cached_found = True
            continue
        if ih in seen or _is_hash_in_cooldown(ih):
            continue
        seen.add(ih)
        is_pack = bool(SEASON_PACK_RE.search(label))
        _bh_p = s.get('behaviorHints') or {}
        _txt_p = f"{s.get('name', '')} {s.get('title', '')} {s.get('description', '')} {_bh_p.get('filename', '')}"
        if is_probe and not (is_pack or _EXTRA_PACK_RE.search(_txt_p)):
            continue
        if _audio_tag in _active_order:
            _seeds = _extract_seeders(s)
            if _seeds == 0:
                continue
            _bad_rank = 1 if _BAD_RELEASE_RE.search(_txt_p) else 0
            _seed_rank = -(_seeds if _seeds is not None else -1)
            fr_list.append((_active_order.index(_audio_tag), _bad_rank, _seed_rank, len(fr_list), ih))
    fr_list.sort(key=lambda x: (x[0], x[1], x[2], x[3]))
    ordered_hashes = [x[4] for x in fr_list]
    if not ordered_hashes:
        if direct_cached_found:
            return ["__DIRECT_CACHED__"]
        pass
    return ordered_hashes


def upload_magnets_batch(pick_opener, ad_key, info_hashes, delay_seconds=0.0):
    if not info_hashes:
        return []
    mags = ["magnet:?xt=urn:btih:" + h for h in info_hashes]
    resp = http_json(
        pick_opener,
        ALLDEBRID_UPLOAD,
        form={"magnets[]": mags},
        headers={"Authorization": f"Bearer {ad_key}"},
        delay_seconds=delay_seconds,
    )
    if resp.get("status") != "success":
        err_blob = str(resp).upper()
        if any(k in err_blob for k in ("429", "RATE", "TOO_MANY", "LIMIT")):
            log("[WARN] Limite AllDebrid atteinte, pause automatique de 60s...")
            STOP_EVENT.wait(60)
        return [(h, None, False, resp) for h in info_hashes]
    items = (resp.get("data") or {}).get("magnets") or []
    out = []
    for idx, h in enumerate(info_hashes):
        if idx >= len(items):
            out.append((h, None, False, "missing"))
        elif items[idx].get("error"):
            out.append((h, None, False, items[idx]["error"]))
        else:
            m = items[idx]
            out.append((h, str(m.get("id", "")), bool(m.get("ready")), m))
    return out


def upload_magnet(pick_opener, ad_key, info_hash, delay_seconds=0.0):
    res = upload_magnets_batch(
        pick_opener, ad_key, [info_hash], delay_seconds=delay_seconds
    )
    if not res:
        return None, False, "empty"
    _, magnet_id, is_ready, detail = res[0]
    return magnet_id, is_ready, detail

def check_magnet_status(pick_opener, ad_key, magnet_id, delay_seconds=0.0):
    resp = http_json(
        pick_opener,
        ALLDEBRID_STATUS,
        form={"id": magnet_id},
        headers={"Authorization": f"Bearer {ad_key}"},
        delay_seconds=delay_seconds,
    )
    magnet = (resp.get("data") or {}).get("magnets") or {}
    if isinstance(magnet, list):
        magnet = magnet[0] if magnet else {}
    return magnet


def refresh_downloading(pick_opener, ad_key, conn, delay_seconds=0.0):
    rows = conn.execute(
        "SELECT target_id, title, magnet_id, info_hash, source_addon, active_magnets "
        "FROM items WHERE status = 'downloading'"
    ).fetchall()
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    for target_id, title, primary_mid, primary_ih, primary_addon, raw_active in rows:
        try:
            active = json.loads(raw_active or "[]")
        except Exception:
            active = []
        if not active and primary_mid:
            active = [
                {
                    "magnet_id": primary_mid,
                    "info_hash": primary_ih or "",
                    "addon": primary_addon or "",
                }
            ]
        still_active = []
        became_cached = None
        for entry in active:
            mid = entry.get("magnet_id", "")
            if not mid:
                continue
            try:
                magnet = check_magnet_status(
                    pick_opener, ad_key, mid, delay_seconds=delay_seconds
                )
                code = magnet.get("statusCode")
                if code == 4:
                    became_cached = entry
                    break
                if isinstance(code, int) and code >= 5:
                    add_history(
                        conn,
                        target_id,
                        title,
                        short_addon_name(entry.get("addon", "")),
                        entry.get("info_hash", ""),
                        mid,
                        "failed",
                        str(magnet.get("status") or f"statusCode={code}"),
                    )
                    log(f"[FAILED] {title} ({entry.get('info_hash', '')[:10]}) code={code}")
                else:
                    still_active.append(entry)
            except Exception as exc:
                log(f"[WARN] Statut magnet {mid}: {exc}")
                still_active.append(entry)

        if became_cached:
            conn.execute(
                "UPDATE items SET status = 'cached', info_hash = ?, magnet_id = ?, "
                "source_addon = ?, active_magnets = '[]', updated_at = ? WHERE target_id = ?",
                (
                    became_cached.get("info_hash", ""),
                    became_cached.get("magnet_id", ""),
                    short_addon_name(became_cached.get("addon", "")),
                    now,
                    target_id,
                ),
            )
            conn.commit()
            add_history(
                conn,
                target_id,
                title,
                short_addon_name(became_cached.get("addon", "")),
                became_cached.get("info_hash", ""),
                became_cached.get("magnet_id", ""),
                "cached",
                "Telechargement termine sur AllDebrid",
            )
            log(f"[READY] Cache termine : {title} ({target_id})")
        elif active and not still_active:
            conn.execute(
                "UPDATE items SET status = 'retry', active_magnets = '[]', updated_at = ? "
                "WHERE target_id = ?",
                (now, target_id),
            )
            conn.commit()
            log(f"[RETRY] Toutes les sources actives ont echoue pour {title}")
        else:
            conn.execute(
                "UPDATE items SET active_magnets = ? WHERE target_id = ?",
                (json.dumps(still_active), target_id),
            )
            conn.commit()


def process_single_item(
    conn,
    pick_opener,
    ad_key,
    addons,
    require_fr,
    sources_limit,
    delay_seconds,
    item_type,
    target_id,
    title,
    force_new_sources=False,
):
    if STOP_EVENT.is_set():
        raise ScanStopped("Scan arrete")
    global CURRENT_TITLE
    CURRENT_TITLE = title or target_id
    row = conn.execute(
        "SELECT status, tried_hashes, active_magnets, updated_at FROM items WHERE target_id = ?",
        (target_id,),
    ).fetchone()
    if row and row[0] == "cached" and not force_new_sources:
        return False

    if row and row[0] == "empty" and row[3]:
        try:
            _age = (datetime.now() - datetime.strptime(row[3][:19], "%Y-%m-%d %H:%M:%S")).total_seconds()
            if _age < 23 * 3600:
                return "skipped_empty"
        except ValueError:
            pass
    tried = set(json.loads(row[1])) if row and row[1] else set()
    try:
        active = json.loads(row[2]) if row and row[2] else []
    except Exception:
        active = []
    if force_new_sources:
        active = []

    now = time.strftime("%Y-%m-%d %H:%M:%S")
    sql = (
        "INSERT OR REPLACE INTO items "
        "(target_id, title, status, info_hash, magnet_id, source_addon, tried_hashes, active_magnets, item_type, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )

    sent_now = 0
    _prio_pairs = collect_candidates_by_priority(
        pick_opener, addons, item_type, target_id, require_fr, sources_limit + len(tried), delay_seconds=delay_seconds
    )
    _prio_by_addon = {}
    for _ad, _h in _prio_pairs:
        _prio_by_addon.setdefault(_ad, []).append(_h)
    for addon in list(_prio_by_addon.keys()):
        log(f'[ADDON] {title} -> {short_addon_name(addon)}')
        if sent_now >= sources_limit:
            break
        addon_label = short_addon_name(addon)
        candidates = [
            ih
            for ih in _prio_by_addon.get(addon, [])
            if ih not in tried
        ]
        if candidates == ["__DIRECT_CACHED__"]:
            now = time.strftime("%Y-%m-%d %H:%M:%S")
            conn.execute(
                "INSERT OR REPLACE INTO items "
                "(target_id, title, status, info_hash, magnet_id, source_addon, tried_hashes, active_magnets, item_type, updated_at) "
                "VALUES (?, ?, 'cached', '', 'direct', ?, ?, '[]', ?, ?)",
                (target_id, title, addon_label, json.dumps(sorted(tried)), item_type, now),
            )
            conn.commit()
            add_history(conn, target_id, title, addon_label, "", "direct", "cached", "deja en cache (flux debride)")
            log(f"[CACHED] {title} via {addon_label} (deja en cache)")
            return
        for ih in candidates:
            if sent_now >= sources_limit:
                break
            tried.add(ih)
            magnet_id, is_ready, detail = upload_magnet(
                pick_opener, ad_key, ih, delay_seconds=delay_seconds
            )
            if not magnet_id:
                add_history(
                    conn, target_id, title, addon_label, ih, "", "upload_error", str(detail)
                )
                _lvl = 'INFO' if 'MAGNET_PROCESSING_COOLDOWN' in str(detail) else 'ERR'
                if _lvl == 'INFO' and 'ih' in locals():
                    _mark_hash_cooldown(ih)
                log(f"[{_lvl}] {title} ({ih[:10]}) via {addon_label}: {detail}")
                continue
            sent_now += 1
            if is_ready:
                conn.execute(
                    sql,
                    (
                        target_id,
                        title,
                        "cached",
                        ih,
                        magnet_id,
                        addon_label,
                        json.dumps(sorted(tried)),
                        "[]",
                        item_type,
                        now,
                    ),
                )
                conn.commit()
                add_history(
                    conn,
                    target_id,
                    title,
                    addon_label,
                    ih,
                    magnet_id,
                    "cached",
                    "Disponible immediatement en cache",
                )
                log(f"[CACHED] {title} -> {addon_label} ({ih[:10]})")
                return True
            active.append({"magnet_id": magnet_id, "info_hash": ih, "addon": addon_label})
            add_history(
                conn,
                target_id,
                title,
                addon_label,
                ih,
                magnet_id,
                "downloading",
                f"Source {sent_now}/{sources_limit} envoyee sur AllDebrid",
            )
            log(f"[UNCACHED] {title} ({sent_now}/{sources_limit}) via {addon_label} -> {ih[:10]}")

    if active:
        last = active[-1]
        conn.execute(
            sql,
            (
                target_id,
                title,
                "downloading",
                last["info_hash"],
                last["magnet_id"],
                last["addon"],
                json.dumps(sorted(tried)),
                json.dumps(active),
                item_type,
                now,
            ),
        )
        conn.commit()
        return True
    if force_new_sources:
        conn.execute(
            sql,
            (
                target_id,
                title,
                "retry",
                "",
                "",
                "",
                json.dumps(sorted(tried)),
                "[]",
                item_type,
                now,
            ),
        )
        conn.commit()
        log(f"[INFO] Aucune nouvelle source disponible pour {title}")
    return False


def retry_single_item(target_id, reset_hashes=False):
    global IS_RUNNING, CURRENT_TITLE
    if not SYNC_LOCK.acquire(blocking=False):
        log("[INFO] Un scan est deja en cours, reessaie dans quelques secondes.")
        return
    STOP_EVENT.clear()
    SCAN_PROGRESS["done"] = 0
    SCAN_PROGRESS["total"] = 0
    IS_RUNNING = True
    try:
        cfg = load_config()
        addons = [
            u.strip()
            for u in re.split(r"[\n,]+", cfg.get("addon_urls", ""))
            if u.strip()
        ]
        ad_key = cfg.get("alldebrid_api_key", "").strip()
        if not addons or not ad_key:
            log("[INFO] Configuration incomplete pour la relance.")
            return
        delay_seconds = max(0.0, float(cfg.get("request_delay_seconds") or 0.0))
        conn = init_db()
        row = conn.execute(
            "SELECT title, item_type FROM items WHERE target_id = ?", (target_id,)
        ).fetchone()
        if not row:
            conn.close()
            return
        title, item_type = row[0] or target_id, row[1] or "movie"
        if reset_hashes:
            conn.execute(
                "UPDATE items SET tried_hashes = '[]', active_magnets = '[]', status = 'retry', updated_at = ? "
                "WHERE target_id = ?",
                (time.strftime("%Y-%m-%d %H:%M:%S"), target_id),
            )
            conn.commit()
            add_history(
                conn,
                target_id,
                title,
                "",
                "",
                "",
                "reset",
                "Hash deja essayes reinitialises",
            )
            log(f"[RESET] Hash reinitialises pour {title}")
        pick_opener = build_openers(
            cfg.get("proxy_url", "").strip(), cfg.get("no_proxy", "")
        )
        sources_limit = max(1, int(cfg.get("sources_per_item") or 3))
        log(f"[RETRY] Recherche de nouvelles sources pour {title} (max {sources_limit})...")
        process_single_item(
            conn,
            pick_opener,
            ad_key,
            addons,
            bool(cfg.get("require_fr")),
            sources_limit,
            delay_seconds,
            item_type,
            target_id,
            title,
            force_new_sources=True,
        )
        conn.close()
    except Exception as exc:
        _lvl = 'INFO' if 'MAGNET_PROCESSING_COOLDOWN' in str(exc) else 'ERR'
        if _lvl == 'INFO' and 'ih' in locals():
            _mark_hash_cooldown(ih)
        log(f"[{_lvl}] Relance interrompue : {exc}")
    finally:
        LAST_RUN_INFO["finished_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        LAST_RUN_INFO["errors"] = [L for L in list(LAST_LOGS) if "[ERR]" in L or "UPLOAD_ERROR" in L or "[FAILED]" in L][-3:]
        CURRENT_TITLE = ""
        IS_RUNNING = False
        SYNC_LOCK.release()



def expire_stale_downloading(pick_opener, ad_key, delay_seconds=0.0, max_age_hours=24):
    conn = init_db()
    rows = conn.execute(
        "SELECT target_id, title, magnet_id, updated_at FROM items WHERE status = 'downloading'"
    ).fetchall()
    now_dt = datetime.now()
    for target_id, title, magnet_id, updated_at in rows:
        if not updated_at:
            continue
        try:
            dt = datetime.strptime(updated_at[:19], "%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
        if (now_dt - dt).total_seconds() < max_age_hours * 3600:
            continue
        if magnet_id:
            try:
                http_json(
                    pick_opener,
                    ALLDEBRID_DELETE,
                    form={"id": str(magnet_id)},
                    headers={"Authorization": f"Bearer {ad_key}"},
                    delay_seconds=delay_seconds,
                )
            except Exception as exc:
                log(f"[WARN] Suppression magnet {magnet_id}: {exc}")
        conn.execute(
            "UPDATE items SET status = 'retry', magnet_id = '', active_magnets = '[]', updated_at = ? WHERE target_id = ?",
            (now_dt.strftime("%Y-%m-%d %H:%M:%S"), target_id),
        )
        log(f"[RETRY] Timeout 24h depasse pour {title}, recherche d'une autre source.")
    conn.commit()
    conn.close()


def mark_empty_item(conn, target_id, title, item_type):
    row = conn.execute(
        "SELECT status FROM items WHERE target_id = ?", (target_id,)
    ).fetchone()
    if row and row[0] in ("cached", "downloading"):
        return
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    conn.execute(
        "INSERT OR REPLACE INTO items "
        "(target_id, title, status, info_hash, magnet_id, magnet_ids, source_addon, tried_hashes, item_type, updated_at) "
        "VALUES (?, ?, 'empty', '', '', '[]', '-', COALESCE((SELECT tried_hashes FROM items WHERE target_id = ?), '[]'), ?, ?)",
        (target_id, title, target_id, item_type, now),
    )
    conn.commit()


def calibrate_addon_timeouts(pick_opener, addons):
    ADDON_TIMEOUTS.clear()
    for addon in addons:
        base = normalize_addon_base(addon)
        url = f"{base}/stream/movie/tt0110912.json"
        t0 = time.monotonic()
        try:
            http_json(pick_opener, url, timeout=60, delay_seconds=0.0)
            elapsed = time.monotonic() - t0
            cal = max(10.0, min(90.0, round(elapsed * 2.0 + 5.0, 1)))
            ADDON_TIMEOUTS[base] = cal
            log(f"[SPEED] {short_addon_name(base)} : {elapsed:.1f}s -> timeout cale a {cal:.0f}s")
        except Exception as exc:
            ADDON_TIMEOUTS[base] = 45.0
            log(f"[SPEED] {short_addon_name(base)} : echec pre-test ({exc}) -> timeout 45s")


def expand_single_season_episodes(pick_opener, probe_target_id, probe_title, delay_seconds=0.0):
    if STOP_EVENT.is_set():
        raise ScanStopped("Scan arrete")
    parts = probe_target_id.split("|")
    base_vid = parts[0]
    sid, s_str, e_str = base_vid.split(":")
    target_s, start_e = int(s_str), int(e_str)
    series_name = probe_title.split(" - S")[0]
    url = f"{CINEMETA_SERIES}{urllib.parse.quote(sid)}.json"
    data = http_json(pick_opener, url, timeout=30, delay_seconds=delay_seconds)
    today_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    eps = []
    for v in ((data.get("meta") or {}).get("videos") or []):
        s = int(v.get("season") or 0)
        e = int(v.get("episode") or v.get("number") or 0)
        rel = str(v.get("released") or "")
        if s == target_s and e >= start_e and (not rel or rel <= today_iso):
            vid = v.get("id") or f"{sid}:{s}:{e}"
            eps.append(("series", vid, f"{series_name} - S{s:02d}E{e:02d}"))
    eps.sort(key=lambda x: int(x[1].split(":")[2]))
    return eps

def run_sync():
    global IS_RUNNING, CURRENT_TITLE
    if not SYNC_LOCK.acquire(blocking=False):
        log("[INFO] Un scan est deja en cours.")
        return
    STOP_EVENT.clear()
    IS_RUNNING = True
    try:
        cfg = load_config()
        accounts = parse_auth_keys(cfg.get("stremio_auth_keys", ""))
        addons = [
            u.strip()
            for u in re.split(r"[\n,]+", cfg.get("addon_urls", ""))
            if u.strip()
        ]
        ad_key = cfg.get("alldebrid_api_key", "").strip()
        if not accounts or not addons or not ad_key:
            log("[INFO] Configuration incomplete (comptes Stremio, addons ou cle AllDebrid).")
            return

        pick_opener = build_openers(
            cfg.get("proxy_url", "").strip(), cfg.get("no_proxy", "")
        )
        require_fr = bool(cfg.get("require_fr"))
        max_items = max(0, int(cfg.get("max_items_per_scan") or 0))
        sources_limit = max(1, int(cfg.get("sources_per_item") or 3))
        delay_seconds = max(0.0, float(cfg.get("request_delay_seconds") or 0.0))
        conn = init_db()
        expire_stale_downloading(pick_opener, ad_key, delay_seconds=delay_seconds)
        refresh_downloading(pick_opener, ad_key, conn, delay_seconds=delay_seconds)

        items = get_all_library_items(
            pick_opener, accounts, delay_seconds=delay_seconds
        )
        limit_lbl = str(max_items) if max_items > 0 else "illimite"
        log(
            f"[INFO] {len(items)} titre(s) dans la bibliotheque Stremio "
            f"(limite={limit_lbl}, sources/titre={sources_limit}, delai={delay_seconds}s)."
        )

        workers = max(1, min(100, int(cfg.get("parallel_workers") or 3)))
        pending = []
        reasons = {"nouveau": 0, "sources+": 0, "en_cours": 0, "sans_resultat": 0}
        for item_type, target_id, title in items:
            row = conn.execute(
                "SELECT status, magnet_ids, tried_hashes FROM items WHERE target_id = ?",
                (target_id,),
            ).fetchone()
            reason = None
            if not row:
                reason = "nouveau"
            else:
                st, mids_j, tried_j = row
                try:
                    n_sent = max(len(json.loads(mids_j or "[]")), len(json.loads(tried_j or "[]")))
                except Exception:
                    n_sent = 0
                if st == "cached":
                    reason = None
                elif st == "downloading":
                    reason = "sources+" if n_sent < sources_limit else "en_cours"
                elif st == "retry":
                    reason = "en_cours"
                elif st == "empty":
                    reason = "sans_resultat"
            if not reason:
                continue
            reasons[reason] += 1
            if max_items > 0 and len(pending) >= max_items:
                log(f"[INFO] Limite de test atteinte ({max_items} titres traites).")
                break
            pending.append((item_type, target_id, title))

        if not pending:
            log("[INFO] Rien a scanner : bibliotheque deja traitee et a jour.")
            conn.close()
            return
        calibrate_addon_timeouts(pick_opener, addons)
        log(
            f"[INFO] Declencheurs : nouveau={reasons['nouveau']}, sources+={reasons['sources+']}, "
            f"en_cours={reasons['en_cours']}, sans_resultat={reasons['sans_resultat']}."
        )

        def _worker(it):
            if STOP_EVENT.is_set():
                return
            log(f'[SCAN] {it[2]} ({it[1]})')
            wconn = init_db()
            try:
                process_single_item(
                    wconn,
                    pick_opener,
                    ad_key,
                    addons,
                    require_fr,
                    sources_limit,
                    delay_seconds,
                    it[0],
                    it[1],
                    it[2],
                )
                if "|SEASON_PROBE|" in it[1]:
                    row_chk = wconn.execute("SELECT status FROM items WHERE target_id = ?", (it[1],)).fetchone()
                    if not row_chk or row_chk[0] == "retry":
                        if row_chk and row_chk[0] == "retry":
                            wconn.execute("DELETE FROM items WHERE target_id = ?", (it[1],))
                            wconn.commit()
                        log(f"[PACK] Aucun pack trouve pour {it[2]}, bascule en episodes unitaires.")
                        for ep_it in expand_single_season_episodes(pick_opener, it[1], it[2], delay_seconds=delay_seconds):
                            process_single_item(wconn, pick_opener, ad_key, addons, require_fr, sources_limit, delay_seconds, ep_it[0], ep_it[1], ep_it[2])
                    else:
                        mark_empty_item(wconn, it[1], it[2], it[0])
                else:
                    mark_empty_item(wconn, it[1], it[2], it[0])
            finally:
                wconn.close()
                SCAN_PROGRESS["done"] += 1

        SCAN_PROGRESS["total"] = len(pending)
        batch_pause = max(0.0, float(cfg.get("batch_pause_seconds") or 0.0))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for idx in range(0, len(pending), workers):
                if STOP_EVENT.is_set():
                    break
                chunk = pending[idx : idx + workers]
                log(f"[VAGUE] {idx + 1}..{idx + len(chunk)} / {len(pending)} (pause={batch_pause}s)")
                futs = [pool.submit(_worker, it) for it in chunk]
                for fut in as_completed(futs):
                    try:
                        fut.result()
                    except Exception as exc:
                        log(f'[ERR] Worker: {type(exc).__name__}: {exc}')
                if idx + workers < len(pending) and batch_pause > 0 and not STOP_EVENT.is_set():
                    STOP_EVENT.wait(batch_pause)
        if False:
            process_single_item(
                conn,
                pick_opener,
                ad_key,
                addons,
                require_fr,
                sources_limit,
                delay_seconds,
                item_type,
                target_id,
                title,
                force_new_sources=False,
            )
        conn.close()
    except Exception as exc:
        _lvl = 'INFO' if 'MAGNET_PROCESSING_COOLDOWN' in str(exc) else 'ERR'
        if _lvl == 'INFO' and 'ih' in locals():
            _mark_hash_cooldown(ih)
        log(f"[{_lvl}] Scan interrompu : {exc}")
    finally:
        LAST_RUN_INFO["finished_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        LAST_RUN_INFO["errors"] = [L for L in list(LAST_LOGS) if "[ERR]" in L or "UPLOAD_ERROR" in L or "[FAILED]" in L][-3:]
        CURRENT_TITLE = ""
        IS_RUNNING = False
        SYNC_LOCK.release()


def scheduler_loop():
    while True:
        cfg = load_config()
        raw_t = str(cfg.get("daily_scan_time") or "03:00").strip()
        try:
            hh, mm = [int(x) for x in raw_t.split(":", 1)]
            hh = max(0, min(23, hh))
            mm = max(0, min(59, mm))
        except Exception:
            hh, mm = 3, 0
        now = datetime.now()
        target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        remaining = (target - now).total_seconds()
        while remaining > 0:
            time.sleep(min(30, remaining))
            cfg2 = load_config()
            if str(cfg2.get("daily_scan_time") or "03:00").strip() != raw_t:
                break
            remaining = (target - datetime.now()).total_seconds()
        else:
            run_sync()

prog_txt = f" — Progression : {SCAN_PROGRESS['done']}/{SCAN_PROGRESS['total']} ({int(100 * SCAN_PROGRESS['done'] / SCAN_PROGRESS['total'])}%)" if IS_RUNNING and SCAN_PROGRESS["total"] > 0 else ""

def render_page(notice=""):
    lc = init_db(); cc = lc.execute("SELECT COUNT(*) FROM items WHERE status='cached'").fetchone()[0]; cd = lc.execute("SELECT COUNT(*) FROM items WHERE status='downloading'").fetchone()[0]; ce = lc.execute("SELECT COUNT(*) FROM items WHERE status='empty'").fetchone()[0]; mu = lc.execute("SELECT MAX(updated_at) FROM items").fetchone()[0] or ""; lc.close()
    summ = f"{cc} cached | {cd} en cours | {ce} sans source"; last_dt = LAST_RUN_INFO["finished_at"] if LAST_RUN_INFO["finished_at"] != "En attente du prochain scan" else (mu or "Aucun scan")
    err_h = ("<div style='margin-top:6px;padding:8px;border-radius:6px;background:#3d1418;border:1px solid #f85149;color:#ffa198;font-size:13px'><strong>Erreurs :</strong><ul style='margin:4px 0 0 18px'>" + "".join(f"<li><code>{html.escape(e)}</code></li>" for e in LAST_RUN_INFO["errors"]) + "</ul></div>") if LAST_RUN_INFO.get("errors") else ""
    last_run_banner = f"<div class='card' style='padding:12px 16px;margin-bottom:14px;border-left:4px solid #2f81f7'><div style='font-size:14px'><strong>Derniere execution :</strong> {html.escape(str(last_dt))} &nbsp;|&nbsp; <span style='color:#8b949e'>{html.escape(summ)}</span></div>{err_h}</div>"
    prog_bar_html = (f"<div style='margin:0 0 10px'><div style='font-size:13px;margin-bottom:4px;color:#8b949e'>Progression : {SCAN_PROGRESS['done']} / {SCAN_PROGRESS['total']} ({int(100 * SCAN_PROGRESS['done'] / SCAN_PROGRESS['total'])}%)</div><progress value='{SCAN_PROGRESS['done']}' max='{SCAN_PROGRESS['total']}' style='width:100%;height:14px;accent-color:#2f81f7'></progress></div>" if IS_RUNNING and SCAN_PROGRESS["total"] > 0 else "")
    prog_txt = f" — Progression : {SCAN_PROGRESS['done']}/{SCAN_PROGRESS['total']} ({int(100 * SCAN_PROGRESS['done'] / SCAN_PROGRESS['total'])}%)" if IS_RUNNING and SCAN_PROGRESS["total"] > 0 else ""
    cfg = load_config()
    conn = init_db()
    rows = conn.execute(
        "SELECT target_id, title, status, source_addon, active_magnets, tried_hashes, updated_at "
        "FROM items ORDER BY updated_at DESC LIMIT 200"
    ).fetchall()
    hist_rows = conn.execute(
        "SELECT created_at, title, event, addon, info_hash, detail "
        "FROM history ORDER BY id DESC LIMIT 40"
    ).fetchall()
    conn.close()

    if rows:
        tr_list = []
        for target_id, title, status, addon, raw_active, raw_tried, updated_at in rows:
            esc_tid = html.escape(target_id)
            try:
                active_count = len(json.loads(raw_active or "[]"))
            except Exception:
                active_count = 0
            try:
                tried_count = len(json.loads(raw_tried or "[]"))
            except Exception:
                tried_count = 0
            badge_txt = status
            if status == "downloading" and active_count > 1:
                badge_txt = f"downloading ({active_count})"
            retry_btn = ""
            if status != "cached":
                retry_btn = (
                    "<form autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' method='post' action='/retry-item' class='inline-form'>"
                    f"<input type='hidden' name='target_id' value='{esc_tid}'>"
                    "<button type='submit' class='sec small'>Nouvelles sources</button></form>"
                )
            reset_btn = (
                "<form autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' method='post' action='/reset-item' class='inline-form'>"
                f"<input type='hidden' name='target_id' value='{esc_tid}'>"
                f"<button type='submit' class='sec small' title='Hash essayes : {tried_count}'>"
                f"Reinitialiser hash ({tried_count})</button></form>"
            )
            del_btn = (
                "<form autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' method='post' action='/delete-item' class='inline-form'>"
                f"<input type='hidden' name='target_id' value='{esc_tid}'>"
                "<button type='submit' class='danger small'>Supprimer</button></form>"
            )
            tr_list.append(
                "<tr>"
                f"<td>{html.escape(title or '')}</td>"
                f"<td><span class='badge {html.escape(status)}'>{html.escape(badge_txt)}</span></td>"
                f"<td>{html.escape(short_addon_name(addon))}</td>"
                f"<td class='nowrap'>{html.escape(updated_at or '')}</td>"
                f"<td class='actions-cell'>{retry_btn}{reset_btn}{del_btn}</td>"
                "</tr>"
            )
        table_rows = "".join(tr_list)
    else:
        table_rows = "<tr><td colspan='5'>Aucun titre traite pour le moment.</td></tr>"

    if hist_rows:
        hist_text = html.escape(
            "\n".join(
                f"[{r[0]}] {r[2].upper():12s} | {r[1] or ''} | {r[3] or '-'} | "
                f"{(r[4] or '')[:10] or '-'} | {r[5] or ''}"
                for r in hist_rows
            )
        )
    else:
        hist_text = "Aucun evenement enregistre."

    logs_text = html.escape("\n".join(reversed(LAST_LOGS[-60:])))
    checked = "checked" if cfg.get("require_fr") else ""
    status_lbl = "Scan en cours..." if IS_RUNNING else "En veille"
    refresh_meta = "<meta http-equiv='refresh' content='3'>" if IS_RUNNING else ""
    results_heading = f"Resultats ({len(rows)})"
    if IS_RUNNING and CURRENT_TITLE:
        results_heading += f" — Scan en cours : {CURRENT_TITLE}"
    elif IS_RUNNING:
        results_heading += " — Scan en cours..."

    delay_val = float(cfg.get("request_delay_seconds") or 0.0)
    delay_str = f"{delay_val:g}"

    parts = [
        "<!doctype html><html lang='fr'><head><meta charset='utf-8'>",
        refresh_meta,
        "<title>Stremio Precache</title>",
        "<style>",
        "body{font-family:system-ui,sans-serif;max-width:1160px;margin:24px auto;padding:0 16px;background:#11151c;color:#e6edf3}",
        ".card{background:#1a202c;border:1px solid #2d3748;border-radius:8px;padding:16px;margin-bottom:18px}",
        "label{display:block;font-weight:600;margin:10px 0 4px;font-size:14px}",
        "input[type=text],input[type=password],input[type=email],input[type=number],textarea{width:100%;box-sizing:border-box;background:#0d1117;color:#e6edf3;border:1px solid #30363d;border-radius:6px;padding:8px;font-family:monospace}",
        "textarea{min-height:76px}",
        ".row3{display:grid;grid-template-columns:1fr 1.4fr 1.4fr;gap:10px}",
        ".actions{margin-top:14px;display:flex;gap:8px;flex-wrap:wrap}",
        ".inline-form{display:inline-block;margin:0 4px 4px 0}",
        ".actions-cell{white-space:nowrap}",
        "button{background:#2f81f7;color:#fff;border:none;border-radius:6px;padding:9px 14px;font-weight:600;cursor:pointer}",
        "button.sec{background:#30363d}",
        "button.danger{background:#8b2635}",
        "button.small{padding:5px 9px;font-size:12px}",
        ".notice{background:#193441;border:1px solid #2f81f7;padding:10px;border-radius:6px;margin-bottom:14px}",
        "table{width:100%;border-collapse:collapse;font-size:13px}",
        "th,td{text-align:left;padding:8px;border-bottom:1px solid #2d3748;vertical-align:middle}",
        ".nowrap{white-space:nowrap}",
        ".badge{display:inline-block;padding:2px 9px;border-radius:10px;font-size:12px;white-space:nowrap}",
        ".cached{background:#1f6feb} .empty{background:#484f58}",
        ".downloading{background:#9e6a03}",
        ".retry{background:#a40e26}",
        ".head-row{display:flex;justify-content:space-between;align-items:center;margin-bottom:10px}",
        "pre{background:#0d1117;padding:12px;border-radius:6px;overflow:auto;max-height:280px;font-size:12px;margin:0}",
        "</style><style>textarea{height:48px !important;min-height:42px !important;padding:4px 8px !important;font-size:12px !important;line-height:1.25 !important;}input[type='text'],input[type='number'],input[type='password'],input[type='time'],select{padding:4px 8px !important;height:30px !important;font-size:13px !important;}label{margin-top:6px !important;margin-bottom:2px !important;font-size:12px !important;}.card,.box,section{padding:10px 14px !important;margin-bottom:10px !important;}</style></head><body>",
        f"<h1>Stremio Precache ({html.escape(status_lbl)})</h1>" + last_run_banner,
        f"<div class='notice'>{html.escape(notice)}</div>" if notice else "",
        "<div class='card'><h2>Ajouter un compte Stremio (e-mail + mot de passe)</h2>",
        "<form autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' method='post' action='/add-account'>",
        "<div class='row3'>",
        "<div><label>Nom du compte</label><input type='text' name='label' placeholder='maison'></div>",
        "<div><label>E-mail Stremio</label><input type='email' name='email' autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' required></div>",
        "<div><label>Mot de passe Stremio (non stocke)</label><input type='text' style='-webkit-text-security:disc' autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' name='password' required></div>",
        "</div>",
        "<div class='actions'><button type='submit' class='sec'>Recuperer et ajouter authKey</button></div>",
        "</form></div>",
        "<div class='card'><h2>Configuration</h2>",
        "<form autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' method='post' action='/save'>",
        "<label>Comptes Stremio (1 par ligne ou virgule ; format optionnel nom:authKey)</label>",
        f"<textarea name='stremio_auth_keys'>{html.escape(cfg.get('stremio_auth_keys', ''))}</textarea>",
        "<label>Cle API AllDebrid</label>",
        f"<input type='text' style='-webkit-text-security:disc' autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' name='alldebrid_api_key' value='{html.escape(cfg.get('alldebrid_api_key', ''))}'>",
        "<label>Addons Stremio par ordre de priorite (URL manifest.json ou stremio://, 1 par ligne)</label>",
        f"<textarea name='addon_urls'>{html.escape(cfg.get('addon_urls', ''))}</textarea>",
        f"<label style='display:flex;align-items:center;gap:8px;margin-top:8px'><input type='checkbox' name='manage_docker' value='1' {'checked' if cfg.get('manage_docker', True) else ''}> lancer les containers locaux avant le scan</label>",
        "<label>Proxy HTTP/SOCKS optionnel (laisse vide si meme IP publique)</label>",
        f"<input type='text' name='proxy_url' value='{html.escape(cfg.get('proxy_url', ''))}'>",
        "<div class='row3'>",
        "<div style='grid-column:1 / -1;width:100%;box-sizing:border-box;display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:8px 12px;align-items:end;margin:6px 0'>",
        f"<div><label>Heure auto (HH:MM)</label><input type='time' name='daily_scan_time' value='{html.escape(str(cfg.get('daily_scan_time') or '03:00'))}' style='width:100%;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:6px;color-scheme:dark'></div>",
        f"<div><label>Intervalle (min)</label><input type='number' name='interval_minutes' min='5' value='{int(cfg.get('interval_minutes') or 30)}' style='width:100%'></div>",
        f"<div><label>Limite titres (0 = tout)</label><input type='number' name='max_items_per_scan' min='0' value='{int(cfg.get('max_items_per_scan') or 0)}' style='width:100%'></div>",
        f"<div><label>Sources / titre (1-10)</label><input type='number' name='sources_per_item' min='1' max='10' value='{int(cfg.get('sources_per_item') or 3)}' style='width:100%'></div>",
        f"<div><label>Delai requetes (s)</label><input type='number' name='request_delay_seconds' min='0' max='60' step='0.1' value='{html.escape(delay_str)}' style='width:100%'></div>",
        f"<div><label>Titres paralleles (1-100)</label><input type='number' name='parallel_workers' min='1' max='100' value='{int(cfg.get('parallel_workers') or 3)}' style='width:100%'></div>",
        f"<div><label>Pause vagues (s)</label><input type='text' name='batch_pause_seconds' value='{html.escape(str(cfg.get('batch_pause_seconds', 5.0)))}' style='width:100%'></div>",
        "</div>",
        "<div style='grid-column:1 / -1;width:100%;box-sizing:border-box;margin-top:10px;padding:10px 12px;background:#0b1220;border:1px solid #334155;border-radius:8px'>",
        _render_audio_picker(cfg),
        "</div>",
        "<div class='actions' style='grid-column:1 / -1;width:100%;box-sizing:border-box;margin-top:10px;padding:10px 12px;background:#0b1220;border:1px solid #334155;border-radius:8px;display:flex;flex-wrap:wrap;gap:8px;align-items:center'>",
        "<button type='submit'>Enregistrer</button>",
        "<button type='submit' formaction='/run' formnovalidate style='background:#238636;color:#fff;border-color:#2ea043'>Lancer un scan maintenant</button> <button class='del' type='submit' formaction='/stop' formnovalidate>Arreter le scan</button>",
        "</div></form></div>",
        f"<div class='card'><h2>{html.escape(results_heading)}</h2>",
        prog_bar_html,
        "<form method='post' action='/retry-empty' style='display:inline;margin-left:8px'><button class='sm sec' type='submit'>Relancer tous les empty</button></form><div id='res-filters' style='display:flex;gap:6px;flex-wrap:wrap;margin:10px 0'><button type='button' class='sm sec flt-btn act' data-flt='all'>Tous</button><button type='button' class='sm sec flt-btn' data-flt='cached'>cached</button><button type='button' class='sm sec flt-btn' data-flt='downloading'>downloading</button><button type='button' class='sm sec flt-btn' data-flt='empty'>empty</button><button type='button' class='sm sec flt-btn' data-flt='retry'>retry</button></div><table><thead><tr><th>Titre</th><th>Statut</th><th>Addon</th><th>Mise a jour</th><th>Action</th></tr></thead>",
        f"<tbody>{table_rows}</tbody></table><div id='res-pager' style='display:flex;align-items:center;justify-content:space-between;margin-top:10px'><span id='res-page-info' style='font-size:13px;color:#8b949e'></span><div><button type='button' class='sm sec' id='res-prev'>&laquo; Precedent</button><button type='button' class='sm sec' id='res-next' style='margin-left:6px'>Suivant &raquo;</button></div></div><script>(function(){{const N=10;let p=parseInt(sessionStorage.getItem('rp')||'1',10),f='all';const tb=document.querySelector('table')?.tBodies[0];if(!tb)return;const rows=Array.from(tb.rows);const inf=document.getElementById('res-page-info'),pr=document.getElementById('res-prev'),nx=document.getElementById('res-next');const cnt={{all:rows.length,cached:0,downloading:0,empty:0,retry:0}};rows.forEach(r=>{{const st=(r.getAttribute('data-status')||r.cells[1]?.innerText||'').trim().toLowerCase();if(cnt[st]!==undefined)cnt[st]++;}});const btns=document.querySelectorAll('button.flt, button.flt-btn');btns.forEach(b=>{{const raw=(b.dataset.flt||b.dataset.status||b.textContent.split('(')[0].trim().toLowerCase());const k=raw==='tous'?'all':raw;if(cnt[k]!==undefined)b.textContent=`${{k==='all'?'Tous':k}} (${{cnt[k]}})`;b.onclick=()=>{{f=k;sessionStorage.setItem('rf',f);btns.forEach(x=>{{x.classList.remove('act');x.style.background='#30363d';}});b.classList.add('act');b.style.background='#2f81f7';p=1;go();}};}});function go(){{const m=rows.filter(r=>f==='all'||(r.getAttribute('data-status')||r.cells[1]?.innerText||'').trim().toLowerCase()===f);const tp=Math.max(1,Math.ceil(m.length/N));p=Math.min(Math.max(1,p),tp);sessionStorage.setItem('rp',p);rows.forEach(r=>r.style.display='none');m.slice((p-1)*N,p*N).forEach(r=>r.style.display='');inf.textContent=`Page ${{p}} / ${{tp}} (${{m.length}} resultat(s))`;pr.disabled=p<=1;nx.disabled=p>=tp;}}pr.onclick=()=>{{p--;go();}};nx.onclick=()=>{{p++;go();}};btns[0].style.background='#2f81f7';go();}})();</script><div style='margin-top:14px'><form method='post' action='/purge' style='display:inline'><button class='sm del' type='submit' style='background:#da3633;color:#fff;border-color:#f85149'>Purger tout le cache</button></form></div></div>",
        "<div class='card'><div class='head-row'><h2>Historique des sources</h2>",
        "<form autocomplete='off' data-bwignore='true' data-1p-ignore='true' data-lpignore='true' method='post' action='/clear-history' style='margin:0'>"
        "<button type='submit' class='sec small'>Vider le journal d'historique</button></form></div>",
        f"<pre>{hist_text}</pre></div>",
        f"<div class='card'><h2>Logs recents</h2><form method='post' action='/clear-logs' style='margin:0 0 8px'><button class='sm sec' type='submit'>Effacer les logs</button></form><pre>{logs_text}</pre></div>",
    ]
    return "".join(parts).encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = render_page()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8")
        form = urllib.parse.parse_qs(raw, keep_blank_values=True)
        notice = ""
        if self.path == "/add-account":
            label = form.get("label", [""])[0].strip() or "stremio"
            email = form.get("email", [""])[0].strip()
            password = form.get("password", [""])[0]
            cfg = load_config()
            pick_opener = build_openers(
                cfg.get("proxy_url", "").strip(), cfg.get("no_proxy", "")
            )
            delay_seconds = max(0.0, float(cfg.get("request_delay_seconds") or 0.0))
            try:
                auth_key = fetch_stremio_auth_key(
                    pick_opener, email, password, delay_seconds=delay_seconds
                )
                existing = cfg.get("stremio_auth_keys", "").strip()
                new_line = f"{label}:{auth_key}"
                cfg["stremio_auth_keys"] = (
                    f"{existing}\n{new_line}" if existing else new_line
                )
                save_config(cfg)
                notice = f"Compte {label} ajoute (mot de passe non conserve)."
            except Exception as exc:
                notice = f"Echec de connexion Stremio : {exc}"
        elif self.path == "/save":
            cfg = load_config()
            cfg["stremio_auth_keys"] = form.get("stremio_auth_keys", [""])[0].strip()
            cfg["alldebrid_api_key"] = form.get("alldebrid_api_key", [""])[0].strip()
            cfg["manage_docker"] = "manage_docker" in form
            _raw_t = form.get("daily_scan_time", ["03:00"])[0].strip()
            if re.match(r"^([01]\d|2[0-3]):[0-5]\d$", _raw_t):
                cfg["daily_scan_time"] = _raw_t
            else:
                cfg["daily_scan_time"] = "03:00"
            cfg["addon_urls"] = form.get("addon_urls", [""])[0].strip()
            cfg["proxy_url"] = form.get("proxy_url", [""])[0].strip()
            raw_time = (form.get('daily_scan_time') or ['03:00'])[0].strip()
            cfg['daily_scan_time'] = raw_time if re.match(r'^([01]\d|2[0-3]):[0-5]\d$', raw_time) else '03:00'
            _raw_order = [t.strip().upper() for t in form.get('audio_order', [''])[0].split(',') if t.strip().upper() in ALL_AUDIO_TAGS]
            for _t in ALL_AUDIO_TAGS:
                if _t not in _raw_order:
                    _raw_order.append(_t)
            cfg['audio_order'] = _raw_order
            cfg['audio_enabled'] = [t.upper() for t in form.get('audio_enabled', []) if t.upper() in ALL_AUDIO_TAGS]
            cfg['require_fr'] = set(cfg['audio_enabled']).issubset({'FR', 'MULTI'}) and bool(cfg['audio_enabled'])
            try:
                cfg["interval_minutes"] = max(
                    5, int(form.get("interval_minutes", ["30"])[0])
                )
            except ValueError:
                cfg["interval_minutes"] = 30
            try:
                cfg["max_items_per_scan"] = max(
                    0, int(form.get("max_items_per_scan", ["10"])[0])
                )
            except ValueError:
                cfg["max_items_per_scan"] = 10
            try:
                cfg["sources_per_item"] = min(
                    10, max(1, int(form.get("sources_per_item", ["3"])[0]))
                )
            except ValueError:
                cfg["sources_per_item"] = 3
            try:
                raw_delay = (
                    form.get("request_delay_seconds", ["0"])[0]
                    .strip()
                    .replace(",", ".")
                )
                cfg["batch_pause_seconds"] = max(0.0, min(300.0, float((form.get("batch_pause_seconds") or ["5"])[0].replace(",", ".").strip() or "5")))
                cfg["parallel_workers"] = max(1, min(100, int((form.get("parallel_workers") or ["3"])[0])))
                cfg["request_delay_seconds"] = min(60.0, max(0.0, float(raw_delay or 0)))
            except ValueError:
                cfg["request_delay_seconds"] = 0.0
            save_config(cfg)
            notice = "Configuration enregistree."
        elif self.path == "/stop":
            STOP_EVENT.set()
            log("[INFO] Arret du scan demande par l'utilisateur.")
            notice = "Arret du scan demande."
        elif self.path == "/run":
            threading.Thread(target=run_sync, daemon=True).start()
            notice = "Scan lance en arriere-plan (actualisation automatique toutes les 3 s)."
        elif self.path == "/retry-item":
            target_id = form.get("target_id", [""])[0].strip()
            if target_id:
                threading.Thread(
                    target=retry_single_item, args=(target_id, False), daemon=True
                ).start()
                notice = "Recherche de nouvelles sources lancee en arriere-plan."
        elif self.path == "/reset-item":
            target_id = form.get("target_id", [""])[0].strip()
            if target_id:
                threading.Thread(
                    target=retry_single_item, args=(target_id, True), daemon=True
                ).start()
                notice = "Hash reinitialises et nouvelle recherche lancee depuis zero."
        elif self.path == "/delete-item":
            target_id = form.get("target_id", [""])[0].strip()
            if target_id:
                conn = init_db()
                conn.execute("DELETE FROM items WHERE target_id = ?", (target_id,))
                conn.commit()
                conn.close()
                notice = "Entree supprimee de la liste Resultats."
        elif self.path == "/retry-empty":
            if globals().get("IS_RUNNING"):
                notice = "Un scan est deja en cours."
            else:
                conn = init_db()
                cur = conn.execute("UPDATE items SET status = 'retry' WHERE status = 'empty'")
                n = cur.rowcount
                conn.commit()
                conn.close()
                if n > 0:
                    log(f"[INFO] Relance de {n} titre(s) empty...")
                    threading.Thread(target=run_sync, daemon=True).start()
                    notice = f"Relance lancee pour {n} titre(s) empty."
                else:
                    notice = "Aucun titre empty a relancer."
        elif self.path == "/purge":
            if globals().get("IS_RUNNING"):
                notice = "Impossible de purger pendant un scan en cours."
            else:
                conn = init_db()
                conn.execute("DELETE FROM items")
                conn.execute("DELETE FROM history")
                conn.commit()
                conn.execute("VACUUM")
                conn.close()
                if "SCAN_PROGRESS" in globals():
                    SCAN_PROGRESS["done"] = 0
                    SCAN_PROGRESS["total"] = 0
                log("[INFO] Purge complete effectuee (Resultats + Historique).")
                self.send_response(303)
                self.send_header("Location", "/")
                self.end_headers()
                return
        elif self.path == "/clear-logs":
            if "STATE_LOCK" in globals():
                with STATE_LOCK:
                    LAST_LOGS.clear()
            else:
                LAST_LOGS.clear()
            self.send_response(303)
            self.send_header("Location", "/")
            self.end_headers()
            return
        elif self.path == "/clear-history":
            conn = init_db()
            conn.execute("DELETE FROM history")
            conn.commit()
            conn.close()
            notice = "Journal d'historique vide (les hash deja essayes restent en memoire)."
        body = render_page(notice)
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        return



import subprocess as _sp
import threading as _th

STREAM_KEYWORDS = (
    "stream", "stremio", "aiostreams", "jackett", "comet", "frenchio",
    "wastream", "sootio", "flaresolverr", "torrentio", "mediaflow",
    "stremthru", "zilean", "prowlarr", "annatar", "knightcrawler",
)
DOCKER_IDLE_STOP_SECONDS = 30 * 60
DOCKER_WARMUP_SECONDS = 25
AIOSTREAMS_WARMUP_SECONDS = 20
_docker_lock = _th.Lock()
_docker_stop_timer = None
_last_managed_containers = []

def _docker_enabled():
    return bool(load_config().get("manage_docker", True))

def _running_containers():
    return set(
        _sp.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            check=False,
        ).stdout.splitlines()
    )

def _discover_stream_containers():
    ids = _sp.run(
        ["docker", "ps", "-aq"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.split()
    if not ids:
        return []
    res = _sp.run(
        ["docker", "inspect", *ids],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0 or not res.stdout.strip():
        return []
    found = []
    for item in json.loads(res.stdout):
        state = (item.get("State") or {}).get("Status", "").lower()
        if state == "created":
            continue
        name = (item.get("Name") or "").lstrip("/")
        if not name:
            continue
        cfg_obj = item.get("Config") or {}
        labels = cfg_obj.get("Labels") or {}
        image = str(cfg_obj.get("Image") or "").lower()
        project = str(labels.get("com.docker.compose.project") or "").lower()
        workdir = str(labels.get("com.docker.compose.project.working_dir") or "").lower()
        haystack = f"{name.lower()} {image} {project} {workdir}"
        if "/opt/stremio" in workdir or project == "stremio" or any(k in haystack for k in STREAM_KEYWORDS):
            found.append(name)
    return found

def _docker_cmd_logged(action, names):
    res = _sp.run(
        ["docker", action, *names],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode == 0:
        log(f"[DOCKER] docker {action} OK : {', '.join(names)}")
    else:
        err = (res.stderr or res.stdout or "").strip().splitlines()
        detail = err[-1] if err else f"code {res.returncode}"
        log(f"[DOCKER] docker {action} ERREUR ({detail}) : {', '.join(names)}")

def _ensure_dockers_started():
    global _docker_stop_timer, _last_managed_containers
    with _docker_lock:
        if _docker_stop_timer is not None:
            _docker_stop_timer.cancel()
            _docker_stop_timer = None
            log("[DOCKER] Minuteur d'arret precedent annule.")
        if not _docker_enabled():
            log("[DOCKER] Gestion locale desactivee (case decochee).")
            return
        containers = _discover_stream_containers()
        _last_managed_containers = list(containers)
        log(f"[DOCKER] Conteneurs stream detectes ({len(containers)}) : {', '.join(containers) or 'aucun'}")
        if not containers:
            return
        deps = [c for c in containers if c != "aiostreams"]
        running = _running_containers()
        already = [c for c in containers if c in running]
        if already:
            log(f"[DOCKER] Deja demarres : {', '.join(already)}")
        deps_to_start = [c for c in deps if c not in running]
        if deps_to_start:
            log(f"[DOCKER] Etape 1/2 - Demarrage dependances : {', '.join(deps_to_start)}")
            _docker_cmd_logged("start", deps_to_start)
            log(f"[DOCKER] Attente chauffe dependances ({DOCKER_WARMUP_SECONDS}s)...")
            time.sleep(DOCKER_WARMUP_SECONDS)
        if "aiostreams" in containers and "aiostreams" not in _running_containers():
            log("[DOCKER] Etape 2/2 - Demarrage aiostreams (apres les dependances)")
            _docker_cmd_logged("start", ["aiostreams"])
            log(f"[DOCKER] Attente chauffe aiostreams ({AIOSTREAMS_WARMUP_SECONDS}s)...")
            time.sleep(AIOSTREAMS_WARMUP_SECONDS)
        log("[DOCKER] Stack locale prete pour le scan.")

def _schedule_dockers_stop():
    global _docker_stop_timer
    with _docker_lock:
        if _docker_stop_timer is not None:
            _docker_stop_timer.cancel()
            _docker_stop_timer = None
        if not _docker_enabled():
            return
        mins = max(1, int(DOCKER_IDLE_STOP_SECONDS // 60))
        log(f"[DOCKER] Arret automatique programme dans {mins} min d'inactivite.")

        def _stop_now():
            if not _docker_enabled():
                log("[DOCKER] Arret annule (case decochee entre-temps).")
                return
            targets = _last_managed_containers or _discover_stream_containers()
            if not targets:
                return
            log(f"[DOCKER] Arret apres {mins} min d'inactivite : {', '.join(targets)}")
            _docker_cmd_logged("stop", targets)

        _docker_stop_timer = _th.Timer(DOCKER_IDLE_STOP_SECONDS, _stop_now)
        _docker_stop_timer.daemon = True
        _docker_stop_timer.start()

_orig_run_sync = run_sync


def run_sync(*args, **kwargs):
    global IS_RUNNING
    IS_RUNNING = True
    _cfg = load_config()
    _ord, _en = _get_audio_prefs(_cfg)
    _active = [t for t in _ord if t in _en]
    _addons = [u.strip() for u in (_cfg.get('addon_urls') or '').splitlines() if u.strip()]
    _cycle_t0 = time.time()
    _purge_expired_cooldowns()
    log(f"[PREP] Demarrage du cycle : {len(_addons)} addon(s), priorite audio={' > '.join(_active) or 'aucune'}")
    try:
        _ensure_dockers_started()
        log('[PREP] Recuperation de la bibliotheque Stremio, episodes non vus et test de vitesse des addons...')
        return _orig_run_sync(*args, **kwargs)
    finally:
        IS_RUNNING = False
        log(f"[INFO] Cycle termine en {time.time() - _cycle_t0:.1f}s.")
        _schedule_dockers_stop()
if __name__ == "__main__":
    init_db().close()
    threading.Thread(target=scheduler_loop, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


def _preload_last_logs():
    try:
        res = _sp.run(
            ["journalctl", "-u", "stremio-precache.service", "-n", "60", "-o", "cat", "--no-pager"],
            capture_output=True,
            text=True,
            check=False,
        )
        lines = [ln for ln in res.stdout.splitlines() if ln.strip().startswith("[20")]
        if lines and not LAST_LOGS:
            LAST_LOGS.extend(lines[-60:])
    except Exception:
        pass

_preload_last_logs()
