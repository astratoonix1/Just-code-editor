"""Sitemap scraper + JSON API (Flask). Every setting comes from an environment variable."""

import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
import zlib
from datetime import datetime, timedelta, timezone
from urllib.parse import urljoin, urlparse

import requests
from apscheduler.schedulers.background import BackgroundScheduler
from bs4 import BeautifulSoup
from flask import (Flask, abort, flash, jsonify, redirect, render_template_string,
                   request, send_from_directory, session, url_for)
from flask_cors import CORS
from lxml import etree
from werkzeug.exceptions import HTTPException


# ---------------------------------------------------------------------------
# Configuration (all via environment variables)
# ---------------------------------------------------------------------------
def env_str(name, default=""):
    return os.getenv(name, "").strip() or default


def env_int(name, default, minimum=0):
    try:
        return max(minimum, int(env_str(name, str(default))))
    except ValueError:
        return default


def env_float(name, default):
    try:
        return max(0.0, float(env_str(name, str(default))))
    except ValueError:
        return default


def env_bool(name, default):
    return env_str(name, str(default)).lower() in ("1", "true", "yes", "on")


def env_list(name, default):
    return [x.strip() for x in env_str(name, default).split(",") if x.strip()]


# Source
SITEMAP_URL = env_str("SITEMAP_URL")
URL_INCLUDE = env_str("URL_INCLUDE_REGEX")  # only scrape matching URLs, e.g. /video/
URL_EXCLUDE = env_str("URL_EXCLUDE_REGEX")  # e.g. /(tag|category|page)/
SITEMAP_REVERSE = env_bool("SITEMAP_REVERSE", False)  # true if no <lastmod> and newest is last
MAX_SITEMAPS = env_int("MAX_SITEMAPS", 50, 1)

# Scraper
BATCH_SIZE = env_int("BATCH_SIZE", 20, 1)
REQUEST_DELAY = env_float("REQUEST_DELAY", 1.0)
REQUEST_TIMEOUT = env_int("REQUEST_TIMEOUT", 15, 1)
MAX_DOWNLOAD_MB = env_int("MAX_DOWNLOAD_MB", 8, 1)
MAX_RETRIES = env_int("MAX_RETRIES", 3, 1)
RETRY_AFTER_HOURS = env_float("RETRY_AFTER_HOURS", 6)
REQUIRE_VIDEO = env_bool("REQUIRE_VIDEO", True)
USER_AGENT = env_str(
    "USER_AGENT",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/130.0 Safari/537.36",
)
IFRAME_BLOCKLIST = env_list(
    "IFRAME_BLOCKLIST",
    "doubleclick,googlesyndication,googletagmanager,adservice,/ads/,recaptcha,"
    "facebook.com/plugins,disqus",
)

# Schedule
SYNC_INTERVAL_MINUTES = env_int("SYNC_INTERVAL_MINUTES", 30, 1)
SYNC_ON_STARTUP = env_bool("SYNC_ON_STARTUP", True)
ENABLE_SCHEDULER = env_bool("ENABLE_SCHEDULER", True)
SYNC_TOKEN = env_str("SYNC_TOKEN")  # if set, /api/sync requires it

# Database
MONGO_URI = env_str("MONGO_URI")  # if set, MongoDB is used instead of SQLite
MONGO_DB = env_str("MONGO_DB", "sitemap_api")
MONGO_COLLECTION = env_str("MONGO_COLLECTION", "videos")
SQLITE_PATH = env_str("SQLITE_PATH", "videos.db")

# Admin panel (disabled until both are set). Never write real values in this file.
ADMIN_EMAIL = env_str("ADMIN_EMAIL").lower()
ADMIN_PASSWORD = env_str("ADMIN_PASSWORD")
SECRET_KEY = env_str("SECRET_KEY")  # if empty, a restart logs the admin out
SESSION_HOURS = env_int("SESSION_HOURS", 12, 1)
MAX_LOGIN_ATTEMPTS = env_int("MAX_LOGIN_ATTEMPTS", 5, 1)
LOGIN_LOCK_MINUTES = env_int("LOGIN_LOCK_MINUTES", 15, 1)
COOKIE_SECURE = env_bool("COOKIE_SECURE", True)  # false only for local http testing
ADMIN_PAGE_SIZE = env_int("ADMIN_PAGE_SIZE", 20, 1)
DB_LIMIT_MB = env_int("DB_LIMIT_MB", 512, 1)  # Atlas free cluster limit

# API
CORS_ORIGINS = env_list("CORS_ORIGINS", "*")
DEFAULT_PAGE_SIZE = env_int("DEFAULT_PAGE_SIZE", 20, 1)
MAX_PAGE_SIZE = env_int("MAX_PAGE_SIZE", 100, 1)
PORT = env_int("PORT", 5000, 1)

logging.basicConfig(
    level=env_str("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("sitemap-api")


def now_iso(offset_hours=0):
    moment = datetime.now(timezone.utc) + timedelta(hours=offset_hours)
    return moment.isoformat(timespec="microseconds")


def chunks(items, size=500):
    for i in range(0, len(items), size):
        yield items[i:i + size]


# ---------------------------------------------------------------------------
# Storage: SQLite (default) or MongoDB (when MONGO_URI is set)
# ---------------------------------------------------------------------------
class SQLiteStore:
    name = "sqlite"

    def __init__(self, path):
        self.path = path
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                """CREATE TABLE IF NOT EXISTS videos (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT NOT NULL UNIQUE,
                    title TEXT, thumbnail TEXT, video_url TEXT, video_type TEXT,
                    added_at TEXT NOT NULL)"""
            )
            db.execute(
                """CREATE TABLE IF NOT EXISTS failures (
                    url TEXT PRIMARY KEY, attempts INTEGER NOT NULL,
                    retry_at TEXT NOT NULL, reason TEXT)"""
            )
            db.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")
        db.close()

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        return db

    def _query(self, sql, params=()):
        db = self._connect()
        try:
            with db:  # commits on success, rolls back on error
                return db.execute(sql, params).fetchall()
        finally:
            db.close()

    def saved_urls(self, urls):
        found = set()
        for part in chunks(urls):
            marks = ",".join("?" * len(part))
            rows = self._query(f"SELECT url FROM videos WHERE url IN ({marks})", part)
            found.update(r["url"] for r in rows)
        return found

    def failures(self):
        rows = self._query("SELECT url, attempts, retry_at FROM failures")
        return {r["url"]: (r["attempts"], r["retry_at"]) for r in rows}

    def save(self, item):
        self._query(
            """INSERT OR IGNORE INTO videos
               (url, title, thumbnail, video_url, video_type, added_at)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (item["url"], item["title"], item["thumbnail"], item["video_url"],
             item["video_type"], now_iso()),
        )
        self._query("DELETE FROM failures WHERE url = ?", (item["url"],))

    def fail(self, url, reason):
        self._query(
            """INSERT INTO failures (url, attempts, retry_at, reason) VALUES (?, 1, ?, ?)
               ON CONFLICT(url) DO UPDATE SET attempts = attempts + 1,
               retry_at = excluded.retry_at, reason = excluded.reason""",
            (url, now_iso(RETRY_AFTER_HOURS), reason[:300]),
        )

    def delete_one(self, item_id):
        """Deletes a video and blocks its URL so it is not scraped again."""
        rows = self._query("SELECT url FROM videos WHERE id = ?", (item_id,))
        if not rows:
            return False
        self._query(
            "INSERT OR REPLACE INTO failures (url, attempts, retry_at, reason) "
            "VALUES (?, ?, ?, 'deleted by admin')",
            (rows[0]["url"], MAX_RETRIES, now_iso()),
        )
        self._query("DELETE FROM videos WHERE id = ?", (item_id,))
        return True

    def delete_all(self):
        self._query("DELETE FROM videos")
        self._query("DELETE FROM failures")
        db = self._connect()
        try:
            db.execute("VACUUM")  # actually give the disk space back
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            db.close()

    def failure_count(self):
        return self._query("SELECT COUNT(*) AS n FROM failures")[0]["n"]

    def used_bytes(self):
        files = (self.path, self.path + "-wal")
        return sum(os.path.getsize(f) for f in files if os.path.exists(f)), "SQLite file"

    def get_paused(self):
        rows = self._query("SELECT value FROM settings WHERE key = 'paused'")
        return bool(rows) and rows[0]["value"] == "1"

    def set_paused(self, paused):
        self._query("INSERT OR REPLACE INTO settings (key, value) VALUES ('paused', ?)",
                    ("1" if paused else "0",))

    def search(self, text, page, limit):
        where, params = "", []
        if text:
            escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            where, params = "WHERE title LIKE ? ESCAPE '\\'", [f"%{escaped}%"]
        total = self._query(f"SELECT COUNT(*) AS n FROM videos {where}", params)[0]["n"]
        rows = self._query(
            f"SELECT * FROM videos {where} ORDER BY added_at DESC, id DESC LIMIT ? OFFSET ?",
            params + [limit, (page - 1) * limit],
        )
        return [dict(r) for r in rows], total


class MongoStore:
    name = "mongodb"

    def __init__(self, uri, db_name, collection):
        from pymongo import MongoClient

        self.client = MongoClient(uri, serverSelectionTimeoutMS=10000)
        db = self.db = self.client[db_name]
        self.settings = db[f"{collection}_settings"]
        self.videos = db[collection]
        self.failed = db[f"{collection}_failures"]
        self._indexed = False

    def _ensure_index(self):
        # Created lazily so a short Atlas outage does not crash the app at boot.
        if not self._indexed:
            self.videos.create_index("url", unique=True)
            self.videos.create_index([("added_at", -1)])
            self._indexed = True

    def saved_urls(self, urls):
        self._ensure_index()
        found = set()
        for part in chunks(urls):
            found.update(d["url"] for d in self.videos.find({"url": {"$in": part}}, {"url": 1}))
        return found

    def failures(self):
        return {d["_id"]: (d["attempts"], d["retry_at"]) for d in self.failed.find()}

    def save(self, item):
        self._ensure_index()
        self.videos.update_one(
            {"url": item["url"]},
            {"$setOnInsert": {**item, "added_at": now_iso()}},
            upsert=True,
        )
        self.failed.delete_one({"_id": item["url"]})

    def fail(self, url, reason):
        self.failed.update_one(
            {"_id": url},
            {"$inc": {"attempts": 1},
             "$set": {"retry_at": now_iso(RETRY_AFTER_HOURS), "reason": reason[:300]}},
            upsert=True,
        )

    def delete_one(self, item_id):
        from bson import ObjectId

        if not ObjectId.is_valid(item_id):
            return False
        doc = self.videos.find_one({"_id": ObjectId(item_id)}, {"url": 1})
        if not doc:
            return False
        self.failed.update_one(
            {"_id": doc["url"]},
            {"$set": {"attempts": MAX_RETRIES, "retry_at": now_iso(),
                      "reason": "deleted by admin"}},
            upsert=True,
        )
        self.videos.delete_one({"_id": doc["_id"]})
        return True

    def delete_all(self):
        # Drops only this app's collections; other data in the cluster is untouched
        self.videos.drop()
        self.failed.drop()
        self._indexed = False

    def failure_count(self):
        return self.failed.count_documents({})

    def used_bytes(self):
        """The Atlas free limit counts data + indexes across ALL databases."""
        def size(db):
            stats = db.command("dbStats")
            return int(stats.get("dataSize", 0) + stats.get("indexSize", 0))

        try:
            names = [n for n in self.client.list_database_names()
                     if n not in ("admin", "local", "config")]
            return sum(size(self.client[n]) for n in names), "whole cluster"
        except Exception:
            return size(self.db), "this database only"

    def get_paused(self):
        doc = self.settings.find_one({"_id": "paused"})
        return bool(doc and doc["value"])

    def set_paused(self, paused):
        self.settings.update_one({"_id": "paused"}, {"$set": {"value": paused}}, upsert=True)

    def search(self, text, page, limit):
        query = {"title": {"$regex": re.escape(text), "$options": "i"}} if text else {}
        total = self.videos.count_documents(query)
        cursor = (self.videos.find(query)
                  .sort([("added_at", -1), ("_id", -1)])
                  .skip((page - 1) * limit)
                  .limit(limit))
        return [{**d, "id": str(d["_id"])} for d in cursor], total


store = (MongoStore(MONGO_URI, MONGO_DB, MONGO_COLLECTION) if MONGO_URI
         else SQLiteStore(SQLITE_PATH))


# ---------------------------------------------------------------------------
# Scraping
# ---------------------------------------------------------------------------
http = requests.Session()
http.headers.update({
    "User-Agent": USER_AGENT,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
})


def download(url):
    """GET with a size cap and an overall deadline. Returns (bytes, final_url)."""
    limit = MAX_DOWNLOAD_MB * 1024 * 1024
    deadline = time.monotonic() + REQUEST_TIMEOUT * 4
    with http.get(url, timeout=REQUEST_TIMEOUT, stream=True) as resp:
        resp.raise_for_status()
        body = bytearray()
        for part in resp.iter_content(65536):
            body.extend(part)
            if len(body) > limit:
                raise ValueError(f"response larger than {MAX_DOWNLOAD_MB} MB")
            if time.monotonic() > deadline:
                raise TimeoutError("download took too long")
        return bytes(body), resp.url


def gunzip(data):
    limit = MAX_DOWNLOAD_MB * 1024 * 1024 * 4
    unzipper = zlib.decompressobj(16 + zlib.MAX_WBITS)
    out = unzipper.decompress(data, limit)
    if unzipper.unconsumed_tail:
        raise ValueError("compressed sitemap is too large")
    return out


def url_allowed(url):
    if URL_INCLUDE and not re.search(URL_INCLUDE, url):
        return False
    return not (URL_EXCLUDE and re.search(URL_EXCLUDE, url))


def parse_sitemap(data):
    """Returns (is_index, [(url, lastmod), ...]). Namespace independent."""
    parser = etree.XMLParser(resolve_entities=False, no_network=True, recover=True)
    root = etree.fromstring(data.strip(), parser=parser)
    if root is None:
        raise ValueError("sitemap is not valid XML")
    kind = etree.QName(root).localname
    if kind not in ("urlset", "sitemapindex"):
        raise ValueError(f"not a sitemap (root tag <{kind}>)")

    entries = []
    for node in root:
        if not isinstance(node.tag, str):
            continue
        fields = {
            etree.QName(c).localname: (c.text or "").strip()
            for c in node if isinstance(c.tag, str)
        }
        if fields.get("loc", "").startswith(("http://", "https://")):
            entries.append((fields["loc"], fields.get("lastmod", "")))
    return kind == "sitemapindex", entries


def collect_sitemap_urls(start):
    """Walks a sitemap or nested sitemap index. Newest first when lastmod exists."""
    queue, visited, found = [start], set(), {}
    while queue and len(visited) < MAX_SITEMAPS:
        sitemap = queue.pop(0)
        if sitemap in visited:
            continue
        visited.add(sitemap)
        try:
            data, _ = download(sitemap)
            if data[:2] == b"\x1f\x8b":
                data = gunzip(data)
            is_index, entries = parse_sitemap(data)
        except Exception as exc:
            if sitemap == start:
                raise
            log.warning("Skipping sitemap %s: %s", sitemap, exc)
            continue

        if is_index:
            # Most recently changed child sitemaps first
            entries.sort(key=lambda e: e[1], reverse=True)
            queue.extend(url for url, _ in entries)
        else:
            for url, lastmod in entries:
                if url_allowed(url):
                    found.setdefault(url, lastmod)
        time.sleep(REQUEST_DELAY)

    items = list(found.items())
    if SITEMAP_REVERSE:
        items.reverse()
    items.sort(key=lambda e: e[1], reverse=True)  # stable: keeps order without lastmod
    return [url for url, _ in items]


def absolute(base, value):
    if not value or not isinstance(value, str):
        return ""
    joined = urljoin(base, value.strip())
    return joined if urlparse(joined).scheme in ("http", "https") else ""


def meta(soup, *names):
    for name in names:
        tag = (soup.find("meta", attrs={"property": name})
               or soup.find("meta", attrs={"name": name}))
        if tag and tag.get("content", "").strip():
            return tag["content"].strip()
    return ""


def json_ld_video(soup):
    """schema.org VideoObject, used by many video sites."""
    for script in soup.find_all("script", type="application/ld+json"):
        try:
            stack = [json.loads(script.string or "")]
        except (ValueError, RecursionError):
            continue
        while stack:
            node = stack.pop()
            if isinstance(node, list):
                stack.extend(node)
            elif isinstance(node, dict):
                if node.get("@type") == "VideoObject":
                    return node
                stack.extend(node.values())
    return {}


def find_video(soup, base):
    """Returns (url, type). type is 'video' for <video> players, 'embed' for <iframe>."""
    ld = json_ld_video(soup)

    for tag in soup.select("video[src], video source[src], video[data-src], video source[data-src]"):
        url = absolute(base, tag.get("src") or tag.get("data-src"))
        if url:
            return url, "video"

    for value in (ld.get("contentUrl"),
                  meta(soup, "og:video:secure_url", "og:video:url", "og:video")):
        url = absolute(base, value)
        if url:
            direct = urlparse(url).path.lower().endswith((".mp4", ".webm", ".m3u8", ".mov"))
            return url, "video" if direct else "embed"

    for value in (ld.get("embedUrl"), meta(soup, "twitter:player")):
        url = absolute(base, value)
        if url:
            return url, "embed"

    for frame in soup.find_all("iframe"):
        url = absolute(base, frame.get("data-src") or frame.get("data-lazy-src") or frame.get("src"))
        if url and not any(bad in url.lower() for bad in IFRAME_BLOCKLIST):
            return url, "embed"

    # <source> outside a <video> tag, only if it is clearly a video
    for tag in soup.find_all("source", src=True):
        if tag.get("type", "").startswith("video/"):
            url = absolute(base, tag["src"])
            if url:
                return url, "video"
    return "", ""


def scrape_page(url):
    data, final_url = download(url)
    soup = BeautifulSoup(data, "lxml")
    title = meta(soup, "og:title")
    if not title and soup.title:
        title = soup.title.get_text(strip=True)
    video_url, video_type = find_video(soup, final_url)
    return {
        "url": url,
        "title": title or url,
        "thumbnail": absolute(final_url, meta(soup, "og:image", "twitter:image")),
        "video_url": video_url,
        "video_type": video_type,
    }


# ---------------------------------------------------------------------------
# Sync job
# ---------------------------------------------------------------------------
sync_lock = threading.Lock()
cancel_sync = threading.Event()
status = {"running": False, "last_started": None, "last_finished": None,
          "last_result": None, "last_error": None}


def pick_batch():
    urls = collect_sitemap_urls(SITEMAP_URL)
    saved = store.saved_urls(urls)
    failed = store.failures()
    now = now_iso()

    fresh, retries = [], []
    for url in urls:
        if url in saved:
            continue
        if url not in failed:
            fresh.append(url)
        elif failed[url][0] < MAX_RETRIES and failed[url][1] <= now:
            retries.append(url)
    return (fresh + retries)[:BATCH_SIZE], len(urls), len(fresh)


def run_sync():
    """Runs one batch. The caller must already hold sync_lock."""
    status.update(running=True, last_started=now_iso(), last_error=None)
    added = failed = 0
    try:
        if not SITEMAP_URL:
            raise RuntimeError("SITEMAP_URL is not set")
        batch, total, fresh = pick_batch()
        log.info("Sitemap URLs: %d, new: %d, this batch: %d", total, fresh, len(batch))

        # Oldest of the batch first, so the newest one gets the latest added_at
        for url in reversed(batch):
            if cancel_sync.is_set():
                log.info("Sync cancelled by admin")
                break
            try:
                item = scrape_page(url)
                if REQUIRE_VIDEO and not item["video_url"]:
                    store.fail(url, "no video found")
                    failed += 1
                else:
                    store.save(item)
                    added += 1
            except Exception as exc:  # one bad page must not stop the batch
                log.warning("Failed %s: %s", url, exc)
                store.fail(url, str(exc))
                failed += 1
            time.sleep(REQUEST_DELAY)

        status["last_result"] = {"sitemap_urls": total, "added": added, "failed": failed,
                                 "pending": max(0, fresh - len(batch))}
        log.info("Sync done: %s", status["last_result"])
    except Exception as exc:
        log.exception("Sync failed")
        status["last_error"] = f"{type(exc).__name__}: {exc}"[:300]
    finally:
        status.update(running=False, last_finished=now_iso())
        sync_lock.release()


def scheduled_sync():
    if not sync_lock.acquire(blocking=False):
        return
    try:
        paused = store.get_paused()
    except Exception:
        log.exception("Could not read pause setting")
        paused = True
    if paused:
        sync_lock.release()
    else:
        run_sync()


def start_sync():
    if not sync_lock.acquire(blocking=False):
        return False
    # Background thread: scraping a batch takes longer than a request should
    threading.Thread(target=run_sync, daemon=True).start()
    return True


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
app = Flask(__name__)
# CORS only for the public API, never for the admin panel
CORS(app, resources={r"/": {"origins": CORS_ORIGINS}, r"/api/*": {"origins": CORS_ORIGINS}})


@app.get("/")
def index():
    return send_from_directory(".", "index.html")


@app.get("/health")
def health():
    return jsonify(status="ok")


@app.get("/api/videos")
def videos():
    page = min(max(request.args.get("page", 1, type=int), 1), 1_000_000)
    limit = min(max(request.args.get("limit", DEFAULT_PAGE_SIZE, type=int), 1), MAX_PAGE_SIZE)
    search = request.args.get("search", "").strip()[:100]
    try:
        rows, total = store.search(search, page, limit)
    except Exception:
        log.exception("Database query failed")
        return jsonify(error="database unavailable"), 503

    return jsonify(
        page=page,
        limit=limit,
        total=total,
        total_pages=(total + limit - 1) // limit,
        results=[{
            "id": r["id"],
            "title": r["title"],
            "thumbnail": r["thumbnail"],
            "video_url": r["video_url"],
            "video_type": r["video_type"],
            "source_url": r["url"],
            "added_at": r["added_at"],
        } for r in rows],
    )


@app.route("/api/sync", methods=["GET", "POST"])
def sync():
    if SYNC_TOKEN:
        given = request.headers.get("X-Sync-Token") or request.args.get("token", "")
        if given != SYNC_TOKEN:
            return jsonify(error="unauthorized"), 401
    if not start_sync():
        return jsonify(status="already_running"), 409
    return jsonify(status="started"), 202


@app.get("/api/status")
def sync_status():
    return jsonify(database=store.name, **status)


# ---------------------------------------------------------------------------
# Admin panel
# ---------------------------------------------------------------------------
app.config.update(
    SECRET_KEY=SECRET_KEY or secrets.token_hex(32),
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Strict",
    SESSION_COOKIE_SECURE=COOKIE_SECURE,
    PERMANENT_SESSION_LIFETIME=timedelta(hours=SESSION_HOURS),
)
login_failures = {}  # client ip (or "*" for everyone) -> [timestamps]

PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex"><title>Admin</title>
<style>
body{font-family:system-ui,sans-serif;background:#0f1117;color:#e8e8ef;margin:0 auto;max-width:760px;padding:16px}
.card{background:#1a1d27;border-radius:12px;padding:16px;margin-bottom:14px}
h1{font-size:1.3rem}h2{font-size:1rem;margin-top:0}
input{background:#0f1117;color:#e8e8ef;border:1px solid #333848;border-radius:8px;padding:10px;max-width:100%;box-sizing:border-box}
button{background:#4f6df5;color:#fff;border:0;border-radius:8px;padding:10px 14px;cursor:pointer}
button.red{background:#d64545}form{display:inline-block;margin:4px 4px 4px 0}
.bar{background:#0f1117;border-radius:8px;height:18px;overflow:hidden}
.bar div{background:{{ '#d64545' if percent|default(0) > 80 else '#35b67a' }};height:100%}
.row{display:flex;gap:10px;align-items:center;border-top:1px solid #2a2e3b;padding:8px 0}
.row img{width:80px;height:48px;object-fit:cover;border-radius:6px}
.row .t{flex:1;min-width:0;overflow-wrap:anywhere}a{color:#8ea2ff}
.msg{background:#2b3252}
</style></head><body>
{% for m in get_flashed_messages() %}<div class="card msg">{{ m }}</div>{% endfor %}
{% if not logged_in %}
<div class="card"><h1>Admin login</h1>
<form method="post" action="{{ url_for('admin_login') }}">
<input type="hidden" name="csrf" value="{{ csrf }}">
<p><input type="email" name="email" placeholder="Email" required autocomplete="username"></p>
<p><input type="password" name="password" placeholder="Password" required autocomplete="current-password"></p>
<button>Unlock</button></form></div>
{% else %}
<h1>Dashboard</h1>
<div class="card"><h2>Storage ({{ scope }})</h2>
<div class="bar"><div style="width:{{ [percent, 100]|min }}%"></div></div>
<p><b>{{ percent }}% full</b> &middot; {{ used }} MB of {{ limit_mb }} MB &middot; {{ free }} MB free</p>
<p>Database: {{ db_name }} &middot; Videos: {{ video_count }} &middot; Failed/blocked links: {{ failed_count }}</p></div>

<div class="card"><h2>Sync</h2>
<p>Auto sync: <b>{{ 'PAUSED' if paused else 'ON' }}</b> &middot; {{ 'Running now' if st.running else 'Idle' }}<br>
Last finished: {{ st.last_finished or '-' }}<br>Last result: {{ st.last_result or '-' }}
{% if st.last_error %}<br>Error: {{ st.last_error }}{% endif %}</p>
<form method="post" action="{{ url_for('admin_action') }}"><input type="hidden" name="csrf" value="{{ csrf }}">
<button name="do" value="sync">Sync now</button>
<button name="do" value="{{ 'resume' if paused else 'pause' }}">{{ 'Resume auto sync' if paused else 'Pause auto sync' }}</button></form></div>

<div class="card"><h2>Delete ALL data</h2>
<p>Saare videos aur failed links hamesha ke liye delete honge. Confirm karne ke liye DELETE likho.</p>
<form method="post" action="{{ url_for('admin_action') }}" onsubmit="return confirm('Pakka? Sab delete ho jayega.')">
<input type="hidden" name="csrf" value="{{ csrf }}">
<p><input name="confirm" placeholder="DELETE" autocomplete="off"></p>
<p><label><input type="checkbox" name="pause" checked> Auto sync band karo (warna sab dobara scrape hoga)</label></p>
<button class="red" name="do" value="delete_all">Sab delete karo</button></form></div>

<div class="card"><h2>Videos</h2>
<form method="get"><input name="search" value="{{ search }}" placeholder="Title search"> <button>Search</button></form>
{% for r in rows %}<div class="row">
{% if r.thumbnail %}<img src="{{ r.thumbnail }}" alt="" loading="lazy" referrerpolicy="no-referrer">{% endif %}
<div class="t"><a href="{{ r.url }}" target="_blank" rel="noreferrer">{{ r.title }}</a></div>
<form method="post" action="{{ url_for('admin_action') }}" onsubmit="return confirm('Ye video delete karein?')">
<input type="hidden" name="csrf" value="{{ csrf }}"><input type="hidden" name="id" value="{{ r.id }}">
<button class="red" name="do" value="delete_one">Delete</button></form></div>
{% else %}<p>Koi data nahi.</p>{% endfor %}
<p>{% if page > 1 %}<a href="{{ url_for('admin', page=page-1, search=search) }}">&larr; Prev</a>{% endif %}
 Page {{ page }} / {{ pages }}
{% if page < pages %}<a href="{{ url_for('admin', page=page+1, search=search) }}">Next &rarr;</a>{% endif %}</p></div>

<form method="post" action="{{ url_for('admin_logout') }}"><input type="hidden" name="csrf" value="{{ csrf }}"><button>Logout</button></form>
{% endif %}
</body></html>"""


def admin_enabled():
    return bool(ADMIN_EMAIL and ADMIN_PASSWORD)


def fingerprint():
    """Changes when the admin email or password changes, ending old sessions."""
    return hmac.new(app.config["SECRET_KEY"].encode(),
                    f"{ADMIN_EMAIL}\n{ADMIN_PASSWORD}".encode(), hashlib.sha256).hexdigest()


def is_admin():
    return admin_enabled() and hmac.compare_digest(session.get("admin", ""), fingerprint())


def csrf_token():
    if "csrf" not in session:
        session["csrf"] = secrets.token_hex(16)
    return session["csrf"]


def check_csrf():
    sent = request.form.get("csrf", "")
    if not sent or not hmac.compare_digest(sent.encode(), session.get("csrf", "").encode()):
        abort(400, "Session expired. Page reload karke dobara try karo.")


@app.before_request
def admin_gate():
    if request.path.startswith("/admin") and not admin_enabled():
        abort(404)


@app.after_request
def admin_headers(response):
    if request.path.startswith("/admin"):
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Frame-Options"] = "DENY"
    return response


@app.get("/admin")
def admin():
    if not is_admin():
        return render_template_string(PAGE, logged_in=False, csrf=csrf_token())
    search = request.args.get("search", "").strip()[:100]
    page = min(max(request.args.get("page", 1, type=int), 1), 1_000_000)
    try:
        rows, total = store.search(search, page, ADMIN_PAGE_SIZE)
        used, scope = store.used_bytes()
        failed_count = store.failure_count()
        paused = store.get_paused()
        video_count = store.search("", 1, 1)[1]
    except Exception:
        log.exception("Dashboard query failed")
        return "Database unavailable. Render logs check karo.", 503
    used_mb = used / (1024 * 1024)
    return render_template_string(
        PAGE, logged_in=True, csrf=csrf_token(), rows=rows, search=search, page=page,
        pages=max(1, (total + ADMIN_PAGE_SIZE - 1) // ADMIN_PAGE_SIZE),
        used=round(used_mb, 2), limit_mb=DB_LIMIT_MB, scope=scope,
        free=round(max(0, DB_LIMIT_MB - used_mb), 2),
        percent=round(used_mb * 100 / DB_LIMIT_MB, 2),
        db_name=store.name, video_count=video_count, failed_count=failed_count,
        paused=paused, st=status,
    )


@app.post("/admin/login")
def admin_login():
    check_csrf()
    ip = request.headers.get("X-Forwarded-For", request.remote_addr or "").split(",")[0].strip()
    cutoff = time.time() - LOGIN_LOCK_MINUTES * 60
    for key in list(login_failures):
        login_failures[key] = [t for t in login_failures.get(key, []) if t > cutoff]
        if not login_failures[key]:
            login_failures.pop(key, None)
    # The "*" cap still applies if someone fakes the IP header
    if (len(login_failures.get(ip, [])) >= MAX_LOGIN_ATTEMPTS
            or len(login_failures.get("*", [])) >= MAX_LOGIN_ATTEMPTS * 10):
        flash(f"Bahut zyada galat attempts. {LOGIN_LOCK_MINUTES} minute baad try karo.")
        return redirect(url_for("admin"))

    email = request.form.get("email", "").strip().lower()
    password = request.form.get("password", "")
    email_ok = hmac.compare_digest(email.encode(), ADMIN_EMAIL.encode())
    password_ok = hmac.compare_digest(password.encode(), ADMIN_PASSWORD.encode())
    if not (email_ok and password_ok):
        for key in (ip, "*"):
            login_failures.setdefault(key, []).append(time.time())
        flash("Email ya password galat hai.")
        return redirect(url_for("admin"))

    login_failures.pop(ip, None)
    session.clear()
    session.permanent = True
    session["admin"] = fingerprint()
    return redirect(url_for("admin"))


@app.post("/admin/logout")
def admin_logout():
    check_csrf()
    session.clear()
    return redirect(url_for("admin"))


def delete_everything(pause):
    if pause:
        store.set_paused(True)
    cancel_sync.set()  # stop a running batch so it cannot re-add data
    try:
        if not sync_lock.acquire(timeout=90):
            flash("Sync abhi chal raha hai, ek minute baad dobara try karo.")
            return
        try:
            store.delete_all()
            status["last_result"] = None
            flash("Saara data delete ho gaya.")
        finally:
            sync_lock.release()
    finally:
        cancel_sync.clear()


@app.post("/admin/action")
def admin_action():
    if not is_admin():
        abort(401)
    check_csrf()
    action = request.form.get("do")
    try:
        if action == "sync":
            flash("Sync shuru ho gaya." if start_sync() else "Sync pehle se chal raha hai.")
        elif action in ("pause", "resume"):
            store.set_paused(action == "pause")
        elif action == "delete_one":
            deleted = store.delete_one(request.form.get("id", ""))
            flash("Delete ho gaya." if deleted else "Video nahi mila.")
        elif action == "delete_all":
            if request.form.get("confirm", "").strip() != "DELETE":
                flash("Kuch delete nahi hua. Box mein DELETE likho.")
            else:
                delete_everything("pause" in request.form)
        else:
            abort(400)
    except HTTPException:
        raise
    except Exception:
        log.exception("Admin action failed")
        flash("Database error. Logs check karo.")
    return redirect(url_for("admin"))


# ---------------------------------------------------------------------------
# Scheduler (run gunicorn with exactly 1 worker so there is only one)
# ---------------------------------------------------------------------------
if ENABLE_SCHEDULER:
    scheduler = BackgroundScheduler(timezone="UTC")
    job_options = {}
    if SYNC_ON_STARTUP:
        job_options["next_run_time"] = datetime.now(timezone.utc) + timedelta(seconds=10)
    scheduler.add_job(scheduled_sync, "interval", minutes=SYNC_INTERVAL_MINUTES,
                      max_instances=1, coalesce=True, **job_options)
    scheduler.start()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT)
