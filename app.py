"""Sitemap scraper + JSON API + Telegram Mini App host (Flask).

Every setting can be customized via environment variables on Render.
"""

import base64
import hashlib
import hmac
import html
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
import zlib
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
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
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip()


def env_int(name, default, minimum=0, maximum=None):
    try:
        v = max(minimum, int(env_str(name, str(default)) or default))
        return min(v, maximum) if maximum is not None else v
    except ValueError:
        return default


def env_float(name, default):
    try:
        return max(0.0, float(env_str(name, str(default)) or default))
    except ValueError:
        return default


def env_bool(name, default):
    raw = env_str(name, str(default)).lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def env_list(name, default):
    raw = env_str(name, default)
    return [x.strip() for x in raw.split(",") if x.strip()]


# Source & smart filtering
SITEMAP_URL = env_str("SITEMAP_URL")
URL_INCLUDE = env_str("URL_INCLUDE_REGEX")

_DEFAULT_URL_EXCLUDE = (
    r"/(category|tag|tags|author|page|feed|wp-admin|wp-content|wp-includes|"
    r"wp-json|privacy-policy|terms|terms-of-service|dmca|contact|contact-us|"
    r"about|about-us|login|register|signup|search|attachment|cdn-cgi)(/|$)|"
    r"\.(jpg|jpeg|png|gif|webp|svg|pdf|zip|css|js)(\?|$)"
)
_raw_url_exclude = env_str("URL_EXCLUDE_REGEX", _DEFAULT_URL_EXCLUDE)
URL_EXCLUDE = "" if _raw_url_exclude.lower() in ("none", "off", "false") else _raw_url_exclude

_DEFAULT_SITEMAP_EXCLUDE = (
    r"(category|post_tag|tag|author|taxonomy|attachment|page-sitemap|user-sitemap|archive)"
)
_raw_sm_exclude = env_str("SITEMAP_EXCLUDE_REGEX", _DEFAULT_SITEMAP_EXCLUDE)
SITEMAP_EXCLUDE = "" if _raw_sm_exclude.lower() in ("none", "off", "false") else _raw_sm_exclude

SITEMAP_REVERSE = env_bool("SITEMAP_REVERSE", False)
MAX_SITEMAPS = env_int("MAX_SITEMAPS", 80, 1, 500)
SITEMAP_CACHE_MINUTES = env_int("SITEMAP_CACHE_MINUTES", 60, 1, 1440)

# Scraper (faster parallel batch fetching, tuned for Render Free Tier)
BATCH_SIZE = env_int("BATCH_SIZE", 50, 1, 500)
SCRAPE_WORKERS = env_int("SCRAPE_WORKERS", 3, 1, 8)
REQUEST_DELAY = env_float("REQUEST_DELAY", 0.3)
REQUEST_TIMEOUT = env_int("REQUEST_TIMEOUT", 18, 1, 60)
MAX_DOWNLOAD_MB = env_int("MAX_DOWNLOAD_MB", 8, 1, 32)
MAX_RETRIES = env_int("MAX_RETRIES", 3, 1, 20)
RETRY_AFTER_HOURS = env_float("RETRY_AFTER_HOURS", 2.0)
REQUIRE_VIDEO = env_bool("REQUIRE_VIDEO", False)  # False => save post even if player is JS-only
ALLOW_FALLBACK_IFRAME = env_bool("ALLOW_FALLBACK_IFRAME", True)

USER_AGENT = env_str(
    "USER_AGENT",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
)
IFRAME_BLOCKLIST = [
    x.lower() for x in env_list(
        "IFRAME_BLOCKLIST",
        "doubleclick,googlesyndication,googletagmanager,adservice,/ads/,/ad/,"
        "recaptcha,hcaptcha,cloudflare,facebook.com/plugins,disqus,popads,"
        "exoclick,juicyads,trafficjunky,realsrv,magsrv,tsyndicate,a-ads,"
        "chaturbate,stripchat,bongacams,livejasmin,yandex,mc.yandex,"
        "analytics,histats,twitter.com/widgets,instagram.com/embed,"
        "platform.twitter,about:blank,javascript:",
    )
]

# Schedule
SYNC_INTERVAL_MINUTES = env_int("SYNC_INTERVAL_MINUTES", 5, 1, 1440)
SYNC_ON_STARTUP = env_bool("SYNC_ON_STARTUP", True)
ENABLE_SCHEDULER = env_bool("ENABLE_SCHEDULER", True)
SYNC_TOKEN = env_str("SYNC_TOKEN")

# Database
MONGO_URI = env_str("MONGO_URI")
MONGO_DB = env_str("MONGO_DB", "sitemap_api")
MONGO_COLLECTION = env_str("MONGO_COLLECTION", "videos")
SQLITE_PATH = env_str("SQLITE_PATH", "videos.db")

# Admin panel (disabled until both ADMIN_EMAIL and ADMIN_PASSWORD are set)
ADMIN_EMAIL = env_str("ADMIN_EMAIL").lower()
ADMIN_PASSWORD = env_str("ADMIN_PASSWORD")
SECRET_KEY = env_str("SECRET_KEY")
SESSION_HOURS = env_int("SESSION_HOURS", 12, 1)
MAX_LOGIN_ATTEMPTS = env_int("MAX_LOGIN_ATTEMPTS", 5, 1)
LOGIN_LOCK_MINUTES = env_int("LOGIN_LOCK_MINUTES", 15, 1)
COOKIE_SECURE = env_bool("COOKIE_SECURE", True)
ADMIN_PAGE_SIZE = env_int("ADMIN_PAGE_SIZE", 20, 1)
DB_LIMIT_MB = env_int("DB_LIMIT_MB", 512, 1)

# API
CORS_ORIGINS = env_list("CORS_ORIGINS", "*")
DEFAULT_PAGE_SIZE = env_int("DEFAULT_PAGE_SIZE", 24, 1)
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
        self._write_lock = threading.Lock()
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA busy_timeout=30000")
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
        db.execute("PRAGMA busy_timeout=30000")
        db.row_factory = sqlite3.Row
        return db

    def _query(self, sql, params=(), write=False):
        if write:
            with self._write_lock:
                db = self._connect()
                try:
                    with db:
                        return db.execute(sql, params).fetchall()
                finally:
                    db.close()
        db = self._connect()
        try:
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
        rows = self._query("SELECT url, attempts, retry_at, reason FROM failures")
        return {r["url"]: (r["attempts"], r["retry_at"], r["reason"] or "") for r in rows}

    def failure_summary(self):
        rows = self._query(
            "SELECT reason, COUNT(*) AS n FROM failures GROUP BY reason ORDER BY n DESC LIMIT 10"
        )
        return {r["reason"] or "unknown": r["n"] for r in rows}

    def retry_failed(self):
        with self._write_lock:
            db = self._connect()
            try:
                with db:
                    cur = db.execute(
                        "DELETE FROM failures WHERE reason IS NULL OR reason != 'deleted by admin'"
                    )
                    return cur.rowcount
            finally:
                db.close()

    def save(self, item):
        with self._write_lock:
            db = self._connect()
            try:
                with db:
                    cur = db.execute(
                        """INSERT INTO videos
                           (url, title, thumbnail, video_url, video_type, added_at)
                           VALUES (?, ?, ?, ?, ?, ?)
                           ON CONFLICT(url) DO UPDATE SET
                             title = CASE WHEN excluded.title != '' THEN excluded.title ELSE videos.title END,
                             thumbnail = CASE WHEN excluded.thumbnail != '' THEN excluded.thumbnail ELSE videos.thumbnail END,
                             video_url = CASE WHEN excluded.video_url != '' THEN excluded.video_url ELSE videos.video_url END,
                             video_type = CASE WHEN excluded.video_url != '' THEN excluded.video_type ELSE videos.video_type END""",
                        (item["url"], item["title"], item["thumbnail"], item["video_url"],
                         item["video_type"], now_iso()),
                    )
                    db.execute("DELETE FROM failures WHERE url = ?", (item["url"],))
                    return cur.rowcount > 0
            finally:
                db.close()

    def fail(self, url, reason):
        self._query(
            """INSERT INTO failures (url, attempts, retry_at, reason) VALUES (?, 1, ?, ?)
               ON CONFLICT(url) DO UPDATE SET attempts = attempts + 1,
               retry_at = excluded.retry_at, reason = excluded.reason""",
            (url, now_iso(RETRY_AFTER_HOURS), reason[:300]),
            write=True,
        )

    def delete_one(self, item_id):
        rows = self._query("SELECT url FROM videos WHERE id = ?", (item_id,))
        if not rows:
            return False
        self._query(
            "INSERT OR REPLACE INTO failures (url, attempts, retry_at, reason) "
            "VALUES (?, ?, ?, 'deleted by admin')",
            (rows[0]["url"], MAX_RETRIES, now_iso()),
            write=True,
        )
        self._query("DELETE FROM videos WHERE id = ?", (item_id,), write=True)
        return True

    def delete_all(self):
        self._query("DELETE FROM videos", write=True)
        self._query("DELETE FROM failures", write=True)
        with self._write_lock:
            db = self._connect()
            try:
                db.execute("VACUUM")
                db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            finally:
                db.close()

    def failure_count(self):
        return self._query("SELECT COUNT(*) AS n FROM failures")[0]["n"]

    def count_all(self):
        total = self._query("SELECT COUNT(*) AS n FROM videos")[0]["n"]
        playable = self._query(
            "SELECT COUNT(*) AS n FROM videos WHERE video_url IS NOT NULL AND video_url != ''"
        )[0]["n"]
        return total, playable

    def used_bytes(self):
        files = (self.path, self.path + "-wal")
        return sum(os.path.getsize(f) for f in files if os.path.exists(f)), "SQLite file"

    def get_meta(self, key, default=None):
        rows = self._query("SELECT value FROM settings WHERE key = ?", (key,))
        if not rows or rows[0]["value"] is None:
            return default
        try:
            return json.loads(rows[0]["value"])
        except Exception:
            return default

    def set_meta(self, key, value):
        self._query(
            "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
            (key, json.dumps(value)),
            write=True,
        )

    def get_paused(self):
        rows = self._query("SELECT value FROM settings WHERE key = 'paused'")
        return bool(rows) and rows[0]["value"] in ("1", "true")

    def set_paused(self, paused):
        self._query(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('paused', ?)",
            ("1" if paused else "0",),
            write=True,
        )

    def search(self, text, page, limit, playable_only=False):
        clauses, params = [], []
        if text:
            escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            clauses.append("title LIKE ? ESCAPE '\\'")
            params.append(f"%{escaped}%")
        if playable_only:
            clauses.append("video_url IS NOT NULL AND video_url != ''")
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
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
        return {
            d["_id"]: (d.get("attempts", 1), d.get("retry_at", ""), d.get("reason", ""))
            for d in self.failed.find()
        }

    def failure_summary(self):
        pipeline = [
            {"$group": {"_id": {"$ifNull": ["$reason", "unknown"]}, "n": {"$sum": 1}}},
            {"$sort": {"n": -1}},
            {"$limit": 10},
        ]
        return {doc["_id"]: doc["n"] for doc in self.failed.aggregate(pipeline)}

    def retry_failed(self):
        res = self.failed.delete_many({"reason": {"$ne": "deleted by admin"}})
        return res.deleted_count

    def save(self, item):
        self._ensure_index()
        self.videos.update_one(
            {"url": item["url"]},
            {"$setOnInsert": {**item, "added_at": now_iso()}},
            upsert=True,
        )
        self.failed.delete_one({"_id": item["url"]})
        return True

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
        self.videos.drop()
        self.failed.drop()
        self._indexed = False

    def failure_count(self):
        return self.failed.count_documents({})

    def count_all(self):
        total = self.videos.count_documents({})
        playable = self.videos.count_documents({"video_url": {"$nin": ["", None]}})
        return total, playable

    def used_bytes(self):
        def size(db):
            stats = db.command("dbStats")
            return int(stats.get("dataSize", 0) + stats.get("indexSize", 0))

        try:
            names = [n for n in self.client.list_database_names()
                     if n not in ("admin", "local", "config")]
            return sum(size(self.client[n]) for n in names), "whole cluster"
        except Exception:
            return size(self.db), "this database only"

    def get_meta(self, key, default=None):
        doc = self.settings.find_one({"_id": key})
        return doc.get("value", default) if doc else default

    def set_meta(self, key, value):
        self.settings.update_one({"_id": key}, {"$set": {"value": value}}, upsert=True)

    def get_paused(self):
        doc = self.settings.find_one({"_id": "paused"})
        return bool(doc and doc["value"])

    def set_paused(self, paused):
        self.settings.update_one({"_id": "paused"}, {"$set": {"value": paused}}, upsert=True)

    def search(self, text, page, limit, playable_only=False):
        query = {}
        if text:
            query["title"] = {"$regex": re.escape(text), "$options": "i"}
        if playable_only:
            query["video_url"] = {"$nin": ["", None]}
        total = self.videos.count_documents(query)
        cursor = (self.videos.find(query)
                  .sort([("added_at", -1), ("_id", -1)])
                  .skip((page - 1) * limit)
                  .limit(limit))
        return [{**d, "id": str(d["_id"])} for d in cursor], total


store = (MongoStore(MONGO_URI, MONGO_DB, MONGO_COLLECTION) if MONGO_URI
         else SQLiteStore(SQLITE_PATH))


# ---------------------------------------------------------------------------
# Thread-safe HTTP downloader & Cloudflare detection
# ---------------------------------------------------------------------------
_tls = threading.local()


def _get_session():
    sess = getattr(_tls, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9,hi;q=0.7",
            "Upgrade-Insecure-Requests": "1",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "same-origin",
        })
        _tls.session = sess
    return sess


def _is_cloudflare_block(status_code, body_bytes):
    if status_code not in (403, 503, 429):
        return False
    sample = body_bytes[:8192].decode("utf-8", errors="ignore").lower()
    markers = (
        "just a moment...",
        "__cf_chl_",
        "cf-browser-verification",
        "attention required! | cloudflare",
        "challenge-platform",
    )
    return any(m in sample for m in markers)


def download(url, referer=None):
    """Thread-safe GET with size cap, browser headers, and Cloudflare detection."""
    limit = MAX_DOWNLOAD_MB * 1024 * 1024
    deadline = time.monotonic() + REQUEST_TIMEOUT * 3
    parsed = urlparse(url)
    origin = f"{parsed.scheme}://{parsed.netloc}/" if parsed.scheme and parsed.netloc else ""
    headers = {"Referer": referer or origin} if (referer or origin) else {}

    sess = _get_session()
    with sess.get(url, headers=headers, timeout=REQUEST_TIMEOUT, stream=True) as resp:
        body = bytearray()
        for part in resp.iter_content(65536):
            body.extend(part)
            if len(body) > limit:
                raise ValueError(f"response larger than {MAX_DOWNLOAD_MB} MB")
            if time.monotonic() > deadline:
                raise TimeoutError("download timed out")
        raw = bytes(body)
        if _is_cloudflare_block(resp.status_code, raw):
            raise RuntimeError(f"Cloudflare block (HTTP {resp.status_code})")
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code}")
        return raw, resp.url


def gunzip(data):
    limit = MAX_DOWNLOAD_MB * 1024 * 1024 * 4
    unzipper = zlib.decompressobj(16 + zlib.MAX_WBITS)
    out = unzipper.decompress(data, limit)
    if unzipper.unconsumed_tail:
        raise ValueError("compressed sitemap is too large")
    return out


# ---------------------------------------------------------------------------
# Sitemap parsing (standard, nested index, AND Google <video:video> extensions)
# ---------------------------------------------------------------------------
_sitemap_cache = {"url": "", "ts": 0.0, "urls": [], "meta": {}, "child_sitemaps": []}
_sitemap_cache_lock = threading.Lock()


def url_allowed(url):
    if URL_INCLUDE and not re.search(URL_INCLUDE, url, re.I):
        return False
    if URL_EXCLUDE and re.search(URL_EXCLUDE, url, re.I):
        return False
    return True


def _localname(tag):
    if not isinstance(tag, str):
        return ""
    return tag.split("}", 1)[-1].lower() if "}" in tag else tag.lower()


def parse_sitemap(data):
    """Returns (is_index, entries[(url, lastmod, video_meta_dict)])."""
    parser = etree.XMLParser(resolve_entities=False, no_network=True, recover=True)
    root = etree.fromstring(data.strip(), parser=parser)
    if root is None:
        raise ValueError("sitemap is not valid XML")
    kind = _localname(root.tag)
    if kind not in ("urlset", "sitemapindex"):
        raise ValueError(f"not a sitemap (root tag <{kind}>)")

    entries = []
    for node in root:
        if not isinstance(node.tag, str):
            continue
        loc = ""
        lastmod = ""
        vmeta = {}
        for child in node:
            cname = _localname(child.tag)
            if cname == "loc" and child.text:
                loc = child.text.strip()
            elif cname == "lastmod" and child.text:
                lastmod = child.text.strip()
            elif cname == "video":
                for vchild in child:
                    vcname = _localname(vchild.tag)
                    val = (vchild.text or "").strip()
                    if not val:
                        continue
                    if vcname == "title":
                        vmeta["title"] = html.unescape(val)
                    elif vcname == "thumbnail_loc":
                        vmeta["thumbnail"] = val
                    elif vcname == "content_loc":
                        vmeta["content_loc"] = val
                    elif vcname == "player_loc":
                        vmeta["player_loc"] = val
        if loc.startswith(("http://", "https://")):
            entries.append((loc, lastmod, vmeta))
    return kind == "sitemapindex", entries


def collect_sitemap_urls(start, force_refresh=False):
    """Walks a sitemap or nested index with caching and smart non-post filtering."""
    now_mono = time.monotonic()
    cache_ttl = SITEMAP_CACHE_MINUTES * 60
    with _sitemap_cache_lock:
        if (not force_refresh and _sitemap_cache["url"] == start
                and _sitemap_cache["urls"]
                and (now_mono - _sitemap_cache["ts"]) < cache_ttl):
            return list(_sitemap_cache["urls"]), dict(_sitemap_cache["meta"])

    queue, visited, found, meta_map, child_used = [start], set(), {}, {}, []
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
            entries.sort(key=lambda e: e[1], reverse=True)
            child_urls = [u for u, _, _ in entries]
            if SITEMAP_EXCLUDE:
                filtered = [u for u in child_urls if not re.search(SITEMAP_EXCLUDE, u, re.I)]
                # Only drop excluded sitemaps if at least one post/video sitemap remains
                if filtered:
                    skipped = len(child_urls) - len(filtered)
                    if skipped:
                        log.info(
                            "Filtered out %d non-post child sitemaps (categories/tags/authors/pages)",
                            skipped,
                        )
                    child_urls = filtered
            child_used.extend(child_urls)
            queue.extend(child_urls)
        else:
            for url, lastmod, vmeta in entries:
                if url_allowed(url):
                    found.setdefault(url, lastmod)
                    if vmeta:
                        meta_map[url] = vmeta
        if REQUEST_DELAY > 0 and queue:
            time.sleep(min(REQUEST_DELAY, 0.5))

    items = list(found.items())
    if SITEMAP_REVERSE:
        items.reverse()
    items.sort(key=lambda e: e[1], reverse=True)
    result_urls = [url for url, _ in items]

    with _sitemap_cache_lock:
        _sitemap_cache.update(
            url=start, ts=now_mono, urls=result_urls,
            meta=meta_map, child_sitemaps=child_used[:20],
        )
    return result_urls, meta_map


# ---------------------------------------------------------------------------
# Deep video / embed / thumbnail extraction
# ---------------------------------------------------------------------------
MEDIA_EXT_RE = re.compile(r"\.(mp4|m3u8|webm|mov|m4v)(\?|$|#)", re.I)
SCRIPT_MEDIA_RE = re.compile(
    r"""(https?://[^"'\s<>\\]+?\.(?:mp4|m3u8|webm|mov)(?:\?[^"'\s<>\\]*)?)""",
    re.I,
)
SCRIPT_KEY_URL_RE = re.compile(
    r"""["'](?:file|video_url|videoUrl|contentUrl|embed_url|embedUrl|hls|stream_url|mp4|src)["']\s*:\s*["'](https?://[^"'\s<>\\]+)["']""",
    re.I,
)
ATOB_RE = re.compile(r"""atob\(\s*["']([A-Za-z0-9+/=]{16,800})["']\s*\)""")

VIDEO_HOST_HINTS = (
    "embed", "player", "video", "stream", "watch", "play", "mp4", "m3u8",
    "youtube", "youtu.be", "vimeo", "dailymotion", "ok.ru", "vk.com",
    "rumble", "bitchute", "streamable", "dood", "streamtape", "filemoon",
    "mixdrop", "voe.", "lulu", "vid", "bunnycdn", "vz-", "cloudflarestream",
    "drive.google.com",
)
SKIP_THUMB_HINTS = ("logo", "icon", "favicon", "avatar", "sprite", "badge", "pixel", "blank", "1x1", ".svg")
SKIP_MEDIA_HINTS = ("preview", "thumb", "sprite", "poster", "blank.mp4", "sample.mp4", "ads/")


def absolute(base, value):
    if not value or not isinstance(value, str):
        return ""
    cleaned = html.unescape(value).replace("\\/", "/").strip()
    if not cleaned or cleaned.startswith(("data:", "blob:", "javascript:", "about:")):
        return ""
    joined = urljoin(base, cleaned)
    return joined if urlparse(joined).scheme in ("http", "https") else ""


def classify_video_url(url):
    low = urlparse(url).path.lower()
    if low.endswith(".m3u8") or ".m3u8" in url.lower():
        return "hls"
    if low.endswith((".mp4", ".webm", ".mov", ".m4v")) or MEDIA_EXT_RE.search(url):
        return "video"
    return "embed"


def is_blocked_iframe(url):
    low = url.lower()
    return any(bad in low for bad in IFRAME_BLOCKLIST)


def meta_val(soup, *names):
    for name in names:
        tag = (soup.find("meta", attrs={"property": name})
               or soup.find("meta", attrs={"name": name}))
        if tag and tag.get("content", "").strip():
            return html.unescape(tag["content"].strip())
    return ""


def json_ld_video(soup):
    """Finds schema.org VideoObject even when @type is a list or nested in @graph."""
    for script in soup.find_all("script", type=re.compile(r"ld\+json", re.I)):
        raw = script.string or script.get_text() or ""
        if not raw.strip():
            continue
        try:
            stack = [json.loads(raw)]
        except (ValueError, RecursionError):
            continue
        while stack:
            node = stack.pop()
            if isinstance(node, list):
                stack.extend(node)
            elif isinstance(node, dict):
                ntype = node.get("@type")
                is_vid = (
                    (isinstance(ntype, str) and ntype.lower() == "videoobject")
                    or (isinstance(ntype, list) and any(str(t).lower() == "videoobject" for t in ntype))
                )
                if is_vid:
                    return node
                stack.extend(node.values())
    return {}


def _pick_best_media(candidates):
    """Prefers full video over preview/trailer clips and MP4/HLS over generic embeds."""
    unique = list(dict.fromkeys(c for c in candidates if c))
    if not unique:
        return ""
    non_preview = [u for u in unique if not any(h in u.lower() for h in SKIP_MEDIA_HINTS)]
    pool = non_preview or unique
    direct = [u for u in pool if MEDIA_EXT_RE.search(u)]
    return direct[0] if direct else pool[0]


def _scan_scripts_and_attrs(soup, base):
    media_urls = []
    embed_urls = []

    data_attrs = (
        "data-video", "data-video-url", "data-mp4", "data-hls", "data-m3u8",
        "data-stream", "data-file", "data-source", "data-src", "data-embed",
        "data-iframe", "data-player", "data-url", "data-video-src",
    )
    for tag in soup.find_all(True):
        for attr in data_attrs:
            val = tag.get(attr)
            if not val or not isinstance(val, str):
                continue
            if attr in ("data-src", "data-url") and tag.name in ("img", "picture", "link", "a", "script"):
                continue
            url = absolute(base, val)
            if not url or is_blocked_iframe(url):
                continue
            if MEDIA_EXT_RE.search(url):
                media_urls.append(url)
            elif attr in ("data-embed", "data-iframe", "data-player", "data-video", "data-video-url"):
                if any(h in url.lower() for h in VIDEO_HOST_HINTS):
                    embed_urls.append(url)

        for cfg_attr in ("data-setup", "data-config", "data-options"):
            raw_cfg = tag.get(cfg_attr)
            if raw_cfg and isinstance(raw_cfg, str) and len(raw_cfg) < 20000:
                for m in SCRIPT_MEDIA_RE.findall(raw_cfg.replace("\\/", "/")):
                    u = absolute(base, m)
                    if u:
                        media_urls.append(u)

    for script in soup.find_all("script"):
        if script.get("src"):
            continue
        text = script.string or script.get_text() or ""
        if not text or len(text) > 300_000:
            continue
        norm = text.replace("\\/", "/")

        for m in SCRIPT_MEDIA_RE.findall(norm):
            u = absolute(base, m)
            if u and not is_blocked_iframe(u):
                media_urls.append(u)

        for m in SCRIPT_KEY_URL_RE.findall(norm):
            u = absolute(base, m)
            if not u or is_blocked_iframe(u):
                continue
            if MEDIA_EXT_RE.search(u):
                media_urls.append(u)
            elif any(h in u.lower() for h in VIDEO_HOST_HINTS):
                embed_urls.append(u)

        # Decode short base64 player URLs (used by many WP video themes)
        for b64 in ATOB_RE.findall(norm):
            try:
                decoded = base64.b64decode(b64).decode("utf-8", errors="ignore")
            except Exception:
                continue
            if "http" in decoded or "<iframe" in decoded.lower() or ".mp4" in decoded.lower():
                for m in SCRIPT_MEDIA_RE.findall(decoded.replace("\\/", "/")):
                    u = absolute(base, m)
                    if u:
                        media_urls.append(u)
                if "<iframe" in decoded.lower():
                    iframe_soup = BeautifulSoup(decoded, "lxml")
                    for fr in iframe_soup.find_all("iframe"):
                        u = absolute(base, fr.get("src") or fr.get("data-src"))
                        if u and not is_blocked_iframe(u):
                            embed_urls.append(u)

    return media_urls, embed_urls


def find_video(soup, base, sitemap_meta=None):
    """Returns (url, video_type, debug_info). video_type: video | hls | embed | link."""
    sitemap_meta = sitemap_meta or {}
    ld = json_ld_video(soup)
    raw_iframes = soup.find_all("iframe")

    # Inspect <noscript> blocks too (lazy-load plugins hide iframes/videos inside them)
    extra_soups = []
    for ns in soup.find_all("noscript"):
        inner = ns.decode_contents()
        if any(k in inner.lower() for k in ("<video", "<iframe", "<source", ".mp4", ".m3u8")):
            extra_soups.append(BeautifulSoup(inner, "lxml"))
    all_soups = [soup] + extra_soups

    # 1. <video> / <source> tags
    video_candidates = []
    for sp in all_soups:
        for tag in sp.select(
            "video[src], video[data-src], video[data-lazy-src], video[data-litespeed-src], "
            "video source[src], video source[data-src], video source[data-lazy-src], "
            "source[type^='video/'][src]"
        ):
            for attr in ("src", "data-src", "data-lazy-src", "data-litespeed-src", "data-original"):
                u = absolute(base, tag.get(attr))
                if u:
                    video_candidates.append(u)
                    break
    best = _pick_best_media(video_candidates)
    if best:
        return best, classify_video_url(best), {"src": "video_tag", "iframes": len(raw_iframes)}

    # 2. Sitemap <video:content_loc> (if present)
    if sitemap_meta.get("content_loc"):
        u = absolute(base, sitemap_meta["content_loc"])
        if u:
            return u, classify_video_url(u), {"src": "sitemap_content_loc", "iframes": len(raw_iframes)}

    # 3. JSON-LD VideoObject contentUrl & OpenGraph direct media meta
    for u in (
        absolute(base, ld.get("contentUrl")),
        absolute(base, meta_val(soup, "og:video:secure_url", "og:video:url", "og:video", "twitter:player:stream")),
    ):
        if u and MEDIA_EXT_RE.search(u):
            return u, classify_video_url(u), {"src": "meta_or_ld_direct", "iframes": len(raw_iframes)}

    # 4. Inline <script> and data-* attributes
    script_media, script_embeds = _scan_scripts_and_attrs(soup, base)
    best_script_media = _pick_best_media(script_media)
    if best_script_media:
        return best_script_media, classify_video_url(best_script_media), {
            "src": "script_or_data", "iframes": len(raw_iframes), "matches": len(script_media)
        }

    # 5. Sitemap player_loc / JSON-LD embedUrl / og:video / twitter:player
    for src_name, raw_val in (
        ("sitemap_player_loc", sitemap_meta.get("player_loc")),
        ("ld_embed", ld.get("embedUrl")),
        ("og_video", meta_val(soup, "og:video:secure_url", "og:video:url", "og:video")),
        ("twitter_player", meta_val(soup, "twitter:player")),
    ):
        u = absolute(base, raw_val)
        if u and not is_blocked_iframe(u):
            return u, classify_video_url(u), {"src": src_name, "iframes": len(raw_iframes)}

    # 6. <iframe> tags (prioritize known video/embed hosts over unknown iframes)
    preferred_iframes = []
    other_iframes = []
    for sp in all_soups:
        for frame in sp.find_all("iframe"):
            for attr in ("data-src", "data-lazy-src", "data-litespeed-src", "data-original", "src"):
                u = absolute(base, frame.get(attr))
                if not u or is_blocked_iframe(u):
                    continue
                if any(h in u.lower() for h in VIDEO_HOST_HINTS):
                    preferred_iframes.append(u)
                else:
                    other_iframes.append(u)
                break
    if preferred_iframes:
        return preferred_iframes[0], "embed", {"src": "iframe_video", "iframes": len(raw_iframes)}
    if script_embeds:
        return script_embeds[0], "embed", {"src": "script_embed", "iframes": len(raw_iframes)}

    # 7. <embed> / <object> / direct .mp4 anchor links
    for tag in soup.find_all(["embed", "object"]):
        u = absolute(base, tag.get("src") or tag.get("data"))
        if u and not is_blocked_iframe(u):
            return u, classify_video_url(u), {"src": tag.name, "iframes": len(raw_iframes)}
    for a in soup.find_all("a", href=True):
        u = absolute(base, a["href"])
        if u and MEDIA_EXT_RE.search(u):
            return u, classify_video_url(u), {"src": "anchor_media", "iframes": len(raw_iframes)}

    # 8. Fallback non-blocked iframe
    if ALLOW_FALLBACK_IFRAME and other_iframes:
        return other_iframes[0], "embed", {"src": "iframe_fallback", "iframes": len(raw_iframes)}

    return "", "link", {
        "src": "none",
        "videos": len(soup.find_all("video")),
        "iframes": len(raw_iframes),
        "scripts": len(soup.find_all("script")),
    }


def find_thumbnail(soup, base, sitemap_meta=None):
    sitemap_meta = sitemap_meta or {}
    if sitemap_meta.get("thumbnail"):
        u = absolute(base, sitemap_meta["thumbnail"])
        if u:
            return u

    for candidate in (
        meta_val(soup, "og:image:secure_url", "og:image", "twitter:image:src", "twitter:image"),
    ):
        u = absolute(base, candidate)
        if u:
            return u

    ld = json_ld_video(soup)
    thumb_ld = ld.get("thumbnailUrl")
    if isinstance(thumb_ld, list) and thumb_ld:
        thumb_ld = thumb_ld[0]
    u = absolute(base, thumb_ld if isinstance(thumb_ld, str) else "")
    if u:
        return u

    for tag in soup.find_all(["video", "div"], attrs={"poster": True}):
        u = absolute(base, tag.get("poster"))
        if u:
            return u
    for tag in soup.find_all(attrs={"data-poster": True}):
        u = absolute(base, tag.get("data-poster"))
        if u:
            return u

    link_img = soup.find("link", rel=lambda v: v and "image_src" in str(v).lower())
    if link_img and link_img.get("href"):
        u = absolute(base, link_img["href"])
        if u:
            return u

    for img in soup.find_all("img"):
        for attr in ("data-src", "data-lazy-src", "data-original", "src"):
            u = absolute(base, img.get(attr))
            if not u:
                continue
            if any(bad in u.lower() for bad in SKIP_THUMB_HINTS):
                continue
            return u
    return ""


def scrape_page(url, sitemap_meta=None):
    sitemap_meta = sitemap_meta or {}
    data, final_url = download(url)
    soup = BeautifulSoup(data, "lxml")

    title = sitemap_meta.get("title") or meta_val(soup, "og:title", "twitter:title")
    if not title:
        h1 = soup.find("h1")
        if h1 and h1.get_text(strip=True):
            title = html.unescape(h1.get_text(" ", strip=True))
    if not title and soup.title:
        title = html.unescape(soup.title.get_text(" ", strip=True))

    video_url, video_type, debug_info = find_video(soup, final_url, sitemap_meta)
    thumbnail = find_thumbnail(soup, final_url, sitemap_meta)

    return {
        "url": url,
        "title": (title or url)[:250],
        "thumbnail": thumbnail,
        "video_url": video_url,
        "video_type": video_type if video_url else "link",
    }, debug_info


# ---------------------------------------------------------------------------
# Sync runner (with persistent status, live logs, and thread pool)
# ---------------------------------------------------------------------------
sync_lock = threading.Lock()
state_lock = threading.Lock()
cancel_sync = threading.Event()
_recent_events = deque(maxlen=30)

status = {
    "running": False,
    "last_started": None,
    "last_finished": None,
    "last_result": None,
    "last_error": None,
    "progress": None,
    "recent_events": [],
    "config": {
        "batch_size": BATCH_SIZE,
        "scrape_workers": SCRAPE_WORKERS,
        "sync_interval_minutes": SYNC_INTERVAL_MINUTES,
        "request_delay": REQUEST_DELAY,
        "require_video": REQUIRE_VIDEO,
        "sitemap_cache_minutes": SITEMAP_CACHE_MINUTES,
        "url_exclude_active": bool(URL_EXCLUDE),
        "sitemap_exclude_active": bool(SITEMAP_EXCLUDE),
    },
}


def _record_event(kind, url, detail=""):
    entry = {"time": now_iso()[:19].replace("T", " "), "kind": kind, "url": url, "detail": detail[:120]}
    with state_lock:
        _recent_events.appendleft(entry)
        status["recent_events"] = list(_recent_events)


def _persist_status():
    try:
        with state_lock:
            snap = dict(status)
        store.set_meta("sync_status", snap)
    except Exception:
        pass


def get_status_snapshot():
    with state_lock:
        local = dict(status)
    if not local["running"] and not local["last_finished"]:
        try:
            saved = store.get_meta("sync_status")
            if isinstance(saved, dict) and saved.get("last_finished"):
                saved["config"] = local["config"]
                saved["running"] = False
                return saved
        except Exception:
            pass
    return local


def pick_batch(force_refresh_sitemap=False):
    urls, meta_map = collect_sitemap_urls(SITEMAP_URL, force_refresh=force_refresh_sitemap)
    saved = store.saved_urls(urls)
    failed = store.failures()
    now = now_iso()

    fresh, retries = [], []
    for url in urls:
        if url in saved:
            continue
        if url not in failed:
            fresh.append(url)
        else:
            attempts, retry_at, reason = failed[url]
            if reason != "deleted by admin" and attempts < MAX_RETRIES and retry_at <= now:
                retries.append(url)
    batch = (fresh + retries)[:BATCH_SIZE]
    return batch, meta_map, len(urls), len(fresh)


def _scrape_one(url, vmeta):
    if cancel_sync.is_set():
        return "cancelled", url, None, {}
    try:
        item, dbg = scrape_page(url, vmeta)
        if REQUEST_DELAY > 0:
            time.sleep(REQUEST_DELAY)
        return "ok", url, item, dbg
    except Exception as exc:
        if REQUEST_DELAY > 0:
            time.sleep(min(REQUEST_DELAY, 0.5))
        return "error", url, str(exc), {}


def run_sync(force_refresh_sitemap=False):
    """Runs one batch. Caller must hold sync_lock."""
    with state_lock:
        status.update(running=True, last_started=now_iso(), last_error=None, progress="Loading sitemap...")
    _persist_status()

    added = saved_link_only = failed = skipped_no_video = 0
    reason_counts = Counter()

    try:
        if not SITEMAP_URL:
            raise RuntimeError("SITEMAP_URL environment variable is not set")

        batch, meta_map, total, fresh = pick_batch(force_refresh_sitemap=force_refresh_sitemap)
        log.info(
            "Sitemap URLs: %d | new: %d | batch: %d | workers: %d | require_video: %s",
            total, fresh, len(batch), SCRAPE_WORKERS, REQUIRE_VIDEO,
        )
        with state_lock:
            status["progress"] = f"Processing 0/{len(batch)}"

        ordered = list(reversed(batch))
        done_count = 0

        if ordered:
            with ThreadPoolExecutor(max_workers=SCRAPE_WORKERS) as pool:
                futures = [pool.submit(_scrape_one, url, meta_map.get(url)) for url in ordered]
                for fut in as_completed(futures):
                    if cancel_sync.is_set():
                        log.info("Sync cancelled by admin")
                        break
                    kind, url, payload, dbg = fut.result()
                    done_count += 1

                    if kind == "cancelled":
                        continue
                    if kind == "error":
                        msg = str(payload)[:160]
                        store.fail(url, msg)
                        failed += 1
                        reason_counts[msg[:60]] += 1
                        log.warning("FAIL [%s]: %s", msg, url)
                        _record_event("fail", url, msg)
                    else:
                        item = payload
                        if not item["video_url"]:
                            if REQUIRE_VIDEO:
                                info = (
                                    f"no video found (v={dbg.get('videos', 0)}, "
                                    f"i={dbg.get('iframes', 0)}, s={dbg.get('scripts', 0)})"
                                )
                                store.fail(url, info)
                                skipped_no_video += 1
                                failed += 1
                                reason_counts["no video found"] += 1
                                log.info("SKIP [%s]: %s", info, url)
                                _record_event("skip", url, info)
                            else:
                                store.save(item)
                                saved_link_only += 1
                                added += 1
                                log.info("SAVED [link-only]: %s <- %s", item["title"][:60], url)
                                _record_event("link", url, item["title"][:60])
                        else:
                            store.save(item)
                            added += 1
                            src_tag = dbg.get("src", item["video_type"])
                            log.info("SAVED [%s/%s]: %s <- %s", item["video_type"], src_tag, item["title"][:60], url)
                            _record_event("saved", url, f"{item['video_type']} ({src_tag})")

                    if done_count % 5 == 0 or done_count == len(ordered):
                        with state_lock:
                            status["progress"] = f"Processing {done_count}/{len(ordered)} (saved: {added}, failed: {failed})"

        result = {
            "sitemap_urls": total,
            "added": added,
            "saved_playable": added - saved_link_only,
            "saved_link_only": saved_link_only,
            "skipped_no_video": skipped_no_video,
            "failed": failed,
            "pending": max(0, fresh - len(batch)),
            "top_reasons": dict(reason_counts.most_common(6)),
        }
        with state_lock:
            status["last_result"] = result
            status["progress"] = "Idle"
        log.info("Sync done: %s", result)
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"[:300]
        log.exception("Sync failed")
        with state_lock:
            status["last_error"] = err
            status["progress"] = "Error"
    finally:
        with state_lock:
            status.update(running=False, last_finished=now_iso())
        _persist_status()
        sync_lock.release()


def scheduled_sync():
    if not sync_lock.acquire(blocking=False):
        return
    try:
        paused = store.get_paused()
    except Exception:
        log.exception("Could not read pause setting")
        paused = False
    if paused:
        sync_lock.release()
    else:
        run_sync()


def start_sync(force_refresh_sitemap=False):
    if not sync_lock.acquire(blocking=False):
        return False
    threading.Thread(target=run_sync, args=(force_refresh_sitemap,), daemon=True).start()
    return True


# ---------------------------------------------------------------------------
# Fork-safe lazy scheduler startup (runs inside live Gunicorn worker PID)
# ---------------------------------------------------------------------------
_sched_lock = threading.Lock()
_sched_pid = None
_scheduler = None


def ensure_scheduler_started():
    global _sched_pid, _scheduler
    if not ENABLE_SCHEDULER:
        return
    pid = os.getpid()
    if _sched_pid == pid and _scheduler is not None:
        return
    with _sched_lock:
        if _sched_pid == pid and _scheduler is not None:
            return
        sched = BackgroundScheduler(timezone="UTC")
        job_options = {}
        if SYNC_ON_STARTUP:
            job_options["next_run_time"] = datetime.now(timezone.utc) + timedelta(seconds=5)
        sched.add_job(
            scheduled_sync, "interval", minutes=SYNC_INTERVAL_MINUTES,
            max_instances=1, coalesce=True, **job_options,
        )
        sched.start()
        _scheduler = sched
        _sched_pid = pid
        log.info(
            "Scheduler started cleanly inside worker PID %d (every %d min, batch %d)",
            pid, SYNC_INTERVAL_MINUTES, BATCH_SIZE,
        )


# ---------------------------------------------------------------------------
# Flask App & Public API
# ---------------------------------------------------------------------------
app = Flask(__name__)
CORS(app, resources={r"/": {"origins": CORS_ORIGINS}, r"/api/*": {"origins": CORS_ORIGINS}})


@app.before_request
def _boot_hooks():
    ensure_scheduler_started()
    if request.path.startswith("/admin") and not admin_enabled():
        abort(404)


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
    playable_only = request.args.get("playable", "").lower() in ("1", "true", "yes")
    try:
        rows, total = store.search(search, page, limit, playable_only=playable_only)
        all_count, playable_count = store.count_all()
    except Exception:
        log.exception("Database query failed")
        return jsonify(error="database unavailable"), 503

    return jsonify(
        page=page,
        limit=limit,
        total=total,
        all_count=all_count,
        playable_count=playable_count,
        total_pages=(total + limit - 1) // limit if total else 1,
        results=[{
            "id": r["id"],
            "title": r["title"],
            "thumbnail": r["thumbnail"],
            "video_url": r["video_url"],
            "video_type": r["video_type"] or ("embed" if r["video_url"] else "link"),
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

    cleared = 0
    if request.args.get("retry", "").lower() in ("1", "true", "yes"):
        try:
            cleared = store.retry_failed()
        except Exception:
            log.exception("Failed to clear retry list")

    force_refresh = request.args.get("refresh", "").lower() in ("1", "true", "yes")
    if not start_sync(force_refresh_sitemap=force_refresh):
        return jsonify(status="already_running", cleared_retries=cleared), 409
    return jsonify(status="started", cleared_retries=cleared, batch_size=BATCH_SIZE), 202


@app.get("/api/status")
def sync_status():
    snap = get_status_snapshot()
    try:
        total, playable = store.count_all()
        fail_count = store.failure_count()
        fail_summary = store.failure_summary()
    except Exception:
        total = playable = fail_count = 0
        fail_summary = {}
    return jsonify(
        database=store.name,
        stored_total=total,
        stored_playable=playable,
        failed_or_blocked_count=fail_count,
        failure_summary=fail_summary,
        **snap,
    )


# ---------------------------------------------------------------------------
# Admin panel (password protected via ADMIN_EMAIL + ADMIN_PASSWORD)
# ---------------------------------------------------------------------------
app.config.update(
    SECRET_KEY=SECRET_KEY or secrets.token_hex(32),
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Strict",
    SESSION_COOKIE_SECURE=COOKIE_SECURE,
    PERMANENT_SESSION_LIFETIME=timedelta(hours=SESSION_HOURS),
)
login_failures = {}

PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex"><title>Admin</title>
<style>
body{font-family:system-ui,sans-serif;background:#0f1117;color:#e8e8ef;margin:0 auto;max-width:780px;padding:16px}
.card{background:#1a1d27;border-radius:12px;padding:16px;margin-bottom:14px}
h1{font-size:1.3rem}h2{font-size:1rem;margin-top:0}
input{background:#0f1117;color:#e8e8ef;border:1px solid #333848;border-radius:8px;padding:10px;max-width:100%;box-sizing:border-box}
button{background:#4f6df5;color:#fff;border:0;border-radius:8px;padding:10px 14px;cursor:pointer;font-weight:600}
button.red{background:#d64545}button.orange{background:#c97b2c}
form{display:inline-block;margin:4px 4px 4px 0}
.bar{background:#0f1117;border-radius:8px;height:18px;overflow:hidden}
.bar div{background:{{ '#d64545' if percent|default(0) > 80 else '#35b67a' }};height:100%}
.row{display:flex;gap:10px;align-items:center;border-top:1px solid #2a2e3b;padding:8px 0}
.row img{width:80px;height:48px;object-fit:cover;border-radius:6px}
.row .t{flex:1;min-width:0;overflow-wrap:anywhere}a{color:#8ea2ff}
.msg{background:#2b3252}
.log{font-family:monospace;font-size:12px;border-top:1px solid #2a2e3b;padding:5px 0;overflow-wrap:anywhere}
.tag{display:inline-block;padding:2px 6px;border-radius:4px;font-size:11px;margin-right:6px;background:#2b3252}
.tag.saved{background:#1f6f4a}.tag.fail{background:#8c2f2f}.tag.skip{background:#7d5d1a}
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
<p>Database: {{ db_name }} &middot; Total Saved: <b>{{ video_count }}</b> (Playable: {{ playable_count }}) &middot; Failed/Blocked: {{ failed_count }}</p>
{% if fail_summary %}<p style="font-size:13px;color:#aeb6c8">Reasons: {{ fail_summary }}</p>{% endif %}</div>

<div class="card"><h2>Sync</h2>
<p>Auto sync: <b>{{ 'PAUSED' if paused else 'ON' }}</b> (every {{ interval }} min, batch {{ batch }}, workers {{ workers }})<br>
Status: <b>{{ 'Running now' if st.running else 'Idle' }}</b> {{ st.progress or '' }}<br>
Last finished: {{ st.last_finished or '-' }}<br>
Last result: {{ st.last_result or '-' }}
{% if st.last_error %}<br><span style="color:#ff8080">Error: {{ st.last_error }}</span>{% endif %}</p>
<form method="post" action="{{ url_for('admin_action') }}"><input type="hidden" name="csrf" value="{{ csrf }}">
<button name="do" value="sync">Sync now</button>
<button class="orange" name="do" value="retry_failed">Retry failed links</button>
<button name="do" value="{{ 'resume' if paused else 'pause' }}">{{ 'Resume auto sync' if paused else 'Pause auto sync' }}</button></form></div>

{% if st.recent_events %}
<div class="card"><h2>Recent Scraper Activity</h2>
{% for e in st.recent_events[:15] %}
<div class="log"><span class="tag {{ e.kind }}">{{ e.kind|upper }}</span>{{ e.detail }} &middot; <a href="{{ e.url }}" target="_blank" rel="noreferrer">{{ e.url[:65] }}</a></div>
{% endfor %}</div>
{% endif %}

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
<div class="t"><span class="tag">{{ r.video_type or 'link' }}</span><a href="{{ r.url }}" target="_blank" rel="noreferrer">{{ r.title }}</a></div>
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
        fail_summary = store.failure_summary()
        paused = store.get_paused()
        video_count, playable_count = store.count_all()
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
        db_name=store.name, video_count=video_count, playable_count=playable_count,
        failed_count=failed_count, fail_summary=fail_summary,
        paused=paused, st=get_status_snapshot(),
        interval=SYNC_INTERVAL_MINUTES, batch=BATCH_SIZE, workers=SCRAPE_WORKERS,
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
    cancel_sync.set()
    try:
        if not sync_lock.acquire(timeout=90):
            flash("Sync abhi chal raha hai, ek minute baad dobara try karo.")
            return
        try:
            store.delete_all()
            with state_lock:
                status["last_result"] = None
                _recent_events.clear()
                status["recent_events"] = []
            _persist_status()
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
        elif action == "retry_failed":
            cleared = store.retry_failed()
            started = start_sync(force_refresh_sitemap=True)
            flash(
                f"{cleared} failed links reset ho gaye."
                + (" Sync shuru!" if started else " Sync pehle se chal raha hai.")
            )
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


if __name__ == "__main__":
    ensure_scheduler_started()
    app.run(host="0.0.0.0", port=PORT)
