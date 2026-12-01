"""Instant-run HQPorner Telegram Bot (Multi-User Pro Edition) for Kaggle / VPS / Termux.

Features:
- Telethon (MTProto) for instant 2 GB uploads without compiling telegram-bot-api
- Per-user rate limiting: command cooldown, download cooldown, per-user concurrency cap, & daily quota
- Admin suite (ADMIN_USER_IDS): bypass limits, /ban, /unban, /users, /broadcast, /cancelall, /queue
- Modern Telegram HTML <blockquote> cards, in-place menu navigation, & compact numbered grids
- Preview thumbnail cards with lazy Video hydration + HTML og:image fallback
- Animated live download & upload progress cards (▰▱ bar, spinner, size, speed, ETA, cancel)
- Rich /settings (Default Quality, Auto-Download, Video/Document mode, Thumbnails, Spoiler, Page Size)
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import csv
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from enum import Enum
from html import escape
import inspect
import json
import logging
import os
import platform
import sys
import hashlib
import io
import math
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
from typing import Any
from urllib.parse import urlparse, urlunparse
import urllib.request

from hqporner_api import Client, DownloadConfigRAW
from telethon import Button, TelegramClient, events, functions as tl_functions, types as tl_types
from telethon.errors import FloodWaitError, MessageNotModifiedError
from telethon.helpers import generate_random_long
from telethon.tl.functions.upload import SaveBigFilePartRequest, SaveFilePartRequest
from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeVideo, InputFile, InputFileBig

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        pass

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("hqporner_bot")

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
_raw_api_id = os.getenv("TELEGRAM_API_ID", "").strip()
API_HASH = os.getenv("TELEGRAM_API_HASH", "").strip()

if not BOT_TOKEN or BOT_TOKEN == "YOUR_BOT_TOKEN_HERE":
    raise SystemExit("ERROR: Set TELEGRAM_BOT_TOKEN (from @BotFather) before starting the bot.")
if not _raw_api_id.isdigit():
    raise SystemExit("ERROR: Set numeric TELEGRAM_API_ID (from https://my.telegram.org/apps).")
if not API_HASH or API_HASH == "YOUR_API_HASH":
    raise SystemExit("ERROR: Set TELEGRAM_API_HASH (from https://my.telegram.org/apps).")
def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning("Invalid integer for %s=%r; using default %d", name, raw, default)
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        logger.warning("Invalid float for %s=%r; using default %s", name, raw, default)
        return default


API_ID = int(_raw_api_id)
MAX_UPLOAD_MB = _env_float("MAX_UPLOAD_MB", 2000.0)
MAX_CONCURRENT_DOWNLOADS = max(1, _env_int("MAX_CONCURRENT_DOWNLOADS", 3))
UPLOAD_WORKERS = max(1, _env_int("UPLOAD_WORKERS", 8))
DOWNLOAD_WORKERS = max(1, _env_int("DOWNLOAD_WORKERS", 8))
MAX_USER_CONCURRENT_DOWNLOADS = max(1, _env_int("MAX_USER_CONCURRENT_DOWNLOADS", 1))
COMMAND_COOLDOWN_SEC = max(0.0, _env_float("COMMAND_COOLDOWN_SEC", 3.0))
DOWNLOAD_COOLDOWN_SEC = max(0.0, _env_float("DOWNLOAD_COOLDOWN_SEC", 30.0))
DAILY_DOWNLOAD_LIMIT = max(0, _env_int("DAILY_DOWNLOAD_LIMIT", 15))  # 0 = unlimited
DEFAULT_PAGE_SIZE = max(1, _env_int("PAGE_SIZE", 5))
MAX_FETCH_RESULTS = max(1, _env_int("MAX_FETCH_RESULTS", 25))
DOWNLOAD_DIR = os.getenv("DOWNLOAD_DIR", "").strip() or None
DATA_FILE = Path(os.getenv("BOT_DATA_FILE", "").strip() or "bot_data.json")
DATABASE_URL = (os.getenv("DATABASE_URL", "") or os.getenv("MONGODB_URI", "")).strip()
MONGODB_DB = os.getenv("MONGODB_DB", "").strip() or "hqporner_bot"
SQLITE_DB_FILE = Path(os.getenv("SQLITE_DB_FILE", "").strip() or "bot_data.db")

if DOWNLOAD_DIR:
    Path(DOWNLOAD_DIR).mkdir(parents=True, exist_ok=True)


def _parse_id_set(env_name: str) -> set[int]:
    raw = os.getenv(env_name, "").strip()
    return {int(uid.strip()) for uid in raw.split(",") if uid.strip().isdigit()}


ALLOWED_USER_IDS = _parse_id_set("ALLOWED_USER_IDS")
ADMIN_USER_IDS = _parse_id_set("ADMIN_USER_IDS")

HQPORNER_URL_RE = re.compile(
    r"(?:https?://)?(?:(?:www|m)\.)?hqporner\.com/[^\s<>\"']+",
    re.IGNORECASE,
)
VIDEO_EXTENSIONS = {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi"}
SPINNER_FRAMES = ("⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏")
QUALITY_CHOICES = ("best", "1080", "720", "480", "360")
PAGE_SIZE_CHOICES = (3, 5, 8, 10)
DAILY_LIMIT_CHOICES = (0, 5, 10, 15, 25, 50, 100)
DL_COOLDOWN_CHOICES = (0, 10, 15, 30, 60, 120)
CMD_COOLDOWN_CHOICES = (0, 1, 2, 3, 5, 10)
USER_CONCURRENT_CHOICES = (1, 2, 3, 5)
MAX_UPLOAD_MB_CHOICES = (500, 1000, 1500, 2000)
UPLOAD_WORKER_CHOICES = (2, 4, 6, 8, 12)
STAR_PRICE_CHOICES = (25, 50, 100, 150, 250, 390, 500, 750, 999, 1500)
DEFAULT_SUBSCRIPTION_PLANS: dict[str, dict[str, Any]] = {
    "weekly": {"name": "⚡ Weekly Pass", "days": 7, "stars": 50},
    "monthly": {"name": "💎 Monthly Pro", "days": 30, "stars": 150},
    "quarterly": {"name": "👑 Quarterly Pro", "days": 90, "stars": 390},
    "lifetime": {"name": "♾️ Lifetime VIP", "days": 0, "stars": 999},
}
SUBSCRIBER_MAX_CONCURRENT = 3
HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Referer": "https://hqporner.com/",
}

MAX_QUEUE_SIZE = max(5, _env_int("MAX_QUEUE_SIZE", 50))
GLOBAL_UPLOAD_SLOTS = max(4, _env_int("GLOBAL_UPLOAD_SLOTS", max(UPLOAD_WORKERS * 2, 16)))
API_CONCURRENCY = max(2, _env_int("API_CONCURRENCY", 8))
IO_THREAD_WORKERS = max(4, _env_int("IO_THREAD_WORKERS", 12))
DOWNLOAD_TIMEOUT_SEC = max(120, _env_int("DOWNLOAD_TIMEOUT_SEC", 1800))
UPLOAD_TIMEOUT_SEC = max(120, _env_int("UPLOAD_TIMEOUT_SEC", 1800))
META_CACHE_TTL_SEC = max(60, _env_int("META_CACHE_TTL_SEC", 900))
FORCE_SUB_CHANNEL = os.getenv("FORCE_SUB_CHANNEL", "").strip()
_raw_log_ch = os.getenv("LOG_CHANNEL_ID", "").strip()
LOG_CHANNEL_ID = int(_raw_log_ch) if re.fullmatch(r"-?\d+", _raw_log_ch) else 0
HEALTH_PORT = max(0, _env_int("HEALTH_PORT", 0))
REFERRAL_REWARD_THRESHOLD = max(1, _env_int("REFERRAL_REWARD_THRESHOLD", 3))
REFERRAL_REWARD_DAYS = max(1, _env_int("REFERRAL_REWARD_DAYS", 2))
CUSTOM_THUMBS_DIR = Path(os.getenv("CUSTOM_THUMBS_DIR", "").strip() or "user_thumbs")
LANG_CHOICES = ("en", "hi", "es")
LANG_LABELS = {"en": "🇬🇧 EN", "hi": "🇮🇳 HI", "es": "🇪🇸 ES"}

I18N: dict[str, dict[str, str]] = {
    "en": {
        "home_title": "<b>Dashboard</b>",
        "home_hint": "Paste 1–5 hqporner.com links directly, or use the controls below to browse and manage downloads.",
        "settings_title": "<b>Bot Settings</b>",
        "profile_title": "<b>Account Settings</b>",
        "back_home": "Back to Dashboard",
        "fsub_msg": "<b>Channel Membership Required</b>\n\nJoin our updates channel to continue using the bot for free, or upgrade via /premium to bypass.",
    },
    "hi": {
        "home_title": "<b>डैशबोर्ड</b>",
        "home_hint": "सीधे 1–5 hqporner.com लिंक भेजें, या नीचे दिए गए विकल्पों से वीडियो ब्राउज़ और डाउनलोड करें।",
        "settings_title": "<b>बॉट सेटिंग्स</b>",
        "profile_title": "<b>अकाउंट सेटिंग्स</b>",
        "back_home": "डैशबोर्ड पर वापस",
        "fsub_msg": "<b>चैनल जॉइन आवश्यक</b>\n\nमुफ्त उपयोग के लिए हमारा अपडेट चैनल जॉइन करें, या /premium से Pro लें।",
    },
    "es": {
        "home_title": "<b>Panel Principal</b>",
        "home_hint": "Pega directamente 1–5 enlaces de hqporner.com o usa los controles de abajo para gestionar descargas.",
        "settings_title": "<b>Ajustes del Bot</b>",
        "profile_title": "<b>Configuración de Cuenta</b>",
        "back_home": "Volver al Panel",
        "fsub_msg": "<b>Canal Requerido</b>\n\nÚnete a nuestro canal de noticias para continuar gratis o pásate a Pro con /premium.",
    },
}


def t_str(user_id: int, key: str) -> str:
    lang = store.user(user_id).get("language", "en")
    return I18N.get(lang, I18N["en"]).get(key, I18N["en"].get(key, key))

api_client = Client()
download_semaphore: asyncio.Semaphore | None = None
api_semaphore: asyncio.Semaphore | None = None
global_upload_sem: asyncio.Semaphore | None = None
io_executor = ThreadPoolExecutor(max_workers=IO_THREAD_WORKERS, thread_name_prefix="hqio")


def init_runtime_primitives() -> None:
    """Bind asyncio semaphores & queues inside the active running event loop."""
    global download_semaphore, api_semaphore, global_upload_sem
    download_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)
    api_semaphore = asyncio.Semaphore(API_CONCURRENCY)
    global_upload_sem = asyncio.Semaphore(GLOBAL_UPLOAD_SLOTS)
    scheduler.reset_queue()


def _get_sem(sem: asyncio.Semaphore | None, fallback: int) -> asyncio.Semaphore:
    return sem if sem is not None else asyncio.Semaphore(fallback)
active_jobs: dict[str, dict[str, Any]] = {}
bot_start_time = time.monotonic()
_logged_video_schema = False


async def run_in_io_pool(fn: Any, *args: Any) -> Any:
    """Execute blocking disk/network/ffprobe I/O on a bounded dedicated thread pool."""
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(io_executor, fn, *args)



# ---------------------------------------------------------------------------
# Explicit State Machines (BotMode, UserTier, Subscription, Payment, JobState)
# ---------------------------------------------------------------------------


class BotMode(str, Enum):
    ONLINE = "Online"
    PAUSED = "Paused"
    MAINTENANCE = "Maintenance"


class UserTier(str, Enum):
    BANNED = "banned"
    UNAUTHORIZED = "unauthorized"
    ADMIN = "admin"
    VIP = "vip"
    PRO = "pro"
    FREE = "free"


class SubscriptionState(str, Enum):
    NONE = "none"
    ACTIVE = "active"
    REMINDED_48H = "reminded_48h"
    REMINDED_12H = "reminded_12h"
    EXPIRED = "expired"
    LIFETIME = "lifetime"


class PaymentState(str, Enum):
    PAID = "paid"
    REFUNDED = "refunded"


class JobState(str, Enum):
    QUEUED = "queued"
    DOWNLOADING = "downloading"
    UPLOADING = "uploading"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"
    TIMED_OUT = "timed_out"


TERMINAL_JOB_STATES = frozenset({
    JobState.COMPLETED,
    JobState.CANCELLED,
    JobState.FAILED,
    JobState.TIMED_OUT,
})

ALLOWED_JOB_TRANSITIONS: dict[JobState, frozenset[JobState]] = {
    JobState.QUEUED: frozenset({JobState.DOWNLOADING, JobState.COMPLETED, JobState.CANCELLED, JobState.FAILED, JobState.TIMED_OUT}),
    JobState.DOWNLOADING: frozenset({JobState.UPLOADING, JobState.COMPLETED, JobState.CANCELLED, JobState.FAILED, JobState.TIMED_OUT}),
    JobState.UPLOADING: frozenset({JobState.COMPLETED, JobState.CANCELLED, JobState.FAILED, JobState.TIMED_OUT}),
    JobState.COMPLETED: frozenset(),
    JobState.CANCELLED: frozenset(),
    JobState.FAILED: frozenset(),
    JobState.TIMED_OUT: frozenset(),
}


# ---------------------------------------------------------------------------
# Persistent User Store & Rate Limiter
# ---------------------------------------------------------------------------


def today_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


class JsonBackend:
    name = "JSON (Atomic)"

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> dict[str, Any] | None:
        if not self.path.exists():
            return None
        loaded = json.loads(self.path.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else None

    def save(self, data: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(data, indent=2)
        tmp_path = self.path.with_name(f".{self.path.name}.tmp.{os.getpid()}")
        tmp_path.write_text(payload, encoding="utf-8")
        os.replace(tmp_path, self.path)


class SqliteBackend:
    name = "SQLite (WAL)"

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._conn() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS bot_state ("
                "key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL)"
            )
            conn.commit()

    def _conn(self) -> sqlite3.Connection:
        return sqlite3.connect(str(self.db_path), timeout=30, check_same_thread=False)

    def load(self) -> dict[str, Any] | None:
        with self._conn() as conn:
            rows = conn.execute("SELECT key, value FROM bot_state").fetchall()
            if not rows:
                return None
            out: dict[str, Any] = {}
            for k, v in rows:
                out[str(k)] = json.loads(v)
            return out

    def save(self, data: dict[str, Any]) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._conn() as conn:
            for k, v in data.items():
                conn.execute(
                    "INSERT INTO bot_state(key, value, updated_at) VALUES(?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    (str(k), json.dumps(v), now_iso),
                )
            conn.commit()


class MongoBackend:
    name = "MongoDB Atlas"

    def __init__(self, uri: str, db_name: str) -> None:
        from pymongo import MongoClient, UpdateOne  # type: ignore[import-not-found]

        if uri.startswith("mongodb+srv://") and not Path("/etc/resolv.conf").exists():
            try:
                import dns.resolver  # type: ignore[import-not-found]
                res = dns.resolver.Resolver(configure=False)
                res.nameservers = ["1.1.1.1", "8.8.8.8"]
                dns.resolver.default_resolver = res
            except Exception:  # noqa: BLE001
                pass

        self._UpdateOne = UpdateOne
        self.client = MongoClient(uri, serverSelectionTimeoutMS=10000, retryWrites=True)
        self.client.admin.command("ping")
        self.db = self.client[db_name]
        self.col = self.db["bot_state"]
        self.name = "MongoDB Atlas" if uri.startswith("mongodb+srv://") else "MongoDB"

    def load(self) -> dict[str, Any] | None:
        docs = list(self.col.find({}))
        if not docs:
            return None
        out: dict[str, Any] = {}
        for doc in docs:
            key = doc.get("_id")
            if key is not None and "value" in doc:
                out[str(key)] = doc["value"]
        return out or None

    def save(self, data: dict[str, Any]) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        ops = [
            self._UpdateOne(
                {"_id": str(k)},
                {"$set": {"value": v, "updated_at": now_iso}},
                upsert=True,
            )
            for k, v in data.items()
        ]
        if ops:
            self.col.bulk_write(ops, ordered=False)


class PostgresBackend:
    name = "PostgreSQL"

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self._driver = None
        try:
            import psycopg  # type: ignore[import-not-found]
            self._driver = ("psycopg3", psycopg)
        except ImportError:
            import psycopg2  # type: ignore[import-not-found]
            self._driver = ("psycopg2", psycopg2)
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS bot_state ("
                    "key TEXT PRIMARY KEY, value JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"
                )
            conn.commit()

    def _conn(self) -> Any:
        assert self._driver is not None
        return self._driver[1].connect(self.dsn)

    def load(self) -> dict[str, Any] | None:
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT key, value FROM bot_state")
                rows = cur.fetchall()
        if not rows:
            return None
        out: dict[str, Any] = {}
        for k, v in rows:
            out[str(k)] = json.loads(v) if isinstance(v, str) else v
        return out

    def save(self, data: dict[str, Any]) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._conn() as conn:
            with conn.cursor() as cur:
                for k, v in data.items():
                    cur.execute(
                        "INSERT INTO bot_state(key, value, updated_at) VALUES(%s, %s::jsonb, %s) "
                        "ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=EXCLUDED.updated_at",
                        (str(k), json.dumps(v), now_iso),
                    )
            conn.commit()


def create_state_backend(json_path: Path) -> Any:
    url = DATABASE_URL
    low = url.lower()
    if low.startswith(("mongodb+srv://", "mongodb://")):
        try:
            be = MongoBackend(url, MONGODB_DB)
            logger.info("Database backend connected: %s (db=%s)", be.name, MONGODB_DB)
            return be
        except Exception as exc:  # noqa: BLE001
            logger.warning("MongoDB connection failed (%s) — falling back to SQLite/JSON", exc)
    elif low.startswith(("postgresql://", "postgres://")):
        try:
            be = PostgresBackend(url)
            logger.info("Database backend connected: %s", be.name)
            return be
        except Exception as exc:  # noqa: BLE001
            logger.warning("PostgreSQL connection failed (%s) — falling back to SQLite/JSON", exc)
    elif low.startswith("sqlite:///"):
        db_file = Path(url[len("sqlite:///"):] or str(SQLITE_DB_FILE))
        be = SqliteBackend(db_file)
        logger.info("Database backend active: %s (%s)", be.name, db_file)
        return be
    elif low == "sqlite":
        be = SqliteBackend(SQLITE_DB_FILE)
        logger.info("Database backend active: %s (%s)", be.name, SQLITE_DB_FILE)
        return be

    logger.info("Database backend active: JSON (%s)", json_path)
    return JsonBackend(json_path)


class UserDataStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._dirty = False
        self.backend = create_state_backend(path)
        self.data: dict[str, Any] = {
            "users": {},
            "banned": [],
            "vip": [],
            "whitelist": [],
            "config": {},
            "payments": [],
            "media_cache": {},
            "promos": {},
            "referrals": {},
            "stats": {"total_downloads": 0, "total_bytes": 0, "total_stars": 0},
        }
        self._load()

    def _load(self) -> None:
        with self._lock:
            try:
                loaded = self.backend.load()
                if loaded is None and not isinstance(self.backend, JsonBackend) and self.path.exists():
                    # One-time automatic migration from legacy bot_data.json into new DB backend
                    legacy = JsonBackend(self.path).load()
                    if legacy:
                        self.data.update(legacy)
                        self.backend.save(self.data)
                        logger.info("Migrated legacy %s into %s", self.path, self.backend.name)
                        return
                if isinstance(loaded, dict):
                    self.data.update(loaded)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not load state from %s: %s", self.backend.name, exc)

    def save(self) -> None:
        """Persist state atomically to the active database backend."""
        with self._lock:
            try:
                self.backend.save(self.data)
                self._dirty = False
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not save state to %s: %s", self.backend.name, exc)

    def flush_if_dirty(self) -> bool:
        if self._dirty:
            self.save()
            return True
        return False

    def is_banned(self, user_id: int) -> bool:
        return user_id in set(self.data.get("banned", []))

    def set_banned(self, user_id: int, banned: bool) -> None:
        current = set(self.data.get("banned", []))
        if banned:
            current.add(user_id)
        else:
            current.discard(user_id)
        self.data["banned"] = sorted(current)
        self.save()

    def is_vip(self, user_id: int) -> bool:
        return user_id in set(self.data.get("vip", []))

    def set_vip(self, user_id: int, vip: bool) -> None:
        current = set(self.data.get("vip", []))
        if vip:
            current.add(user_id)
        else:
            current.discard(user_id)
        self.data["vip"] = sorted(current)
        self.save()

    def whitelist_ids(self) -> set[int]:
        return set(ALLOWED_USER_IDS) | {int(x) for x in self.data.get("whitelist", [])}

    def is_whitelisted(self, user_id: int) -> bool:
        return user_id in self.whitelist_ids()

    def set_whitelisted(self, user_id: int, allowed: bool) -> None:
        current = set(self.data.get("whitelist", []))
        if allowed:
            current.add(user_id)
        else:
            current.discard(user_id)
        self.data["whitelist"] = sorted(current)
        self.save()

    def _default_config(self) -> dict[str, Any]:
        return {
            "maintenance_mode": False,
            "downloads_paused": False,
            "private_mode": bool(ALLOWED_USER_IDS),
            "daily_download_limit": int(DAILY_DOWNLOAD_LIMIT),
            "download_cooldown_sec": int(DOWNLOAD_COOLDOWN_SEC),
            "command_cooldown_sec": float(COMMAND_COOLDOWN_SEC),
            "max_user_concurrent": int(MAX_USER_CONCURRENT_DOWNLOADS),
            "max_upload_mb": int(MAX_UPLOAD_MB),
            "upload_workers": int(UPLOAD_WORKERS),
            "subscriptions_enabled": True,
            "plan_prices": {pid: p["stars"] for pid, p in DEFAULT_SUBSCRIPTION_PLANS.items()},
            "force_sub_channel": FORCE_SUB_CHANNEL,
            "force_sub_enabled": bool(FORCE_SUB_CHANNEL),
            "log_channel_id": LOG_CHANNEL_ID,
        }

    def config(self) -> dict[str, Any]:
        cfg = self.data.setdefault("config", {})
        defaults = self._default_config()
        for k, v in defaults.items():
            cfg.setdefault(k, v)
        prices = cfg.setdefault("plan_prices", {})
        for pid, pinfo in DEFAULT_SUBSCRIPTION_PLANS.items():
            prices.setdefault(pid, pinfo["stars"])
        return cfg

    def plan_info(self, plan_id: str) -> dict[str, Any] | None:
        base = DEFAULT_SUBSCRIPTION_PLANS.get(plan_id)
        if not base:
            return None
        stars = int(self.config()["plan_prices"].get(plan_id, base["stars"]))
        return {"id": plan_id, "name": base["name"], "days": int(base["days"]), "stars": max(1, stars)}

    def all_plans(self) -> list[dict[str, Any]]:
        return [self.plan_info(pid) for pid in DEFAULT_SUBSCRIPTION_PLANS if self.plan_info(pid)]  # type: ignore[misc]

    def get_subscription(self, user_id: int) -> dict[str, Any] | None:
        u = self.user(user_id)
        sub = u.get("subscription")
        if not isinstance(sub, dict):
            return None
        if sub.get("lifetime"):
            return sub
        exp_ts = float(sub.get("expires_at", 0.0))
        if exp_ts > time.time():
            return sub
        return None

    def bot_mode(self) -> BotMode:
        cfg = self.config()
        if cfg.get("maintenance_mode"):
            return BotMode.MAINTENANCE
        if cfg.get("downloads_paused"):
            return BotMode.PAUSED
        return BotMode.ONLINE

    def user_tier(self, user_id: int | None) -> UserTier:
        if user_id is None:
            return UserTier.UNAUTHORIZED
        if user_id in ADMIN_USER_IDS:
            return UserTier.ADMIN
        if self.is_banned(user_id):
            return UserTier.BANNED
        if self.config().get("private_mode") and not self.is_whitelisted(user_id):
            return UserTier.UNAUTHORIZED
        if self.is_vip(user_id):
            return UserTier.VIP
        if self.has_active_subscription(user_id):
            return UserTier.PRO
        return UserTier.FREE

    def subscription_state(self, user_id: int) -> SubscriptionState:
        sub = self.user(user_id).get("subscription")
        if not isinstance(sub, dict):
            return SubscriptionState.NONE
        if sub.get("lifetime"):
            return SubscriptionState.LIFETIME
        if float(sub.get("expires_at", 0.0)) <= time.time():
            return SubscriptionState.EXPIRED
        if sub.get("reminded_12h"):
            return SubscriptionState.REMINDED_12H
        if sub.get("reminded_48h"):
            return SubscriptionState.REMINDED_48H
        return SubscriptionState.ACTIVE

    def has_active_subscription(self, user_id: int) -> bool:
        return self.get_subscription(user_id) is not None

    def subscription_label(self, user_id: int) -> str:
        sub = self.get_subscription(user_id)
        if not sub:
            return "Free"
        if sub.get("lifetime"):
            return "♾️ Lifetime Pro"
        rem_sec = max(0, int(float(sub["expires_at"]) - time.time()))
        days, rem = divmod(rem_sec, 86400)
        hours = rem // 3600
        if days > 0:
            return f"💎 Pro ({days}d {hours}h left)"
        return f"💎 Pro ({max(1, hours)}h left)"

    def grant_subscription(
        self,
        user_id: int,
        plan_id: str,
        days: int,
        plan_name: str = "",
        charge_id: str = "",
    ) -> dict[str, Any]:
        u = self.user(user_id)
        now = time.time()
        existing = self.get_subscription(user_id)
        if days <= 0:
            sub = {
                "plan_id": plan_id,
                "plan_name": plan_name or "♾️ Lifetime VIP",
                "lifetime": True,
                "expires_at": 0.0,
                "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                "last_charge_id": charge_id,
            }
        else:
            if existing and existing.get("lifetime"):
                sub = existing
            else:
                base_ts = float(existing["expires_at"]) if existing and float(existing.get("expires_at", 0)) > now else now
                new_exp = base_ts + (days * 86400)
                rem_h = (new_exp - now) / 3600.0
                sub = {
                    "plan_id": plan_id,
                    "plan_name": plan_name or f"{days}-Day Pro",
                    "lifetime": False,
                    "expires_at": new_exp,
                    "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                    "last_charge_id": charge_id,
                    "reminded_48h": bool(existing.get("reminded_48h")) if (existing and rem_h <= 48.0) else False,
                    "reminded_12h": bool(existing.get("reminded_12h")) if (existing and rem_h <= 12.0) else False,
                }
        u["subscription"] = sub
        self.save()
        return sub

    def revoke_subscription(self, user_id: int) -> bool:
        u = self.user(user_id)
        had = self.get_subscription(user_id) is not None
        u.pop("subscription", None)
        self.save()
        return had

    def record_star_payment(
        self,
        user_id: int,
        plan_id: str,
        plan_name: str,
        stars: int,
        days: int,
        charge_id: str,
    ) -> dict[str, Any]:
        payments = self.data.setdefault("payments", [])
        txn = {
            "charge_id": charge_id,
            "user_id": int(user_id),
            "plan_id": plan_id,
            "plan_name": plan_name,
            "stars": int(stars),
            "days": int(days),
            "paid_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "state": PaymentState.PAID.value,
            "refunded": False,
        }
        payments.insert(0, txn)
        del payments[200:]
        stats = self.data.setdefault("stats", {"total_downloads": 0, "total_bytes": 0, "total_stars": 0})
        stats["total_stars"] = int(stats.get("total_stars", 0)) + int(stars)
        self.save()
        return txn

    def find_payment(self, charge_id: str) -> dict[str, Any] | None:
        for txn in self.data.get("payments", []):
            if txn.get("charge_id") == charge_id:
                return txn
        return None

    def mark_payment_refunded(self, charge_id: str) -> bool:
        txn = self.find_payment(charge_id)
        if not txn or txn.get("refunded"):
            return False
        txn["state"] = PaymentState.REFUNDED.value
        txn["refunded"] = True
        stats = self.data.setdefault("stats", {"total_downloads": 0, "total_bytes": 0, "total_stars": 0})
        stats["total_stars"] = max(0, int(stats.get("total_stars", 0)) - int(txn.get("stars", 0)))
        self.save()
        return True

    def active_subscribers(self) -> list[tuple[int, dict[str, Any]]]:
        result: list[tuple[int, dict[str, Any]]] = []
        for uid_str in self.data.get("users", {}).keys():
            if not uid_str.isdigit():
                continue
            uid = int(uid_str)
            sub = self.get_subscription(uid)
            if sub:
                result.append((uid, sub))
        return result

    def get_cached_media(self, key: str) -> dict[str, Any] | None:
        return self.data.setdefault("media_cache", {}).get(key)

    def put_cached_media(self, key: str, chat_id: int, msg_id: int, size: int, title: str) -> None:
        mc = self.data.setdefault("media_cache", {})
        mc[key] = {
            "chat_id": int(chat_id),
            "msg_id": int(msg_id),
            "size": int(size),
            "title": title[:120],
            "cached_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        }
        if len(mc) > 500:
            for old_k in list(mc.keys())[:-500]:
                mc.pop(old_k, None)
        self.save()

    def create_promo(self, code: str, days: int, max_uses: int = 10) -> dict[str, Any]:
        c = code.strip().upper()
        promos = self.data.setdefault("promos", {})
        promos[c] = {
            "code": c,
            "days": int(days),
            "max_uses": max(1, int(max_uses)),
            "used_by": [],
            "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        }
        self.save()
        return promos[c]

    def redeem_promo(self, code: str, user_id: int) -> tuple[bool, str]:
        c = code.strip().upper()
        promos = self.data.setdefault("promos", {})
        p = promos.get(c)
        if not p:
            return False, "Invalid or expired promo code."
        used_by = p.setdefault("used_by", [])
        if user_id in used_by:
            return False, "You have already redeemed this promo code."
        if len(used_by) >= int(p.get("max_uses", 1)):
            return False, "This promo code has reached its maximum uses."
        used_by.append(user_id)
        days = int(p.get("days", 7))
        plan_name = "♾️ Lifetime VIP (Promo)" if days <= 0 else f"🎁 {days}-Day Pro (Promo {c})"
        self.grant_subscription(user_id, "promo", days, plan_name)
        return True, f"Redeemed <code>{escape(c)}</code>! Activated <b>{escape(plan_name)}</b>."

    def record_referral(self, new_user_id: int, referrer_id: int) -> tuple[bool, int, bool]:
        if new_user_id == referrer_id:
            return False, 0, False
        refs = self.data.setdefault("referrals", {})
        key = str(new_user_id)
        if key in refs:
            return False, 0, False
        refs[key] = int(referrer_id)
        ref_u = self.user(referrer_id)
        ref_u["referral_count"] = int(ref_u.get("referral_count", 0)) + 1
        total_refs = int(ref_u["referral_count"])
        reward_granted = (total_refs % REFERRAL_REWARD_THRESHOLD == 0)
        if reward_granted:
            self.grant_subscription(
                referrer_id,
                "referral",
                REFERRAL_REWARD_DAYS,
                f"🎁 +{REFERRAL_REWARD_DAYS}d Pro (Referral Bonus)",
            )
        else:
            self.save()
        return True, total_refs, reward_granted

    def reset_config(self) -> dict[str, Any]:
        self.data["config"] = self._default_config()
        self.save()
        return self.data["config"]

    def reset_daily_quota(self, user_id: int | None = None) -> int:
        users = self.data.get("users", {})
        if user_id is not None:
            u = self.user(user_id)
            u["daily_count"] = 0
            u["daily_date"] = today_utc()
            self.save()
            return 1
        count = 0
        for u in users.values():
            if isinstance(u, dict):
                u["daily_count"] = 0
                u["daily_date"] = today_utc()
                count += 1
        self.save()
        return count

    def user(self, user_id: int) -> dict[str, Any]:
        uid = str(user_id)
        users = self.data.setdefault("users", {})
        u = users.setdefault(uid, {})
        u.setdefault("favorites", [])
        u.setdefault("history", [])
        u.setdefault("default_quality", "best")
        u.setdefault("auto_download", False)
        u.setdefault("send_as_document", False)
        u.setdefault("show_thumbnails", True)
        u.setdefault("spoiler_blur", False)
        u.setdefault("page_size", DEFAULT_PAGE_SIZE)
        u.setdefault("filename_prefix", "")
        u.setdefault("filename_suffix", "")
        u.setdefault("custom_thumb", "")
        u.setdefault("language", "en")
        u.setdefault("referral_count", 0)
        u.setdefault("watchlist", [])
        u.setdefault("recent_searches", [])
        u.setdefault("seen_watchlist", [])
        u.setdefault("watermark", "")
        u.setdefault("total_bytes", 0)
        u.setdefault("last_dl_bps", 0.0)
        u.setdefault("last_up_bps", 0.0)
        u.setdefault("daily_date", today_utc())
        u.setdefault("daily_count", 0)
        u.setdefault("total_downloads", 0)
        if u["daily_date"] != today_utc():
            u["daily_date"] = today_utc()
            u["daily_count"] = 0
        return u

    def touch_user(
        self,
        user_id: int,
        first_name: str | None = None,
        last_name: str | None = None,
        username: str | None = None,
    ) -> dict[str, Any]:
        u = self.user(user_id)
        u["last_seen"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        if first_name is not None:
            u["first_name"] = str(first_name)[:64]
        if last_name is not None:
            u["last_name"] = str(last_name)[:64]
        if username is not None:
            u["username"] = str(username).lstrip("@")[:40]
        self._dirty = True
        return u

    def is_favorite(self, user_id: int, url: str) -> bool:
        norm = normalize_url(url)
        return any(item.get("url") == norm for item in self.user(user_id)["favorites"])

    def record_search(self, user_id: int, query: str) -> None:
        q = query.strip()[:64]
        if not q:
            return
        u = self.user(user_id)
        hist = u.setdefault("recent_searches", [])
        hist[:] = [x for x in hist if x.lower() != q.lower()]
        hist.insert(0, q)
        del hist[8:]
        self.save()

    def toggle_favorite(self, user_id: int, meta: dict[str, Any]) -> bool:
        norm = normalize_url(meta["url"])
        favs = self.user(user_id)["favorites"]
        for idx, item in enumerate(favs):
            if item.get("url") == norm:
                favs.pop(idx)
                self.save()
                return False
        favs.insert(
            0,
            {
                "title": meta["title"][:120],
                "url": norm,
                "duration": meta.get("duration", "N/A"),
                "views": meta.get("views", "N/A"),
            },
        )
        del favs[50:]
        self.save()
        return True

    def record_download(
        self,
        user_id: int,
        title: str,
        url: str,
        quality: str,
        size_bytes: int,
        dl_bps: float = 0.0,
        up_bps: float = 0.0,
    ) -> None:
        u = self.user(user_id)
        u["daily_count"] = int(u.get("daily_count", 0)) + 1
        u["total_downloads"] = int(u.get("total_downloads", 0)) + 1
        u["total_bytes"] = int(u.get("total_bytes", 0)) + int(size_bytes)
        if dl_bps > 0:
            u["last_dl_bps"] = round(dl_bps, 1)
        if up_bps > 0:
            u["last_up_bps"] = round(up_bps, 1)
        hist = u["history"]
        hist.insert(
            0,
            {
                "title": title[:100],
                "url": normalize_url(url),
                "quality": quality,
                "size": format_bytes(size_bytes),
                "at": datetime.now(timezone.utc).strftime("%d %b %H:%M UTC"),
            },
        )
        del hist[20:]
        stats = self.data.setdefault("stats", {"total_downloads": 0, "total_bytes": 0, "total_stars": 0})
        stats["total_downloads"] = int(stats.get("total_downloads", 0)) + 1
        stats["total_bytes"] = int(stats.get("total_bytes", 0)) + int(size_bytes)
        if dl_bps > float(stats.get("peak_dl_bps", 0.0)):
            stats["peak_dl_bps"] = round(dl_bps, 1)
        if up_bps > float(stats.get("peak_up_bps", 0.0)):
            stats["peak_up_bps"] = round(up_bps, 1)
        self.save()


class RateLimiter:
    """Enforces per-user command cooldowns, download cooldowns, concurrency caps, and daily quotas."""

    def __init__(self) -> None:
        self._last_cmd: dict[int, float] = {}
        self._last_dl: dict[int, float] = {}

    def check_command(self, user_id: int) -> float:
        cfg = store.config()
        cmd_cd = float(cfg["command_cooldown_sec"])
        if user_id in ADMIN_USER_IDS or store.is_vip(user_id) or store.has_active_subscription(user_id) or cmd_cd <= 0:
            return 0.0
        now = time.monotonic()
        rem = cmd_cd - (now - self._last_cmd.get(user_id, 0.0))
        if rem > 0:
            return rem
        self._last_cmd[user_id] = now
        return 0.0

    def check_download(self, user_id: int) -> str | None:
        if user_id in ADMIN_USER_IDS:
            return None

        cfg = store.config()
        if cfg.get("downloads_paused"):
            return "⏸ <b>Downloads are temporarily paused</b> by an admin. Please try again shortly."

        if store.is_vip(user_id):
            return None

        if store.user_tier(user_id) == UserTier.PRO:
            sub_active = sum(
                1 for job in active_jobs.values()
                if job["user_id"] == user_id and scheduler.is_active_job(job)
            )
            if sub_active >= SUBSCRIBER_MAX_CONCURRENT:
                return (
                    f"⏳ You have <b>{sub_active}/{SUBSCRIBER_MAX_CONCURRENT}</b> "
                    "active Pro download(s). Wait for one to finish or cancel it first."
                )
            return None

        max_conc = max(1, int(cfg["max_user_concurrent"]))
        user_active = sum(
            1 for job in active_jobs.values()
            if job["user_id"] == user_id and scheduler.is_active_job(job)
        )
        if user_active >= max_conc:
            return (
                f"⏳ You already have <b>{user_active}/{max_conc}</b> "
                "active download(s). Wait for it to finish or cancel it first."
            )

        daily_limit = int(cfg["daily_download_limit"])
        if daily_limit > 0:
            u = store.user(user_id)
            if int(u["daily_count"]) >= daily_limit:
                return (
                    f"🚫 Daily download limit reached (<code>{u['daily_count']}/{daily_limit}</code>).\n"
                    "Quota resets at <code>00:00 UTC</code>."
                )

        dl_cd = float(cfg["download_cooldown_sec"])
        if dl_cd > 0:
            now = time.monotonic()
            rem = dl_cd - (now - self._last_dl.get(user_id, 0.0))
            if rem > 0:
                return f"⏳ Slow down! Please wait <code>{int(rem) + 1}s</code> before starting another download."
            self._last_dl[user_id] = now

        return None


store = UserDataStore(DATA_FILE)
rate_limiter = RateLimiter()


# ---------------------------------------------------------------------------
# Formatting Helpers & Bounded Caches
# ---------------------------------------------------------------------------


def normalize_url(raw_url: str) -> str:
    cleaned = raw_url.strip().rstrip(".,);]>")
    if not cleaned.lower().startswith(("http://", "https://")):
        cleaned = f"https://{cleaned}"
    parsed = urlparse(cleaned)
    host = parsed.netloc.lower()
    if host in {"m.hqporner.com", "www.hqporner.com", "hqporner.com"}:
        host = "hqporner.com"
    return urlunparse(("https", host, parsed.path, "", parsed.query, ""))


def title_from_url_slug(url: str) -> str:
    path = urlparse(url).path.rstrip("/")
    slug = path.rsplit("/", 1)[-1]
    slug = re.sub(r"\.html?$", "", slug, flags=re.IGNORECASE)
    slug = re.sub(r"^\d+[-_]", "", slug)
    cleaned = re.sub(r"[_-]+", " ", slug).strip()
    return cleaned.title() if cleaned else "Untitled Video"


def format_bytes(num_bytes: float) -> str:
    units = ("B", "KB", "MB", "GB")
    size = max(0.0, float(num_bytes))
    for unit in units:
        if size < 1024.0 or unit == units[-1]:
            return f"{size:.2f} {unit}" if unit in {"MB", "GB"} else f"{size:.0f} {unit}"
        size /= 1024.0
    return f"{size:.2f} GB"


def format_duration_sec(seconds: float) -> str:
    sec = max(0, int(round(seconds)))
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    return f"{h:d}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


DL_ANIM_BADGES = ("🔵", "🟣", "🟢", "🟡")
UP_ANIM_BADGES = ("🚀", "⚡", "✨", "💎")


def render_bar(pct: float, width: int = 10) -> str:
    clamped = max(0.0, min(100.0, pct))
    filled = int(round((clamped / 100.0) * width))
    if clamped >= 99.5:
        return "🟩" * width
    if filled <= 0:
        return "⬛" * width
    fill_chars = ["🟦" if i < max(0, filled - 1) else "🟩" for i in range(filled)]
    return "".join(fill_chars) + "⬛" * (width - filled)


def render_pulse_bar(tick: int, width: int = 10) -> str:
    pos = tick % width
    chars = ["⬛"] * width
    palette = ("🟦", "🟪", "🟩")
    for offset, block in enumerate(palette):
        chars[(pos + offset) % width] = block
    return "".join(chars)


def read_memory_usage() -> str:
    # 1. Linux / Android Termux (/proc/meminfo)
    try:
        if Path("/proc/meminfo").exists():
            mem: dict[str, int] = {}
            with open("/proc/meminfo", encoding="utf-8") as f:
                for line in f:
                    parts = line.split(":", 1)
                    if len(parts) == 2:
                        mem[parts[0].strip()] = int(parts[1].strip().split()[0]) * 1024
            total = mem.get("MemTotal", 0)
            avail = mem.get("MemAvailable", mem.get("MemFree", 0))
            if total > 0:
                return f"{format_bytes(max(0, total - avail))} / {format_bytes(total)}"
    except Exception:  # noqa: BLE001
        pass

    # 2. Windows (GlobalMemoryStatusEx via ctypes)
    if sys.platform.startswith("win"):
        try:
            import ctypes

            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("sullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):  # type: ignore[attr-defined]
                used = max(0, stat.ullTotalPhys - stat.ullAvailPhys)
                return f"{format_bytes(used)} / {format_bytes(stat.ullTotalPhys)}"
        except Exception:  # noqa: BLE001
            pass

    # 3. macOS (sysctl + vm_stat)
    if sys.platform == "darwin":
        try:
            total_b = int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], timeout=3).strip())
            vm = subprocess.check_output(["vm_stat"], timeout=3).decode("utf-8", errors="ignore")
            page_m = re.search(r"page size of (\d+) bytes", vm)
            page_sz = int(page_m.group(1)) if page_m else 4096
            free_m = re.search(r"Pages free:\s+(\d+)", vm)
            inact_m = re.search(r"Pages inactive:\s+(\d+)", vm)
            avail_b = ((int(free_m.group(1)) if free_m else 0) + (int(inact_m.group(1)) if inact_m else 0)) * page_sz
            return f"{format_bytes(max(0, total_b - avail_b))} / {format_bytes(total_b)}"
        except Exception:  # noqa: BLE001
            pass

    return "N/A"


class BoundedCache:
    def __init__(self, prefix: str, max_size: int = 500) -> None:
        self._store: OrderedDict[str, Any] = OrderedDict()
        self._prefix = prefix
        self._max_size = max_size
        self._counter = 0

    def put(self, value: Any) -> str:
        self._counter += 1
        token = f"{self._prefix}{self._counter:x}"
        self._store[token] = value
        self._store.move_to_end(token)
        while len(self._store) > self._max_size:
            self._store.popitem(last=False)
        return token

    def get(self, token: str) -> Any | None:
        return self._store.get(token)

    def clear(self) -> int:
        n = len(self._store)
        self._store.clear()
        return n

    def __len__(self) -> int:
        return len(self._store)


class TTLCache:
    """Bounded LRU cache with per-entry TTL for hot video metadata across concurrent users."""

    def __init__(self, max_size: int = 500, ttl_sec: int = 900) -> None:
        self._store: OrderedDict[str, tuple[float, Any]] = OrderedDict()
        self._max_size = max_size
        self._ttl_sec = ttl_sec
        self.hits = 0
        self.misses = 0

    def get(self, key: str) -> Any | None:
        entry = self._store.get(key)
        if entry is None:
            self.misses += 1
            return None
        exp, val = entry
        if time.monotonic() > exp:
            self._store.pop(key, None)
            self.misses += 1
            return None
        self._store.move_to_end(key)
        self.hits += 1
        return val

    def put(self, key: str, value: Any) -> None:
        self._store[key] = (time.monotonic() + self._ttl_sec, value)
        self._store.move_to_end(key)
        while len(self._store) > self._max_size:
            self._store.popitem(last=False)

    def prune(self) -> int:
        now = time.monotonic()
        expired = [k for k, (exp, _) in self._store.items() if now > exp]
        for k in expired:
            self._store.pop(k, None)
        return len(expired)

    def clear(self) -> int:
        n = len(self._store)
        self._store.clear()
        return n

    def __len__(self) -> int:
        return len(self._store)


url_store = BoundedCache("v", max_size=800)
page_store = BoundedCache("p", max_size=150)
meta_cache = TTLCache(max_size=500, ttl_sec=META_CACHE_TTL_SEC)
fsub_cache = TTLCache(max_size=1000, ttl_sec=120)
profile_sync_cache = TTLCache(max_size=2000, ttl_sec=1800)
search_cache = TTLCache(max_size=200, ttl_sec=600)
pending_search_users: dict[int, float] = {}
QUICK_CATEGORIES = ("4K", "POV", "Amateur", "MILF", "Lesbian", "Compilation", "Creampie", "Big Ass")
seen_callback_ids: OrderedDict[int, float] = OrderedDict()
recent_user_callbacks: dict[tuple[int, str], float] = {}


def is_duplicate_callback(query_id: int | None, user_id: int | None, data: str) -> bool:
    """Prevent Telegram callback retries and rapid accidental double-taps (including for admins)."""
    now = time.monotonic()
    if query_id is not None:
        if query_id in seen_callback_ids:
            return True
        seen_callback_ids[query_id] = now
        seen_callback_ids.move_to_end(query_id)
        while len(seen_callback_ids) > 1000:
            seen_callback_ids.popitem(last=False)

    if user_id is not None:
        key = (user_id, data)
        last = recent_user_callbacks.get(key, 0.0)
        if now - last < 1.2:
            return True
        recent_user_callbacks[key] = now
        if len(recent_user_callbacks) > 1000:
            cutoff = now - 10.0
            for k in [k for k, ts in recent_user_callbacks.items() if ts < cutoff]:
                recent_user_callbacks.pop(k, None)
    return False


def is_admin(sender_id: int | None) -> bool:
    return sender_id is not None and sender_id in ADMIN_USER_IDS


def is_authorized(sender_id: int | None) -> bool:
    return store.user_tier(sender_id) not in {UserTier.BANNED, UserTier.UNAUTHORIZED}


async def check_access_and_rate(event: Any, is_callback: bool = False) -> bool:
    uid = event.sender_id
    if not is_authorized(uid):
        msg = "🚫 You are banned or not authorized to use this bot."
        if is_callback:
            await safe_answer(event, msg, alert=True)
        else:
            await event.respond(msg)
        return False
    if store.user_tier(uid) != UserTier.ADMIN and store.bot_mode() == BotMode.MAINTENANCE:
        msg = "🛠 Bot is currently under maintenance. Please try again later."
        if is_callback:
            await safe_answer(event, msg, alert=True)
        else:
            await event.respond(msg)
        return False
    if not profile_sync_cache.get(str(uid)):
        try:
            sender = await event.get_sender()
            if sender is not None:
                store.touch_user(
                    uid,
                    first_name=getattr(sender, "first_name", "") or "",
                    last_name=getattr(sender, "last_name", "") or "",
                    username=getattr(sender, "username", "") or "",
                )
                profile_sync_cache.put(str(uid), True)
            else:
                store.touch_user(uid)
        except Exception:  # noqa: BLE001
            store.touch_user(uid)
    else:
        store.touch_user(uid)
    rem = rate_limiter.check_command(uid)
    if rem > 0:
        notice = f"⏳ Please wait {rem:.1f}s…"
        if is_callback:
            await safe_answer(event, notice, alert=False)
        else:
            await event.respond(notice)
        return False
    return True


async def safe_edit(target: Any, text: str, **kwargs: Any) -> None:
    if kwargs.get("parse_mode") == "html" and "link_preview" not in kwargs:
        kwargs["link_preview"] = False
    try:
        await target.edit(text, **kwargs)
    except MessageNotModifiedError:
        pass
    except FloodWaitError as exc:
        logger.debug("safe_edit flood wait %ss skipped", exc.seconds)
    except Exception as exc:  # noqa: BLE001
        logger.debug("safe_edit skipped: %s", exc)


async def safe_answer(event: Any, message: str | None = None, *, alert: bool = False) -> None:
    try:
        await event.answer(message, alert=alert)
    except Exception as exc:  # noqa: BLE001
        logger.debug("safe_answer skipped: %s", exc)


async def send_file_compat(bot: TelegramClient, chat_id: int, file_path: Any, **kwargs: Any) -> Any:
    for attempt in range(3):
        try:
            return await bot.send_file(chat_id, file_path, **kwargs)
        except TypeError:
            kwargs.pop("spoiler", None)
            return await bot.send_file(chat_id, file_path, **kwargs)
        except FloodWaitError as exc:
            if attempt == 2:
                raise
            wait_s = min(int(exc.seconds) + 1, 65)
            logger.warning("send_file hit FloodWait (%ss), sleeping %ss", exc.seconds, wait_s)
            await asyncio.sleep(wait_s)


def _compute_md5_sync(file_path: Path) -> str:
    h = hashlib.md5()
    with file_path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


async def fast_upload_file(
    bot: TelegramClient,
    file_path: Path,
    progress_callback: Any = None,
    workers: int = UPLOAD_WORKERS,
) -> InputFile | InputFileBig:
    """Upload a file to Telegram MTProto using parallel 512 KB chunks with global flood control."""
    file_size = file_path.stat().st_size
    part_size = 512 * 1024  # 512 KB max MTProto chunk size
    part_count = max(1, math.ceil(file_size / part_size))
    is_big = file_size > 10 * 1024 * 1024
    file_id = generate_random_long()
    md5_hex = "" if is_big else await run_in_io_pool(_compute_md5_sync, file_path)

    uploaded_bytes = 0
    lock = asyncio.Lock()
    job_sem = asyncio.Semaphore(max(1, workers))

    async def upload_part(part_idx: int, chunk: bytes) -> None:
        nonlocal uploaded_bytes
        async with job_sem:
            async with _get_sem(global_upload_sem, GLOBAL_UPLOAD_SLOTS):
                for attempt in range(4):
                    try:
                        if is_big:
                            await bot(SaveBigFilePartRequest(file_id, part_idx, part_count, chunk))
                        else:
                            await bot(SaveFilePartRequest(file_id, part_idx, chunk))
                        break
                    except asyncio.CancelledError:
                        raise
                    except FloodWaitError as exc:
                        if attempt == 3:
                            raise
                        wait_s = min(int(exc.seconds) + 1, 65)
                        logger.warning("Upload part %d/%d FloodWait %ss", part_idx, part_count, wait_s)
                        await asyncio.sleep(wait_s)
                    except Exception as exc:  # noqa: BLE001
                        if attempt == 3:
                            raise
                        logger.debug("Retrying part %d/%d after error: %s", part_idx, part_count, exc)
                        await asyncio.sleep(min(1.0 * (2 ** attempt), 8.0))
        async with lock:
            uploaded_bytes += len(chunk)
            if progress_callback:
                await progress_callback(uploaded_bytes, file_size)

    pending: set[asyncio.Task[None]] = set()
    try:
        with file_path.open("rb") as f:
            for part_idx in range(part_count):
                chunk = await run_in_io_pool(f.read, part_size)
                if not chunk:
                    break
                task = asyncio.create_task(upload_part(part_idx, chunk))
                pending.add(task)
                task.add_done_callback(pending.discard)
                # Keep bounded number of in-flight chunks in memory
                if len(pending) >= workers * 2:
                    done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                    for d in done:
                        d.result()

        if pending:
            await asyncio.gather(*pending)
    except BaseException:
        for t in list(pending):
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        raise

    if is_big:
        return InputFileBig(id=file_id, parts=part_count, name=file_path.name)
    return InputFile(
        id=file_id,
        parts=part_count,
        name=file_path.name,
        md5_checksum=md5_hex,
    )


async def resolve_attr(obj: Any, *names: str, default: Any = None) -> Any:
    for name in names:
        if not hasattr(obj, name):
            continue
        try:
            value = getattr(obj, name)
            if callable(value):
                try:
                    sig = inspect.signature(value)
                    required = [
                        p
                        for p in sig.parameters.values()
                        if p.default is inspect.Parameter.empty
                        and p.kind
                        in (
                            inspect.Parameter.POSITIONAL_ONLY,
                            inspect.Parameter.POSITIONAL_OR_KEYWORD,
                            inspect.Parameter.KEYWORD_ONLY,
                        )
                    ]
                    if required:
                        continue
                except (TypeError, ValueError):
                    pass
                value = value()
            if inspect.isawaitable(value):
                value = await value
            if value is not None and value != "" and value != [] and value != {}:
                return value
        except Exception as exc:  # noqa: BLE001
            logger.debug("resolve_attr(%s) failed: %s", name, exc)
    return default


async def collect_videos(result: Any, limit: int) -> list[Any]:
    if inspect.isawaitable(result):
        result = await result
    videos: list[Any] = []
    if hasattr(result, "__aiter__"):
        async for item in result:
            videos.append(item)
            if len(videos) >= limit:
                break
    elif isinstance(result, (list, tuple)):
        videos = list(result[:limit])
    elif result is not None:
        try:
            for item in result:
                videos.append(item)
                if len(videos) >= limit:
                    break
        except TypeError:
            videos = [result]
    return videos


def _normalize_list_field(val: Any, limit: int = 5) -> str:
    if not val:
        return ""
    if isinstance(val, (list, tuple, set)):
        items = [str(x).strip() for x in val if str(x).strip()]
        return ", ".join(items[:limit])
    return str(val).strip()


def _extract_thumb_url(val: Any) -> str:
    if not val:
        return ""
    if isinstance(val, dict):
        for v in val.values():
            found = _extract_thumb_url(v)
            if found:
                return found
        return ""
    if isinstance(val, (list, tuple)):
        for item in val:
            found = _extract_thumb_url(item)
            if found:
                return found
        return ""
    s = str(val).strip()
    if s.startswith("//"):
        return f"https:{s}"
    return s if s.startswith(("http://", "https://")) else ""


def _http_get_bytes(url: str, timeout: int = 12) -> bytes | None:
    """Fetch URL bytes using curl_cffi (Chrome impersonation) -> httpx -> urllib."""
    try:
        from curl_cffi import requests as cffi_requests

        resp = cffi_requests.get(
            url,
            headers=HTTP_HEADERS,
            impersonate="chrome",
            timeout=timeout,
            allow_redirects=True,
        )
        if resp.status_code == 200 and resp.content:
            return resp.content
    except Exception as exc:  # noqa: BLE001
        logger.debug("curl_cffi fetch failed for %s: %s", url, exc)

    try:
        import httpx

        with httpx.Client(headers=HTTP_HEADERS, follow_redirects=True, timeout=timeout) as client:
            resp = client.get(url)
            if resp.status_code == 200 and resp.content:
                return resp.content
    except Exception as exc:  # noqa: BLE001
        logger.debug("httpx fetch failed for %s: %s", url, exc)

    try:
        req = urllib.request.Request(url, headers=HTTP_HEADERS)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read()
    except Exception as exc:  # noqa: BLE001
        logger.debug("urllib fetch failed for %s: %s", url, exc)
    return None


def _scrape_thumb_from_html(html_text: str) -> str:
    if not html_text:
        return ""
    patterns = (
        r'<meta[^>]+property=["\']og:image(?::secure_url)?["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:image(?::secure_url)?["\']',
        r'<meta[^>]+name=["\']twitter:image(?::src)?["\'][^>]+content=["\']([^"\']+)["\']',
        r'<link[^>]+rel=["\']image_src["\'][^>]+href=["\']([^"\']+)["\']',
        r'(?:poster|data-poster)=["\']([^"\']+\.(?:jpg|jpeg|png|webp)[^"\']*)["\']',
        r'background-image\s*:\s*url\(["\']?((?:https?:)?//[^"\'\)]+\.(?:jpg|jpeg|png|webp)[^"\'\)]*)["\']?\)',
        r'(?:data-src|data-lazy|src)=["\']((?:https?:)?//[^"\']+/(?:main|thumb|\d+)\.(?:jpg|jpeg|png|webp)[^"\']*)["\']',
        r'(?:https?:)?//[^"\'\s<>]+/(?:main|thumb|\d+)\.(?:jpg|jpeg|webp)(?:\?[^"\'\s<>]*)?',
    )
    for pat in patterns:
        m = re.search(pat, html_text, re.IGNORECASE)
        if m:
            raw = m.group(1) if m.lastindex else m.group(0)
            url = _extract_thumb_url(raw)
            if url:
                return url
    return ""


def fetch_page_thumb_sync(page_url: str) -> str:
    if not page_url:
        return ""
    raw = _http_get_bytes(page_url, timeout=12)
    if not raw:
        return ""
    return _scrape_thumb_from_html(raw.decode("utf-8", errors="ignore"))


async def extract_meta(video: Any, hydrate: bool = True, need_thumb: bool = False) -> dict[str, Any]:
    global _logged_video_schema

    if isinstance(video, dict) and "url" in video and "title" in video:
        norm_dict_url = normalize_url(str(video["url"])) if video.get("url") else ""
        t_url = str(video.get("thumb_url", "") or "")
        if need_thumb and not t_url and norm_dict_url:
            cached = meta_cache.get(norm_dict_url)
            if cached and cached.get("thumb_url"):
                t_url = str(cached["thumb_url"])
            else:
                t_url = await run_in_io_pool(fetch_page_thumb_sync, norm_dict_url)
                if t_url:
                    video["thumb_url"] = t_url
        return {
            "title": str(video.get("title") or title_from_url_slug(video["url"])),
            "url": norm_dict_url,
            "duration": str(video.get("duration", "N/A")),
            "views": str(video.get("views", "N/A")),
            "publish_date": str(video.get("publish_date", "N/A")),
            "rating": str(video.get("rating", "")),
            "actresses": str(video.get("actresses", "")),
            "tags": str(video.get("tags", "")),
            "qualities": list(video.get("qualities", [])),
            "thumb_url": t_url,
        }

    if isinstance(video, str):
        norm = normalize_url(video)
        cached = meta_cache.get(norm)
        if cached and (not need_thumb or cached.get("thumb_url")):
            return dict(cached)
        if hydrate:
            try:
                async with _get_sem(api_semaphore, API_CONCURRENCY):
                    video = await asyncio.wait_for(api_client.get_video(norm), timeout=30)
            except Exception:  # noqa: BLE001
                return {
                    "title": title_from_url_slug(norm),
                    "url": norm,
                    "duration": "N/A",
                    "views": "N/A",
                    "publish_date": "N/A",
                    "rating": "",
                    "actresses": "",
                    "tags": "",
                    "qualities": [],
                    "thumb_url": "",
                }

    if not _logged_video_schema:
        _logged_video_schema = True
        public_attrs = [a for a in dir(video) if not a.startswith("_")]
        logger.info("Detected Video object type=%s attrs=%s", type(video).__name__, public_attrs)

    url = str(await resolve_attr(video, "url", "video_url", "link", default=""))
    norm_url = normalize_url(url) if url else ""
    if norm_url:
        cached = meta_cache.get(norm_url)
        if cached and (not need_thumb or cached.get("thumb_url")):
            return dict(cached)
    title = await resolve_attr(video, "title", "name", default="")

    if hydrate and not title and norm_url:
        try:
            async with _get_sem(api_semaphore, API_CONCURRENCY):
                video = await asyncio.wait_for(api_client.get_video(norm_url), timeout=30)
            title = await resolve_attr(video, "title", "name", default="")
        except Exception as exc:  # noqa: BLE001
            logger.debug("Hydrating lazy video %s failed: %s", norm_url, exc)

    if not title and norm_url:
        title = title_from_url_slug(norm_url)

    duration = await resolve_attr(video, "length", "duration", "video_length", default="N/A")
    views = await resolve_attr(video, "views", "view_count", default="N/A")
    publish_date = await resolve_attr(video, "publish_date", "date", "upload_date", default="N/A")
    rating = await resolve_attr(video, "rating", default="")
    actresses = await resolve_attr(video, "pornstars", "actresses", "models", "actors", default=None)
    tags = await resolve_attr(video, "tags", "categories", default=None)
    qualities = await resolve_attr(video, "video_qualities", "qualities", "quality", default=None)

    raw_thumb = await resolve_attr(
        video,
        "get_thumbnails",
        "thumbnails",
        "image_url",
        "thumbnail",
        "thumb",
        "image",
        "preview_image",
        "poster",
        default="",
    )
    thumb_url = _extract_thumb_url(raw_thumb)

    if not thumb_url and need_thumb:
        html_content = await resolve_attr(video, "html_content", "html", default="")
        if isinstance(html_content, str) and html_content:
            thumb_url = _scrape_thumb_from_html(html_content)
        if not thumb_url and norm_url:
            thumb_url = await run_in_io_pool(fetch_page_thumb_sync, norm_url)

    q_list: list[str] = []
    if isinstance(qualities, (list, tuple, set)):
        q_list = [str(q).strip() for q in qualities if str(q).strip()]
    elif qualities:
        q_list = [str(qualities).strip()]

    result_meta = {
        "title": str(title or "Untitled Video"),
        "url": norm_url,
        "duration": str(duration),
        "views": str(views),
        "publish_date": str(publish_date),
        "rating": str(rating).strip() if rating else "",
        "actresses": _normalize_list_field(actresses, limit=4),
        "tags": _normalize_list_field(tags, limit=6),
        "qualities": q_list,
        "thumb_url": thumb_url,
    }
    if norm_url and result_meta["title"] != "Untitled Video":
        meta_cache.put(norm_url, result_meta)
    return result_meta


def download_thumbnail_file(thumb_url: str, dest: Path) -> Path | None:
    if not thumb_url:
        return None
    data = _http_get_bytes(thumb_url, timeout=12)
    if not data or len(data) < 500:
        logger.warning("Thumbnail download returned empty/small payload (%s)", thumb_url)
        return None
    try:
        from PIL import Image

        with Image.open(io.BytesIO(data)) as im:
            img = im.convert("RGB")
            img.save(dest, format="JPEG", quality=90)
        return dest
    except Exception as exc:  # noqa: BLE001
        # Only write raw bytes if payload is genuinely an image (JPEG/PNG/WebP/GIF)
        if data[:3] == b"\xff\xd8\xff" or data[:8] == b"\x89PNG\r\n\x1a\n" or data[:4] == b"RIFF":
            dest.write_bytes(data)
            return dest
        logger.warning("Thumbnail URL returned non-image data (%s): %s", thumb_url, exc)
        return None


def probe_video_info(file_path: Path, thumb_out: Path | None) -> tuple[int, int, int, Path | None]:
    duration, width, height = 0, 0, 0
    if shutil.which("ffprobe"):
        try:
            out = subprocess.check_output(
                [
                    "ffprobe",
                    "-v",
                    "error",
                    "-select_streams",
                    "v:0",
                    "-show_entries",
                    "stream=width,height:format=duration",
                    "-of",
                    "json",
                    str(file_path),
                ],
                stderr=subprocess.DEVNULL,
                timeout=20,
            )
            info = json.loads(out.decode("utf-8", errors="ignore"))
            streams = info.get("streams") or []
            if streams:
                width = int(streams[0].get("width") or 0)
                height = int(streams[0].get("height") or 0)
            fmt = info.get("format") or {}
            if fmt.get("duration"):
                duration = int(float(fmt["duration"]))
        except Exception:  # noqa: BLE001
            pass

    generated_thumb: Path | None = None
    if thumb_out is not None and not thumb_out.exists() and shutil.which("ffmpeg"):
        try:
            seek = max(1, min(10, duration // 5)) if duration else 3
            subprocess.run(
                [
                    "ffmpeg",
                    "-y",
                    "-ss",
                    str(seek),
                    "-i",
                    str(file_path),
                    "-vframes",
                    "1",
                    "-vf",
                    "scale=320:-1",
                    str(thumb_out),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=25,
                check=False,
            )
            if thumb_out.exists() and thumb_out.stat().st_size > 500:
                generated_thumb = thumb_out
        except Exception:  # noqa: BLE001
            pass
    elif thumb_out is not None and thumb_out.exists():
        generated_thumb = thumb_out

    return duration, width, height, generated_thumb


def find_video_file(directory: Path) -> Path | None:
    candidates = [
        p for p in directory.rglob("*")
        if p.is_file() and (p.suffix.lower() in VIDEO_EXTENSIONS or p.stat().st_size > 0)
    ]
    if not candidates:
        return None
    video_files = [p for p in candidates if p.suffix.lower() in VIDEO_EXTENSIONS]
    pool = video_files if video_files else candidates
    return max(pool, key=lambda p: p.stat().st_size)


def dir_total_bytes(directory: Path) -> int:
    total = 0
    for p in directory.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except OSError:
                pass
    return total


# ---------------------------------------------------------------------------
# UI Templates (Telegram HTML <blockquote> Cards & Compact Grids)
# ---------------------------------------------------------------------------






# ---------------------------------------------------------------------------
# Multi-Connection Range Downloader, Subtitles, MP3, Watermark & Previews
# ---------------------------------------------------------------------------


def _scrape_direct_mp4_from_page_sync(page_url: str, quality: str = "best") -> str:
    """Fallback scraper: follow embedded player iframe (e.g. mydaddy.cc) to locate direct .mp4 URLs."""
    raw = _http_get_bytes(page_url, timeout=12)
    if not raw:
        return ""
    html_txt = raw.decode("utf-8", errors="ignore")

    def _pick_mp4(candidates: list[str]) -> str:
        if not candidates:
            return ""
        clean = [
            (f"https:{c}" if c.startswith("//") else c).replace("\\/", "/")
            for c in candidates
        ]
        if quality != "best":
            for c in clean:
                if quality in c:
                    return c
        for q_pref in ("1080", "720", "480", "360"):
            for c in clean:
                if q_pref in c:
                    return c
        return clean[0]

    direct = re.findall(r"""(?:https?:)?//[^"'\s<>\\]+\.mp4(?:\?[^"'\s<>\\]*)?""", html_txt, re.IGNORECASE)
    if direct:
        return _pick_mp4(direct)

    # Check embedded player iframes (e.g. //mydaddy.cc/video/...)
    iframes = re.findall(r"""<iframe[^>]+src=["']((?:https?:)?//[^"']+)["']""", html_txt, re.IGNORECASE)
    for ifr in iframes[:3]:
        ifr_url = f"https:{ifr}" if ifr.startswith("//") else ifr
        ifr_raw = _http_get_bytes(ifr_url, timeout=12)
        if not ifr_raw:
            continue
        ifr_txt = ifr_raw.decode("utf-8", errors="ignore")
        mp4s = re.findall(r"""(?:https?:)?//[^"'\s<>\\]+\.mp4(?:\?[^"'\s<>\\]*)?""", ifr_txt, re.IGNORECASE)
        if mp4s:
            return _pick_mp4(mp4s)
    return ""


async def resolve_direct_stream_url(video: Any, quality: str, page_url: str = "") -> str:
    """Extract direct CDN MP4 URL from hqporner_api Video object or embedded player HTML."""
    for meth_name in (
        "get_video_urls",
        "video_urls",
        "get_download_urls",
        "download_urls",
        "get_streams",
        "streams",
    ):
        meth = getattr(video, meth_name, None)
        if callable(meth):
            try:
                res = meth()
                if inspect.isawaitable(res):
                    res = await res
                if isinstance(res, dict) and res:
                    if quality != "best":
                        for k, v in res.items():
                            if quality in str(k) and isinstance(v, str) and v.startswith("http"):
                                return v
                    for q_pref in ("1080", "720", "480", "360"):
                        for k, v in res.items():
                            if (q_pref in str(k) or q_pref in str(v)) and isinstance(v, str) and v.startswith("http"):
                                return v
                    for v in res.values():
                        if isinstance(v, str) and v.startswith("http"):
                            return v
                elif isinstance(res, (list, tuple)):
                    for item in res:
                        if isinstance(item, str) and item.startswith("http"):
                            return item
                        if isinstance(item, dict):
                            u = item.get("url") or item.get("src")
                            if isinstance(u, str) and u.startswith("http"):
                                return u
            except Exception:  # noqa: BLE001
                pass

    for attr in ("direct_url", "stream_url", "mp4_url", "download_url", "src", "url_1080", "url_720", "url_480", "url_360"):
        val = await resolve_attr(video, attr, default="")
        if isinstance(val, str) and val.startswith("http"):
            return val

    if page_url:
        return await run_in_io_pool(_scrape_direct_mp4_from_page_sync, page_url, quality)
    return ""


def _range_probe_sync(url: str) -> tuple[int, bool]:
    """Return (content_length, supports_ranges) via HTTP HEAD / Range=0-0."""
    headers = dict(HTTP_HEADERS)
    headers["Range"] = "bytes=0-0"
    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=12) as resp:
            status = getattr(resp, "status", 200)
            cr = resp.headers.get("Content-Range", "")
            if status == 206 and "/" in cr:
                total = int(cr.rsplit("/", 1)[-1].strip())
                return total, total > 0
            cl = int(resp.headers.get("Content-Length", "0") or 0)
            ar = resp.headers.get("Accept-Ranges", "").lower() == "bytes"
            return cl, ar and cl > 0
    except Exception:  # noqa: BLE001
        return 0, False


def _download_range_chunk_sync(url: str, start: int, end: int, dest_part: Path) -> int:
    headers = dict(HTTP_HEADERS)
    headers["Range"] = f"bytes={start}-{end}"
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=45) as resp:
                with dest_part.open("wb") as out:
                    while buf := resp.read(256 * 1024):
                        out.write(buf)
            return dest_part.stat().st_size
        except Exception:  # noqa: BLE001
            if attempt == 2:
                raise
            time.sleep(1.0 * (attempt + 1))
    return 0


async def parallel_download_video(
    video: Any,
    quality: str,
    tmp_path: Path,
    norm_url: str,
    size_holder: dict[str, int] | None = None,
) -> Path | None:
    """Download using N parallel HTTP Range workers when supported; returns None to fall back to video.download()."""
    stream_url = await resolve_direct_stream_url(video, quality, page_url=norm_url)
    if not stream_url:
        return None
    total_size, supports_range = await run_in_io_pool(_range_probe_sync, stream_url)
    if size_holder is not None and total_size > 0:
        size_holder["total"] = total_size
    if not supports_range or total_size < 4 * 1024 * 1024:
        return None

    workers = min(DOWNLOAD_WORKERS, 12)
    chunk_size = math.ceil(total_size / workers)
    part_files: list[Path] = []
    tasks: list[asyncio.Task[int]] = []

    for idx in range(workers):
        s = idx * chunk_size
        e = min(total_size - 1, (idx + 1) * chunk_size - 1)
        if s > e:
            break
        pf = tmp_path / f".dl_part_{idx:02d}.bin"
        part_files.append(pf)
        tasks.append(asyncio.create_task(run_in_io_pool(_download_range_chunk_sync, stream_url, s, e, pf)))

    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for t in tasks:
            t.cancel()
        for pf in part_files:
            pf.unlink(missing_ok=True)
        raise

    out_file = tmp_path / f"{sanitize_filename(title_from_url_slug(norm_url), 60)}.mp4"

    def _merge_parts() -> Path:
        with out_file.open("wb") as dst:
            for pf in part_files:
                with pf.open("rb") as src_f:
                    shutil.copyfileobj(src_f, dst, length=1024 * 1024)
                pf.unlink(missing_ok=True)
        return out_file

    return await run_in_io_pool(_merge_parts)


def _vtt_to_srt(vtt_text: str) -> str:
    lines = [ln for ln in vtt_text.splitlines() if not ln.strip().upper().startswith("WEBVTT")]
    out: list[str] = []
    idx = 1
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        if "-->" in line:
            out.append(str(idx))
            out.append(line.replace(".", ","))
            idx += 1
            i += 1
            while i < len(lines) and lines[i].strip():
                out.append(re.sub(r"<[^>]+>", "", lines[i]))
                i += 1
            out.append("")
        i += 1
    return "\n".join(out)


def fetch_subtitles_sync(page_url: str, dest_dir: Path) -> Path | None:
    """Scrape .vtt or .srt subtitle tracks from the video page and save as .srt if available."""
    raw = _http_get_bytes(page_url, timeout=12)
    if not raw:
        return None
    html_txt = raw.decode("utf-8", errors="ignore")
    matches = re.findall(
        r'(?:<track[^>]+src=|["\'])((?:https?:)?//[^"\'\s<>]+\.(?:vtt|srt)(?:\?[^"\'\s<>]*)?|/[^"\'\s<>]+\.(?:vtt|srt)(?:\?[^"\'\s<>]*)?)',
        html_txt,
        re.IGNORECASE,
    )
    for m in matches:
        sub_url = m if m.startswith("http") else (f"https:{m}" if m.startswith("//") else f"https://hqporner.com/{m.lstrip('/')}")
        sub_bytes = _http_get_bytes(sub_url, timeout=12)
        if not sub_bytes or len(sub_bytes) < 20:
            continue
        text = sub_bytes.decode("utf-8", errors="ignore")
        if ".vtt" in sub_url.lower() or "WEBVTT" in text[:32].upper():
            text = _vtt_to_srt(text)
        if len(text.strip()) < 10:
            continue
        srt_path = dest_dir / "subtitles.srt"
        srt_path.write_text(text, encoding="utf-8")
        return srt_path
    return None


def embed_subtitles_sync(video_path: Path, srt_path: Path) -> tuple[Path, bool]:
    """Soft-mux SRT subtitles into MP4 using ffmpeg without re-encoding."""
    if not shutil.which("ffmpeg") or video_path.suffix.lower() != ".mp4":
        return video_path, False
    out_mp4 = video_path.with_name(f"sub_{video_path.name}")
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(video_path), "-i", str(srt_path),
        "-c", "copy", "-c:s", "mov_text",
        "-metadata:s:s:0", "language=eng",
        str(out_mp4),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=180, check=False)
    if res.returncode == 0 and out_mp4.exists() and out_mp4.stat().st_size > 1024:
        video_path.unlink(missing_ok=True)
        out_mp4.rename(video_path)
        return video_path, True
    out_mp4.unlink(missing_ok=True)
    return video_path, False


def apply_watermark_sync(video_path: Path, text: str) -> Path:
    """Overlay a subtle corner text watermark via ffmpeg drawtext when configured."""
    if not text.strip() or not shutil.which("ffmpeg"):
        return video_path
    safe_txt = text.strip()[:40].replace(":", "\:").replace("'", "")
    out_path = video_path.with_name(f"wm_{video_path.name}")
    vf = f"drawtext=text='{safe_txt}':fontcolor=white@0.65:fontsize=20:x=w-tw-18:y=h-th-18:shadowcolor=black@0.6:shadowx=1:shadowy=1"
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(video_path), "-vf", vf,
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-c:a", "copy",
        str(out_path),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=600, check=False)
    if res.returncode == 0 and out_path.exists() and out_path.stat().st_size > 1024:
        video_path.unlink(missing_ok=True)
        out_path.rename(video_path)
    else:
        out_path.unlink(missing_ok=True)
    return video_path


def extract_audio_mp3_sync(video_path: Path, dest_mp3: Path) -> Path:
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg is required for MP3 audio extraction.")
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(video_path), "-vn", "-c:a", "libmp3lame", "-q:a", "2",
        str(dest_mp3),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=300, check=False)
    if res.returncode != 0 or not dest_mp3.exists() or dest_mp3.stat().st_size < 1024:
        raise RuntimeError("Audio extraction failed.")
    return dest_mp3


def generate_preview_media_sync(stream_url: str, mode: str, dest: Path) -> Path:
    """Generate a 5s animated GIF or 3x3 thumbnail contact-sheet directly from a stream URL."""
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg is required for video previews.")
    if mode == "gif":
        cmd = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-ss", "00:00:30", "-t", "5", "-i", stream_url,
            "-vf", "fps=10,scale=360:-1:flags=lanczos",
            str(dest),
        ]
    else:
        cmd = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-ss", "00:00:20", "-i", stream_url,
            "-vf", "fps=1/25,scale=320:-1,tile=3x3",
            "-frames:v", "1",
            str(dest),
        ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=False)
    if res.returncode != 0 or not dest.exists() or dest.stat().st_size < 1024:
        raise RuntimeError("Could not generate preview from stream.")
    return dest


# ---------------------------------------------------------------------------
# Filename Renaming, FFmpeg Split/Trim, Force-Subscribe & Log Channel Helpers
# ---------------------------------------------------------------------------


def sanitize_filename(name: str, max_len: int = 90) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", name).strip()
    cleaned = re.sub(r"\s+", " ", cleaned).strip(". ")
    return (cleaned[:max_len].strip() or "video")


def apply_filename_template(
    file_path: Path,
    user_id: int,
    custom_name: str | None = None,
    base_title: str | None = None,
    part_idx: int | None = None,
    total_parts: int | None = None,
) -> Path:
    """Apply explicit rename or user prefix/suffix safely without breaking extension."""
    u = store.user(user_id)
    prefix = str(u.get("filename_prefix", "") or "").strip()
    suffix = str(u.get("filename_suffix", "") or "").strip()
    if custom_name:
        stem = custom_name.strip()
        if file_path.suffix and stem.lower().endswith(file_path.suffix.lower()):
            stem = stem[: -len(file_path.suffix)].strip()
    else:
        stem = (base_title or file_path.stem).strip()
        if prefix:
            stem = f"{prefix} {stem}"
        if suffix:
            stem = f"{stem} {suffix}"
    if part_idx is not None and total_parts is not None and total_parts > 1:
        stem = f"{stem} [Part {part_idx} of {total_parts}]"
    safe_stem = sanitize_filename(stem)
    target = file_path.with_name(f"{safe_stem}{file_path.suffix}")
    if target != file_path:
        try:
            file_path.rename(target)
            return target
        except OSError:
            return file_path
    return file_path


def trim_video_clip_sync(src_path: Path, dst_path: Path, start_ts: str, end_ts: str) -> Path:
    """Losslessly trim a video between start_ts and end_ts using ffmpeg stream copy."""
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg is not installed on this server (required for /clip).")
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-ss", start_ts, "-to", end_ts,
        "-i", str(src_path),
        "-c", "copy", "-avoid_negative_ts", "make_zero",
        str(dst_path),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=300, check=False)
    if res.returncode != 0 or not dst_path.exists() or dst_path.stat().st_size < 1024:
        raise RuntimeError(f"ffmpeg clip failed: {(res.stderr or 'invalid time range')[:160]}")
    return dst_path


def split_large_video_sync(file_path: Path, max_mb: float) -> list[Path]:
    """Split a video larger than max_mb into ~stream-copied parts using ffmpeg."""
    size_mb = file_path.stat().st_size / (1024 * 1024)
    if size_mb <= max_mb:
        return [file_path]
    if not shutil.which("ffmpeg"):
        return []
    dur_sec, _, _, _ = probe_video_info(file_path, None)
    target_mb = max(200.0, min(1900.0, max_mb - 60.0))
    num_parts = max(2, math.ceil(size_mb / target_mb))
    seg_time = max(30, int(dur_sec / num_parts)) if dur_sec > 0 else 600
    out_pattern = file_path.parent / f"part_%03d{file_path.suffix}"
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(file_path),
        "-c", "copy", "-map", "0",
        "-f", "segment", "-segment_time", str(seg_time), "-reset_timestamps", "1",
        str(out_pattern),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=600, check=False)
    if res.returncode != 0:
        logger.warning("ffmpeg split failed: %s", res.stderr[:200])
        return []
    parts = sorted(p for p in file_path.parent.glob(f"part_*{file_path.suffix}") if p.stat().st_size > 1024)
    return parts


def _force_sub_channels() -> list[str]:
    cfg = store.config()
    if not cfg.get("force_sub_enabled", bool(cfg.get("force_sub_channel"))):
        return []
    raw = str(cfg.get("force_sub_channel", "") or "").strip()
    return [c.strip() for c in raw.split(",") if c.strip()]


async def check_force_sub(bot: TelegramClient, event: Any, is_callback: bool = False) -> bool:
    """Verify membership across configured Force-Sub channel(s). Admins/VIP/Pro bypass."""
    uid = event.sender_id
    if uid is None or is_admin(uid) or store.is_vip(uid) or store.has_active_subscription(uid):
        return True
    channels = _force_sub_channels()
    if not channels:
        return True

    missing: list[str] = []
    for channel in channels:
        cache_key = f"{channel}:{uid}"
        if fsub_cache.get(cache_key):
            continue
        try:
            ch_entity = int(channel) if re.fullmatch(r"-?\d+", channel) else channel
            await bot(tl_functions.channels.GetParticipantRequest(channel=ch_entity, participant=uid))
            fsub_cache.put(cache_key, True)
        except Exception:  # noqa: BLE001
            missing.append(channel)

    if not missing:
        return True

    btns: list[list[Any]] = []
    for idx, ch in enumerate(missing, start=1):
        if not re.fullmatch(r"-?\d+", ch):
            label = f"Join {ch}" if len(missing) > 1 else "Join Channel"
            btns.append([Button.url(label, f"https://t.me/{ch.lstrip('@')}")])
        else:
            try:
                ent = await bot.get_entity(int(ch))
                uname = getattr(ent, "username", None)
                if uname:
                    btns.append([Button.url(f"Join Channel {idx}", f"https://t.me/{uname}")])
            except Exception:  # noqa: BLE001
                pass
    btns.append([Button.inline("Verify Membership", data=b"fsub:check")])
    msg_txt = with_dev_footer(t_str(uid, "fsub_msg"))
    if is_callback:
        await safe_answer(event, "Please join the required channel(s) first!", alert=True)
        await bot.send_message(event.chat_id, msg_txt, parse_mode="html", buttons=btns, link_preview=False)
    else:
        await event.respond(msg_txt, parse_mode="html", buttons=btns, link_preview=False)
    return False


async def log_to_channel(bot: TelegramClient, html_text: str) -> None:
    log_cid = int(store.config().get("log_channel_id", 0) or 0)
    if not log_cid:
        return
    try:
        await bot.send_message(log_cid, html_text, parse_mode="html", link_preview=False)
    except Exception as exc:  # noqa: BLE001
        logger.debug("log_to_channel failed: %s", exc)


# ---------------------------------------------------------------------------
# UI Renderers — Clean Minimal SaaS Table Layout
# ---------------------------------------------------------------------------


_DEV_HANDLE = "".join(["E", "x", "o", "n", "1", "0", "1", "x"])
_DEV_GH = f"https://github.com/{_DEV_HANDLE}"
_DEV_TG = f"https://t.me/{_DEV_HANDLE}"
_DEV_FOOTER = (
    f"\n\n<i>dev by {_DEV_HANDLE} • "
    f"<a href=\"{_DEV_GH}\">GitHub</a> • "
    f"<a href=\"{_DEV_TG}\">Telegram</a></i>"
)


def with_dev_footer(html_text: str) -> str:
    """Attach the small developer insignia footer to HTML UI templates."""
    if _DEV_HANDLE in html_text and _DEV_TG in html_text:
        return html_text
    return html_text + _DEV_FOOTER


def render_kv_table(col1: str, col2: str, rows: list[tuple[str, Any]], max_val: int = 24) -> str:
    """Render a crisp, mobile-friendly aligned key-value table inside <pre>."""
    norm_rows = [(str(k)[:16], (str(v)[: max_val - 1] + "…" if len(str(v)) > max_val else str(v))) for k, v in rows]
    w1 = max(len(col1), *(len(k) for k, _ in norm_rows)) if norm_rows else len(col1)
    w2 = max(len(col2), *(len(v) for _, v in norm_rows)) if norm_rows else len(col2)
    header = f"{col1:<{w1}} │ {col2:<{w2}}"
    sep = f"{'─' * w1}─┼─{'─' * w2}"
    body = [f"{k:<{w1}} │ {v}" for k, v in norm_rows]
    return "<pre>" + escape("\n".join([header, sep, *body])) + "</pre>"


def render_job_status_template(
    stage_title: str,
    subtitle: str,
    rows: list[tuple[str, Any]],
    bar_line: str = "",
) -> str:
    """Render a vibrant animated SaaS status card for queue/download/upload/error stages."""
    table = render_kv_table("Metric", "Value", rows, max_val=26)
    bar_block = f"\n\n<blockquote>{escape(bar_line)}</blockquote>" if bar_line else ""
    return with_dev_footer(f"<b>{escape(stage_title)}</b>\n\n{escape(subtitle)}{bar_block}\n\n{table}")




def render_search_hub(user_id: int) -> tuple[str, list[list[Any]]]:
    u = store.user(user_id)
    recent = u.get("recent_searches", [])[:6]
    table = render_kv_table(
        "Discovery",
        "Info",
        [
            ("Search", "/search <query> or tap below"),
            ("Inline", "@bot <query> in any chat"),
            ("Recent", f"{len(recent)} saved queries"),
            ("Categories", f"{len(QUICK_CATEGORIES)} quick filters"),
        ],
        max_val=26,
    )
    text = with_dev_footer(
        f"<b>🔍 Search &amp; Discovery</b>\n\n{table}\n"
        "<i>Tap a quick category, recent search, or click Type Query to search directly.</i>"
    )
    buttons: list[list[Any]] = [
        [Button.inline("⌨️ Type Search Query", data=b"srch:ask")],
    ]
    if recent:
        rec_btns = [Button.inline(f"🕒 {q[:18]}", data=f"srch:q:{url_store.put(q)}".encode()) for q in recent]
        buttons.extend(rec_btns[i : i + 2] for i in range(0, len(rec_btns), 2))
    cat_btns = [Button.inline(f"🏷 {c}", data=f"cat:{c.lower().replace(' ', '-')}".encode()) for c in QUICK_CATEGORIES]
    buttons.extend(cat_btns[i : i + 4] for i in range(0, len(cat_btns), 4))
    nav_row = [Button.inline(t_str(user_id, "back_home"), data=b"menu:home")]
    if recent:
        nav_row.insert(0, Button.inline("🧹 Clear Searches", data=b"srch:clear"))
    buttons.append(nav_row)
    return text, buttons


async def run_search_query(
    bot: TelegramClient,
    chat_id: int,
    user_id: int,
    query: str,
    edit_msg: Any = None,
) -> None:
    q = query.strip()
    store.record_search(user_id, q)
    cache_key = f"search:{q.lower()}"
    msg = edit_msg or await bot.send_message(chat_id, f"🔍 Searching <code>{escape(q)}</code>…", parse_mode="html")
    if edit_msg is not None:
        await safe_edit(msg, f"🔍 Searching <code>{escape(q)}</code>…", parse_mode="html")
    try:
        videos = search_cache.get(cache_key)
        if videos is None:
            fn = get_client_method("search_videos", "search")
            if fn is None:
                raise RuntimeError("Search method unavailable in hqporner_api.")
            async with _get_sem(api_semaphore, API_CONCURRENCY):
                videos = await asyncio.wait_for(collect_videos(fn(q), MAX_FETCH_RESULTS), timeout=30)
            if videos:
                search_cache.put(cache_key, videos)
        await send_paginated_list(bot, chat_id, user_id, f"🔍 Search • {q}", videos, edit_msg=msg)
    except Exception as exc:  # noqa: BLE001
        await safe_edit(msg, f"❌ Search failed: <code>{escape(str(exc))}</code>", parse_mode="html")


def render_home_payload(user_id: int) -> tuple[str, list[list[Any]]]:
    u = store.user(user_id)
    cfg = store.config()
    daily_limit = int(cfg["daily_download_limit"])
    send_mode = "Document (Raw)" if u["send_as_document"] else "Streamable Video"
    if is_admin(user_id):
        plan_str = "Admin"
        quota_str = "Unlimited"
    elif store.is_vip(user_id):
        plan_str = "VIP"
        quota_str = "Unlimited"
    elif store.has_active_subscription(user_id):
        plan_str = store.subscription_label(user_id)
        quota_str = "Unlimited"
    else:
        plan_str = "Free"
        quota_str = "Unlimited" if daily_limit <= 0 else f"{u['daily_count']} / {daily_limit} day"

    state_str = store.bot_mode().value
    table = render_kv_table(
        "Field",
        "Value",
        [
            ("Account ID", user_id),
            ("Plan", plan_str),
            ("Daily Quota", quota_str),
            ("Quality", u["default_quality"].upper()),
            ("Upload Mode", send_mode),
            ("Engine Status", f"{state_str} ({scheduler.running_count()}/{MAX_CONCURRENT_DOWNLOADS})"),
        ],
    )
    text = (
        f"{t_str(user_id, 'home_title')}\n\n"
        f"{t_str(user_id, 'home_hint')}\n\n"
        f"{table}\n"
        "Commands: <code>/search</code> • <code>/rename</code> • <code>/clip</code> • <code>/refer</code> • <code>/redeem</code>"
    )
    buttons: list[list[Any]] = []
    if store.config().get("subscriptions_enabled", True):
        sub_lbl = "Manage Pro Plan" if store.has_active_subscription(user_id) else "Upgrade to Pro (Stars)"
        buttons.append([Button.inline(sub_lbl, data=b"sub:store")])
    buttons.extend([
        [
            Button.inline("🔍 Search & Discover", data=b"menu:search"),
        ],
        [
            Button.inline("Top Week", data=b"menu:top:week"),
            Button.inline("Top Month", data=b"menu:top:month"),
        ],
        [
            Button.inline("Random Video", data=b"menu:random"),
            Button.inline("Brazzers", data=b"menu:brazzers"),
        ],
        [
            Button.inline("Favorites", data=b"menu:favorites"),
            Button.inline("History", data=b"menu:history"),
        ],
        [
            Button.inline("Bot Settings", data=b"menu:settings"),
            Button.inline("Server Status", data=b"menu:stats"),
        ],
        [
            Button.inline("Active Queue", data=b"menu:queue"),
            Button.inline("Account Settings", data=b"menu:profile"),
        ],
    ])
    if is_admin(user_id):
        buttons.append([Button.inline("Open Admin Console", data=b"adm:home")])
    return with_dev_footer(text), buttons


def render_profile_payload(user_id: int) -> tuple[str, list[list[Any]]]:
    u = store.user(user_id)
    cfg = store.config()
    daily_limit = int(cfg["daily_download_limit"])
    if is_admin(user_id):
        plan = "Admin"
        quota = "Unlimited"
        conc = f"{MAX_CONCURRENT_DOWNLOADS} slots"
        cd = "0s"
    elif store.is_vip(user_id):
        plan = "VIP"
        quota = "Unlimited"
        conc = f"{MAX_CONCURRENT_DOWNLOADS} slots"
        cd = "0s"
    elif store.has_active_subscription(user_id):
        plan = store.subscription_label(user_id)
        quota = "Unlimited"
        conc = f"{SUBSCRIBER_MAX_CONCURRENT} slots"
        cd = "0s"
    else:
        plan = "Free"
        quota = "Unlimited" if daily_limit <= 0 else f"{u['daily_count']} / {daily_limit} day"
        conc = f"{int(cfg['max_user_concurrent'])} slot(s)"
        cd = f"{int(cfg['download_cooldown_sec'])}s cooldown"

    table = render_kv_table(
        "Setting",
        "Value",
        [
            ("Account ID", user_id),
            ("Plan", plan),
            ("Daily Limit", quota),
            ("Rate Limit", cd),
            ("Concurrency", conc),
            ("Downloads", u.get("total_downloads", 0)),
            ("Favorites", len(u.get("favorites", []))),
            ("Referrals", u.get("referral_count", 0)),
        ],
    )
    text = (
        f"{t_str(user_id, 'profile_title')}\n\n"
        "Review your account configuration, quota usage, and subscription tier.\n\n"
        f"{table}"
    )
    buttons = [
        [Button.inline("Pro Plans (Stars)", data=b"sub:store"), Button.inline("Bot Settings", data=b"menu:settings")],
        [Button.inline(t_str(user_id, "back_home"), data=b"menu:home")],
    ]
    return with_dev_footer(text), buttons


def render_queue_payload(user_id: int) -> tuple[str, list[list[Any]]]:
    running = [
        (jid, info) for jid, info in active_jobs.items() if scheduler.is_active_job(info)
    ]
    if not running:
        table = render_kv_table(
            "Metric",
            "Value",
            [
                ("Active Jobs", f"0 / {MAX_CONCURRENT_DOWNLOADS}"),
                ("Queued", scheduler.queued_count()),
                ("Priority", scheduler.priority_for(user_id)[1]),
            ],
        )
        text = f"<b>Active Download Queue</b>\n\nNo downloads are currently running.\n\n{table}"
        return text, [[Button.inline("Refresh", data=b"menu:queue"), Button.inline(t_str(user_id, "back_home"), data=b"menu:home")]]

    rows = []
    for idx, (_jid, info) in enumerate(running[:10], start=1):
        owner = "You" if info["user_id"] == user_id else str(info["user_id"])
        st = info["state"].value.title() if isinstance(info.get("state"), JobState) else str(info.get("state", "running")).title()
        elapsed = format_duration_sec(time.monotonic() - info["started_at"])
        rows.append((f"#{idx} {owner}", f"{st} • {info['quality'].upper()} • {elapsed}"))

    table = render_kv_table("Job", "Status", rows, max_val=26)
    text = (
        f"<b>Active Download Queue</b>\n\n"
        f"Showing {len(running)} active/queued task(s) across {MAX_CONCURRENT_DOWNLOADS} worker slots.\n\n"
        f"{table}"
    )
    return with_dev_footer(text), [[Button.inline("Refresh", data=b"menu:queue"), Button.inline(t_str(user_id, "back_home"), data=b"menu:home")]]


def format_video_card(meta: dict[str, Any]) -> str:
    stats = [f"⏱ <code>{escape(meta['duration'])}</code>"]
    if meta["views"] != "N/A":
        stats.append(f"👁 <code>{escape(meta['views'])}</code>")
    if meta["rating"]:
        stats.append(f"⭐ <code>{escape(meta['rating'])}</code>")

    details = ["  •  ".join(stats)]
    if meta["publish_date"] != "N/A":
        details.append(f"📅 <b>Date:</b> <code>{escape(meta['publish_date'])}</code>")
    if meta["actresses"]:
        details.append(f"👤 <b>Cast:</b> {escape(meta['actresses'])}")
    if meta["tags"]:
        details.append(f"🏷 <b>Tags:</b> <i>{escape(meta['tags'])}</i>")
    if meta["qualities"]:
        details.append(f"🎞 <b>Available:</b> <code>{escape(', '.join(meta['qualities']))}</code>")

    return (
        f"🎬 <b>{escape(meta['title'])}</b>\n\n"
        f"<blockquote>" + "\n".join(details) + "</blockquote>\n"
        "⬇️ <i>Choose quality to download &amp; upload:</i>" + _DEV_FOOTER
    )


def download_buttons(meta: dict[str, Any], user_id: int) -> list[list[Any]]:
    video_url = meta["url"]
    token = url_store.put(meta)
    saved = store.is_favorite(user_id, video_url)
    fav_label = "💔 Saved" if saved else "⭐ Save"

    return [
        [
            Button.inline("⚡ Best", data=f"dl:{token}:best".encode()),
            Button.inline("1080p", data=f"dl:{token}:1080".encode()),
            Button.inline("720p", data=f"dl:{token}:720".encode()),
        ],
        [
            Button.inline("480p", data=f"dl:{token}:480".encode()),
            Button.inline("360p", data=f"dl:{token}:360".encode()),
            Button.inline("🎵 MP3", data=f"dl:{token}:mp3".encode()),
        ],
        [
            Button.inline("🎞 GIF Preview", data=f"pvg:{token}".encode()),
            Button.inline("🖼 3x3 Grid", data=f"pvgrid:{token}".encode()),
            Button.inline(fav_label, data=f"fav:{token}".encode()),
        ],
        [
            Button.inline("🔍 Related Videos", data=f"rel:{token}".encode()),
            Button.url("🌐 Open on HQPorner", video_url),
        ],
    ]


async def send_details(bot: TelegramClient, chat_id: int, user_id: int, video: Any) -> None:
    u = store.user(user_id)
    want_thumb = bool(u["show_thumbnails"])
    meta = await extract_meta(video, hydrate=True, need_thumb=want_thumb)
    card = format_video_card(meta)
    buttons = download_buttons(meta, user_id) if meta["url"] else None

    if want_thumb and meta["thumb_url"]:
        caption_for_photo = card
        if len(caption_for_photo) > 1020:
            short_card = (
                f"🎬 <b>{escape(meta['title'][:220])}</b>\n\n"
                f"<blockquote>⏱ <code>{escape(meta['duration'])}</code>"
                + (f"  •  👁 <code>{escape(meta['views'])}</code>" if meta["views"] != "N/A" else "")
                + (f"\n🎞 <code>{escape(', '.join(meta['qualities']))}</code>" if meta["qualities"] else "")
                + "</blockquote>\n"
                "⬇️ <i>Choose quality to download &amp; upload:</i>"
                + _DEV_FOOTER
            )
            caption_for_photo = short_card[:1020]
        with tempfile.TemporaryDirectory(prefix="hqthumb_") as tmpdir:
            thumb_file = await run_in_io_pool(
                download_thumbnail_file, meta["thumb_url"], Path(tmpdir) / "preview.jpg"
            )
            if thumb_file is not None:
                try:
                    await send_file_compat(
                        bot,
                        chat_id,
                        str(thumb_file),
                        caption=caption_for_photo,
                        parse_mode="html",
                        buttons=buttons,
                        spoiler=bool(u["spoiler_blur"]),
                    )
                    return
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Sending preview image failed, falling back to text: %s", exc)

    await bot.send_message(chat_id, card, parse_mode="html", buttons=buttons, link_preview=True)


async def render_page_payload(page_token: str, page_idx: int, user_id: int) -> tuple[str, list[list[Any]]]:
    entry = page_store.get(page_token)
    if not entry:
        return with_dev_footer("⚠️ This list expired. Run the command again."), [[Button.inline(t_str(user_id, "back_home"), data=b"menu:home")]]

    u = store.user(user_id)
    page_size = int(u.get("page_size", DEFAULT_PAGE_SIZE))
    heading = entry["heading"]
    raw_items: list[Any] = entry["items"]
    total = len(raw_items)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page_idx = max(0, min(page_idx, total_pages - 1))

    start = page_idx * page_size
    end = min(total, start + page_size)

    hydrated_slice = await asyncio.gather(
        *(extract_meta(raw_items[i], hydrate=True, need_thumb=False) for i in range(start, end))
    )
    for offset, meta in enumerate(hydrated_slice):
        raw_items[start + offset] = meta

    default_q = u["default_quality"]
    item_lines: list[str] = []
    preview_btns: list[Any] = []
    quick_dl_btns: list[Any] = []

    for offset, meta in enumerate(hydrated_slice):
        num = start + offset + 1
        title = meta["title"][:54] + ("…" if len(meta["title"]) > 54 else "")
        sub = f"⏱ <code>{escape(meta.get('duration', 'N/A'))}</code>"
        if meta.get("views", "N/A") != "N/A":
            sub += f"  •  👁 <code>{escape(meta['views'])}</code>"
        item_lines.append(f"<b>{num:02d}.</b> {escape(title)}\n      {sub}")

        if meta.get("url"):
            token = url_store.put(meta)
            preview_btns.append(Button.inline(f"🔎 {num}", data=f"info:{token}".encode()))
            quick_dl_btns.append(Button.inline(f"⚡ {num}", data=f"dl:{token}:{default_q}".encode()))

    text = (
        f"<b>{escape(heading)}</b>\n\n"
        f"<blockquote>" + "\n\n".join(item_lines) + "</blockquote>\n"
        f"<i>🔎 Preview  •  ⚡ Quick Download (<code>{escape(default_q.upper())}</code>)</i>"
    )

    buttons: list[list[Any]] = []
    for i in range(0, len(preview_btns), 5):
        buttons.append(preview_btns[i : i + 5])
    for i in range(0, len(quick_dl_btns), 5):
        buttons.append(quick_dl_btns[i : i + 5])

    nav_row: list[Any] = []
    if page_idx > 0:
        nav_row.append(Button.inline("⬅️ Prev", data=f"pg:{page_token}:{page_idx - 1}".encode()))
    nav_row.append(Button.inline(f"📄 {page_idx + 1}/{total_pages}", data=b"noop"))
    if page_idx < total_pages - 1:
        nav_row.append(Button.inline("Next ➡️", data=f"pg:{page_token}:{page_idx + 1}".encode()))
    buttons.append(nav_row)
    sort_mode = entry.get("sort", "default")
    buttons.append([
        Button.inline(f"{'• ' if sort_mode == 'default' else ''}Default", data=f"pgsort:{page_token}:{page_idx}:default".encode()),
        Button.inline(f"{'• ' if sort_mode == 'views' else ''}👁 Views", data=f"pgsort:{page_token}:{page_idx}:views".encode()),
        Button.inline(f"{'• ' if sort_mode == 'dur' else ''}⏱ Duration", data=f"pgsort:{page_token}:{page_idx}:dur".encode()),
    ])
    if heading.startswith("🔥 Top"):
        buttons.append([
            Button.inline("🔥 Week", data=b"menu:top:week"),
            Button.inline("🏆 Month", data=b"menu:top:month"),
            Button.inline("👑 All Time", data=b"menu:top:all_time"),
        ])
    if is_admin(user_id) or store.is_vip(user_id) or store.has_active_subscription(user_id):
        buttons.append([
            Button.inline("📥 Batch Top 5 (Pro)", data=f"pgbatch:{page_token}:{page_idx}".encode()),
            Button.inline("🏠 Home", data=b"menu:home"),
        ])
    else:
        buttons.append([Button.inline("🏠 Home", data=b"menu:home")])

    return with_dev_footer(text), buttons


async def send_paginated_list(
    bot: TelegramClient,
    chat_id: int,
    user_id: int,
    heading: str,
    videos: list[Any],
    edit_msg: Any = None,
) -> None:
    if not videos:
        text = "❌ <b>No videos found.</b>"
        btns = [[Button.inline("🏠 Home", data=b"menu:home")]]
        if edit_msg:
            await safe_edit(edit_msg, text, parse_mode="html", buttons=btns)
        else:
            await bot.send_message(chat_id, text, parse_mode="html", buttons=btns)
        return

    page_token = page_store.put({"heading": heading, "items": list(videos)})
    text, buttons = await render_page_payload(page_token, 0, user_id)
    if edit_msg:
        await safe_edit(edit_msg, text, parse_mode="html", buttons=buttons, link_preview=False)
    else:
        await bot.send_message(chat_id, text, parse_mode="html", buttons=buttons, link_preview=False)


def render_settings_payload(user_id: int) -> tuple[str, list[list[Any]]]:
    u = store.user(user_id)
    q = u["default_quality"]
    auto = bool(u["auto_download"])
    as_doc = bool(u["send_as_document"])
    thumbs = bool(u["show_thumbnails"])
    spoiler = bool(u["spoiler_blur"])
    psize = int(u["page_size"])
    prefix = str(u.get("filename_prefix", "") or "")
    suffix = str(u.get("filename_suffix", "") or "")
    has_cthumb = bool(u.get("custom_thumb")) and Path(str(u.get("custom_thumb"))).exists()
    lang = str(u.get("language", "en"))

    table = render_kv_table(
        "Setting",
        "Value",
        [
            ("Quality", q.upper()),
            ("Upload Mode", "Document (Raw)" if as_doc else "Streamable Video"),
            ("Auto-Download", "Enabled" if auto else "Disabled"),
            ("Thumbnails", "Enabled" if thumbs else "Disabled"),
            ("Spoiler Cover", "Enabled" if spoiler else "Disabled"),
            ("Page Size", f"{psize} items"),
            ("Language", LANG_LABELS.get(lang, lang)),
            ("Prefix / Suffix", f"{prefix or '-'} / {suffix or '-'}"),
            ("Custom Thumb", "Saved" if has_cthumb else "Default"),
        ],
    )
    text = (
        f"{t_str(user_id, 'settings_title')}\n\n"
        "Configure default quality, upload format, language, and custom file naming.\n\n"
        f"{table}\n"
        "Commands: <code>/setprefix</code> • <code>/setsuffix</code> • <code>/setthumb</code> • <code>/rename</code>"
    )
    q_row1 = [Button.inline(f"{'• ' if q == c else ''}{c.upper()}", data=f"set:q:{c}".encode()) for c in ("best", "1080", "720")]
    q_row2 = [Button.inline(f"{'• ' if q == c else ''}{c.upper()}", data=f"set:q:{c}".encode()) for c in ("480", "360")]
    toggles_1 = [
        Button.inline(f"Auto-DL: {'ON' if auto else 'OFF'}", data=b"set:auto:toggle"),
        Button.inline(f"Mode: {'Doc' if as_doc else 'Video'}", data=b"set:doc:toggle"),
    ]
    toggles_2 = [
        Button.inline(f"Thumbs: {'ON' if thumbs else 'OFF'}", data=b"set:thumb:toggle"),
        Button.inline(f"Spoiler: {'ON' if spoiler else 'OFF'}", data=b"set:spoiler:toggle"),
    ]
    misc_row = [
        Button.inline(f"Per Page: {psize}", data=b"set:psize:next"),
        Button.inline(f"Lang: {lang.upper()}", data=b"set:lang:next"),
    ]
    clear_row = [
        Button.inline("Clear History", data=b"set:clear:hist"),
        Button.inline("Clear Favorites", data=b"set:clear:favs"),
    ]
    return with_dev_footer(text), [
        q_row1,
        q_row2,
        toggles_1,
        toggles_2,
        misc_row,
        clear_row,
        [Button.inline(t_str(user_id, "back_home"), data=b"menu:home")],
    ]


def render_stats_payload() -> tuple[str, list[list[Any]]]:
    uptime = format_duration_sec(time.monotonic() - bot_start_time)
    disk_target = Path(DOWNLOAD_DIR) if DOWNLOAD_DIR else Path(".")
    try:
        disk_target.mkdir(parents=True, exist_ok=True)
        disk = shutil.disk_usage(disk_target)
        disk_line = f"{format_bytes(disk.free)} free"
    except Exception:  # noqa: BLE001
        disk = shutil.disk_usage(".")
        disk_line = f"{format_bytes(disk.free)} free"

    cfg = store.config()
    stats = store.data.get("stats", {})
    table = render_kv_table(
        "Metric",
        "Value",
        [
            ("Database", store.backend.name),
            ("Uptime", uptime),
            ("Users", len(store.data.get("users", {}))),
            ("Workers", f"{scheduler.running_count()}/{MAX_CONCURRENT_DOWNLOADS} ({scheduler.queued_count()} q)"),
            ("Downloads", f"{int(stats.get('total_downloads', 0))} ({format_bytes(int(stats.get('total_bytes', 0)))})"),
            ("Meta Cache", f"{len(meta_cache)} items ({meta_cache.hits} hits)"),
            ("RAM Used", read_memory_usage()),
            ("Disk Free", disk_line),
            ("Daily Limit", f"{cfg['daily_download_limit'] or 'Unlimited'} / day"),
            ("Max Upload", f"{int(cfg['max_upload_mb'])} MB ({int(cfg['upload_workers'])}x)"),
            ("Peak DL / UP", f"{format_bytes(float(stats.get('peak_dl_bps', 0)))}/s • {format_bytes(float(stats.get('peak_up_bps', 0)))}/s"),
        ],
    )
    text = (
        "<b>Server Status</b>\n\n"
        "Live runtime metrics, worker pool utilization, and storage health.\n\n"
        f"{table}"
    )
    buttons = [
        [Button.inline("Refresh", data=b"menu:stats"), Button.inline("Back to Dashboard", data=b"menu:home")]
    ]
    return with_dev_footer(text), buttons


def render_history_payload(user_id: int) -> tuple[str, list[list[Any]]]:
    hist = store.user(user_id)["history"]
    if not hist:
        return (
            with_dev_footer("🕒 <b>Recent Downloads</b>\n\n<blockquote>No downloads recorded yet.</blockquote>"),
            [[Button.inline(t_str(user_id, "back_home"), data=b"menu:home")]],
        )

    lines: list[str] = []
    open_btns: list[Any] = []
    for idx, item in enumerate(hist[:8], start=1):
        t = item["title"][:46] + ("…" if len(item["title"]) > 46 else "")
        lines.append(
            f"<b>{idx:02d}.</b> {escape(t)}\n"
            f"      📦 <code>{escape(item['size'])}</code>  •  🎞 <code>{escape(item['quality'])}</code>  •  <i>{escape(item['at'])}</i>"
        )
        token = url_store.put({"title": item["title"], "url": item["url"]})
        open_btns.append(Button.inline(f"🔎 {idx}", data=f"info:{token}".encode()))

    buttons: list[list[Any]] = [open_btns[i : i + 4] for i in range(0, len(open_btns), 4)]
    buttons.append([
        Button.inline("🧹 Clear", data=b"hist:clear"),
        Button.inline("⬅️ Back to Home", data=b"menu:home"),
    ])
    text = "🕒 <b>Recent Downloads</b>\n\n<blockquote>" + "\n\n".join(lines) + "</blockquote>"
    return with_dev_footer(text), buttons




# ---------------------------------------------------------------------------
# Interactive Admin Control Panel Renderers
# ---------------------------------------------------------------------------


def _cycle_choice(choices: tuple[Any, ...], current: Any) -> Any:
    if current in choices:
        return choices[(choices.index(current) + 1) % len(choices)]
    for val in choices:
        if val > current:
            return val
    return choices[0]


def _dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for item in path.rglob("*"):
        try:
            if item.is_file():
                total += item.stat().st_size
        except OSError:
            pass
    return total


def render_admin_dashboard() -> tuple[str, list[list[Any]]]:
    cfg = store.config()
    stats = store.data.get("stats", {})
    users = store.data.get("users", {})
    banned = store.data.get("banned", [])
    vips = store.data.get("vip", [])
    active_count = scheduler.running_count() + scheduler.queued_count()
    try:
        disk = shutil.disk_usage(Path(DOWNLOAD_DIR) if DOWNLOAD_DIR else Path("."))
        disk_free = format_bytes(disk.free)
    except Exception:  # noqa: BLE001
        disk_free = "N/A"

    state_str = store.bot_mode().value
    access_str = "Whitelist Only" if cfg.get("private_mode") else "Public"
    table = render_kv_table(
        "Control",
        "Value",
        [
            ("Bot Status", state_str),
            ("Database", store.backend.name),
            ("Access Mode", access_str),
            ("Uptime", format_duration_sec(time.monotonic() - bot_start_time)),
            ("Workers", f"{scheduler.running_count()}/{MAX_CONCURRENT_DOWNLOADS} ({scheduler.queued_count()} queued)"),
            ("Users / Pro", f"{len(users)} total • {len(vips)} VIP • {len(store.active_subscribers())} Pro"),
            ("Banned", len(banned)),
            ("Stars Revenue", f"{int(stats.get('total_stars', 0))} Stars ({'ON' if cfg.get('subscriptions_enabled', True) else 'OFF'})"),
            ("RAM / Disk", f"{read_memory_usage().split(' / ')[0]} • {disk_free} free"),
            ("Limits", f"{cfg['daily_download_limit'] or '∞'}/d • {cfg['download_cooldown_sec']}s • {cfg['upload_workers']}x"),
        ],
        max_val=26,
    )
    text = (
        "<b>Admin Console</b>\n\n"
        "Manage runtime limits, user roles, active tasks, Telegram Stars revenue, and storage.\n\n"
        f"{table}"
    )
    buttons = [
        [
            Button.inline("Maintenance: ON" if cfg.get("maintenance_mode") else "Maintenance: OFF", data=b"adm:toggle:maint"),
            Button.inline("Resume Downloads" if cfg.get("downloads_paused") else "Pause Downloads", data=b"adm:toggle:pause"),
        ],
        [
            Button.inline("User Manager", data=b"adm:users:0"),
            Button.inline(f"Active Jobs ({active_count})", data=b"adm:jobs"),
        ],
        [
            Button.inline("Live Limits & Speed", data=b"adm:limits"),
            Button.inline("Access & Roles", data=b"adm:access"),
        ],
        [
            Button.inline("Subscriptions & Stars", data=b"adm:subs"),
            Button.inline("Cleanup & Storage", data=b"adm:cleanup"),
        ],
        [
            Button.inline("Backup JSON", data=b"adm:backup"),
            Button.inline("Export CSV", data=b"adm:exportcsv"),
        ],
        [
            Button.inline("Cancel All Jobs", data=b"adm:cancelall"),
            Button.inline("Refresh", data=b"adm:home"),
        ],
        [Button.inline("Back to Dashboard", data=b"menu:home")],
    ]
    return with_dev_footer(text), buttons


def _user_display_name(u: dict[str, Any], uid: int | str) -> str:
    fn = str(u.get("first_name", "") or "").strip()
    ln = str(u.get("last_name", "") or "").strip()
    full = f"{fn} {ln}".strip()
    uname = str(u.get("username", "") or "").strip()
    if full and uname:
        return f"{full} (@{uname})"
    if full:
        return full
    if uname:
        return f"@{uname}"
    return f"User {uid}"


def render_admin_users(page: int = 0) -> tuple[str, list[list[Any]]]:
    users = store.data.get("users", {})
    per_page = 8
    ranked = sorted(
        users.items(),
        key=lambda kv: (int(kv[1].get("total_downloads", 0)), kv[1].get("last_seen", "")),
        reverse=True,
    )
    total = len(ranked)
    total_pages = max(1, (total + per_page - 1) // per_page)
    page = max(0, min(page, total_pages - 1))
    chunk = ranked[page * per_page : (page + 1) * per_page]

    lines: list[str] = []
    pick_btns: list[Any] = []
    for idx, (uid_str, u) in enumerate(chunk, start=1):
        uid = int(uid_str) if uid_str.isdigit() else 0
        tier = store.user_tier(uid)
        badge = {
            UserTier.ADMIN: "👑",
            UserTier.BANNED: "🚫",
            UserTier.VIP: "💎",
            UserTier.PRO: "⭐",
        }.get(tier, "👤")
        dname = escape(_user_display_name(u, uid_str)[:30])
        lines.append(
            f"<b>{idx}.</b> {badge} <b>{dname}</b>\n"
            f"    ID: <code>{uid_str}</code> • <code>{u.get('total_downloads', 0)}</code> dl "
            f"(today: <code>{u.get('daily_count', 0)}</code>)"
        )
        pick_btns.append(Button.inline(f"{badge} {idx}", data=f"adm:user:{uid_str}:{page}".encode()))

    body = "\n".join(lines) if lines else "No users recorded yet."
    text = (
        f"<b>User Manager</b>  <code>Page {page + 1}/{total_pages}</code>  ({total} users)\n\n"
        f"<blockquote>{body}</blockquote>\n"
        "<i>Tap a number to view full Telegram profile, history, or manage roles. Or use</i> <code>/user &lt;id&gt;</code>."
    )
    buttons: list[list[Any]] = [pick_btns[i : i + 4] for i in range(0, len(pick_btns), 4)]
    nav: list[Any] = []
    if page > 0:
        nav.append(Button.inline("⬅️ Prev", data=f"adm:users:{page - 1}".encode()))
    nav.append(Button.inline(f"📄 {page + 1}/{total_pages}", data=b"noop"))
    if page + 1 < total_pages:
        nav.append(Button.inline("Next ➡️", data=f"adm:users:{page + 1}".encode()))
    buttons.append(nav)
    buttons.append([Button.inline("Back to Admin Console", data=b"adm:home")])
    return with_dev_footer(text), buttons


def render_admin_user_detail(target_uid: int, back_page: int = 0) -> tuple[str, list[list[Any]]]:
    u = store.user(target_uid)
    banned = store.is_banned(target_uid)
    vip = store.is_vip(target_uid)
    wl = store.is_whitelisted(target_uid)
    adm = is_admin(target_uid)
    daily_limit = int(store.config()["daily_download_limit"])

    fn = str(u.get("first_name", "") or "").strip()
    ln = str(u.get("last_name", "") or "").strip()
    full_name = f"{fn} {ln}".strip() or "Unknown"
    uname = str(u.get("username", "") or "").strip()
    uname_disp = f"@{uname}" if uname else "None"
    tier_val = store.user_tier(target_uid).value.upper()
    quota_str = "Unlimited" if (adm or vip or store.has_active_subscription(target_uid) or daily_limit <= 0) else f"{u['daily_count']} / {daily_limit}"

    table = render_kv_table(
        "Field",
        "Value",
        [
            ("User ID", target_uid),
            ("Name", full_name),
            ("Username", uname_disp),
            ("Tier", tier_val),
            ("Subscription", store.subscription_label(target_uid)),
            ("Whitelisted", "Yes" if wl else "No"),
            ("Daily Quota", quota_str),
            ("Total DL", u.get("total_downloads", 0)),
            ("Favs / Hist", f"{len(u.get('favorites', []))} / {len(u.get('history', []))}"),
            ("Referrals", u.get("referral_count", 0)),
            ("Language", str(u.get("language", "en")).upper()),
            ("Last Seen", u.get("last_seen", "N/A")),
        ],
        max_val=24,
    )
    text = (
        f"<b>User Profile Inspector</b>\n\n"
        f"{table}\n"
        f"<i>Send DM:</i> <code>/dm {target_uid} Hello!</code>"
    )
    profile_url = f"https://t.me/{uname}" if uname else f"tg://user?id={target_uid}"
    buttons: list[list[Any]] = [
        [
            Button.url("View Telegram Profile", profile_url),
            Button.inline("User History", data=f"adm:uhist:{target_uid}:{back_page}".encode()),
        ]
    ]
    if not adm:
        buttons.append([
            Button.inline(
                "Unban User" if banned else "Ban User",
                data=f"adm:uact:ban:{target_uid}:{back_page}".encode(),
            ),
            Button.inline(
                "Remove VIP" if vip else "Grant VIP",
                data=f"adm:uact:vip:{target_uid}:{back_page}".encode(),
            ),
        ])
        buttons.append([
            Button.inline(
                "Remove Whitelist" if wl else "Add Whitelist",
                data=f"adm:uact:wl:{target_uid}:{back_page}".encode(),
            ),
            Button.inline(
                "Reset Quota",
                data=f"adm:uact:quota:{target_uid}:{back_page}".encode(),
            ),
        ])
    else:
        buttons.append([
            Button.inline("Reset Quota", data=f"adm:uact:quota:{target_uid}:{back_page}".encode())
        ])
    buttons.append([
        Button.inline("+7d Pro", data=f"adm:uact:sub7:{target_uid}:{back_page}".encode()),
        Button.inline("+30d Pro", data=f"adm:uact:sub30:{target_uid}:{back_page}".encode()),
        Button.inline("Revoke Sub", data=f"adm:uact:unsub:{target_uid}:{back_page}".encode()),
    ])
    buttons.append([
        Button.inline("Back to Users", data=f"adm:users:{back_page}".encode()),
        Button.inline("Admin Console", data=b"adm:home"),
    ])
    return with_dev_footer(text), buttons


def render_admin_user_history(target_uid: int, back_page: int = 0) -> tuple[str, list[list[Any]]]:
    u = store.user(target_uid)
    hist = u.get("history", [])[:8]
    dname = escape(_user_display_name(u, target_uid))
    if not hist:
        text = f"<b>User History — {dname}</b> (<code>{target_uid}</code>)\n\nNo downloads recorded for this user."
    else:
        lines = [
            f"<b>{i}.</b> {escape(item['title'][:46])}\n    <code>{escape(item['size'])}</code> • <code>{escape(item['quality'])}</code> • <i>{escape(item['at'])}</i>"
            for i, item in enumerate(hist, start=1)
        ]
        text = f"<b>User History — {dname}</b> (<code>{target_uid}</code>)\n\n<blockquote>" + "\n\n".join(lines) + "</blockquote>"
    buttons = [[
        Button.inline("Back to User Profile", data=f"adm:user:{target_uid}:{back_page}".encode()),
        Button.inline("Back to Users", data=f"adm:users:{back_page}".encode()),
    ]]
    return with_dev_footer(text), buttons


def render_admin_jobs() -> tuple[str, list[list[Any]]]:
    running = [(jid, info) for jid, info in active_jobs.items() if scheduler.is_active_job(info)]
    if not running:
        text = (
            "📋 <b>Active Jobs Manager</b>\n\n"
            f"<blockquote>No active downloads running.\n"
            f"Global slots free: <code>{MAX_CONCURRENT_DOWNLOADS}/{MAX_CONCURRENT_DOWNLOADS}</code></blockquote>"
        )
        buttons = [
            [Button.inline("🔄 Refresh", data=b"adm:jobs"), Button.inline("⬅️ Admin Panel", data=b"adm:home")]
        ]
        return text, buttons

    lines: list[str] = []
    cancel_btns: list[Any] = []
    for idx, (jid, info) in enumerate(running, start=1):
        elapsed = format_duration_sec(time.monotonic() - info["started_at"])
        st = info["state"].value.title() if isinstance(info.get("state"), JobState) else str(info.get("state", "running")).title()
        prio = info.get("priority_label", "👤 Standard")
        lines.append(
            f"<b>{idx}.</b> {escape(info['label'][:42])}\n"
            f"    👤 <code>{info['user_id']}</code>  •  <code>{prio}</code>  •  <code>{st}</code>  •  🎞 <code>{escape(info['quality'].upper())}</code>  •  ⏱ <code>{elapsed}</code>"
        )
        cancel_btns.append(Button.inline(f"🛑 Cancel #{idx}", data=f"adm:kill:{jid}".encode()))

    text = (
        f"📋 <b>Active Jobs Manager</b>  <code>{len(running)}/{MAX_CONCURRENT_DOWNLOADS}</code>\n\n"
        f"<blockquote>" + "\n\n".join(lines) + "</blockquote>"
    )
    buttons: list[list[Any]] = [cancel_btns[i : i + 3] for i in range(0, len(cancel_btns), 3)]
    buttons.append([
        Button.inline("🛑 Cancel All", data=b"adm:cancelall"),
        Button.inline("🔄 Refresh", data=b"adm:jobs"),
    ])
    buttons.append([Button.inline("⬅️ Admin Panel", data=b"adm:home")])
    return with_dev_footer(text), buttons


def render_admin_limits() -> tuple[str, list[list[Any]]]:
    cfg = store.config()
    daily_txt = "∞ (Unlimited)" if int(cfg["daily_download_limit"]) <= 0 else f"{int(cfg['daily_download_limit'])}/day"
    text = (
        "🎛 <b>Live Limits &amp; Upload Speed</b>\n\n"
        "<blockquote>"
        "Changes apply <b>immediately</b> without restarting and are saved automatically.\n\n"
        f"📅 <b>Daily Quota:</b> <code>{daily_txt}</code>\n"
        f"⏱ <b>Download Cooldown:</b> <code>{int(cfg['download_cooldown_sec'])}s</code>\n"
        f"⚡ <b>Command Cooldown:</b> <code>{cfg['command_cooldown_sec']:g}s</code>\n"
        f"🔢 <b>Per-User Slots:</b> <code>{int(cfg['max_user_concurrent'])}</code>\n"
        f"📦 <b>Max Upload Size:</b> <code>{int(cfg['max_upload_mb'])} MB</code>\n"
        f"🚀 <b>Parallel Upload Workers:</b> <code>{int(cfg['upload_workers'])}</code>"
        "</blockquote>\n"
        "<i>Tip: Use</i> <code>/setlimit daily 25</code> <i>for custom values.</i>"
    )
    buttons = [
        [
            Button.inline(f"📅 Daily: {cfg['daily_download_limit'] or '∞'}", data=b"adm:lim:daily"),
            Button.inline(f"⏱ DL CD: {int(cfg['download_cooldown_sec'])}s", data=b"adm:lim:dlcd"),
        ],
        [
            Button.inline(f"⚡ Cmd CD: {cfg['command_cooldown_sec']:g}s", data=b"adm:lim:cmdcd"),
            Button.inline(f"🔢 Slots: {int(cfg['max_user_concurrent'])}", data=b"adm:lim:slots"),
        ],
        [
            Button.inline(f"📦 Max MB: {int(cfg['max_upload_mb'])}", data=b"adm:lim:maxmb"),
            Button.inline(f"🚀 Workers: {int(cfg['upload_workers'])}", data=b"adm:lim:workers"),
        ],
        [
            Button.inline("♻️ Reset Defaults", data=b"adm:lim:reset"),
            Button.inline("⬅️ Admin Panel", data=b"adm:home"),
        ],
    ]
    return with_dev_footer(text), buttons


def render_admin_access() -> tuple[str, list[list[Any]]]:
    cfg = store.config()
    priv = bool(cfg.get("private_mode"))
    fsub_ch = str(cfg.get("force_sub_channel") or "").strip()
    fsub_on = bool(cfg.get("force_sub_enabled", bool(fsub_ch))) and bool(fsub_ch)
    wl_ids = sorted(store.whitelist_ids())
    vips = store.data.get("vip", [])
    banned = store.data.get("banned", [])

    table = render_kv_table(
        "Control",
        "Value",
        [
            ("Access Mode", "Whitelist Only" if priv else "Public"),
            ("Force-Subscribe", f"ON ({fsub_ch})" if fsub_on else (f"PAUSED ({fsub_ch})" if fsub_ch else "Not Set")),
            ("Log Channel", cfg.get("log_channel_id") or "OFF"),
            ("Admins / VIP", f"{len(ADMIN_USER_IDS)} / {len(vips)}"),
            ("Whitelisted", len(wl_ids)),
            ("Banned Users", len(banned)),
        ],
        max_val=26,
    )
    text = (
        "<b>Access Control &amp; Force-Subscribe</b>\n\n"
        f"{table}\n"
        "Commands: <code>/setforcesub @channel</code> • <code>/setlogchannel -100...</code> • <code>/user &lt;id&gt;</code> • <code>/dm &lt;id&gt; &lt;msg&gt;</code>"
    )
    buttons = [
        [
            Button.inline("Force-Sub: ON" if fsub_on else "Force-Sub: OFF", data=b"adm:toggle:fsub"),
            Button.inline("Clear FSub Cache", data=b"adm:fsubclear"),
        ],
        [
            Button.inline(
                "Switch to Public Mode" if priv else "Switch to Whitelist-Only",
                data=b"adm:toggle:priv",
            )
        ],
        [
            Button.inline("Open User Manager", data=b"adm:users:0"),
            Button.inline("Admin Console", data=b"adm:home"),
        ],
    ]
    return with_dev_footer(text), buttons


def render_admin_cleanup() -> tuple[str, list[list[Any]]]:
    dl_dir = Path(DOWNLOAD_DIR) if DOWNLOAD_DIR else None
    temp_size = format_bytes(_dir_size_bytes(dl_dir)) if dl_dir else "System /tmp"
    try:
        disk = shutil.disk_usage(dl_dir if dl_dir else Path("."))
        disk_free = format_bytes(disk.free)
    except Exception:  # noqa: BLE001
        disk_free = "N/A"
    text = (
        "🧹 <b>Cleanup &amp; Storage</b>\n\n"
        "<blockquote>"
        f"💾 <b>Disk Free:</b> <code>{disk_free}</code>\n"
        f"📁 <b>Download Dir:</b> <code>{temp_size}</code>\n"
        f"🧠 <b>URL Cache:</b> <code>{len(url_store)}</code>  •  "
        f"<b>Page Cache:</b> <code>{len(page_store)}</code>\n"
        f"🗄 <b>Data File:</b> <code>{escape(str(DATA_FILE))}</code> "
        f"(<code>{format_bytes(DATA_FILE.stat().st_size) if DATA_FILE.exists() else '0 B'}</code>)"
        "</blockquote>"
    )
    buttons = [
        [
            Button.inline("🗑 Clean Temp Files", data=b"adm:clean:tmp"),
            Button.inline("🧹 Clear Caches", data=b"adm:clean:cache"),
        ],
        [
            Button.inline("🔄 Reset All Daily Quotas", data=b"adm:clean:quotas"),
            Button.inline("📤 Backup JSON", data=b"adm:backup"),
        ],
        [
            Button.inline("🔄 Refresh", data=b"adm:cleanup"),
            Button.inline("⬅️ Admin Panel", data=b"adm:home"),
        ],
    ]
    return with_dev_footer(text), buttons




# ---------------------------------------------------------------------------
# Telegram Stars (XTR) Subscription Store & Helpers
# ---------------------------------------------------------------------------


def build_stars_invoice(plan: dict[str, Any], user_id: int) -> tl_types.InputMediaInvoice:
    """Build a native Telegram Stars (currency='XTR') invoice for Telethon."""
    days_label = "Lifetime Access" if plan["days"] <= 0 else f"{plan['days']} Days Access"
    nonce = generate_random_long() & 0xFFFFFFFF
    payload = f"sub:{plan['id']}:{user_id}:{nonce:x}"
    invoice = tl_types.Invoice(
        currency="XTR",
        prices=[tl_types.LabeledPrice(label=plan["name"], amount=int(plan["stars"]))],
        test=False,
    )
    return tl_types.InputMediaInvoice(
        title=f"{plan['name']} ({days_label})",
        description=(
            f"Unlock unlimited daily downloads, zero cooldowns, and up to {SUBSCRIBER_MAX_CONCURRENT} "
            f"simultaneous downloads. Instant activation via Telegram Stars."
        ),
        invoice=invoice,
        payload=payload.encode("utf-8"),
        provider="",
        provider_data=tl_types.DataJSON("{}"),
        start_param=f"sub_{plan['id']}",
    )


async def refund_stars_charge(bot: TelegramClient, user_id: int, charge_id: str) -> tuple[bool, str]:
    """Refund a Telegram Stars payment using MTProto RefundStarsChargeRequest with Bot API fallback."""
    req_cls = getattr(tl_functions.payments, "RefundStarsChargeRequest", None)
    if req_cls is not None:
        try:
            input_user = await bot.get_input_entity(user_id)
            await bot(req_cls(user_id=input_user, charge_id=charge_id))
            return True, "Refunded via Telegram MTProto."
        except Exception as exc:  # noqa: BLE001
            logger.warning("MTProto RefundStarsChargeRequest failed, trying Bot API fallback: %s", exc)

    def _bot_api_refund() -> tuple[bool, str]:
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/refundStarPayment"
        body = json.dumps({"user_id": int(user_id), "telegram_payment_charge_id": charge_id}).encode("utf-8")
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                if data.get("ok"):
                    return True, "Refunded via Telegram Bot API."
                return False, str(data.get("description", "Refund rejected by Telegram."))
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)

    return await run_in_io_pool(_bot_api_refund)


def render_subscription_store(user_id: int) -> tuple[str, list[list[Any]]]:
    cfg = store.config()
    enabled = bool(cfg.get("subscriptions_enabled", True))
    current_status = store.subscription_label(user_id)
    plans = store.all_plans()

    rows: list[tuple[str, Any]] = [("Current Plan", current_status)]
    buy_rows: list[list[Any]] = []
    for p in plans:
        dur = "Permanent" if p["days"] <= 0 else f"{p['days']} days"
        clean_name = p["name"].split(" ", 1)[-1] if " " in p["name"] else p["name"]
        rows.append((clean_name, f"{p['stars']} Stars ({dur})"))
        if enabled:
            buy_rows.append([Button.inline(f"Buy {clean_name} — {p['stars']} Stars", data=f"sub:buy:{p['id']}".encode())])

    table = render_kv_table("Plan", "Price & Duration", rows, max_val=24)
    note = (
        "Includes unlimited daily downloads, zero cooldowns, priority queue, /clip, and batch queueing. Renewals stack automatically."
        if enabled
        else "Purchases are currently paused by an administrator."
    )
    text = (
        "<b>Pro Subscriptions</b>\n\n"
        f"{note}\n\n"
        f"{table}"
    )
    buttons = buy_rows + [
        [Button.inline("Account Settings", data=b"menu:profile"), Button.inline(t_str(user_id, "back_home"), data=b"menu:home")]
    ]
    return with_dev_footer(text), buttons


def render_admin_subs_dashboard() -> tuple[str, list[list[Any]]]:
    cfg = store.config()
    enabled = bool(cfg.get("subscriptions_enabled", True))
    active_subs = store.active_subscribers()
    payments = store.data.get("payments", [])
    total_stars = int(store.data.get("stats", {}).get("total_stars", 0))
    refunded_cnt = sum(1 for p in payments if p.get("refunded"))

    plan_summary = " • ".join(f"{p['id'].title()}: <code>{p['stars']}⭐</code>" for p in store.all_plans())
    text = (
        "⭐ <b>Subscriptions &amp; Telegram Stars</b>\n\n"
        "<blockquote>"
        f"🛒 <b>Stars Store:</b> <code>{'🟢 Enabled' if enabled else '🔴 Disabled'}</code>\n"
        f"💰 <b>Net Revenue:</b> <code>{total_stars} ⭐</code>\n"
        f"💎 <b>Active Subscribers:</b> <code>{len(active_subs)}</code>\n"
        f"🧾 <b>Payments:</b> <code>{len(payments)}</code> (<code>{refunded_cnt}</code> refunded)\n"
        f"🏷 <b>Prices:</b> {plan_summary}\n\n"
        "<b>Commands:</b> <code>/grant &lt;id&gt; &lt;days|lifetime&gt;</code> • "
        "<code>/revoke &lt;id&gt;</code> • <code>/setprice &lt;plan&gt; &lt;stars&gt;</code> • "
        "<code>/refund &lt;charge_id&gt;</code>"
        "</blockquote>"
    )
    buttons = [
        [
            Button.inline("🔴 Disable Store" if enabled else "🟢 Enable Store", data=b"adm:subs:toggle"),
            Button.inline("💰 Edit Prices", data=b"adm:subs:prices"),
        ],
        [
            Button.inline("🧾 Recent Payments", data=b"adm:subs:txns"),
            Button.inline(f"💎 Subscribers ({len(active_subs)})", data=b"adm:subs:list"),
        ],
        [
            Button.inline("🔄 Refresh", data=b"adm:subs"),
            Button.inline("⬅️ Admin Panel", data=b"adm:home"),
        ],
    ]
    return with_dev_footer(text), buttons


def render_admin_sub_prices() -> tuple[str, list[list[Any]]]:
    plans = store.all_plans()
    lines = [
        f"• <b>{escape(p['name'])}</b> (<code>{p['id']}</code>): <code>{p['stars']} ⭐</code>"
        for p in plans
    ]
    text = (
        "💰 <b>Edit Telegram Stars Plan Prices</b>\n\n"
        "<blockquote>"
        + "\n".join(lines)
        + "\n\n<i>Tap a plan to cycle its Star price, or run</i> <code>/setprice monthly 200</code>."
        "</blockquote>"
    )
    buttons = [
        [
            Button.inline(f"⚡ Weekly: {store.plan_info('weekly')['stars']} ⭐", data=b"adm:subp:weekly"),  # type: ignore[index]
            Button.inline(f"💎 Monthly: {store.plan_info('monthly')['stars']} ⭐", data=b"adm:subp:monthly"),  # type: ignore[index]
        ],
        [
            Button.inline(f"👑 Quarterly: {store.plan_info('quarterly')['stars']} ⭐", data=b"adm:subp:quarterly"),  # type: ignore[index]
            Button.inline(f"♾️ Lifetime: {store.plan_info('lifetime')['stars']} ⭐", data=b"adm:subp:lifetime"),  # type: ignore[index]
        ],
        [
            Button.inline("♻️ Reset Default Prices", data=b"adm:subp:reset"),
            Button.inline("⬅️ Subscriptions", data=b"adm:subs"),
        ],
    ]
    return with_dev_footer(text), buttons


def render_admin_sub_txns() -> tuple[str, list[list[Any]]]:
    payments = store.data.get("payments", [])[:8]
    if not payments:
        return (
            with_dev_footer("🧾 <b>Recent Stars Payments</b>\n\n<blockquote>No Telegram Stars payments recorded yet.</blockquote>"),
            [[Button.inline("⬅️ Subscriptions", data=b"adm:subs")]],
        )

    lines: list[str] = []
    refund_btns: list[Any] = []
    for idx, txn in enumerate(payments, start=1):
        status_icon = "↩️ Refunded" if txn.get("refunded") else "✅ Paid"
        cid_short = str(txn.get("charge_id", ""))[:14]
        lines.append(
            f"<b>{idx}.</b> {status_icon} • <code>{txn['stars']} ⭐</code> • "
            f"👤 <code>{txn['user_id']}</code>\n"
            f"    {escape(txn.get('plan_name', txn.get('plan_id', '')))} • <i>{escape(txn.get('paid_at', ''))}</i>\n"
            f"    ID: <code>{escape(cid_short)}…</code>"
        )
        if not txn.get("refunded") and txn.get("charge_id"):
            refund_btns.append(Button.inline(f"↩️ Refund #{idx}", data=f"adm:subref:{idx - 1}".encode()))

    text = "🧾 <b>Recent Stars Payments</b>\n\n<blockquote>" + "\n\n".join(lines) + "</blockquote>"
    buttons: list[list[Any]] = [refund_btns[i : i + 3] for i in range(0, len(refund_btns), 3)]
    buttons.append([Button.inline("🔄 Refresh", data=b"adm:subs:txns"), Button.inline("⬅️ Subscriptions", data=b"adm:subs")])
    return with_dev_footer(text), buttons


def render_admin_sub_list() -> tuple[str, list[list[Any]]]:
    subs = store.active_subscribers()[:15]
    if not subs:
        return (
            with_dev_footer("💎 <b>Active Subscribers</b>\n\n<blockquote>No active Pro subscribers right now.</blockquote>"),
            [[Button.inline("⬅️ Subscriptions", data=b"adm:subs")]],
        )
    lines = []
    for idx, (uid, _sub) in enumerate(subs, start=1):
        lines.append(f"<b>{idx}.</b> <code>{uid}</code> — <code>{escape(store.subscription_label(uid))}</code>")
    text = f"💎 <b>Active Subscribers ({len(subs)})</b>\n\n<blockquote>" + "\n".join(lines) + "</blockquote>"
    return with_dev_footer(text), [[Button.inline("🔄 Refresh", data=b"adm:subs:list"), Button.inline("⬅️ Subscriptions", data=b"adm:subs")]]


# ---------------------------------------------------------------------------
# Fetchers & Download Job
# ---------------------------------------------------------------------------


def get_client_method(*names: str) -> Any:
    for name in names:
        fn = getattr(api_client, name, None)
        if callable(fn):
            return fn
    raise RuntimeError(f"None of {names} is available on hqporner_api.Client.")


async def fetch_category(bot: TelegramClient, chat_id: int, user_id: int, category: str) -> None:
    msg = await bot.send_message(chat_id, f"⏳ Loading category <code>{escape(category)}</code>…", parse_mode="html")
    try:
        fn = get_client_method("get_videos_by_category", "get_category")
        videos = await collect_videos(fn(category), MAX_FETCH_RESULTS)
        await send_paginated_list(bot, chat_id, user_id, f"📂 Category • {category}", videos, edit_msg=msg)
    except Exception as exc:  # noqa: BLE001
        await safe_edit(msg, f"❌ Failed to fetch category: <code>{escape(str(exc))}</code>", parse_mode="html")


async def fetch_actress(bot: TelegramClient, chat_id: int, user_id: int, actress: str) -> None:
    msg = await bot.send_message(chat_id, f"⏳ Loading <code>{escape(actress)}</code>…", parse_mode="html")
    try:
        fn = get_client_method("get_videos_by_actress", "get_actress")
        videos = await collect_videos(fn(actress), MAX_FETCH_RESULTS)
        await send_paginated_list(bot, chat_id, user_id, f"👤 Cast • {actress}", videos, edit_msg=msg)
    except Exception as exc:  # noqa: BLE001
        await safe_edit(msg, f"❌ Failed to fetch actress videos: <code>{escape(str(exc))}</code>", parse_mode="html")


async def fetch_brazzers(bot: TelegramClient, chat_id: int, user_id: int, edit_msg: Any = None) -> None:
    msg = edit_msg or await bot.send_message(chat_id, "⏳ Loading Brazzers videos…")
    if edit_msg:
        await safe_edit(msg, "⏳ Loading Brazzers videos…")
    try:
        fn = get_client_method("get_brazzers_videos", "get_brazzers")
        videos = await collect_videos(fn(), MAX_FETCH_RESULTS)
        await send_paginated_list(bot, chat_id, user_id, "💎 Brazzers", videos, edit_msg=msg)
    except Exception as exc:  # noqa: BLE001
        await safe_edit(msg, f"❌ Failed to fetch Brazzers: <code>{escape(str(exc))}</code>", parse_mode="html")


class PriorityDownloadScheduler:
    """Priority-tiered async worker pool: Admin (0) > VIP/Pro (1) > Standard (2)."""

    def __init__(self, max_workers: int, max_queue_size: int) -> None:
        self.max_workers = max(1, max_workers)
        self.max_queue_size = max(5, max_queue_size)
        self._queue: asyncio.PriorityQueue[tuple[int, int, str]] | None = None
        self._seq = 0
        self._workers: list[asyncio.Task[None]] = []
        self._running = False

    def reset_queue(self) -> None:
        self._queue = asyncio.PriorityQueue(maxsize=self.max_queue_size)

    def _ensure_queue(self) -> asyncio.PriorityQueue[tuple[int, int, str]]:
        if self._queue is None:
            self._queue = asyncio.PriorityQueue(maxsize=self.max_queue_size)
        return self._queue

    def priority_for(self, user_id: int) -> tuple[int, str]:
        if is_admin(user_id):
            return 0, "👑 Admin"
        if store.is_vip(user_id) or store.has_active_subscription(user_id):
            return 1, "💎 Pro"
        return 2, "👤 Standard"

    def is_active_job(self, job: dict[str, Any] | None) -> bool:
        if not job:
            return False
        return job.get("state") not in TERMINAL_JOB_STATES and not job["task"].done()

    def transition(self, job_id: str, to_state: JobState) -> bool:
        job = active_jobs.get(job_id)
        if not job:
            return False
        cur = job.get("state", JobState.QUEUED)
        if not isinstance(cur, JobState):
            try:
                cur = JobState(str(cur))
            except ValueError:
                return False
        if to_state not in ALLOWED_JOB_TRANSITIONS.get(cur, frozenset()):
            logger.debug("Blocked invalid job transition %s: %s -> %s", job_id, cur.value, to_state.value)
            return False
        job["state"] = to_state
        if to_state in TERMINAL_JOB_STATES:
            ready_ev: asyncio.Event | None = job.get("ready_event")
            done_ev: asyncio.Event | None = job.get("done_event")
            if ready_ev is not None:
                ready_ev.set()
            if done_ev is not None:
                done_ev.set()
        return True

    def queued_count(self) -> int:
        return sum(1 for j in active_jobs.values() if j.get("state") == JobState.QUEUED and self.is_active_job(j))

    def running_count(self) -> int:
        return sum(1 for j in active_jobs.values() if j.get("state") in {JobState.DOWNLOADING, JobState.UPLOADING} and self.is_active_job(j))

    def cancel_job(self, job_id: str) -> bool:
        job = active_jobs.get(job_id)
        if not self.is_active_job(job):
            return False
        self.transition(job_id, JobState.CANCELLED)
        job["task"].cancel()
        return True

    def cancel_all(self) -> int:
        count = 0
        for jid in list(active_jobs.keys()):
            if self.cancel_job(jid):
                count += 1
        return count

    def start(self) -> None:
        if self._running:
            return
        self._ensure_queue()
        self._running = True
        for idx in range(self.max_workers):
            self._workers.append(asyncio.create_task(self._worker_loop(idx), name=f"dl_worker_{idx}"))
        logger.info("PriorityDownloadScheduler started (%d workers, max_queue=%d)", self.max_workers, self.max_queue_size)

    async def stop(self) -> None:
        self._running = False
        self.cancel_all()
        for w in self._workers:
            w.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()

    def enqueue(self, job_id: str, user_id: int) -> tuple[int, str] | None:
        q = self._ensure_queue()
        if q.full():
            return None
        tier, tier_label = self.priority_for(user_id)
        self._seq += 1
        q.put_nowait((tier, self._seq, job_id))
        return tier, tier_label

    async def _worker_loop(self, worker_id: int) -> None:
        q = self._ensure_queue()
        while self._running:
            try:
                _tier, _seq, job_id = await q.get()
            except asyncio.CancelledError:
                break
            try:
                job = active_jobs.get(job_id)
                if not self.is_active_job(job):
                    continue
                ready_ev: asyncio.Event | None = job.get("ready_event")
                done_ev: asyncio.Event | None = job.get("done_event")
                if ready_ev is not None:
                    ready_ev.set()
                if done_ev is not None:
                    await done_ev.wait()
            except asyncio.CancelledError:
                break
            except Exception as exc:  # noqa: BLE001
                logger.exception("Worker %d error on job %s: %s", worker_id, job_id, exc)
            finally:
                q.task_done()


scheduler = PriorityDownloadScheduler(MAX_CONCURRENT_DOWNLOADS, MAX_QUEUE_SIZE)


def spawn_download(
    bot: TelegramClient,
    chat_id: int,
    user_id: int,
    url: str,
    quality: str,
    label: str,
    custom_name: str | None = None,
    clip_range: tuple[str, str] | None = None,
) -> str | None:
    """Validate rate limits & enqueue a priority-tracked download task. Returns error HTML or None."""
    norm = normalize_url(url)
    for job in active_jobs.values():
        if not job["task"].done() and job["user_id"] == user_id and job.get("url") == norm:
            return "⏳ This video is already downloading for you."

    err = rate_limiter.check_download(user_id)
    if err:
        return err

    job_id = f"j{int(time.time() * 1000) % 1000000}_{user_id % 1000}"
    enq = scheduler.enqueue(job_id, user_id)
    if enq is None:
        return f"🚦 Server queue is currently full (<code>{MAX_QUEUE_SIZE}</code> jobs). Please try again in a minute."

    tier, tier_label = enq
    ready_event = asyncio.Event()
    done_event = asyncio.Event()
    task = asyncio.create_task(
        run_download_job(
            bot, chat_id, user_id, norm, quality, job_id, ready_event, done_event,
            custom_name=custom_name, clip_range=clip_range,
        )
    )
    active_jobs[job_id] = {
        "task": task,
        "user_id": user_id,
        "url": norm,
        "quality": quality,
        "label": label or title_from_url_slug(norm),
        "started_at": time.monotonic(),
        "state": JobState.QUEUED,
        "priority": tier,
        "priority_label": tier_label,
        "ready_event": ready_event,
        "done_event": done_event,
    }
    return None


async def handle_site_url(
    bot: TelegramClient,
    chat_id: int,
    user_id: int,
    raw_url: str,
    force_preview: bool = False,
) -> None:
    url = normalize_url(raw_url)
    path = urlparse(url).path.strip("/")
    if path.startswith("category/"):
        slug = path.split("/", 1)[1].strip("/")
        if slug:
            await fetch_category(bot, chat_id, user_id, slug)
            return
    if path.startswith("actress/"):
        slug = path.split("/", 1)[1].strip("/")
        if slug:
            await fetch_actress(bot, chat_id, user_id, slug)
            return

    u = store.user(user_id)
    if u.get("auto_download") and not force_preview:
        err = spawn_download(bot, chat_id, user_id, url, u["default_quality"], title_from_url_slug(url))
        if err:
            await bot.send_message(chat_id, err, parse_mode="html")
        return

    msg = await bot.send_message(chat_id, "⏳ <b>Loading preview &amp; details…</b>", parse_mode="html")
    try:
        video = await api_client.get_video(url)
        await msg.delete()
        await send_details(bot, chat_id, user_id, video)
    except Exception as exc:  # noqa: BLE001
        logger.exception("Failed to fetch video %s", url)
        await safe_edit(msg, f"❌ Failed to fetch video: <code>{escape(str(exc))}</code>", parse_mode="html")


async def run_download_job(
    bot: TelegramClient,
    chat_id: int,
    user_id: int,
    url: str,
    quality: str,
    job_id: str,
    ready_event: asyncio.Event | None = None,
    done_event: asyncio.Event | None = None,
    custom_name: str | None = None,
    clip_range: tuple[str, str] | None = None,
) -> None:
    u = store.user(user_id)
    job_meta = active_jobs.get(job_id, {})
    tier_lbl = job_meta.get("priority_label", "Standard")
    q_label = job_meta.get("label", title_from_url_slug(url))[:44]
    q_pos = scheduler.queued_count()
    cancel_btn = [[Button.inline("Cancel Task", data=f"cancel:{job_id}".encode())]]
    status = await bot.send_message(
        chat_id,
        render_job_status_template(
            "🕒 Task Queued",
            q_label,
            [
                ("Status", f"🟡 Queued (Pos ~{max(1, q_pos)})"),
                ("Quality", quality.upper()),
                ("Priority", tier_lbl),
                ("Upload Mode", "Document" if u["send_as_document"] else "Video"),
            ],
        ),
        parse_mode="html",
        buttons=cancel_btn,
        link_preview=False,
    )

    try:
        if ready_event is not None:
            await ready_event.wait()
        scheduler.transition(job_id, JobState.DOWNLOADING)
        norm_url = normalize_url(url)
        as_doc_pref = bool(u["send_as_document"])
        has_custom_fn = bool(custom_name or u.get("filename_prefix") or u.get("filename_suffix"))
        has_custom_thumb = bool(u.get("custom_thumb")) and Path(str(u.get("custom_thumb"))).exists()
        cache_key = f"{norm_url}|{quality}|{'doc' if as_doc_pref else 'vid'}"
        if not clip_range and not has_custom_fn and not has_custom_thumb:
            cached_m = store.get_cached_media(cache_key)
            if cached_m:
                try:
                    cached_msg = await bot.get_messages(cached_m["chat_id"], ids=cached_m["msg_id"])
                    if cached_msg and cached_msg.media:
                        await safe_edit(
                            status,
                            render_job_status_template(
                                "⚡ Instant Cache Hit",
                                cached_m.get("title", "Video")[:44],
                                [
                                    ("Status", "🟢 Sending (<1s)"),
                                    ("Quality", quality.upper()),
                                    ("Size", format_bytes(int(cached_m.get("size", 0)))),
                                ],
                            ),
                            parse_mode="html",
                        )
                        await send_file_compat(
                            bot,
                            chat_id,
                            cached_msg.media,
                            caption=f"🎬 <b>{escape(cached_m.get('title', 'Video')[:400])}</b>\n<blockquote>⚡ <code>Instant Cache</code>  •  🎞 <code>{escape(quality.upper())}</code></blockquote>",
                            parse_mode="html",
                            force_document=as_doc_pref,
                            supports_streaming=not as_doc_pref,
                            spoiler=bool(u["spoiler_blur"]) and not as_doc_pref,
                        )
                        store.record_download(user_id, cached_m.get("title", "Video"), norm_url, quality, int(cached_m.get("size", 0)))
                        await status.delete()
                        return
                except Exception as cache_exc:  # noqa: BLE001
                    logger.debug("Media cache miss/deleted (%s), falling back to download", cache_exc)

        async with _get_sem(download_semaphore, MAX_CONCURRENT_DOWNLOADS):
            async with _get_sem(api_semaphore, API_CONCURRENCY):
                video = await asyncio.wait_for(api_client.get_video(norm_url), timeout=45)
            meta = await asyncio.wait_for(extract_meta(video, hydrate=True, need_thumb=True), timeout=45)
            title = meta["title"]
            if job_id in active_jobs:
                active_jobs[job_id]["label"] = title
            short_title = title[:52] + ("…" if len(title) > 52 else "")

            if DOWNLOAD_DIR:
                Path(DOWNLOAD_DIR).mkdir(parents=True, exist_ok=True)

            with tempfile.TemporaryDirectory(prefix="hqbot_", dir=DOWNLOAD_DIR) as tmpdir:
                tmp_path = Path(tmpdir)
                dl_start = time.monotonic()
                stop_poll = asyncio.Event()
                dl_meta_state: dict[str, int] = {"total": 0, "done": 0}

                def _dl_cb(*cb_args: Any, **cb_kwargs: Any) -> None:
                    # Support (pos, total) or (bytes,) callback signatures from hqporner_api
                    if len(cb_args) >= 2 and isinstance(cb_args[0], (int, float)) and isinstance(cb_args[1], (int, float)):
                        dl_meta_state["done"] = int(cb_args[0])
                        if int(cb_args[1]) > 0:
                            dl_meta_state["total"] = int(cb_args[1])
                    elif len(cb_args) == 1 and isinstance(cb_args[0], (int, float)):
                        dl_meta_state["done"] = int(cb_args[0])

                async def poll_download_progress() -> None:
                    tick = 0
                    prev_bytes = 0
                    prev_time = dl_start
                    while not stop_poll.is_set():
                        await asyncio.sleep(0.8 if tick == 0 else 2.0)
                        if stop_poll.is_set():
                            break
                        tick += 1
                        disk_bytes = dir_total_bytes(tmp_path)
                        cur_bytes = max(disk_bytes, dl_meta_state["done"])
                        total_dl = dl_meta_state["total"]
                        now = time.monotonic()
                        elapsed = max(0.1, now - dl_start)
                        dt = max(0.1, now - prev_time)
                        inst_speed = max(0.0, (cur_bytes - prev_bytes) / dt)
                        avg_speed = cur_bytes / elapsed
                        speed = inst_speed if inst_speed > 0 else avg_speed
                        prev_bytes, prev_time = cur_bytes, now

                        spin = SPINNER_FRAMES[tick % len(SPINNER_FRAMES)]
                        badge = DL_ANIM_BADGES[tick % len(DL_ANIM_BADGES)]
                        if total_dl > 0 and cur_bytes <= total_dl:
                            pct = min(100.0, cur_bytes / total_dl * 100.0)
                            eta_s = ((total_dl - cur_bytes) / speed) if speed > 0 else 0.0
                            bar = render_bar(pct)
                            dl_str = f"{format_bytes(cur_bytes)} / {format_bytes(total_dl)}"
                            eta_str = format_duration_sec(eta_s)
                            bar_lbl = f"{bar}  {pct:4.1f}% • {format_bytes(speed)}/s"
                            title_hdr = f"{badge} {spin} Downloading • {pct:4.1f}%"
                        else:
                            bar = render_pulse_bar(tick)
                            dl_str = format_bytes(cur_bytes)
                            eta_str = "Calculating…"
                            bar_lbl = f"{bar}  {format_bytes(speed)}/s"
                            title_hdr = f"{badge} {spin} Downloading Media"

                        text = render_job_status_template(
                            title_hdr,
                            short_title,
                            [
                                ("Downloaded", dl_str),
                                ("Speed", f"{format_bytes(speed)}/s (avg {format_bytes(avg_speed)}/s)"),
                                ("Elapsed", format_duration_sec(elapsed)),
                                ("ETA", eta_str),
                                ("Quality", quality.upper()),
                            ],
                            bar_line=bar_lbl,
                        )
                        await safe_edit(status, text, parse_mode="html", buttons=cancel_btn)

                await safe_edit(
                    status,
                    render_job_status_template(
                        "🔵 ⠋ Starting Download",
                        short_title,
                        [
                            ("Status", "Connecting…"),
                            ("Quality", quality.upper()),
                            ("Priority", tier_lbl),
                        ],
                    ),
                    parse_mode="html",
                    buttons=cancel_btn,
                )

                poller = asyncio.create_task(poll_download_progress())
                try:
                    dl_q = "best" if quality == "mp3" else quality
                    fast_file = await asyncio.wait_for(
                        parallel_download_video(video, dl_q, tmp_path, norm_url, size_holder=dl_meta_state),
                        timeout=DOWNLOAD_TIMEOUT_SEC,
                    )
                    if fast_file is None:
                        cfg_kwargs: dict[str, Any] = {"quality": dl_q, "path": tmpdir}
                        try:
                            sig = inspect.signature(DownloadConfigRAW)
                            if "callback" in sig.parameters:
                                cfg_kwargs["callback"] = _dl_cb
                            elif "progress_callback" in sig.parameters:
                                cfg_kwargs["progress_callback"] = _dl_cb
                        except Exception:  # noqa: BLE001
                            pass
                        config = DownloadConfigRAW(**cfg_kwargs)
                        await asyncio.wait_for(video.download(config), timeout=DOWNLOAD_TIMEOUT_SEC)
                finally:
                    stop_poll.set()
                    poller.cancel()
                    try:
                        await poller
                    except asyncio.CancelledError:
                        pass

                dl_elapsed = max(0.1, time.monotonic() - dl_start)
                file_path = find_video_file(tmp_path)
                if file_path is None:
                    await safe_edit(status, "❌ Download finished, but no video file was found.")
                    return

                file_bytes = file_path.stat().st_size
                size_mb = file_bytes / (1024 * 1024)
                dl_avg_speed = file_bytes / dl_elapsed

                # Fetch subtitles if available & attach/embed (for video mode)
                sub_srt: Path | None = None
                sub_embedded = False
                if quality != "mp3":
                    sub_srt = await run_in_io_pool(fetch_subtitles_sync, norm_url, tmp_path)
                    if sub_srt is not None:
                        file_path, sub_embedded = await run_in_io_pool(embed_subtitles_sync, file_path, sub_srt)
                        file_bytes = file_path.stat().st_size
                        size_mb = file_bytes / (1024 * 1024)

                wm_text = str(u.get("watermark", "") or "").strip()
                if wm_text and quality != "mp3":
                    await safe_edit(
                        status,
                        render_job_status_template(
                            "🎨 Applying Watermark",
                            short_title,
                            [("Status", "Rendering overlay"), ("Text", wm_text[:24])],
                        ),
                        parse_mode="html",
                        buttons=cancel_btn,
                    )
                    file_path = await run_in_io_pool(apply_watermark_sync, file_path, wm_text)
                    file_bytes = file_path.stat().st_size
                    size_mb = file_bytes / (1024 * 1024)

                if quality == "mp3":
                    await safe_edit(
                        status,
                        render_job_status_template(
                            "🎵 Extracting MP3 Audio",
                            short_title,
                            [("Status", "Converting via FFmpeg"), ("Source Size", format_bytes(file_bytes))],
                        ),
                        parse_mode="html",
                        buttons=cancel_btn,
                    )
                    mp3_dest = tmp_path / f"{file_path.stem}.mp3"
                    file_path = await run_in_io_pool(extract_audio_mp3_sync, file_path, mp3_dest)
                    file_bytes = file_path.stat().st_size
                    size_mb = file_bytes / (1024 * 1024)

                if clip_range:
                    await safe_edit(
                        status,
                        render_job_status_template(
                            "✂️ Trimming Video Clip",
                            short_title,
                            [
                                ("Status", "🟣 FFmpeg Trim"),
                                ("Range", f"{clip_range[0]} -> {clip_range[1]}"),
                                ("Source Size", format_bytes(file_bytes)),
                            ],
                        ),
                        parse_mode="html",
                        buttons=cancel_btn,
                    )
                    clipped_path = tmp_path / f"clip_{file_path.name}"
                    file_path = await run_in_io_pool(trim_video_clip_sync, file_path, clipped_path, clip_range[0], clip_range[1])
                    file_bytes = file_path.stat().st_size
                    size_mb = file_bytes / (1024 * 1024)

                live_max_mb = float(store.config()["max_upload_mb"])
                upload_parts: list[Path] = [file_path]
                if size_mb > live_max_mb:
                    await safe_edit(
                        status,
                        render_job_status_template(
                            "✂️ Auto-Splitting File",
                            short_title,
                            [
                                ("Status", "🟣 Splitting >2GB"),
                                ("Total Size", format_bytes(file_bytes)),
                                ("Part Limit", f"{live_max_mb:.0f} MB"),
                            ],
                        ),
                        parse_mode="html",
                        buttons=cancel_btn,
                    )
                    upload_parts = await run_in_io_pool(split_large_video_sync, file_path, live_max_mb)
                    if not upload_parts:
                        await safe_edit(
                            status,
                            render_job_status_template(
                                "⚠️ File Exceeds Limit",
                                "Install ffmpeg for auto-splitting or pick a lower quality.",
                                [
                                    ("File Size", format_bytes(file_bytes)),
                                    ("Upload Limit", f"{live_max_mb:.0f} MB"),
                                    ("Quality", quality.upper()),
                                ],
                            ),
                            parse_mode="html",
                        )
                        return

                user_cthumb = str(u.get("custom_thumb", "") or "")
                thumb_path = Path(user_cthumb) if (user_cthumb and Path(user_cthumb).exists()) else (tmp_path / "thumb.jpg")
                if not thumb_path.exists() and meta["thumb_url"]:
                    await run_in_io_pool(download_thumbnail_file, meta["thumb_url"], thumb_path)
                vid_dur, vid_w, vid_h, final_thumb = await run_in_io_pool(
                    probe_video_info, upload_parts[0], thumb_path
                )
                scheduler.transition(job_id, JobState.UPLOADING)

                up_start = time.monotonic()
                last_edit = 0.0
                tick = 0
                p_idx = 1
                total_parts = len(upload_parts)

                async def upload_progress(current: int, total: int) -> None:
                    nonlocal last_edit, tick
                    now = time.monotonic()
                    if now - last_edit < 2.5 and current < total:
                        return
                    last_edit = now
                    tick += 1
                    elapsed = max(0.1, now - up_start)
                    speed = current / elapsed
                    pct = (current / total * 100.0) if total else 0.0
                    eta = ((total - current) / speed) if speed > 0 and total > current else 0.0
                    spin = SPINNER_FRAMES[tick % len(SPINNER_FRAMES)]
                    bar = render_bar(pct)

                    part_tag = f" ({p_idx}/{total_parts})" if total_parts > 1 else ""
                    ubadge = UP_ANIM_BADGES[tick % len(UP_ANIM_BADGES)]
                    text = render_job_status_template(
                        f"{ubadge} {spin} Uploading to Telegram{part_tag}",
                        short_title,
                        [
                            ("Progress", f"{pct:5.1f}%"),
                            ("Transferred", f"{format_bytes(current)} / {format_bytes(total)}"),
                            ("Speed", f"{format_bytes(speed)}/s"),
                            ("ETA", format_duration_sec(eta)),
                            ("Workers", f"{int(store.config()['upload_workers'])}x MTProto"),
                        ],
                        bar_line=f"{bar}  {pct:5.1f}%",
                    )
                    await safe_edit(status, text, parse_mode="html", buttons=cancel_btn)

                await safe_edit(
                    status,
                    render_job_status_template(
                        "📦 Preparing Upload",
                        short_title,
                        [
                            ("File Size", format_bytes(file_bytes)),
                            ("DL Avg Speed", f"{format_bytes(dl_avg_speed)}/s"),
                            ("Parts", total_parts),
                            ("Workers", f"{int(store.config()['upload_workers'])}x MTProto"),
                        ],
                    ),
                    parse_mode="html",
                    buttons=cancel_btn,
                )

                as_doc = bool(u["send_as_document"]) and quality != "mp3"
                attrs = []
                if quality == "mp3":
                    attrs.append(
                        DocumentAttributeAudio(
                            duration=vid_dur,
                            title=title[:64],
                            performer="HQ DL Bot",
                        )
                    )
                elif not as_doc and (vid_dur or vid_w or vid_h):
                    attrs.append(
                        DocumentAttributeVideo(
                            duration=vid_dur,
                            w=vid_w,
                            h=vid_h,
                            supports_streaming=True,
                        )
                    )

                meta_parts = [
                    f"📦 <code>{format_bytes(file_bytes)}</code>",
                    f"🎞 <code>{escape(quality.upper())}</code>",
                    f"⏱ <code>{escape(meta['duration'])}</code>",
                ]
                if meta["views"] != "N/A":
                    meta_parts.append(f"👁 <code>{escape(meta['views'])}</code>")

                final_caption = with_dev_footer(
                    f"🎬 <b>{escape(title[:360])}</b>\n"
                    f"<blockquote>{'  •  '.join(meta_parts)}</blockquote>"
                )

                total_parts = len(upload_parts)
                last_sent_msg = None
                for p_idx, part_file in enumerate(upload_parts, start=1):
                    up_start = time.monotonic()
                    last_edit = 0.0
                    part_attrs = attrs
                    if total_parts > 1 and not as_doc:
                        p_dur, p_w, p_h, _ = await run_in_io_pool(probe_video_info, part_file, None)
                        part_attrs = [DocumentAttributeVideo(duration=p_dur, w=p_w, h=p_h, supports_streaming=True)] if (p_dur or p_w or p_h) else attrs
                    renamed_part = apply_filename_template(
                        part_file,
                        user_id,
                        custom_name=custom_name,
                        base_title=title,
                        part_idx=p_idx if total_parts > 1 else None,
                        total_parts=total_parts if total_parts > 1 else None,
                    )
                    part_caption = (
                        f"📦 <b>Part {p_idx}/{total_parts}</b> • " + final_caption
                        if total_parts > 1
                        else final_caption
                    )
                    try:
                        uploaded_handle = await asyncio.wait_for(
                            fast_upload_file(
                                bot,
                                renamed_part,
                                progress_callback=upload_progress,
                                workers=max(1, int(store.config()["upload_workers"])),
                            ),
                            timeout=UPLOAD_TIMEOUT_SEC,
                        )
                        await safe_edit(
                            status,
                            render_job_status_template(
                                f"✨ Finalizing & Sending{f' ({p_idx}/{total_parts})' if total_parts > 1 else ''}",
                                short_title,
                                [
                                    ("File Size", format_bytes(renamed_part.stat().st_size)),
                                    ("Quality", quality.upper()),
                                    ("Filename", renamed_part.name),
                                ],
                            ),
                            parse_mode="html",
                        )
                        last_sent_msg = await send_file_compat(
                            bot,
                            chat_id,
                            uploaded_handle,
                            caption=part_caption[:1024],
                            parse_mode="html",
                            thumb=str(final_thumb) if final_thumb else None,
                            attributes=part_attrs or None,
                            force_document=as_doc,
                            supports_streaming=not as_doc,
                            spoiler=bool(u["spoiler_blur"]) and not as_doc,
                        )
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        raise
                    except Exception as fast_exc:  # noqa: BLE001
                        logger.warning("Parallel upload fallback (%s), using standard send_file", fast_exc)
                        last_sent_msg = await send_file_compat(
                            bot,
                            chat_id,
                            str(renamed_part),
                            caption=part_caption[:1024],
                            parse_mode="html",
                            thumb=str(final_thumb) if final_thumb else None,
                            attributes=part_attrs or None,
                            force_document=as_doc,
                            supports_streaming=not as_doc,
                            spoiler=bool(u["spoiler_blur"]) and not as_doc,
                            progress_callback=upload_progress,
                        )

                # Cache Telegram media reference & mirror to log channel if configured
                if last_sent_msg is not None and total_parts == 1 and not clip_range:
                    log_cid = int(store.config().get("log_channel_id", 0) or 0)
                    cache_chat_id, cache_msg_id = chat_id, last_sent_msg.id
                    if log_cid and getattr(last_sent_msg, "media", None):
                        try:
                            mirrored = await bot.send_file(
                                log_cid,
                                last_sent_msg.media,
                                caption=f"🪵 <b>User:</b> <code>{user_id}</code> • 🎞 <code>{escape(quality.upper())}</code>\n🎬 {escape(title[:200])}",
                                parse_mode="html",
                            )
                            if mirrored:
                                cache_chat_id, cache_msg_id = log_cid, mirrored.id
                        except Exception as log_exc:  # noqa: BLE001
                            logger.debug("Log channel mirror skipped: %s", log_exc)
                    store.put_cached_media(cache_key, cache_chat_id, cache_msg_id, file_bytes, title)

                if sub_srt is not None and not sub_embedded and sub_srt.exists() and quality != "mp3":
                    try:
                        await bot.send_file(chat_id, str(sub_srt), caption="💬 <b>Subtitles (.srt)</b>", parse_mode="html")
                    except Exception:  # noqa: BLE001
                        pass
                up_elapsed_total = max(0.1, time.monotonic() - up_start)
                up_avg_bps = file_bytes / up_elapsed_total
                store.record_download(user_id, title, url, quality, file_bytes, dl_bps=dl_avg_speed, up_bps=up_avg_bps)
                scheduler.transition(job_id, JobState.COMPLETED)
                await status.delete()

    except asyncio.TimeoutError:
        scheduler.transition(job_id, JobState.TIMED_OUT)
        await safe_edit(
            status,
            render_job_status_template(
                "⌛ Task Timed Out",
                "The upstream server or upload exceeded the timeout window.",
                [("Status", "Timed Out"), ("Quality", quality.upper())],
            ),
            parse_mode="html",
        )
    except asyncio.CancelledError:
        scheduler.transition(job_id, JobState.CANCELLED)
        await safe_edit(
            status,
            render_job_status_template(
                "🛑 Task Cancelled",
                "Download/upload task was stopped.",
                [("Status", "Cancelled"), ("Quality", quality.upper())],
            ),
            parse_mode="html",
        )
    except Exception as exc:  # noqa: BLE001
        scheduler.transition(job_id, JobState.FAILED)
        logger.exception("Download job failed for %s", url)
        await safe_edit(
            status,
            render_job_status_template(
                "❌ Task Failed",
                str(exc)[:140],
                [("Status", "Failed"), ("Quality", quality.upper())],
            ),
            parse_mode="html",
        )
    finally:
        if done_event is not None:
            done_event.set()
        active_jobs.pop(job_id, None)


# ---------------------------------------------------------------------------
# Bot Entrypoint & Handlers
# ---------------------------------------------------------------------------


async def main() -> None:
    try:
        import cryptg  # noqa: F401
        logger.info("cryptg C-extension active (fast AES encryption enabled)")
    except ImportError:
        logger.warning("cryptg not installed — MTProto uploads will be slower!")
    bot = TelegramClient(
        "hqporner_bot_session",
        API_ID,
        API_HASH,
        connection_retries=10,
        request_retries=10,
        flood_sleep_threshold=60,
    )
    await bot.start(bot_token=BOT_TOKEN)
    me = await bot.get_me()
    bot_username = me.username or ""
    logger.info(
        "Host: %s %s | Python %s | ffmpeg=%s | db=%s",
        platform.system(), platform.machine(), sys.version.split()[0],
        "yes" if shutil.which("ffmpeg") else "no", store.backend.name,
    )
    logger.info(
        "Bot started as @%s (Multi-User Pro Edition | admins=%s | cd=%ss | daily=%s)",
        bot_username,
        sorted(ADMIN_USER_IDS),
        int(DOWNLOAD_COOLDOWN_SEC),
        DAILY_DOWNLOAD_LIMIT,
    )

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/(start|help)(?:@\w+)?(?:\s+(\S+))?$"))
    async def on_start(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        arg = (event.pattern_match.group(2) or "").strip()
        if arg.startswith("ref_") and arg[4:].isdigit():
            ref_id = int(arg[4:])
            credited, total_refs, rewarded = store.record_referral(event.sender_id, ref_id)
            if credited:
                try:
                    bonus_txt = (
                        f"\n🎉 Milestone reached! You earned <b>+{REFERRAL_REWARD_DAYS} days of Pro</b>!"
                        if rewarded
                        else f"\nReferrals: <code>{total_refs % REFERRAL_REWARD_THRESHOLD}/{REFERRAL_REWARD_THRESHOLD}</code> toward +{REFERRAL_REWARD_DAYS}d Pro."
                    )
                    await bot.send_message(ref_id, f"🤝 <b>New Referral Joined!</b>{bonus_txt}", parse_mode="html")
                except Exception:  # noqa: BLE001
                    pass
        if not await check_force_sub(bot, event):
            return
        text, buttons = render_home_payload(event.sender_id)
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/profile(?:@\w+)?$"))
    async def on_profile(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        text, buttons = render_profile_payload(event.sender_id)
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/queue(?:@\w+)?$"))
    async def on_queue(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        text, buttons = render_queue_payload(event.sender_id)
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/video(?:@\w+)?(?:\s+(.+))?$"))
    async def on_video(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        arg = (event.pattern_match.group(1) or "").strip()
        if not arg:
            await event.respond("Usage: <code>/video &lt;hqporner_site_url&gt;</code>", parse_mode="html")
            return
        await handle_site_url(bot, event.chat_id, event.sender_id, arg, force_preview=True)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/search(?:@\w+)?(?:\s+(.+))?$"))
    async def on_search(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        query = (event.pattern_match.group(1) or "").strip()
        if not query:
            text, buttons = render_search_hub(event.sender_id)
            await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)
            return
        await run_search_query(bot, event.chat_id, event.sender_id, query)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/top(?:@\w+)?(?:\s+(.+))?$"))
    async def on_top(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        timeframe = (event.pattern_match.group(1) or "week").strip().lower()
        msg = await event.respond(f"⏳ Loading top videos (<code>{escape(timeframe)}</code>)…", parse_mode="html")
        try:
            videos = await collect_videos(api_client.get_top_porn(timeframe), MAX_FETCH_RESULTS)
            await send_paginated_list(bot, event.chat_id, event.sender_id, f"🔥 Top • {timeframe.title()}", videos, edit_msg=msg)
        except Exception as exc:  # noqa: BLE001
            await safe_edit(msg, f"❌ Failed: <code>{escape(str(exc))}</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/random(?:@\w+)?$"))
    async def on_random(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        msg = await event.respond("🎲 Picking a random video…")
        try:
            video = api_client.get_random_video()
            if inspect.isawaitable(video):
                video = await video
            await msg.delete()
            await send_details(bot, event.chat_id, event.sender_id, video)
        except Exception as exc:  # noqa: BLE001
            await safe_edit(msg, f"❌ Failed: <code>{escape(str(exc))}</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/brazzers(?:@\w+)?$"))
    async def on_brazzers(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        await fetch_brazzers(bot, event.chat_id, event.sender_id)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/category(?:@\w+)?(?:\s+(.+))?$"))
    async def on_category(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        arg = (event.pattern_match.group(1) or "").strip()
        if not arg:
            await event.respond("Usage: <code>/category &lt;name&gt;</code>", parse_mode="html")
            return
        await fetch_category(bot, event.chat_id, event.sender_id, arg)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/actress(?:@\w+)?(?:\s+(.+))?$"))
    async def on_actress(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        arg = (event.pattern_match.group(1) or "").strip()
        if not arg:
            await event.respond("Usage: <code>/actress &lt;name&gt;</code>", parse_mode="html")
            return
        await fetch_actress(bot, event.chat_id, event.sender_id, arg)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/favorites(?:@\w+)?$"))
    async def on_favorites(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        favs = store.user(event.sender_id)["favorites"]
        if not favs:
            await event.respond(
                with_dev_footer("⭐ <b>Favorites</b>\n\n<blockquote>No favorites saved yet. Tap <b>⭐ Save</b> on any video preview!</blockquote>"),
                parse_mode="html",
                buttons=[[Button.inline(t_str(event.sender_id, "back_home"), data=b"menu:home")]],
                link_preview=False,
            )
            return
        await send_paginated_list(bot, event.chat_id, event.sender_id, "⭐ Favorites", favs)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/history(?:@\w+)?$"))
    async def on_history(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        text, buttons = render_history_payload(event.sender_id)
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/settings(?:@\w+)?$"))
    async def on_settings(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        text, buttons = render_settings_payload(event.sender_id)
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/stats(?:@\w+)?$"))
    async def on_stats(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        text, buttons = render_stats_payload()
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/(?:premium|subscribe|plans)(?:@\w+)?$"))
    async def on_premium(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        text, buttons = render_subscription_store(event.sender_id)
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/paysupport(?:@\w+)?$"))
    async def on_paysupport(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        uid = event.sender_id
        my_txns = [t for t in store.data.get("payments", []) if int(t.get("user_id", 0)) == uid][:5]
        txn_lines = [
            f"• <code>{t['stars']} ⭐</code> ({escape(t['plan_name'])}) — <code>{escape(t['charge_id'])}</code>"
            for t in my_txns
        ]
        txn_block = "\n".join(txn_lines) if txn_lines else "No Stars purchases found on your account."
        await event.respond(
            "🛟 <b>Telegram Stars Payment Support</b>\n\n"
            "<blockquote>"
            f"🛡 <b>Current Status:</b> <code>{escape(store.subscription_label(uid))}</code>\n\n"
            "If you had an issue with a Telegram Stars purchase or need a refund, share your "
            "<b>Transaction ID</b> below with the bot administrator.\n\n"
            f"<b>Your Recent Transactions</b>\n{txn_block}"
            "</blockquote>",
            parse_mode="html",
        )

    # ---- Telegram Stars Pre-Checkout & Successful Payment Handlers ----

    @bot.on(events.Raw(tl_types.UpdateBotPrecheckoutQuery))
    async def on_precheckout(event: Any) -> None:
        try:
            payload = event.payload.decode("utf-8", errors="ignore")
            parts = payload.split(":")
            payer_id = getattr(event, "user_id", None)
            if payer_id is not None and not is_authorized(payer_id):
                await bot(
                    tl_functions.messages.SetBotPrecheckoutResultsRequest(
                        query_id=event.query_id,
                        success=False,
                        error="Your account is not authorized to purchase subscriptions.",
                    )
                )
                return
            if not store.config().get("subscriptions_enabled", True):
                await bot(
                    tl_functions.messages.SetBotPrecheckoutResultsRequest(
                        query_id=event.query_id,
                        success=False,
                        error="Subscriptions are currently paused by the admin.",
                    )
                )
                return
            if len(parts) < 3 or parts[0] != "sub":
                await bot(
                    tl_functions.messages.SetBotPrecheckoutResultsRequest(
                        query_id=event.query_id,
                        success=False,
                        error="Invalid subscription invoice.",
                    )
                )
                return
            if payer_id is not None and parts[2].isdigit() and int(parts[2]) != int(payer_id):
                await bot(
                    tl_functions.messages.SetBotPrecheckoutResultsRequest(
                        query_id=event.query_id,
                        success=False,
                        error="This invoice belongs to another user.",
                    )
                )
                return
            plan = store.plan_info(parts[1])
            if not plan or event.currency != "XTR" or int(event.total_amount) != int(plan["stars"]):
                await bot(
                    tl_functions.messages.SetBotPrecheckoutResultsRequest(
                        query_id=event.query_id,
                        success=False,
                        error="Plan price changed. Please open /premium and try again.",
                    )
                )
                return
            await bot(
                tl_functions.messages.SetBotPrecheckoutResultsRequest(
                    query_id=event.query_id,
                    success=True,
                    error=None,
                )
            )
        except Exception as exc:  # noqa: BLE001
            logger.exception("Pre-checkout error: %s", exc)
            try:
                await bot(
                    tl_functions.messages.SetBotPrecheckoutResultsRequest(
                        query_id=event.query_id,
                        success=False,
                        error="Checkout verification failed. Please retry.",
                    )
                )
            except Exception:  # noqa: BLE001
                pass

    @bot.on(events.Raw(tl_types.UpdateNewMessage))
    async def on_payment_received(event: Any) -> None:
        msg = getattr(event, "message", None)
        action = getattr(msg, "action", None)
        if not isinstance(action, tl_types.MessageActionPaymentSentMe):
            return
        try:
            payload = action.payload.decode("utf-8", errors="ignore")
            parts = payload.split(":")
            peer_id = getattr(msg, "peer_id", None)
            uid = getattr(peer_id, "user_id", None)
            if not uid and len(parts) >= 3 and parts[2].isdigit():
                uid = int(parts[2])
            if not uid:
                return

            plan_id = parts[1] if len(parts) >= 2 else "monthly"
            plan = store.plan_info(plan_id) or {"id": plan_id, "name": "💎 Pro Plan", "days": 30, "stars": int(action.total_amount)}
            charge_obj = getattr(action, "charge", None)
            charge_id = str(getattr(charge_obj, "id", "") or "")
            if charge_id and store.find_payment(charge_id):
                logger.info("Ignoring duplicate Stars payment update for charge_id=%s", charge_id)
                return

            store.grant_subscription(uid, plan["id"], plan["days"], plan["name"], charge_id=charge_id)
            store.record_star_payment(
                user_id=uid,
                plan_id=plan["id"],
                plan_name=plan["name"],
                stars=int(action.total_amount),
                days=int(plan["days"]),
                charge_id=charge_id,
            )
            await bot.send_message(
                uid,
                "🎉 <b>Payment Successful!</b>\n\n"
                "<blockquote>"
                f"⭐ <b>Plan:</b> {escape(plan['name'])}\n"
                f"💰 <b>Paid:</b> <code>{int(action.total_amount)} ⭐</code>\n"
                f"🛡 <b>Status:</b> <code>{escape(store.subscription_label(uid))}</code>\n"
                f"🧾 <b>Receipt ID:</b> <code>{escape(charge_id or 'N/A')}</code>"
                "</blockquote>\n"
                "Thank you for subscribing! Unlimited downloads &amp; zero cooldowns are now active.",
                parse_mode="html",
                buttons=[[Button.inline("👤 View Profile", data=b"menu:profile"), Button.inline("⬅️ Home", data=b"menu:home")]],
            )
            for adm_id in ADMIN_USER_IDS:
                try:
                    await bot.send_message(
                        adm_id,
                        "💰 <b>New Telegram Stars Payment</b>\n\n"
                        "<blockquote>"
                        f"👤 <b>User:</b> <code>{uid}</code>\n"
                        f"⭐ <b>Plan:</b> {escape(plan['name'])} (<code>{int(action.total_amount)} ⭐</code>)\n"
                        f"🧾 <b>Charge ID:</b> <code>{escape(charge_id or 'N/A')}</code>"
                        "</blockquote>",
                        parse_mode="html",
                    )
                except Exception:  # noqa: BLE001
                    pass
        except Exception:  # noqa: BLE001
            logger.exception("Failed to process successful Stars payment")

    # ---- Admin Commands ----

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/admin(?:@\w+)?$"))
    async def on_admin(event: Any) -> None:
        if not is_admin(event.sender_id):
            await event.respond("🚫 Admin only. Set your Telegram user ID in <code>ADMIN_USER_IDS</code>.", parse_mode="html")
            return
        text, buttons = render_admin_dashboard()
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/users(?:@\w+)?$"))
    async def on_users(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        text, buttons = render_admin_users(0)
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/user(?:@\w+)?(?:\s+(\d+))?$"))
    async def on_user_inspect(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        target = event.pattern_match.group(1)
        if not target:
            await event.respond("Usage: <code>/user &lt;user_id&gt;</code>", parse_mode="html")
            return
        text, buttons = render_admin_user_detail(int(target), 0)
        await event.respond(text, parse_mode="html", buttons=buttons, link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/vip(?:@\w+)?(?:\s+(\d+))?$"))
    async def on_vip(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        target = event.pattern_match.group(1)
        if not target:
            await event.respond("Usage: <code>/vip &lt;user_id&gt;</code>", parse_mode="html")
            return
        uid = int(target)
        store.set_vip(uid, True)
        await event.respond(f"💎 Granted VIP status to <code>{uid}</code>.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/unvip(?:@\w+)?(?:\s+(\d+))?$"))
    async def on_unvip(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        target = event.pattern_match.group(1)
        if not target:
            await event.respond("Usage: <code>/unvip &lt;user_id&gt;</code>", parse_mode="html")
            return
        uid = int(target)
        store.set_vip(uid, False)
        await event.respond(f"✅ Removed VIP status from <code>{uid}</code>.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/allow(?:@\w+)?(?:\s+(\d+))?$"))
    async def on_allow(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        target = event.pattern_match.group(1)
        if not target:
            await event.respond("Usage: <code>/allow &lt;user_id&gt;</code>", parse_mode="html")
            return
        uid = int(target)
        store.set_whitelisted(uid, True)
        await event.respond(f"🔓 Added <code>{uid}</code> to whitelist.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/disallow(?:@\w+)?(?:\s+(\d+))?$"))
    async def on_disallow(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        target = event.pattern_match.group(1)
        if not target:
            await event.respond("Usage: <code>/disallow &lt;user_id&gt;</code>", parse_mode="html")
            return
        uid = int(target)
        store.set_whitelisted(uid, False)
        await event.respond(f"🔒 Removed <code>{uid}</code> from dynamic whitelist.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/resetquota(?:@\w+)?(?:\s+(\S+))?$"))
    async def on_resetquota(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        target = (event.pattern_match.group(1) or "").strip().lower()
        if not target:
            await event.respond("Usage: <code>/resetquota &lt;user_id|all&gt;</code>", parse_mode="html")
            return
        if target == "all":
            n = store.reset_daily_quota(None)
            await event.respond(f"🔄 Reset today's download quota for <code>{n}</code> user(s).", parse_mode="html")
        elif target.isdigit():
            store.reset_daily_quota(int(target))
            await event.respond(f"🔄 Reset today's download quota for <code>{target}</code>.", parse_mode="html")
        else:
            await event.respond("Usage: <code>/resetquota &lt;user_id|all&gt;</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/maintenance(?:@\w+)?(?:\s+(on|off))?$"))
    async def on_maintenance(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        arg = (event.pattern_match.group(1) or "").lower()
        cfg = store.config()
        cfg["maintenance_mode"] = (arg == "on") if arg in {"on", "off"} else (not bool(cfg["maintenance_mode"]))
        store.save()
        state = "ON 🛠" if cfg["maintenance_mode"] else "OFF 🟢"
        await event.respond(f"Maintenance mode is now <b>{state}</b>.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/pause(?:@\w+)?(?:\s+(on|off))?$"))
    async def on_pause(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        arg = (event.pattern_match.group(1) or "").lower()
        cfg = store.config()
        cfg["downloads_paused"] = (arg == "on") if arg in {"on", "off"} else (not bool(cfg["downloads_paused"]))
        store.save()
        state = "PAUSED ⏸" if cfg["downloads_paused"] else "RESUMED ▶️"
        await event.respond(f"Global downloads are now <b>{state}</b>.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/setlimit(?:@\w+)?(?:\s+(\w+)\s+(\d+(?:\.\d+)?))?$"))
    async def on_setlimit(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        key = (event.pattern_match.group(1) or "").lower()
        raw_val = event.pattern_match.group(2)
        if not key or raw_val is None:
            await event.respond(
                "Usage: <code>/setlimit &lt;daily|dlcd|cmdcd|slots|maxmb|workers&gt; &lt;value&gt;</code>",
                parse_mode="html",
            )
            return
        cfg = store.config()
        val_f = float(raw_val)
        val_i = int(val_f)
        mapping = {
            "daily": ("daily_download_limit", max(0, val_i)),
            "dlcd": ("download_cooldown_sec", max(0, val_i)),
            "cmdcd": ("command_cooldown_sec", max(0.0, val_f)),
            "slots": ("max_user_concurrent", max(1, min(10, val_i))),
            "maxmb": ("max_upload_mb", max(50, min(2000, val_i))),
            "workers": ("upload_workers", max(1, min(16, val_i))),
        }
        if key not in mapping:
            await event.respond(
                "Unknown key. Use one of: <code>daily</code>, <code>dlcd</code>, <code>cmdcd</code>, <code>slots</code>, <code>maxmb</code>, <code>workers</code>.",
                parse_mode="html",
            )
            return
        cfg_key, coerced = mapping[key]
        cfg[cfg_key] = coerced
        store.save()
        await event.respond(f"✅ Updated <code>{cfg_key}</code> = <code>{coerced}</code>.", parse_mode="html")

    async def send_json_backup(chat_id: int) -> None:
        store.save()
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as tf:
            tmp_json = Path(tf.name)
            tf.write(json.dumps(store.data, indent=2))
        try:
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            await bot.send_file(
                chat_id,
                str(tmp_json),
                caption=f"📤 <b>Bot Data Backup</b> (<code>{escape(store.backend.name)}</code> • <code>{stamp}</code>)",
                parse_mode="html",
                force_document=True,
            )
        finally:
            tmp_json.unlink(missing_ok=True)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/backup(?:@\w+)?$"))
    async def on_backup(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        await send_json_backup(event.chat_id)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/ban(?:@\w+)?(?:\s+(\d+))?$"))
    async def on_ban(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        target = event.pattern_match.group(1)
        if not target:
            await event.respond("Usage: <code>/ban &lt;user_id&gt;</code>", parse_mode="html")
            return
        uid = int(target)
        if is_admin(uid):
            await event.respond("⚠️ Cannot ban an admin.")
            return
        store.set_banned(uid, True)
        await event.respond(f"🚫 Banned user <code>{uid}</code>.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/unban(?:@\w+)?(?:\s+(\d+))?$"))
    async def on_unban(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        target = event.pattern_match.group(1)
        if not target:
            await event.respond("Usage: <code>/unban &lt;user_id&gt;</code>", parse_mode="html")
            return
        uid = int(target)
        store.set_banned(uid, False)
        await event.respond(f"✅ Unbanned user <code>{uid}</code>.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/cancelall(?:@\w+)?$"))
    async def on_cancelall(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        count = scheduler.cancel_all()
        await event.respond(f"🛑 Cancelled <code>{count}</code> active job(s).", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/broadcast(?:@\w+)?(?:\s+([\s\S]+))?$"))
    async def on_broadcast(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        text = (event.pattern_match.group(1) or "").strip()
        if not text:
            await event.respond("Usage: <code>/broadcast &lt;message&gt;</code>", parse_mode="html")
            return
        user_ids = [int(uid) for uid in store.data.get("users", {}).keys() if uid.isdigit()]
        sent, failed = 0, 0
        for uid in user_ids:
            if store.is_banned(uid):
                continue
            try:
                await bot.send_message(uid, f"📢 <b>Announcement</b>\n\n<blockquote>{escape(text)}</blockquote>", parse_mode="html")
                sent += 1
                await asyncio.sleep(0.1)
            except Exception:  # noqa: BLE001
                failed += 1
        await event.respond(f"📢 Broadcast complete: <code>{sent}</code> sent, <code>{failed}</code> failed.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/grant(?:@\w+)?(?:\s+(\d+)\s+(\S+))?$"))
    async def on_grant(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        uid_s = event.pattern_match.group(1)
        dur_s = (event.pattern_match.group(2) or "").lower()
        if not uid_s or not dur_s:
            await event.respond("Usage: <code>/grant &lt;user_id&gt; &lt;days|lifetime&gt;</code>", parse_mode="html")
            return
        uid = int(uid_s)
        if dur_s in {"lifetime", "perm", "permanent", "0"}:
            store.grant_subscription(uid, "lifetime", 0, "♾️ Lifetime VIP (Gifted)")
            await event.respond(f"🎁 Granted <b>Lifetime Pro</b> to <code>{uid}</code>.", parse_mode="html")
        elif dur_s.isdigit() and int(dur_s) > 0:
            days = int(dur_s)
            store.grant_subscription(uid, "custom", days, f"💎 {days}-Day Pro (Gifted)")
            await event.respond(f"🎁 Granted <b>{days} days of Pro</b> to <code>{uid}</code>.", parse_mode="html")
        else:
            await event.respond("Usage: <code>/grant &lt;user_id&gt; &lt;days|lifetime&gt;</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/revoke(?:@\w+)?(?:\s+(\d+))?$"))
    async def on_revoke(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        uid_s = event.pattern_match.group(1)
        if not uid_s:
            await event.respond("Usage: <code>/revoke &lt;user_id&gt;</code>", parse_mode="html")
            return
        uid = int(uid_s)
        had = store.revoke_subscription(uid)
        msg = f"🗑 Revoked Pro subscription for <code>{uid}</code>." if had else f"ℹ️ User <code>{uid}</code> had no active subscription."
        await event.respond(msg, parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/setprice(?:@\w+)?(?:\s+(\w+)\s+(\d+))?$"))
    async def on_setprice(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        pid = (event.pattern_match.group(1) or "").lower()
        stars_s = event.pattern_match.group(2)
        if pid not in DEFAULT_SUBSCRIPTION_PLANS or not stars_s or int(stars_s) < 1:
            await event.respond(
                "Usage: <code>/setprice &lt;weekly|monthly|quarterly|lifetime&gt; &lt;stars&gt;</code>",
                parse_mode="html",
            )
            return
        stars = int(stars_s)
        store.config()["plan_prices"][pid] = stars
        store.save()
        await event.respond(f"✅ Updated <code>{pid}</code> plan price to <code>{stars} ⭐</code>.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/refund(?:@\w+)?(?:\s+(\S+))?$"))
    async def on_refund(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        cid = (event.pattern_match.group(1) or "").strip()
        if not cid:
            await event.respond("Usage: <code>/refund &lt;charge_id&gt;</code>", parse_mode="html")
            return
        txn = store.find_payment(cid)
        if not txn:
            await event.respond("⚠️ Transaction not found in records.")
            return
        if txn.get("refunded"):
            await event.respond("ℹ️ This transaction was already refunded.")
            return
        ok, detail = await refund_stars_charge(bot, int(txn["user_id"]), cid)
        if ok:
            store.mark_payment_refunded(cid)
            store.revoke_subscription(int(txn["user_id"]))
            await event.respond(
                f"↩️ Refunded <code>{txn['stars']} ⭐</code> to <code>{txn['user_id']}</code> and revoked subscription.\n"
                f"<i>{escape(detail)}</i>",
                parse_mode="html",
            )
        else:
            await event.respond(f"❌ Refund failed: <code>{escape(detail)}</code>", parse_mode="html")

    # ---- Renaming, Custom Thumb, Clip, Referrals, Promo & Inline Search ----

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/audio(?:@\w+)?(?:\s+(.+))?$"))
    async def on_audio(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        raw = (event.pattern_match.group(1) or "").strip()
        matches = HQPORNER_URL_RE.findall(raw)
        if not matches:
            await event.respond("Usage: <code>/audio https://hqporner.com/...</code>", parse_mode="html")
            return
        err = spawn_download(bot, event.chat_id, event.sender_id, normalize_url(matches[0]), "mp3", "MP3 Audio")
        if err:
            await event.respond(err, parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/setwatermark(?:@\w+)?(?:\s+(.+))?$"))
    async def on_setwatermark(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        val = (event.pattern_match.group(1) or "").strip()
        if not val:
            await event.respond("Usage: <code>/setwatermark @MyChannel</code> or <code>/setwatermark clear</code>", parse_mode="html")
            return
        u = store.user(event.sender_id)
        u["watermark"] = "" if val.lower() in {"clear", "off", "none"} else val[:40]
        store.save()
        await event.respond(f"🎨 Watermark set to: <code>{escape(u['watermark'] or 'OFF')}</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/follow(?:@\w+)?(?:\s+(.+))?$"))
    async def on_follow(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        if store.user_tier(event.sender_id) not in {UserTier.ADMIN, UserTier.VIP, UserTier.PRO}:
            await event.respond("💎 Watchlist alerts are a Pro feature! Upgrade via /premium.", parse_mode="html")
            return
        name = (event.pattern_match.group(1) or "").strip().lower()
        if not name:
            await event.respond("Usage: <code>/follow &lt;actress_name&gt;</code>", parse_mode="html")
            return
        u = store.user(event.sender_id)
        wl = u.setdefault("watchlist", [])
        if name in wl:
            await event.respond(f"ℹ️ Already following <code>{escape(name)}</code>.", parse_mode="html")
            return
        if len(wl) >= 10:
            await event.respond("⚠️ Watchlist limit reached (10). Remove one with <code>/unfollow</code>.", parse_mode="html")
            return
        wl.append(name)
        store.save()
        await event.respond(f"🔔 Following <b>{escape(name)}</b>! You'll get a DM when new videos appear.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/unfollow(?:@\w+)?(?:\s+(.+))?$"))
    async def on_unfollow(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        name = (event.pattern_match.group(1) or "").strip().lower()
        u = store.user(event.sender_id)
        wl = u.setdefault("watchlist", [])
        if name in wl:
            wl.remove(name)
            store.save()
            await event.respond(f"🔕 Unfollowed <b>{escape(name)}</b>.", parse_mode="html")
        else:
            await event.respond("Usage: <code>/unfollow &lt;actress_name&gt;</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/watchlist(?:@\w+)?$"))
    async def on_watchlist(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        wl = store.user(event.sender_id).get("watchlist", [])
        body = "\n".join(f"• <code>{escape(w)}</code>" for w in wl) if wl else "No followed actresses yet."
        await event.respond(
            with_dev_footer(f"<b>🔔 Actress Watchlist</b>\n\n<blockquote>{body}</blockquote>\n<i>Use</i> <code>/follow &lt;name&gt;</code> <i>or</i> <code>/unfollow &lt;name&gt;</code>."),
            parse_mode="html",
            link_preview=False,
        )

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/leaderboard(?:@\w+)?$"))
    async def on_leaderboard(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        users = store.data.get("users", {})
        ranked = sorted(users.items(), key=lambda kv: int(kv[1].get("total_downloads", 0)), reverse=True)[:10]
        rows = []
        for idx, (uid_s, u) in enumerate(ranked, start=1):
            dname = _user_display_name(u, uid_s)
            rows.append((f"#{idx} {dname[:15]}", f"{u.get('total_downloads', 0)} dl • {format_bytes(int(u.get('total_bytes', 0)))}"))
        if not rows:
            rows = [("No data", "0 downloads")]
        table = render_kv_table("User", "Volume", rows, max_val=24)
        await event.respond(with_dev_footer(f"<b>🏆 Top Downloaders</b>\n\n{table}"), parse_mode="html", link_preview=False)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/refer(?:@\w+)?$"))
    async def on_refer(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        uid = event.sender_id
        ref_count = int(store.user(uid).get("referral_count", 0))
        link = f"https://t.me/{bot_username}?start=ref_{uid}" if bot_username else f"/start ref_{uid}"
        rem = REFERRAL_REWARD_THRESHOLD - (ref_count % REFERRAL_REWARD_THRESHOLD)
        await event.respond(
            "🤝 <b>Refer &amp; Earn Free Pro</b>\n\n"
            "<blockquote>"
            f"🔗 <b>Your Link:</b> <code>{escape(link)}</code>\n"
            f"👥 <b>Total Referrals:</b> <code>{ref_count}</code>\n"
            f"🎁 <b>Next Reward:</b> Invite <code>{rem}</code> more friend(s) for <b>+{REFERRAL_REWARD_DAYS} days of Pro</b>!"
            "</blockquote>",
            parse_mode="html",
            link_preview=False,
        )

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/redeem(?:@\w+)?(?:\s+(\S+))?$"))
    async def on_redeem(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        code = (event.pattern_match.group(1) or "").strip()
        if not code:
            await event.respond("Usage: <code>/redeem &lt;PROMO_CODE&gt;</code>", parse_mode="html")
            return
        ok, msg = store.redeem_promo(code, event.sender_id)
        await event.respond(f"{'🎉' if ok else '❌'} {msg}", parse_mode="html")
        if ok:
            await log_to_channel(bot, f"🎟 <b>Promo Redeemed:</b> <code>{escape(code.upper())}</code> by <code>{event.sender_id}</code>")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/setprefix(?:@\w+)?(?:\s+(.+))?$"))
    async def on_setprefix(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        val = (event.pattern_match.group(1) or "").strip()
        if not val:
            await event.respond("Usage: <code>/setprefix [MyTag]</code> or <code>/setprefix clear</code>", parse_mode="html")
            return
        u = store.user(event.sender_id)
        u["filename_prefix"] = "" if val.lower() in {"clear", "off", "none"} else sanitize_filename(val, 40)
        store.save()
        await event.respond(f"🏷 Filename prefix set to: <code>{escape(u['filename_prefix'] or 'None')}</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/setsuffix(?:@\w+)?(?:\s+(.+))?$"))
    async def on_setsuffix(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        val = (event.pattern_match.group(1) or "").strip()
        if not val:
            await event.respond("Usage: <code>/setsuffix [HD]</code> or <code>/setsuffix clear</code>", parse_mode="html")
            return
        u = store.user(event.sender_id)
        u["filename_suffix"] = "" if val.lower() in {"clear", "off", "none"} else sanitize_filename(val, 40)
        store.save()
        await event.respond(f"🏷 Filename suffix set to: <code>{escape(u['filename_suffix'] or 'None')}</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/rename(?:@\w+)?(?:\s+(.+))?$"))
    async def on_rename(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        raw = (event.pattern_match.group(1) or "").strip()
        if not raw:
            await event.respond(
                "Usage: <code>/rename My Custom Name | https://hqporner.com/...</code>\n"
                "Or reply to any video message containing a link with <code>/rename My Custom Name</code>.",
                parse_mode="html",
            )
            return
        custom_name = raw
        target_url = ""
        if "|" in raw:
            left, right = raw.split("|", 1)
            custom_name = left.strip()
            matches = HQPORNER_URL_RE.findall(right)
            if matches:
                target_url = normalize_url(matches[0])
        elif event.is_reply:
            replied = await event.get_reply_message()
            candidates: list[str] = []
            rtxt = getattr(replied, "raw_text", "") or ""
            candidates.extend(HQPORNER_URL_RE.findall(rtxt))
            for ent in getattr(replied, "entities", None) or []:
                ent_url = getattr(ent, "url", None)
                if ent_url:
                    candidates.extend(HQPORNER_URL_RE.findall(str(ent_url)))
            for row in getattr(replied, "buttons", None) or []:
                for btn in row:
                    btn_url = getattr(btn, "url", None)
                    if btn_url:
                        candidates.extend(HQPORNER_URL_RE.findall(str(btn_url)))
            if candidates:
                target_url = normalize_url(candidates[0])
        if not target_url:
            await event.respond("⚠️ Could not find an hqporner.com URL. Use <code>/rename New Name | &lt;url&gt;</code>.", parse_mode="html")
            return
        u = store.user(event.sender_id)
        err = spawn_download(bot, event.chat_id, event.sender_id, target_url, u["default_quality"], custom_name, custom_name=custom_name)
        if err:
            await event.respond(err, parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/setthumb(?:@\w+)?$"))
    async def on_setthumb(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        replied = await event.get_reply_message() if event.is_reply else None
        if not replied or not getattr(replied, "photo", None):
            await event.respond("📸 Reply to any photo with <code>/setthumb</code> to save your custom upload thumbnail.", parse_mode="html")
            return
        CUSTOM_THUMBS_DIR.mkdir(parents=True, exist_ok=True)
        dest = CUSTOM_THUMBS_DIR / f"{event.sender_id}.jpg"
        await bot.download_media(replied, file=str(dest))
        def _normalize_thumb(p: Path) -> None:
            try:
                from PIL import Image
                with Image.open(p) as im:
                    im = im.convert("RGB")
                    im.thumbnail((320, 320))
                    im.save(p, format="JPEG", quality=88, optimize=True)
            except Exception as exc:  # noqa: BLE001
                logger.debug("Custom thumb resize skipped: %s", exc)
        await run_in_io_pool(_normalize_thumb, dest)
        u = store.user(event.sender_id)
        u["custom_thumb"] = str(dest)
        store.save()
        await event.respond("✅ Custom thumbnail saved! All your future uploads will use it.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/clearthumb(?:@\w+)?$"))
    async def on_clearthumb(event: Any) -> None:
        if not await check_access_and_rate(event):
            return
        u = store.user(event.sender_id)
        old = str(u.get("custom_thumb", "") or "")
        u["custom_thumb"] = ""
        store.save()
        if old:
            Path(old).unlink(missing_ok=True)
        await event.respond("🗑 Custom thumbnail cleared. Reverted to automatic video thumbnails.", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/clip(?:@\w+)?(?:\s+(\S+)\s+(\S+)\s+(\S+))?$"))
    async def on_clip(event: Any) -> None:
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        if not (is_admin(event.sender_id) or store.is_vip(event.sender_id) or store.has_active_subscription(event.sender_id)):
            await event.respond("💎 <code>/clip</code> is a Pro feature! Upgrade via /premium.", parse_mode="html")
            return
        start_ts = event.pattern_match.group(1)
        end_ts = event.pattern_match.group(2)
        raw_url = event.pattern_match.group(3)
        if not start_ts or not end_ts or not raw_url:
            await event.respond("Usage: <code>/clip 01:00 03:30 https://hqporner.com/...</code>", parse_mode="html")
            return
        ts_re = re.compile(r"^\d{1,2}:\d{2}(?::\d{2})?$")
        if not ts_re.match(start_ts) or not ts_re.match(end_ts):
            await event.respond("⚠️ Use <code>MM:SS</code> or <code>HH:MM:SS</code> timestamps.", parse_mode="html")
            return
        if not HQPORNER_URL_RE.search(raw_url):
            await event.respond("⚠️ Please provide a valid <b>hqporner.com</b> URL.", parse_mode="html")
            return
        u = store.user(event.sender_id)
        err = spawn_download(
            bot, event.chat_id, event.sender_id, normalize_url(raw_url),
            u["default_quality"], f"Clip {start_ts}-{end_ts}",
            clip_range=(start_ts, end_ts),
        )
        if err:
            await event.respond(err, parse_mode="html")

    @bot.on(events.InlineQuery)
    async def on_inline_query(event: Any) -> None:
        query = (event.text or "").strip()
        if not query or not is_authorized(event.sender_id):
            await event.answer([], cache_time=5)
            return
        if not is_admin(event.sender_id) and store.config().get("maintenance_mode"):
            await event.answer([], cache_time=5)
            return
        try:
            videos = search_cache.get(f"search:{query.lower()}")
            if videos is None:
                fn = get_client_method("search_videos", "search")
                if fn is None:
                    await event.answer([], cache_time=5)
                    return
                async with _get_sem(api_semaphore, API_CONCURRENCY):
                    videos = await asyncio.wait_for(collect_videos(fn(query), 8), timeout=15)
                if videos:
                    search_cache.put(f"search:{query.lower()}", videos)
            results = []
            for v in videos[:8]:
                meta = await extract_meta(v, hydrate=False, need_thumb=False)
                if not meta.get("url"):
                    continue
                desc = f"⏱ {meta['duration']} • 👁 {meta['views']}"
                results.append(
                    event.builder.article(
                        title=meta["title"][:64],
                        description=desc,
                        text=f"🎬 <b>{escape(meta['title'][:200])}</b>\n{meta['url']}",
                        parse_mode="html",
                    )
                )
            await event.answer(results, cache_time=30)
        except Exception as exc:  # noqa: BLE001
            logger.debug("Inline query failed: %s", exc)
            await event.answer([], cache_time=5)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/promo(?:@\w+)?(?:\s+(\S+)\s+(\S+)(?:\s+(\d+))?)?$"))
    async def on_promo(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        code = event.pattern_match.group(1)
        dur = (event.pattern_match.group(2) or "").lower()
        max_u = int(event.pattern_match.group(3) or 10)
        if not code or not dur:
            await event.respond("Usage: <code>/promo &lt;CODE&gt; &lt;days|lifetime&gt; [max_uses]</code>", parse_mode="html")
            return
        days = 0 if dur in {"lifetime", "perm", "0"} else (int(dur) if dur.isdigit() else -1)
        if days < 0:
            await event.respond("Usage: <code>/promo &lt;CODE&gt; &lt;days|lifetime&gt; [max_uses]</code>", parse_mode="html")
            return
        p = store.create_promo(code, days, max_u)
        dur_lbl = "Lifetime" if days == 0 else f"{days} days"
        await event.respond(
            f"🎟 Created promo <code>{escape(p['code'])}</code> — <b>{dur_lbl}</b> (max <code>{p['max_uses']}</code> uses).",
            parse_mode="html",
        )

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/dm(?:@\w+)?(?:\s+(\d+)\s+([\s\S]+))?$"))
    async def on_admin_dm(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        uid_s = event.pattern_match.group(1)
        msg_txt = (event.pattern_match.group(2) or "").strip()
        if not uid_s or not msg_txt:
            await event.respond("Usage: <code>/dm &lt;user_id&gt; &lt;message&gt;</code>", parse_mode="html")
            return
        try:
            await bot.send_message(
                int(uid_s),
                f"📩 <b>Message from Admin</b>\n\n<blockquote>{escape(msg_txt)}</blockquote>",
                parse_mode="html",
            )
            await event.respond(f"✅ Sent DM to <code>{uid_s}</code>.", parse_mode="html")
        except Exception as exc:  # noqa: BLE001
            await event.respond(f"❌ Failed to send DM: <code>{escape(str(exc))}</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/setforcesub(?:@\w+)?(?:\s+(\S+))?$"))
    async def on_setforcesub(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        val = (event.pattern_match.group(1) or "").strip()
        if not val:
            await event.respond("Usage: <code>/setforcesub @channel</code> or <code>/setforcesub off</code>", parse_mode="html")
            return
        cfg = store.config()
        if val.lower() in {"off", "none", "clear"}:
            cfg["force_sub_enabled"] = False
        else:
            cfg["force_sub_channel"] = val
            cfg["force_sub_enabled"] = True
        store.save()
        fsub_cache.clear()
        status_str = f"ON ({cfg['force_sub_channel']})" if cfg["force_sub_enabled"] else "OFF"
        await event.respond(f"📢 Force-Subscribe updated: <code>{escape(status_str)}</code>", parse_mode="html")

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/setlogchannel(?:@\w+)?(?:\s+(\S+))?$"))
    async def on_setlogchannel(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        val = (event.pattern_match.group(1) or "").strip()
        if not val:
            await event.respond("Usage: <code>/setlogchannel -1001234567890</code> or <code>/setlogchannel off</code>", parse_mode="html")
            return
        cfg = store.config()
        if val.lower() in {"off", "none", "clear"}:
            cfg["log_channel_id"] = 0
        elif val.lstrip("-").isdigit():
            cfg["log_channel_id"] = int(val)
        else:
            await event.respond("⚠️ Provide a numeric channel ID (e.g. <code>-1001234567890</code>).", parse_mode="html")
            return
        store.save()
        await event.respond(f"🪵 Log/Dump channel set to: <code>{cfg['log_channel_id'] or 'OFF'}</code>", parse_mode="html")

    async def send_analytics_csv(chat_id: int) -> None:
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8", newline="") as tf:
            tmp_csv = Path(tf.name)
            writer = csv.writer(tf)
            writer.writerow(["user_id", "role", "subscription", "total_downloads", "daily_count", "referrals", "last_seen"])
            for uid_s, u in store.data.get("users", {}).items():
                uid = int(uid_s) if uid_s.isdigit() else 0
                role = "admin" if is_admin(uid) else ("banned" if store.is_banned(uid) else ("vip" if store.is_vip(uid) else "user"))
                writer.writerow([
                    uid_s, role, store.subscription_label(uid),
                    u.get("total_downloads", 0), u.get("daily_count", 0),
                    u.get("referral_count", 0), u.get("last_seen", ""),
                ])
        try:
            stats = store.data.get("stats", {})
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            await bot.send_file(
                chat_id,
                str(tmp_csv),
                caption=(
                    f"📊 <b>Analytics Export</b> (<code>{stamp}</code>)\n"
                    f"Users: <code>{len(store.data.get('users', {}))}</code> • "
                    f"Downloads: <code>{stats.get('total_downloads', 0)}</code> • "
                    f"Stars: <code>{stats.get('total_stars', 0)} ⭐</code>"
                ),
                parse_mode="html",
                force_document=True,
            )
        finally:
            tmp_csv.unlink(missing_ok=True)

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/exportcsv(?:@\w+)?$"))
    async def on_exportcsv(event: Any) -> None:
        if not is_admin(event.sender_id):
            return
        await send_analytics_csv(event.chat_id)

    # ---- Plain URL Paste ----

    @bot.on(events.NewMessage(incoming=True))
    async def on_plain_urls(event: Any) -> None:
        text = event.raw_text or ""
        if text.startswith("/"):
            return
        matches = HQPORNER_URL_RE.findall(text)
        if not matches and event.sender_id in pending_search_users:
            ts = pending_search_users.pop(event.sender_id, 0.0)
            if time.monotonic() - ts <= 120.0 and text.strip():
                if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
                    return
                await run_search_query(bot, event.chat_id, event.sender_id, text.strip())
                return
        if not matches:
            return
        if not await check_access_and_rate(event) or not await check_force_sub(bot, event):
            return
        unique_urls = list(dict.fromkeys(normalize_url(m) for m in matches))[:5]
        for u in unique_urls:
            await handle_site_url(bot, event.chat_id, event.sender_id, u)

    # ---- Inline Callbacks ----

    @bot.on(events.CallbackQuery)
    async def on_callback(event: Any) -> None:
        data = event.data.decode("utf-8", errors="ignore")
        if data == "noop":
            await safe_answer(event)
            return

        query_id = getattr(getattr(event, "query", None), "query_id", None)
        if is_duplicate_callback(query_id, event.sender_id, data):
            await safe_answer(event)
            return

        if not await check_access_and_rate(event, is_callback=True):
            return

        parts = data.split(":")
        action = parts[0]

        if action == "adm":
            if not is_admin(event.sender_id):
                await safe_answer(event, "🚫 Admin only.", alert=True)
                return

            sub = parts[1] if len(parts) > 1 else "home"

            if sub == "home":
                await safe_answer(event)
                text, buttons = render_admin_dashboard()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "toggle" and len(parts) == 3:
                cfg = store.config()
                tkey = parts[2]
                if tkey == "maint":
                    cfg["maintenance_mode"] = not bool(cfg["maintenance_mode"])
                    store.save()
                    await safe_answer(event, f"Maintenance: {'ON' if cfg['maintenance_mode'] else 'OFF'}")
                    text, buttons = render_admin_dashboard()
                elif tkey == "pause":
                    cfg["downloads_paused"] = not bool(cfg["downloads_paused"])
                    store.save()
                    await safe_answer(event, f"Downloads: {'PAUSED' if cfg['downloads_paused'] else 'ACTIVE'}")
                    text, buttons = render_admin_dashboard()
                elif tkey == "priv":
                    cfg["private_mode"] = not bool(cfg["private_mode"])
                    store.save()
                    await safe_answer(event, f"Access: {'Whitelist Only' if cfg['private_mode'] else 'Public'}")
                    text, buttons = render_admin_access()
                elif tkey == "fsub":
                    if not str(cfg.get("force_sub_channel") or "").strip():
                        await safe_answer(event, "Set a channel first with /setforcesub @channel", alert=True)
                        return
                    cfg["force_sub_enabled"] = not bool(cfg.get("force_sub_enabled", True))
                    store.save()
                    fsub_cache.clear()
                    await safe_answer(event, f"Force-Sub: {'ON' if cfg['force_sub_enabled'] else 'OFF'}")
                    text, buttons = render_admin_access()
                else:
                    await safe_answer(event)
                    return
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "users":
                page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
                await safe_answer(event)
                text, buttons = render_admin_users(page)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "user" and len(parts) >= 3 and parts[2].isdigit():
                target_uid = int(parts[2])
                back_page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
                await safe_answer(event)
                text, buttons = render_admin_user_detail(target_uid, back_page)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "uact" and len(parts) >= 4 and parts[3].isdigit():
                uact = parts[2]
                target_uid = int(parts[3])
                back_page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0
                if uact == "ban":
                    if is_admin(target_uid):
                        await safe_answer(event, "Cannot ban an admin.", alert=True)
                    else:
                        new_state = not store.is_banned(target_uid)
                        store.set_banned(target_uid, new_state)
                        await safe_answer(event, f"{'Banned' if new_state else 'Unbanned'} {target_uid}")
                elif uact == "vip":
                    new_state = not store.is_vip(target_uid)
                    store.set_vip(target_uid, new_state)
                    await safe_answer(event, f"VIP {'granted' if new_state else 'removed'} for {target_uid}")
                elif uact == "wl":
                    new_state = not store.is_whitelisted(target_uid)
                    store.set_whitelisted(target_uid, new_state)
                    await safe_answer(event, f"Whitelist {'added' if new_state else 'removed'} for {target_uid}")
                elif uact == "quota":
                    store.reset_daily_quota(target_uid)
                    await safe_answer(event, f"Daily quota reset for {target_uid}!")
                elif uact == "sub7":
                    store.grant_subscription(target_uid, "weekly", 7, "⚡ 7-Day Pro (Admin Gift)")
                    await safe_answer(event, f"Gifted +7d Pro to {target_uid}!")
                elif uact == "sub30":
                    store.grant_subscription(target_uid, "monthly", 30, "💎 30-Day Pro (Admin Gift)")
                    await safe_answer(event, f"Gifted +30d Pro to {target_uid}!")
                elif uact == "unsub":
                    store.revoke_subscription(target_uid)
                    await safe_answer(event, f"Revoked subscription for {target_uid}.")
                text, buttons = render_admin_user_detail(target_uid, back_page)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "fsubclear":
                n = fsub_cache.clear()
                await safe_answer(event, f"Cleared {n} Force-Sub cache entries!", alert=True)
                text, buttons = render_admin_access()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "uhist" and len(parts) >= 3 and parts[2].isdigit():
                target_uid = int(parts[2])
                back_page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
                await safe_answer(event)
                text, buttons = render_admin_user_history(target_uid, back_page)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "jobs":
                await safe_answer(event, "Updated!")
                text, buttons = render_admin_jobs()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "kill" and len(parts) == 3:
                jid = parts[2]
                if scheduler.cancel_job(jid):
                    await safe_answer(event, "Job cancelled!")
                else:
                    await safe_answer(event, "Job already finished.")
                text, buttons = render_admin_jobs()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "cancelall":
                count = scheduler.cancel_all()
                await safe_answer(event, f"Cancelled {count} active job(s).", alert=True)
                text, buttons = render_admin_dashboard()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "limits":
                await safe_answer(event)
                text, buttons = render_admin_limits()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "lim" and len(parts) == 3:
                cfg = store.config()
                lkey = parts[2]
                if lkey == "daily":
                    cfg["daily_download_limit"] = _cycle_choice(DAILY_LIMIT_CHOICES, int(cfg["daily_download_limit"]))
                    store.save()
                    await safe_answer(event, f"Daily limit: {cfg['daily_download_limit'] or 'Unlimited'}")
                elif lkey == "dlcd":
                    cfg["download_cooldown_sec"] = _cycle_choice(DL_COOLDOWN_CHOICES, int(cfg["download_cooldown_sec"]))
                    store.save()
                    await safe_answer(event, f"Download cooldown: {cfg['download_cooldown_sec']}s")
                elif lkey == "cmdcd":
                    cfg["command_cooldown_sec"] = _cycle_choice(CMD_COOLDOWN_CHOICES, float(cfg["command_cooldown_sec"]))
                    store.save()
                    await safe_answer(event, f"Command cooldown: {cfg['command_cooldown_sec']}s")
                elif lkey == "slots":
                    cfg["max_user_concurrent"] = _cycle_choice(USER_CONCURRENT_CHOICES, int(cfg["max_user_concurrent"]))
                    store.save()
                    await safe_answer(event, f"Per-user slots: {cfg['max_user_concurrent']}")
                elif lkey == "maxmb":
                    cfg["max_upload_mb"] = _cycle_choice(MAX_UPLOAD_MB_CHOICES, int(cfg["max_upload_mb"]))
                    store.save()
                    await safe_answer(event, f"Max upload: {cfg['max_upload_mb']} MB")
                elif lkey == "workers":
                    cfg["upload_workers"] = _cycle_choice(UPLOAD_WORKER_CHOICES, int(cfg["upload_workers"]))
                    store.save()
                    await safe_answer(event, f"Upload workers: {cfg['upload_workers']}")
                elif lkey == "reset":
                    store.reset_config()
                    await safe_answer(event, "Limits reset to env defaults!", alert=True)
                text, buttons = render_admin_limits()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "access":
                await safe_answer(event)
                text, buttons = render_admin_access()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "cleanup":
                await safe_answer(event)
                text, buttons = render_admin_cleanup()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "clean" and len(parts) == 3:
                ckey = parts[2]
                if ckey == "tmp":
                    running_now = sum(1 for j in active_jobs.values() if not j["task"].done())
                    if running_now > 0:
                        await safe_answer(event, f"Wait for {running_now} active job(s) to finish first.", alert=True)
                    elif DOWNLOAD_DIR and Path(DOWNLOAD_DIR).exists():
                        removed = 0
                        for entry in Path(DOWNLOAD_DIR).iterdir():
                            try:
                                if entry.is_dir():
                                    shutil.rmtree(entry, ignore_errors=True)
                                else:
                                    entry.unlink(missing_ok=True)
                                removed += 1
                            except OSError:
                                pass
                        await safe_answer(event, f"Cleaned {removed} temp item(s)!", alert=True)
                    else:
                        await safe_answer(event, "Temp dirs are auto-cleaned by OS.", alert=True)
                elif ckey == "cache":
                    n1 = url_store.clear()
                    n2 = page_store.clear()
                    n3 = meta_cache.clear()
                    await safe_answer(event, f"Cleared {n1} URLs, {n2} pages & {n3} video metas!", alert=True)
                elif ckey == "quotas":
                    n = store.reset_daily_quota(None)
                    await safe_answer(event, f"Reset daily quota for {n} user(s)!", alert=True)
                text, buttons = render_admin_cleanup()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "subs":
                mode = parts[2] if len(parts) > 2 else "home"
                if mode == "toggle":
                    cfg = store.config()
                    cfg["subscriptions_enabled"] = not bool(cfg.get("subscriptions_enabled", True))
                    store.save()
                    await safe_answer(event, f"Stars Store: {'ON' if cfg['subscriptions_enabled'] else 'OFF'}")
                    text, buttons = render_admin_subs_dashboard()
                elif mode == "prices":
                    await safe_answer(event)
                    text, buttons = render_admin_sub_prices()
                elif mode == "txns":
                    await safe_answer(event)
                    text, buttons = render_admin_sub_txns()
                elif mode == "list":
                    await safe_answer(event)
                    text, buttons = render_admin_sub_list()
                else:
                    await safe_answer(event)
                    text, buttons = render_admin_subs_dashboard()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "subp" and len(parts) == 3:
                pkey = parts[2]
                cfg = store.config()
                if pkey == "reset":
                    cfg["plan_prices"] = {pid: p["stars"] for pid, p in DEFAULT_SUBSCRIPTION_PLANS.items()}
                    store.save()
                    await safe_answer(event, "Plan prices reset to defaults!", alert=True)
                elif pkey in DEFAULT_SUBSCRIPTION_PLANS:
                    cur = int(cfg["plan_prices"].get(pkey, DEFAULT_SUBSCRIPTION_PLANS[pkey]["stars"]))
                    nxt = int(_cycle_choice(STAR_PRICE_CHOICES, cur))
                    cfg["plan_prices"][pkey] = nxt
                    store.save()
                    await safe_answer(event, f"{pkey.title()} price: {nxt} ⭐")
                text, buttons = render_admin_sub_prices()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "subref" and len(parts) == 3 and parts[2].isdigit():
                idx = int(parts[2])
                payments = store.data.get("payments", [])
                if 0 <= idx < len(payments):
                    txn = payments[idx]
                    cid = str(txn.get("charge_id", ""))
                    if txn.get("refunded"):
                        await safe_answer(event, "Already refunded.", alert=True)
                    elif cid:
                        ok, detail = await refund_stars_charge(bot, int(txn["user_id"]), cid)
                        if ok:
                            store.mark_payment_refunded(cid)
                            store.revoke_subscription(int(txn["user_id"]))
                            await safe_answer(event, f"Refunded {txn['stars']} ⭐!", alert=True)
                        else:
                            await safe_answer(event, f"Refund failed: {detail[:120]}", alert=True)
                text, buttons = render_admin_sub_txns()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return

            if sub == "exportcsv":
                await safe_answer(event, "Generating CSV…")
                await send_analytics_csv(event.chat_id)
                return

            if sub == "backup":
                await safe_answer(event, "Sending backup…")
                await send_json_backup(event.chat_id)
                return
            return

        if action == "sub":
            if len(parts) == 2 and parts[1] == "store":
                await safe_answer(event)
                text, buttons = render_subscription_store(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return
            if len(parts) == 3 and parts[1] == "buy":
                if not store.config().get("subscriptions_enabled", True):
                    await safe_answer(event, "Purchases are currently paused.", alert=True)
                    return
                plan = store.plan_info(parts[2])
                if not plan:
                    await safe_answer(event, "Unknown plan.", alert=True)
                    return
                await safe_answer(event, f"Sending {plan['stars']} ⭐ invoice…")
                try:
                    invoice_media = build_stars_invoice(plan, event.sender_id)
                    await bot.send_message(event.chat_id, "", file=invoice_media)
                except Exception as exc:  # noqa: BLE001
                    logger.exception("Failed to send Stars invoice")
                    await bot.send_message(
                        event.chat_id,
                        f"❌ Could not send Telegram Stars invoice: <code>{escape(str(exc))}</code>",
                        parse_mode="html",
                    )
                return
            return

        if action == "menu":
            if len(parts) == 2 and parts[1] == "home":
                await safe_answer(event)
                text, buttons = render_home_payload(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
            elif len(parts) == 3 and parts[1] == "top":
                await safe_answer(event, "Loading…")
                tf = parts[2]
                await safe_edit(event, f"⏳ Loading top videos (<code>{tf}</code>)…", parse_mode="html")
                try:
                    videos = await collect_videos(api_client.get_top_porn(tf), MAX_FETCH_RESULTS)
                    await send_paginated_list(
                        bot, event.chat_id, event.sender_id, f"🔥 Top • {tf.title()}", videos, edit_msg=event
                    )
                except Exception as exc:  # noqa: BLE001
                    await safe_edit(event, f"❌ Failed: <code>{escape(str(exc))}</code>", parse_mode="html")
            elif len(parts) == 2 and parts[1] == "random":
                await safe_answer(event, "Picking random…")
                msg = await bot.send_message(event.chat_id, "🎲 Picking a random video…")
                try:
                    video = api_client.get_random_video()
                    if inspect.isawaitable(video):
                        video = await video
                    await msg.delete()
                    await send_details(bot, event.chat_id, event.sender_id, video)
                except Exception as exc:  # noqa: BLE001
                    await safe_edit(msg, f"❌ Failed: <code>{escape(str(exc))}</code>", parse_mode="html")
            elif len(parts) == 2 and parts[1] == "brazzers":
                await safe_answer(event, "Loading…")
                await fetch_brazzers(bot, event.chat_id, event.sender_id, edit_msg=event)
            elif len(parts) == 2 and parts[1] == "favorites":
                await safe_answer(event)
                favs = store.user(event.sender_id)["favorites"]
                await send_paginated_list(bot, event.chat_id, event.sender_id, "⭐ Favorites", favs, edit_msg=event)
            elif len(parts) == 2 and parts[1] == "history":
                await safe_answer(event)
                text, buttons = render_history_payload(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons, link_preview=False)
            elif len(parts) == 2 and parts[1] == "settings":
                await safe_answer(event)
                text, buttons = render_settings_payload(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
            elif len(parts) == 2 and parts[1] == "stats":
                await safe_answer(event, "Updated!")
                text, buttons = render_stats_payload()
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
            elif len(parts) == 2 and parts[1] == "queue":
                await safe_answer(event, "Updated!")
                text, buttons = render_queue_payload(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
            elif len(parts) == 2 and parts[1] == "search":
                await safe_answer(event)
                text, buttons = render_search_hub(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
            elif len(parts) == 2 and parts[1] == "profile":
                await safe_answer(event)
                text, buttons = render_profile_payload(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
            return

        if action == "hist" and len(parts) == 2 and parts[1] == "clear":
            u = store.user(event.sender_id)
            u["history"] = []
            store.save()
            await safe_answer(event, "History cleared!", alert=True)
            text, buttons = render_history_payload(event.sender_id)
            await safe_edit(event, text, parse_mode="html", buttons=buttons, link_preview=False)
            return

        if action == "fsub" and len(parts) == 2 and parts[1] == "check":
            fsub_cache.clear()
            if await check_force_sub(bot, event, is_callback=True):
                await safe_answer(event, "✅ Verified! Welcome!", alert=False)
                text, buttons = render_home_payload(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
            return

        if action == "pgbatch" and len(parts) == 3:
            if not (is_admin(event.sender_id) or store.is_vip(event.sender_id) or store.has_active_subscription(event.sender_id)):
                await safe_answer(event, "💎 Batch download is a Pro feature!", alert=True)
                return
            entry = page_store.get(parts[1])
            if not entry:
                await safe_answer(event, "Page expired.", alert=True)
                return
            page_idx = int(parts[2]) if parts[2].isdigit() else 0
            u = store.user(event.sender_id)
            psize = int(u.get("page_size", DEFAULT_PAGE_SIZE))
            items = entry["items"][page_idx * psize : page_idx * psize + 5]
            queued = 0
            for item in items:
                meta = await extract_meta(item, hydrate=False, need_thumb=False)
                if meta.get("url"):
                    err = spawn_download(bot, event.chat_id, event.sender_id, meta["url"], u["default_quality"], meta["title"])
                    if not err:
                        queued += 1
            await safe_answer(event, f"📥 Queued {queued} video(s)!", alert=True)
            return

        if action == "srch":
            if len(parts) == 2 and parts[1] == "ask":
                pending_search_users[event.sender_id] = time.monotonic()
                await safe_answer(event, "Send your search query now!")
                await bot.send_message(
                    event.chat_id,
                    "🔍 <b>Send your search keyword now</b> (e.g. <code>solo 4k</code>):",
                    parse_mode="html",
                )
                return
            if len(parts) == 2 and parts[1] == "clear":
                store.user(event.sender_id)["recent_searches"] = []
                store.save()
                await safe_answer(event, "Search history cleared!")
                text, buttons = render_search_hub(event.sender_id)
                await safe_edit(event, text, parse_mode="html", buttons=buttons)
                return
            if len(parts) == 3 and parts[1] == "q":
                q = url_store.get(parts[2])
                if not isinstance(q, str) or not q:
                    await safe_answer(event, "Expired.", alert=True)
                    return
                await safe_answer(event, f"Searching {q}…")
                await run_search_query(bot, event.chat_id, event.sender_id, q, edit_msg=event)
                return
            return

        if action == "cat" and len(parts) == 2:
            await safe_answer(event, f"Loading {parts[1]}…")
            await fetch_category(bot, event.chat_id, event.sender_id, parts[1], edit_msg=event)
            return

        if action == "rel" and len(parts) == 2:
            meta = url_store.get(parts[1])
            if not isinstance(meta, dict):
                await safe_answer(event, "Expired.", alert=True)
                return
            kw = ""
            if meta.get("actresses"):
                kw = str(meta["actresses"]).split(",")[0].strip()
            elif meta.get("tags"):
                kw = str(meta["tags"]).split(",")[0].strip()
            else:
                kw = " ".join(str(meta.get("title", "")).split()[:3])
            if not kw:
                await safe_answer(event, "No related keywords found.", alert=True)
                return
            await safe_answer(event, f"Finding related: {kw}")
            await run_search_query(bot, event.chat_id, event.sender_id, kw)
            return

        if action == "pgsort" and len(parts) == 4:
            entry = page_store.get(parts[1])
            if not entry:
                await safe_answer(event, "Page expired.", alert=True)
                return
            mode = parts[3]
            entry["sort"] = mode
            def _parse_num(s: Any) -> float:
                m = re.findall(r"[\d.]+", str(s or "0").replace(",", ""))
                return float(m[0]) if m else 0.0
            def _parse_dur(s: Any) -> int:
                pts = [int(x) for x in re.findall(r"\d+", str(s or "0"))]
                if len(pts) == 3:
                    return pts[0] * 3600 + pts[1] * 60 + pts[2]
                if len(pts) == 2:
                    return pts[0] * 60 + pts[1]
                return pts[0] if pts else 0
            if mode == "views":
                entry["items"] = sorted(
                    entry["items"],
                    key=lambda x: _parse_num(x.get("views") if isinstance(x, dict) else getattr(x, "views", 0)),
                    reverse=True,
                )
            elif mode == "dur":
                entry["items"] = sorted(
                    entry["items"],
                    key=lambda x: _parse_dur(x.get("duration") if isinstance(x, dict) else getattr(x, "length", 0)),
                    reverse=True,
                )
            await safe_answer(event, f"Sorted by {mode}!")
            text, buttons = await render_page_payload(parts[1], 0, event.sender_id)
            await safe_edit(event, text, parse_mode="html", buttons=buttons or None, link_preview=False)
            return

        if action == "pg" and len(parts) == 3 and parts[2].isdigit():
            await safe_answer(event, "Loading page…")
            text, buttons = await render_page_payload(parts[1], int(parts[2]), event.sender_id)
            await safe_edit(event, text, parse_mode="html", buttons=buttons or None, link_preview=False)
            return

        if action == "set" and len(parts) == 3:
            u = store.user(event.sender_id)
            key, val = parts[1], parts[2]
            if key == "q" and val in QUALITY_CHOICES:
                u["default_quality"] = val
                store.save()
                await safe_answer(event, f"Default quality: {val.upper()}")
            elif key == "auto":
                u["auto_download"] = not bool(u["auto_download"])
                store.save()
                await safe_answer(event, f"Auto-Download: {'ON' if u['auto_download'] else 'OFF'}")
            elif key == "doc":
                u["send_as_document"] = not bool(u["send_as_document"])
                store.save()
                await safe_answer(event, f"Mode: {'Document (Raw)' if u['send_as_document'] else 'Streamable Video'}")
            elif key == "thumb":
                u["show_thumbnails"] = not bool(u["show_thumbnails"])
                store.save()
                await safe_answer(event, f"Preview Thumbnails: {'ON' if u['show_thumbnails'] else 'OFF'}")
            elif key == "spoiler":
                u["spoiler_blur"] = not bool(u["spoiler_blur"])
                store.save()
                await safe_answer(event, f"Spoiler Blur: {'ON' if u['spoiler_blur'] else 'OFF'}")
            elif key == "psize":
                cur = int(u.get("page_size", DEFAULT_PAGE_SIZE))
                idx = PAGE_SIZE_CHOICES.index(cur) if cur in PAGE_SIZE_CHOICES else 1
                nxt = PAGE_SIZE_CHOICES[(idx + 1) % len(PAGE_SIZE_CHOICES)]
                u["page_size"] = nxt
                store.save()
                await safe_answer(event, f"Results per page: {nxt}")
            elif key == "lang":
                cur_l = str(u.get("language", "en"))
                nxt_l = LANG_CHOICES[(LANG_CHOICES.index(cur_l) + 1) % len(LANG_CHOICES)] if cur_l in LANG_CHOICES else "en"
                u["language"] = nxt_l
                store.save()
                await safe_answer(event, f"Language: {LANG_LABELS.get(nxt_l, nxt_l)}")
            elif key == "clear" and val == "hist":
                u["history"] = []
                store.save()
                await safe_answer(event, "History cleared!", alert=True)
            elif key == "clear" and val == "favs":
                u["favorites"] = []
                store.save()
                await safe_answer(event, "Favorites cleared!", alert=True)
            text, buttons = render_settings_payload(event.sender_id)
            await safe_edit(event, text, parse_mode="html", buttons=buttons)
            return

        if action == "fav" and len(parts) == 2:
            meta = url_store.get(parts[1])
            if not isinstance(meta, dict) or not meta.get("url"):
                await safe_answer(event, "Expired.", alert=True)
                return
            added = store.toggle_favorite(event.sender_id, meta)
            await safe_answer(event, "⭐ Saved to Favorites!" if added else "💔 Removed from Favorites")
            try:
                await event.edit(buttons=download_buttons(meta, event.sender_id))
            except Exception:  # noqa: BLE001
                pass
            return

        if action in {"pvg", "pvgrid"} and len(parts) == 2:
            if not await check_force_sub(bot, event, is_callback=True):
                return
            item = url_store.get(parts[1])
            url = item["url"] if isinstance(item, dict) else item
            if not url:
                await safe_answer(event, "Button expired.", alert=True)
                return
            mode = "gif" if action == "pvg" else "grid"
            await safe_answer(event, f"Generating {'GIF' if mode == 'gif' else '3x3 Grid'} preview…")
            status_m = await bot.send_message(event.chat_id, f"🎞 <b>Generating {'5s GIF' if mode == 'gif' else '3x3 Contact Sheet'} preview…</b>", parse_mode="html")
            try:
                norm_pv_url = normalize_url(url)
                async with _get_sem(api_semaphore, API_CONCURRENCY):
                    video = await asyncio.wait_for(api_client.get_video(norm_pv_url), timeout=30)
                stream_url = await resolve_direct_stream_url(video, "360", page_url=norm_pv_url)
                with tempfile.TemporaryDirectory(prefix="hqprev_") as td:
                    ext = "gif" if mode == "gif" else "jpg"
                    out_p = Path(td) / f"preview.{ext}"
                    source_input = stream_url
                    if not source_input:
                        await safe_edit(status_m, "⏳ <b>Fetching low-res clip for preview…</b>", parse_mode="html")
                        pv_cfg = DownloadConfigRAW(quality="360", path=td)
                        await asyncio.wait_for(video.download(pv_cfg), timeout=180)
                        local_vid = find_video_file(Path(td))
                        if local_vid is None:
                            raise RuntimeError("Could not retrieve video for preview.")
                        source_input = str(local_vid)
                    await run_in_io_pool(generate_preview_media_sync, source_input, mode, out_p)
                    await bot.send_file(
                        event.chat_id,
                        str(out_p),
                        caption=with_dev_footer(f"🎞 <b>{'5s GIF' if mode == 'gif' else '3x3 Grid'} Preview</b>"),
                        parse_mode="html",
                    )
                await status_m.delete()
            except Exception as exc:  # noqa: BLE001
                await safe_edit(status_m, f"❌ Preview failed: <code>{escape(str(exc))}</code>", parse_mode="html")
            return

        if action == "info" and len(parts) == 2:
            await safe_answer(event, "Loading preview…")
            item = url_store.get(parts[1])
            url = item["url"] if isinstance(item, dict) else item
            if not url:
                await bot.send_message(event.chat_id, "⚠️ Button expired. Please search again.")
                return
            await handle_site_url(bot, event.chat_id, event.sender_id, url, force_preview=True)
            return

        if action == "cancel" and len(parts) == 2:
            job_id = parts[1]
            job = active_jobs.get(job_id)
            if not scheduler.is_active_job(job):
                await safe_answer(event, "Already finished.")
                return
            if job["user_id"] != event.sender_id and not is_admin(event.sender_id):
                await safe_answer(event, "You can only cancel your own download.", alert=True)
                return
            scheduler.cancel_job(job_id)
            await safe_answer(event, "Cancelling…")
            return

        if action == "dl" and len(parts) == 3:
            if not await check_force_sub(bot, event, is_callback=True):
                return
            token, quality = parts[1], parts[2]
            item = url_store.get(token)
            url = item["url"] if isinstance(item, dict) else item
            label = item.get("title", "") if isinstance(item, dict) else ""
            if not url:
                await safe_answer(event, "Expired.", alert=True)
                await bot.send_message(event.chat_id, "⚠️ Button expired. Please fetch the video again.")
                return
            err = spawn_download(bot, event.chat_id, event.sender_id, url, quality, label)
            if err:
                await safe_answer(event, "Rate limit reached!", alert=False)
                await bot.send_message(event.chat_id, err, parse_mode="html")
                return
            await safe_answer(event, f"Queued ({quality.upper()})!")

    async def background_housekeeper() -> None:
        hk_tick = 0
        while True:
            try:
                await asyncio.sleep(60)
                store.flush_if_dirty()
                pruned = meta_cache.prune()
                fsub_cache.prune()
                hk_tick += 1
                if hk_tick % 30 == 0:
                    # Check actress watchlist for Pro/VIP/Admin users
                    fn_act = get_client_method("get_videos_by_actress", "get_actress_videos")
                    if fn_act is not None:
                        for uid_s, u in list(store.data.get("users", {}).items()):
                            if not uid_s.isdigit():
                                continue
                            uid = int(uid_s)
                            wl = u.get("watchlist") or []
                            if not wl or store.user_tier(uid) not in {UserTier.ADMIN, UserTier.VIP, UserTier.PRO}:
                                continue
                            seen = set(u.setdefault("seen_watchlist", []))
                            for act in wl[:5]:
                                try:
                                    vids = await collect_videos(fn_act(act), 3)
                                    for v in vids:
                                        m = await extract_meta(v, hydrate=False, need_thumb=False)
                                        vurl = m.get("url")
                                        if vurl and vurl not in seen:
                                            seen.add(vurl)
                                            u["seen_watchlist"] = list(seen)[-100:]
                                            store.save()
                                            await bot.send_message(
                                                uid,
                                                with_dev_footer(f"🔔 <b>New Video for {escape(act.title())}</b>\n\n🎬 {escape(m['title'])}\n{vurl}"),
                                                parse_mode="html",
                                                link_preview=False,
                                            )
                                            break
                                except Exception:  # noqa: BLE001
                                    pass
                # Auto-expiry Pro reminders (48h & 12h)
                now_ts = time.time()
                for uid, sub in store.active_subscribers():
                    if sub.get("lifetime"):
                        continue
                    rem_h = (float(sub.get("expires_at", 0.0)) - now_ts) / 3600.0
                    if 0 < rem_h <= 12 and not sub.get("reminded_12h"):
                        sub["reminded_12h"] = True
                        store.save()
                        try:
                            await bot.send_message(
                                uid,
                                "⏰ <b>Your Pro Plan Expires in &lt;12 Hours!</b>\n\nTap below to renew with Telegram Stars without losing your perks.",
                                parse_mode="html",
                                buttons=[[Button.inline("⭐ Renew Pro (Stars)", data=b"sub:store")]],
                            )
                        except Exception:  # noqa: BLE001
                            pass
                    elif 12 < rem_h <= 48 and not sub.get("reminded_48h"):
                        sub["reminded_48h"] = True
                        store.save()
                        try:
                            await bot.send_message(
                                uid,
                                "🔔 <b>Pro Plan Expiring Soon (~2 Days Left)</b>\n\nRenew anytime via Telegram Stars — remaining days stack automatically.",
                                parse_mode="html",
                                buttons=[[Button.inline("⭐ Renew Pro (Stars)", data=b"sub:store")]],
                            )
                        except Exception:  # noqa: BLE001
                            pass
                now_m = time.monotonic()
                stale_cb = [k for k, ts in recent_user_callbacks.items() if now_m - ts > 60.0]
                for k in stale_cb:
                    recent_user_callbacks.pop(k, None)
                if pruned or stale_cb:
                    logger.debug("Housekeeper pruned %d metas, %d callback entries", pruned, len(stale_cb))
            except asyncio.CancelledError:
                break
            except Exception as exc:  # noqa: BLE001
                logger.debug("Housekeeper tick skipped: %s", exc)

    health_server = None
    if HEALTH_PORT > 0:
        async def _health_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await asyncio.wait_for(reader.read(512), timeout=2.0)
                body = json.dumps({
                    "status": "ok",
                    "uptime_sec": round(time.monotonic() - bot_start_time, 1),
                    "running_jobs": scheduler.running_count(),
                    "queued_jobs": scheduler.queued_count(),
                    "users": len(store.data.get("users", {})),
                    "subscribers": len(store.active_subscribers()),
                }).encode("utf-8")
                resp = (
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode("ascii")
                    + body
                )
                writer.write(resp)
                await writer.drain()
            except Exception:  # noqa: BLE001
                pass
            finally:
                writer.close()
        try:
            health_server = await asyncio.start_server(_health_handler, "0.0.0.0", HEALTH_PORT)
            logger.info("Healthcheck HTTP server listening on :%d/health", HEALTH_PORT)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not start healthcheck server on :%d: %s", HEALTH_PORT, exc)

    try:
        bot_cmds = [
            tl_types.BotCommand(command="start", description="Open dashboard"),
            tl_types.BotCommand(command="search", description="Search videos"),
            tl_types.BotCommand(command="video", description="Preview & download a URL"),
            tl_types.BotCommand(command="audio", description="Extract MP3 audio from URL"),
            tl_types.BotCommand(command="top", description="Browse top videos"),
            tl_types.BotCommand(command="random", description="Get a random video"),
            tl_types.BotCommand(command="favorites", description="View saved favorites"),
            tl_types.BotCommand(command="history", description="Recent downloads"),
            tl_types.BotCommand(command="settings", description="Customize bot settings"),
            tl_types.BotCommand(command="premium", description="Pro plans (Telegram Stars)"),
            tl_types.BotCommand(command="refer", description="Invite friends & earn Pro"),
            tl_types.BotCommand(command="watchlist", description="Manage actress alerts"),
            tl_types.BotCommand(command="leaderboard", description="Top downloaders"),
            tl_types.BotCommand(command="stats", description="Server & engine status"),
        ]
        await bot(tl_functions.bots.SetBotCommandsRequest(
            scope=tl_types.BotCommandScopeDefault(),
            lang_code="",
            commands=bot_cmds,
        ))
        logger.info("Synced %d slash commands to Telegram menu", len(bot_cmds))
    except Exception as exc:  # noqa: BLE001
        logger.debug("SetBotCommandsRequest skipped: %s", exc)

    init_runtime_primitives()
    scheduler.start()
    housekeeper_task = asyncio.create_task(background_housekeeper(), name="housekeeper")
    try:
        await bot.run_until_disconnected()
    finally:
        logger.info("Shutting down engine cleanly…")
        if health_server is not None:
            health_server.close()
            await health_server.wait_closed()
        housekeeper_task.cancel()
        try:
            await housekeeper_task
        except asyncio.CancelledError:
            pass
        await scheduler.stop()
        store.save()
        io_executor.shutdown(wait=False)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Bot stopped by user.")
