# HQ DL Bot — 2 GB MTProto Media Downloader

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Exon101x/hqporner-dl-bot/blob/main/notebooks/colab_runner.ipynb) [![Kaggle Notebook](https://kaggle.com/static/images/open-in-kaggle.svg)](https://kaggle.com/kernels/welcome?src=https://github.com/Exon101x/hqporner-dl-bot/blob/main/notebooks/kaggle_runner.ipynb)

An asynchronous, multi-user Telegram bot with **native 2 GB MTProto uploads**, **Telegram Stars (`XTR`) Pro subscriptions**, **pluggable MongoDB Atlas / SQLite / PostgreSQL / JSON storage**, and a clean minimal SaaS dashboard UI—built on top of [`unofficial-api-for-hqporner`](https://github.com/EchterAlsFake/unofficial-api-for-hqporner) by **EchterAlsFake** and [`Telethon`](https://github.com/LonamiWebs/Telethon).

---

## Credits & Upstream Attribution

* **Upstream API Author:** [**EchterAlsFake**](https://github.com/EchterAlsFake) — [`EchterAlsFake/unofficial-api-for-hqporner`](https://github.com/EchterAlsFake/unofficial-api-for-hqporner) ([API Docs](https://github.com/EchterAlsFake/API_Docs) | [Ko-fi](https://ko-fi.com/EchterAlsFake) | [PayPal](https://paypal.me/EchterAlsFake))
* **Bot Maintainer:** [**Exon101x**](https://github.com/Exon101x/hqporner-dl-bot)

---

## Key Features

* **Instant 2 GB MTProto Uploads:** Parallel 512 KB chunk uploader (`UPLOAD_WORKERS=8`) with `cryptg` C-accelerated AES, global upload concurrency control, and `FloodWaitError` backoff—no C++ `telegram-bot-api` build required.
* **Clean Minimal SaaS UI:** Crisp key-value `<pre>` tables across Dashboard, Account Settings, Bot Settings, Server Status, Active Queue, Pro Subscriptions, and Admin Console, with **EN / HI / ES** language switching.
* **Telegram Stars (`XTR`) Subscriptions:** Built-in `/premium` store (Weekly, Monthly, Quarterly, Lifetime), native Stars invoices, stacking renewals, `/paysupport`, auto-expiry reminders (48h & 12h), and admin `/refund` support.
* **Priority Queue & Instant Cache:** `Admin > VIP/Pro > Standard` priority worker pool, 15-minute metadata TTL cache, and Telegram media cache for instant `<1s` repeat deliveries.
* **Custom Renaming & FFmpeg Tools:** `/rename`, `/setprefix`, `/setsuffix`, `/setthumb` (auto-resized to `≤320×320` JPEG), Pro `/clip` trimming, and automatic `ffmpeg` splitting for files over 2 GB.
* **Growth & Channel Controls:** Force-Subscribe channel gate (`/setforcesub`), referral rewards (`/refer`), promo vouchers (`/promo` & `/redeem`), inline search (`@yourbot <query>`), and log/dump channel mirroring (`/setlogchannel`).
* **Pluggable Databases:** Supports **MongoDB Atlas** (`mongodb+srv://`), **SQLite WAL**, **PostgreSQL**, and **Atomic JSON** (default), with automatic one-time migration from `bot_data.json` and portable `/backup` + `/exportcsv` exports.

---

## Commands

### User & Tool Commands
| Command | Description |
| :--- | :--- |
| `/start`, `/help` | Open the main Dashboard (supports `ref_<id>` referral links) |
| `/video <url>` | Fetch preview thumbnail, metadata, and quality buttons |
| `/search <query>` | Search videos with paginated results & Pro Batch Top 5 |
| `/top [week\|month\|all_time]` | Browse top videos by timeframe |
| `/random` / `/brazzers` | Fetch a random video or browse Brazzers |
| `/category <name>` / `/actress <name>` | Browse by category or actress |
| `/favorites` / `/history` | View saved favorites or recent downloads |
| `/settings` | Configure quality, Video/Doc mode, thumbnails, spoiler, page size, language |
| `/rename <name> \| <url>` | Download with a custom filename (or reply to a preview card) |
| `/setprefix` / `/setsuffix` | Set persistent filename prefix or suffix (`clear` to reset) |
| `/setthumb` / `/clearthumb` | Reply to a photo to use as your custom upload thumbnail |
| `/clip <start> <end> <url>` | *(Pro)* Trim a time range (`MM:SS` or `HH:MM:SS`) via `ffmpeg` |
| `/premium`, `/paysupport` | Buy Pro via Telegram Stars (`XTR`) or view Stars receipt IDs |
| `/refer` / `/redeem <code>` | Get your referral link or redeem a promo voucher |
| `/queue`, `/profile`, `/stats` | Inspect active queue, account limits, and live server status |

### Admin Console Commands (`ADMIN_USER_IDS`)
| Command | Description |
| :--- | :--- |
| `/admin` | Open interactive Admin Control Panel |
| `/users`, `/user <id>` | Paginated user manager & per-user inspector |
| `/ban` / `/unban <id>` | Ban or unban a user |
| `/vip` / `/unvip <id>` | Grant or remove permanent VIP status |
| `/allow` / `/disallow <id>` | Manage dynamic whitelist (for Private/Whitelist mode) |
| `/grant <id> <days\|lifetime>`, `/revoke <id>` | Grant or revoke Pro subscriptions manually |
| `/setprice <plan> <stars>`, `/refund <charge_id>` | Edit Star prices live or refund a Stars payment |
| `/promo <code> <days\|lifetime> [uses]` | Create redeemable Pro promo codes |
| `/setlimit <key> <val>`, `/resetquota <id\|all>` | Update `daily`, `dlcd`, `cmdcd`, `slots`, `maxmb`, `workers` live |
| `/maintenance [on\|off]`, `/pause [on\|off]` | Toggle maintenance mode or pause global downloads |
| `/setforcesub <@ch\|off>`, `/setlogchannel <id\|off>` | Configure Force-Subscribe gate & mirror/log channel |
| `/backup`, `/exportcsv`, `/cancelall`, `/broadcast <msg>` | Export JSON/CSV snapshots, cancel all jobs, or announce |

---

## Configuration (`.env`)

Copy `.env.example` to `.env` and fill in your credentials:

| Variable | Required | Default | Description |
| :--- | :--- | :--- | :--- |
| `TELEGRAM_BOT_TOKEN` | Yes | — | Bot token from [@BotFather](https://t.me/BotFather) |
| `TELEGRAM_API_ID` | Yes | — | API ID from [my.telegram.org/apps](https://my.telegram.org/apps) |
| `TELEGRAM_API_HASH` | Yes | — | API Hash from [my.telegram.org/apps](https://my.telegram.org/apps) |
| `ADMIN_USER_IDS` | No | *(empty)* | Comma-separated admin Telegram user IDs |
| `ALLOWED_USER_IDS` | No | *(empty)* | Comma-separated initial whitelist IDs (enables Private mode) |
| `DATABASE_URL` / `MONGODB_URI` | No | *(empty)* | `sqlite`, `sqlite:///bot_data.db`, `mongodb+srv://...`, or `postgresql://...` |
| `MONGODB_DB` / `SQLITE_DB_FILE` | No | `hqporner_bot` / `bot_data.db` | Database name (MongoDB) or path (SQLite) |
| `BOT_DATA_FILE` | No | `bot_data.json` | Atomic JSON state file (used when `DATABASE_URL` is empty) |
| `FORCE_SUB_CHANNEL` | No | *(empty)* | `@channel` or channel ID required for free users |
| `LOG_CHANNEL_ID` | No | *(empty)* | Private channel ID (`-100...`) for media mirroring & logs |
| `HEALTH_PORT` | No | `0` | Port for HTTP `GET /health` JSON status (`0` = disabled) |
| `MAX_UPLOAD_MB` / `UPLOAD_WORKERS` | No | `2000` / `8` | Max file size (auto-splits above limit) & parallel upload workers |
| `MAX_CONCURRENT_DOWNLOADS` | No | `3` | Global worker pool size |
| `DAILY_DOWNLOAD_LIMIT` / `DOWNLOAD_COOLDOWN_SEC` | No | `15` / `30` | Default free daily quota (`0` = unlimited) & cooldown |

---

## Quick Deployment

### 1. Termux (Android `aarch64`)
```bash
git clone https://github.com/Exon101x/hqporner-dl-bot.git
cd hqporner-dl-bot
cp .env.example .env && nano .env
bash scripts/run_termux.sh
```
> `scripts/run_termux.sh` automatically installs Termux's prebuilt `python-pillow`, `python-lxml`, and `ffmpeg` packages, skips `cryptg` gracefully if Rust isn't installed, acquires `termux-wake-lock`, and uses a built-in DNS fallback for MongoDB Atlas (`mongodb+srv://`) on Android.

### 2. Linux VPS (Ubuntu / Debian, No Docker)
```bash
git clone https://github.com/Exon101x/hqporner-dl-bot.git
cd hqporner-dl-bot
cp .env.example .env && nano .env
sudo bash scripts/run_vps.sh
```
This installs `ffmpeg` and dependencies into `.venv/` and registers `hqporner-bot.service` under `systemd` (`sudo journalctl -u hqporner-bot -f` for logs).

### 3. Kaggle / Google Colab
Click either badge at the top of this README, enable Internet (on Kaggle), enter your Telegram credentials in the form, and run all cells.

---

## License & Disclaimer

* **AGPLv3 License:** Integrates [`EchterAlsFake/unofficial-api-for-hqporner`](https://github.com/EchterAlsFake/unofficial-api-for-hqporner) (GNU AGPLv3). Hosting or distributing this bot requires complying with AGPLv3 or obtaining a commercial license from `EchterAlsFakeBS@proton.me`.
* **Disclaimer:** Unofficial project. Users are responsible for complying with target website rules, copyright laws, and local regulations.