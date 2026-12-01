# HQ DL Bot — 2 GB MTProto Media Downloader

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Exon101x/hqporner-dl-bot/blob/main/notebooks/colab_runner.ipynb) [![Kaggle Notebook](https://kaggle.com/static/images/open-in-kaggle.svg)](https://kaggle.com/kernels/welcome?src=https://github.com/Exon101x/hqporner-dl-bot/blob/main/notebooks/kaggle_runner.ipynb)

An asynchronous, cross-platform Telegram bot with **native 2 GB MTProto uploads**, **parallel HTTP Range downloads**, **Telegram Stars (`XTR`) Pro subscriptions**, **MongoDB Atlas / SQLite / PostgreSQL / JSON storage**, and a clean minimal SaaS UI—built on [`unofficial-api-for-hqporner`](https://github.com/EchterAlsFake/unofficial-api-for-hqporner) by **EchterAlsFake** and [`Telethon`](https://github.com/LonamiWebs/Telethon).

---

## Credits & Upstream Attribution

* **Upstream API Author:** [**EchterAlsFake**](https://github.com/EchterAlsFake) — [`EchterAlsFake/unofficial-api-for-hqporner`](https://github.com/EchterAlsFake/unofficial-api-for-hqporner) ([API Docs](https://github.com/EchterAlsFake/API_Docs) | [Ko-fi](https://ko-fi.com/EchterAlsFake) | [PayPal](https://paypal.me/EchterAlsFake))
* **Bot Maintainer:** [**Exon101x**](https://github.com/Exon101x/hqporner-dl-bot)

---

## Key Features

* **Fast Parallel Downloads & 2 GB Uploads:** Multi-connection HTTP `Range` downloader (`DOWNLOAD_WORKERS=8`) with automatic fallback, paired with a 512 KB parallel MTProto uploader (`UPLOAD_WORKERS=8` + `cryptg` AES) and colorful animated progress cards.
* **Search & Discovery Suite:** Interactive **Search & Discovery Hub** (`🔍 Search & Discover`), recent searches, 8 quick categories, inline `@yourbot <query>` search, **Views / Duration** sorting, and **Related Videos** on every card.
* **Rich Previews, Subtitles & Audio:** Pre-download thumbnail previews, **5s GIF Preview** & **3×3 Grid** contact sheets, automatic `.vtt`/`.srt` subtitle scraping and MP4 soft-muxing, plus `/audio` MP3 extraction.
* **Custom Renaming, Watermarks & FFmpeg:** `/rename`, `/setprefix`, `/setsuffix`, `/setthumb` (`≤320×320` JPEG), `/setwatermark`, Pro `/clip` trimming, and automatic `ffmpeg` splitting for files >2 GB.
* **Telegram Stars (`XTR`) Pro & Growth:** Built-in `/premium` store, native Stars invoices, `/paysupport`, 48h/12h auto-expiry reminders, `/follow` actress watchlist alerts, `/refer` rewards, `/promo` & `/redeem`, `/leaderboard`, and multi-channel Force-Subscribe (`/setforcesub`).
* **Full Admin Console (`/admin`):** Interactive User Profile Inspector (Name, `@username`, `User ID`, `t.me` profile link, User History, `/dm`), live limit/price editing, Stars refunds (`/refund`), JSON/CSV backups (`/backup`, `/exportcsv`), and log channel mirroring.
* **Pluggable Databases & Universal OS Support:** **MongoDB Atlas** (`mongodb+srv://` with Termux DNS fallback), **SQLite WAL**, **PostgreSQL**, and **Atomic JSON**, running on **Windows, macOS, Linux, Termux, Docker, Kaggle, and Colab**.

---

## Commands

### User & Tool Commands
| Command | Description |
| :--- | :--- |
| `/start`, `/help` | Open the Dashboard (supports `ref_<id>` referral links) |
| `/search [query]` | Open Search & Discovery Hub or search videos directly |
| `/video <url>` / `/audio <url>` | Preview & download video or extract MP3 audio |
| `/top [week\|month\|all_time]` | Browse top videos by timeframe |
| `/random` / `/brazzers` | Random video or Brazzers catalog |
| `/category <name>` / `/actress <name>` | Browse by category or actress |
| `/favorites` / `/history` | View saved favorites or recent downloads |
| `/settings` | Configure quality, Video/Doc mode, thumbs, spoiler, page size, EN/HI/ES |
| `/rename <name> \| <url>` | Download with a custom filename (or reply to a preview card) |
| `/setprefix` / `/setsuffix` | Persistent filename prefix or suffix (`clear` to reset) |
| `/setthumb` / `/clearthumb` | Reply to a photo to use as your custom upload thumbnail |
| `/setwatermark <text\|clear>` | Add a corner text watermark on uploaded videos |
| `/clip <start> <end> <url>` | *(Pro)* Trim a time range (`MM:SS` or `HH:MM:SS`) via `ffmpeg` |
| `/follow`, `/unfollow`, `/watchlist` | *(Pro)* Auto-DM alerts when followed actresses release new videos |
| `/premium`, `/paysupport` | Buy Pro via Telegram Stars (`XTR`) or view Stars receipts |
| `/refer`, `/redeem <code>`, `/leaderboard` | Referral link, promo redemption, and top downloaders |
| `/queue`, `/profile`, `/stats` | Active queue, account limits, and live server/speed stats |

### Admin Console Commands (`ADMIN_USER_IDS`)
| Command | Description |
| :--- | :--- |
| `/admin` | Open interactive Admin Control Panel |
| `/users`, `/user <id>`, `/dm <id> <msg>` | User Manager, full Profile Inspector, and direct messaging |
| `/ban` / `/unban <id>`, `/vip` / `/unvip <id>`, `/allow` / `/disallow <id>` | Role, ban, and whitelist management |
| `/grant <id> <days\|lifetime>`, `/revoke <id>` | Manual Pro subscription control |
| `/setprice <plan> <stars>`, `/refund <charge_id>` | Edit Star prices live or issue Stars refunds |
| `/promo <code> <days\|lifetime> [uses]` | Create redeemable Pro promo codes |
| `/setlimit <key> <val>`, `/resetquota <id\|all>` | Update `daily`, `dlcd`, `cmdcd`, `slots`, `maxmb`, `workers` live |
| `/maintenance [on\|off]`, `/pause [on\|off]` | Toggle maintenance mode or pause global downloads |
| `/setforcesub <@ch1,@ch2\|off>`, `/setlogchannel <id\|off>` | Configure Force-Sub channels & log/mirror channel |
| `/backup`, `/exportcsv`, `/cancelall`, `/broadcast <msg>` | Export JSON/CSV snapshots, cancel all jobs, or announce |

---

## Deployment (Any Machine)

### Universal One-Command Launcher (Windows / macOS / Linux / Termux)
```bash
git clone https://github.com/Exon101x/hqporner-dl-bot.git
cd hqporner-dl-bot
cp .env.example .env   # Fill in TELEGRAM_BOT_TOKEN, TELEGRAM_API_ID, TELEGRAM_API_HASH
python run.py
```

### Platform-Specific Launchers
* **Windows:** Double-click `scripts/run_windows.bat` (or run `python run.py`).
* **macOS (Intel / Apple Silicon):** `bash scripts/run_macos.sh` (auto-installs `ffmpeg` via Homebrew if available).
* **Termux (Android `aarch64`):** `bash scripts/run_termux.sh` (uses prebuilt `python-pillow`, `python-lxml`, `ffmpeg`, optional `cryptg`, wake-lock, and MongoDB Atlas DNS fallback).
* **Linux VPS (`systemd`):** `sudo bash scripts/run_vps.sh` (sets up `.venv` + `hqporner-bot.service`).
* **Docker / Cloud:** `docker compose up -d --build` (uses `Dockerfile` + persistent `./data` volume).
* **Kaggle / Colab:** Click the badges at the top of this README.

---

## License & Disclaimer

* **AGPLv3 License:** Integrates [`EchterAlsFake/unofficial-api-for-hqporner`](https://github.com/EchterAlsFake/unofficial-api-for-hqporner) (GNU AGPLv3). Hosting or distributing this bot requires complying with AGPLv3 or obtaining a commercial license from `EchterAlsFakeBS@proton.me`.
* **Disclaimer:** Unofficial project. Users are responsible for complying with target website rules, copyright laws, and local regulations.