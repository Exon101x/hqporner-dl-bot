#!/usr/bin/env bash
# Termux (Android aarch64) setup & runner for HQPorner Telegram Bot (2 GB MTProto)
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_DIR}"

if [[ ! -f ".env" ]]; then
  cp .env.example .env
  echo "Created .env — edit it with your credentials first: nano .env"
  exit 1
fi

export DEBIAN_FRONTEND=noninteractive
pkg update -y
pkg upgrade -y -o Dpkg::Options::="--force-confold" || true
pkg install -y \
  python git clang libffi openssl libxml2 libxslt \
  python-lxml python-pillow libjpeg-turbo zlib ffmpeg

if [[ ! -d ".venv" ]]; then
  python -m venv --system-site-packages .venv
fi

# shellcheck disable=SC1091
source .venv/bin/activate
python -m pip install --upgrade pip

# Install core dependencies (using Termux prebuilt python-pillow / python-lxml via --system-site-packages)
pip install --no-cache-dir \
  unofficial-api-for-hqporner \
  "telethon>=1.36.0" \
  "python-dotenv>=1.0.0" \
  "pymongo[srv]>=4.6.0"

# cryptg speeds up MTProto uploads but may require Rust on Android; fall back gracefully if unavailable
if ! python -c "import cryptg" >/dev/null 2>&1; then
  pip install --no-cache-dir "cryptg>=0.4.0" || echo "Note: cryptg could not be built on this device; continuing with built-in AES."
fi

if command -v termux-wake-lock >/dev/null 2>&1; then
  termux-wake-lock || true
fi

python -u bot.py
