#!/usr/bin/env bash
# macOS (Intel & Apple Silicon) setup & runner for HQPorner Telegram Bot
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_DIR}"

if command -v brew >/dev/null 2>&1; then
  if ! command -v ffmpeg >/dev/null 2>&1; then
    echo "Installing ffmpeg via Homebrew..."
    brew install ffmpeg
  fi
fi

exec python3 run.py
