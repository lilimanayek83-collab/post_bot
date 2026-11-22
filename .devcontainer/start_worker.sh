#!/usr/bin/env bash
# postStartCommand: returns immediately (so the Codespace never "hangs" on it) and runs bootstrap.sh detached.
cd "$(dirname "$0")/.."
pkill -f "bootstrap.sh" 2>/dev/null || true
pkill -f "python bot.py" 2>/dev/null || true
setsid nohup bash .devcontainer/bootstrap.sh >/dev/null 2>&1 &
disown 2>/dev/null || true
exit 0
