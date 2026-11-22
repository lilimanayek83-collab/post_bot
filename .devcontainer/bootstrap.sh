#!/usr/bin/env bash
# Runs detached on every (re)start of the Codespace: make sure tools + Python deps exist, then run the worker.
# Every step is logged to bootstrap.log / worker.log, and key moments are uploaded to .worker-logs/ in the repo
# so the manager bot can show them in Telegram (/worker_log). A failed step never silently blocks the next one.
cd "$(dirname "$0")/.."
exec >> bootstrap.log 2>&1
echo "== $(date -u) bootstrap start (codespace=$CODESPACE_NAME role=$ROLE)"
mkdir -p data downloads temp torrents
export SESSION_DIR="$PWD/data"
report() { python3 .devcontainer/report_log.py "$1" || true; }
report "bootstrap started"

have_deps() {
  command -v ffmpeg >/dev/null 2>&1 && command -v aria2c >/dev/null 2>&1 && python - <<'PY' >/dev/null 2>&1
import importlib
for m in ("pyrogram", "motor", "pymongo", "PIL", "libtorrent"):
    importlib.import_module(m)
PY
}

if [ -z "$SKIP_INSTALL" ] && ! have_deps; then
  echo "-- installing dependencies (slow path; build the worker image to skip this)"
  SUDO=""; command -v sudo >/dev/null 2>&1 && SUDO="sudo"
  $SUDO apt-get update -y || echo "apt-get update failed (continuing)"
  $SUDO apt-get install -y --no-install-recommends ffmpeg aria2 gcc libc6-dev || echo "apt-get install failed"
  pip install --no-cache-dir -r requirements.txt || { echo "pip install FAILED"; report "pip install failed"; exit 1; }
  if ! have_deps; then echo "dependencies still missing after install"; report "deps still missing"; exit 1; fi
fi
echo "-- dependencies ready"
report "dependencies ready, starting worker"

fails=0
while true; do
  python bot.py >> worker.log 2>&1; rc=$?
  [ "$rc" -eq 0 ] && { echo "worker finished normally"; break; }
  fails=$((fails + 1)); echo "worker crashed (exit $rc), attempt $fails/5"
  if [ "$fails" -ge 5 ]; then report "worker keeps crashing"; break; fi
  sleep "${BOOT_RETRY_SLEEP:-5}"
done
