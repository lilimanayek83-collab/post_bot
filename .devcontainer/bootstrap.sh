#!/usr/bin/env bash
# Runs detached on every (re)start of the Codespace: make sure tools + Python deps exist, then run the worker.
# Every step is logged to bootstrap.log / worker.log, and key moments are uploaded to .worker-logs/ in the repo
# so the manager bot can show them in Telegram (/worker_log). A failed step never silently blocks the next one.
cd "$(dirname "$0")/.."
# Sessions started over SSH get a minimal PATH (no pip/python/apt) — set a full one explicitly.
export PATH="$HOME/.local/bin:/usr/local/python/current/bin:/usr/local/bin:/usr/local/sbin:/usr/bin:/usr/sbin:/bin:/sbin:$PATH"
PY="$(command -v python || command -v python3 || true)"
# Started from several lifecycle hooks on purpose; only the first one does the work.
exec 9> .bootstrap.lock
flock -n 9 || exit 0
exec >> bootstrap.log 2>&1
echo "== $(date -u) bootstrap start (codespace=$CODESPACE_NAME role=$ROLE user=$(id -un) python=$PY)"
echo "PATH=$PATH"
if [ -z "$PY" ]; then echo "no python interpreter found"; python3 .devcontainer/report_log.py "no python found" 2>/dev/null; exit 1; fi
mkdir -p data downloads temp torrents
export SESSION_DIR="$PWD/data"
report() { "$PY" .devcontainer/report_log.py "$1" || true; }
report "bootstrap started"

# Sessions started over SSH may not have the Codespaces secrets in their environment; load them from the file
# Codespaces keeps them in (only fills variables that are still empty).
if [ -f /workspaces/.codespaces/shared/user-secrets-envs.json ]; then
  eval "$("$PY" - /workspaces/.codespaces/shared/user-secrets-envs.json <<'PY'
import json, os, shlex, sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    d = {}
if isinstance(d, dict):
    for k, v in d.items():
        if isinstance(v, str) and k.replace("_", "").isalnum() and not os.environ.get(k):
            print("export %s=%s" % (k, shlex.quote(v)))
PY
)"
fi

missing=""
for v in ROLE API_ID API_HASH BOT_TOKEN DB_URL; do [ -z "${!v}" ] && missing="$missing $v"; done
if [ -n "$missing" ] || [ "$ROLE" != "worker" ]; then
  echo "SECRETS MISSING: empty or wrong:${missing:- ROLE(must be worker)} — the manager's Codespaces secrets did not reach this Codespace"
  report "SECRETS MISSING"
  exit 1
fi

have_deps() {
  command -v ffmpeg >/dev/null 2>&1 && command -v aria2c >/dev/null 2>&1 && "$PY" - <<'PY' >/dev/null 2>&1
import importlib
for m in ("pyrogram", "motor", "pymongo", "PIL", "libtorrent"):
    importlib.import_module(m)
PY
}

if [ -z "$SKIP_INSTALL" ] && ! command -v apt-get >/dev/null 2>&1 && ! "$PY" -m pip --version >/dev/null 2>&1; then
  echo "CONTAINER FAILED: no apt-get and no pip here — Codespaces fell back to its bare recovery container because the devcontainer failed to build"
  report "CONTAINER FAILED"
  exit 1
fi

if [ -z "$SKIP_INSTALL" ] && ! have_deps; then
  echo "-- installing dependencies (slow path; build the worker image to skip this)"
  SUDO=""; [ "$(id -u)" != "0" ] && command -v sudo >/dev/null 2>&1 && SUDO="sudo -n"
  APT="$(command -v apt-get || echo /usr/bin/apt-get)"
  $SUDO "$APT" update -y || echo "apt-get update failed (continuing)"
  $SUDO "$APT" install -y --no-install-recommends ffmpeg aria2 gcc libc6-dev || echo "apt-get install failed"
  "$PY" -m pip install --no-cache-dir -r requirements.txt || { echo "pip install FAILED"; report "pip install failed"; exit 1; }
  if ! have_deps; then echo "dependencies still missing after install"; report "deps still missing"; exit 1; fi
fi
echo "-- dependencies ready"
report "dependencies ready, starting worker"

fails=0
while true; do
  "$PY" bot.py >> worker.log 2>&1; rc=$?
  [ "$rc" -eq 0 ] && { echo "worker finished normally"; break; }
  fails=$((fails + 1)); echo "worker crashed (exit $rc), attempt $fails/5"
  if [ "$fails" -ge 5 ]; then report "worker keeps crashing"; break; fi
  sleep "${BOOT_RETRY_SLEEP:-5}"
done
