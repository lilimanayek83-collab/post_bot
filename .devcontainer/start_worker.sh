#!/usr/bin/env bash
# Launcher (postCreate/postStart/postAttach and the manager's SSH call). Returns in ~3 s, starts bootstrap.sh detached,
# VERIFIES it really came up, retries with a double-fork if not, and uploads launcher.log so the manager can see it.
cd "$(dirname "$0")/.."
echo "$(date -u) launcher ran: user=$(id -un) pwd=$PWD" >> launcher.log
setsid nohup bash .devcontainer/bootstrap.sh >/dev/null 2>&1 < /dev/null &
sleep 3
if [ ! -f bootstrap.log ]; then
  echo "$(date -u) bootstrap did not start; retrying with a double fork" >> launcher.log
  python3 - <<'PY' >> launcher.log 2>&1
import os, sys
if os.fork() == 0:
    os.setsid()
    if os.fork() == 0:
        os.chdir(os.getcwd())
        fd = os.open(os.devnull, os.O_RDWR)
        for n in (0, 1, 2):
            os.dup2(fd, n)
        os.execvp("bash", ["bash", ".devcontainer/bootstrap.sh"])
    os._exit(0)
PY
  sleep 3
fi
if [ -f bootstrap.log ]; then echo "$(date -u) bootstrap is running" >> launcher.log
else echo "$(date -u) bootstrap STILL not running" >> launcher.log; fi
python3 .devcontainer/report_log.py "launcher finished" >/dev/null 2>&1 || true
exit 0
