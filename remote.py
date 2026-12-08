# ==================== MANAGER / WORKER SPLIT ====================
# ROLE=manager  -> always-on bot (AWS). Talks to users, matches anime, owns the GitHub accounts, and for every
#                  torrent job: picks a GitHub account with free Codespaces hours, creates a Codespace, waits for
#                  the worker to finish, then deletes the Codespace.
# ROLE=worker   -> runs INSIDE a Codespace (one Codespace = one job). Downloads -> encodes -> uploads -> posts,
#                  reports back through MongoDB, then exits. It logs in with the SAME bot token as the manager
#                  (Telegram allows several simultaneous sessions per bot), but never listens for updates.
# ROLE=standalone (default) -> the old single-process bot; this module is not used.
#
# Manager and worker never talk to each other directly: everything goes through the `remote_jobs` collection.
import asyncio
import base64
import hashlib
import inspect
import json
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from pyrogram import Client, filters, StopPropagation
from pyrogram.types import InlineKeyboardButton as Btn, InlineKeyboardMarkup as Markup

API = "https://api.github.com"
TERMINAL = ("done", "failed", "cancelled")
FREE_QUOTA_CORE_HOURS = {"free": 120, "pro": 180}     # GitHub's monthly included Codespaces compute (core-hours)
DEFAULT_MIN_HOURS = 1.0

REPO_NAME = os.getenv("WORKER_REPO_NAME", "post_bot")          # default repo name looked up under each account
DEFAULT_MACHINE = os.getenv("CODESPACE_MACHINE", "auto")   # auto = 4-core if the repo offers it, else the biggest below
DEFAULT_MAX_CONCURRENT = int(os.getenv("CODESPACES_PER_ACCOUNT", "2"))
LAUNCH_TIMEOUT = int(os.getenv("CODESPACE_LAUNCH_TIMEOUT", "1500"))  # s: no worker heartbeat after creation
STALE_AFTER = int(os.getenv("WORKER_STALE_SECONDS", "300"))          # s: heartbeat older than this = suspicious
DEAD_AFTER = int(os.getenv("WORKER_DEAD_SECONDS", "1800"))
MAX_JOB_HOURS = float(os.getenv("MAX_REMOTE_JOB_HOURS", "14"))
MAX_RESTARTS = 3
MAX_LAUNCH_ATTEMPTS = 5
TICK = 30
CREATE_TIMEOUT = int(os.getenv("CODESPACE_CREATE_TIMEOUT", "900"))   # s stuck while GitHub builds the container
BOOT_TIMEOUT = int(os.getenv("WORKER_BOOT_TIMEOUT", "1200"))          # s Codespace is Available but no worker connected
BUILDING_STATES = ("Queued", "Provisioning", "Starting", "Created", "Awaiting", "Updating", "Rebuilding")
STUCK_HINT = ("Use /worker_log to read what the Codespace reported. Or open github.com/codespaces → that Codespace → ⋯ → *View creation log* (or in the Codespace: "
              "Ctrl+Shift+P → \"Codespaces: View Creation Log\") to see why. Common causes: the worker image "
              "package is still private, or `.devcontainer` install failed.")

ctx = None                 # set by install()/worker_main()
_quota_cache: Dict[str, tuple] = {}
_machine_cache: Dict[str, tuple] = {}
_wait_notified: set = set()
_last_seen: Dict[str, tuple] = {}


# ---------------------------------------------------------------- GitHub REST
class GHError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(f"GitHub {status}: {message}")
        self.status, self.message = status, message


def _http(token: str, method: str, path: str, body=None, params=None) -> Tuple[int, Any]:
    url = path if path.startswith("http") else API + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "post-bot-manager",
        "Content-Type": "application/json",
    })
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw) if raw else {}
        except Exception:
            return e.code, {"message": raw.decode("utf-8", "ignore")[:200]}


async def gh(token: str, method: str, path: str, body=None, params=None) -> Tuple[int, Any]:
    return await asyncio.to_thread(_http, token, method, path, body, params)


def _msg(js) -> str:
    return (js.get("message") if isinstance(js, dict) else str(js)) or "unknown error"


async def whoami(token: str) -> dict:
    st, js = await gh(token, "GET", "/user")
    if st != 200:
        raise GHError(st, _msg(js))
    return {"login": js["login"], "plan": ((js.get("plan") or {}).get("name") or "free").lower()}


def pick_machine(machines: List[dict], pref: Optional[str]) -> Tuple[str, int]:
    """Explicit machine if offered; otherwise 4-core (fast encodes for the same quota), else the largest smaller one."""
    by_name = {m["name"]: m for m in machines}
    if pref and pref != "auto" and pref in by_name:
        return pref, int(by_name[pref]["cpus"])
    if not machines:
        return "basicLinux32gb", 2
    ms = sorted(machines, key=lambda m: int(m["cpus"]))
    four = [m for m in ms if int(m["cpus"]) == 4]
    below = [m for m in ms if int(m["cpus"]) < 4]
    m = four[0] if four else (below[-1] if below else ms[0])
    return m["name"], int(m["cpus"])


async def resolve_machine(acc: dict, force: bool = False) -> Tuple[str, int, List[dict]]:
    key = f"{acc['_id']}|{acc.get('repo')}"
    hit = _machine_cache.get(key)
    if hit and not force and time.time() - hit[0] < 3600:
        machines = hit[1]
    else:
        st, js = await gh(acc["token"], "GET", f"/repos/{acc['repo']}/codespaces/machines")
        if st != 200:
            raise GHError(st, _msg(js))
        machines = js.get("machines", [])
        _machine_cache[key] = (time.time(), machines)
    name, cores = pick_machine(machines, acc.get("machine") or DEFAULT_MACHINE)
    return name, cores, machines


async def machine_cores(acc: dict, force: bool = False) -> Tuple[int, List[dict]]:
    """cores of the account's machine type + the list of machines the repo offers."""
    _, cores, machines = await resolve_machine(acc, force)
    return cores, machines


def _month() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


async def ledger_used(login: str) -> float:
    doc = await ctx.db.db.gh_ledger.find_one({"_id": f"{login}:{_month()}"})
    return float(doc["core_hours"]) if doc else 0.0


async def ledger_add(login: str, core_hours: float):
    await ctx.db.db.gh_ledger.update_one({"_id": f"{login}:{_month()}"}, {"$inc": {"core_hours": core_hours}},
                                        upsert=True)


async def remaining_hours(acc: dict, force: bool = False) -> Tuple[float, str]:
    """Wall-clock hours of Codespace time left this month on the chosen machine type.

    remaining = (monthly quota - used core-hours) / cores.  `used` is the larger of GitHub's billing report and our
    own ledger (job runtime x cores), so if the billing endpoint is unavailable to the token we still never overspend.
    """
    login = acc["_id"]
    hit = _quota_cache.get(login)
    if hit and not force and time.time() - hit[0] < 300:
        return hit[1], hit[2]
    try:
        cores, _ = await machine_cores(acc)
    except Exception:
        cores = int(acc.get("cores") or 2)
    quota = float(acc.get("quota_core_hours") or FREE_QUOTA_CORE_HOURS.get(acc.get("plan", "free"), 120))
    used_api, note = None, "local ledger only"
    now = datetime.now(timezone.utc)
    try:
        st, js = await gh(acc["token"], "GET", f"/users/{login}/settings/billing/usage",
                          params={"year": now.year, "month": now.month})
        if st == 200:
            total = 0.0
            for it in js.get("usageItems", []):
                if str(it.get("product", "")).lower() != "codespaces":
                    continue
                sku, unit = str(it.get("sku", "")).lower(), str(it.get("unitType", "")).lower()
                if "storage" in sku or "gigabyte" in unit:
                    continue
                m = re.search(r"(\d+)[- ]?core", sku)
                total += float(it.get("quantity") or 0) * (int(m.group(1)) if m else cores)
            used_api, note = total, "GitHub billing + ledger"
        else:
            note = f"billing API {st} -> local ledger only"
    except Exception as e:
        note = f"billing API failed ({e}) -> local ledger only"
    used = max(used_api or 0.0, await ledger_used(login))
    hours = max(0.0, quota - used) / max(cores, 1)
    _quota_cache[login] = (time.time(), hours, note)
    return hours, note


# ---- Codespaces secrets: how the worker gets API_ID / BOT_TOKEN / DB_URL ... (sealed-box encrypted) ----
def worker_env() -> Dict[str, str]:
    c = ctx.Config
    env = {
        "ROLE": "worker",
        "API_ID": str(c.API_ID),
        "API_HASH": c.API_HASH,
        "BOT_TOKEN": c.BOT_TOKEN,          # same bot as the manager
        "DB_URL": c.DB_URL,
        "DB_NAME": c.DB_NAME,
    }
    for k in ("MAX_TORRENT_SIZE_GB", "DISK_HEADROOM_FACTOR", "TORRENT_METADATA_TIMEOUT",
              "TORRENT_STALL_TIMEOUT", "ENCODE_TIMEOUT"):
        if os.getenv(k):
            env[k] = os.getenv(k)
    return env


async def secrets_shared(acc: dict, repo_id: int) -> bool:
    """Ask GitHub whether the worker secrets exist AND are shared with this repo (our stored hash can go stale,
    e.g. if the repo was re-created, which gives it a new id, or a secret was deleted by hand)."""
    for name in ("ROLE", "DB_URL", "BOT_TOKEN"):
        st, js = await gh(acc["token"], "GET", f"/user/codespaces/secrets/{name}/repositories")
        if st != 200 or not any(int(r.get("id", -1)) == int(repo_id) for r in js.get("repositories", [])):
            return False
    return True


async def ensure_secrets(acc: dict, force: bool = False):
    env = worker_env()
    token = acc["token"]
    st, repo = await gh(token, "GET", f"/repos/{acc['repo']}")
    if st != 200:
        raise GHError(st, f"repo {acc['repo']}: {_msg(repo)}")
    digest = hashlib.sha256(json.dumps([env, acc.get("repo"), repo["id"]], sort_keys=True).encode()).hexdigest()
    if not force and acc.get("secrets_hash") == digest and await secrets_shared(acc, repo["id"]):
        return
    from nacl import encoding, public
    st, pk = await gh(token, "GET", "/user/codespaces/secrets/public-key")
    if st != 200:
        raise GHError(st, f"secrets public key: {_msg(pk)} (token needs the `codespace` scope)")
    box = public.SealedBox(public.PublicKey(pk["key"].encode(), encoding.Base64Encoder()))
    for name, value in env.items():
        enc = base64.b64encode(box.encrypt(value.encode())).decode()
        st, js = await gh(token, "PUT", f"/user/codespaces/secrets/{name}", {
            "encrypted_value": enc, "key_id": pk["key_id"], "selected_repository_ids": [repo["id"]]})
        if st not in (201, 204):
            raise GHError(st, f"secret {name}: {_msg(js)}")
    if not await secrets_shared(acc, repo["id"]):
        raise GHError(0, "secrets were uploaded but GitHub doesn't list them as shared with the repo "
                         "(check github.com/settings/codespaces → Codespaces secrets → repository access)")
    await ctx.db.db.gh_accounts.update_one({"_id": acc["_id"]}, {"$set": {"secrets_hash": digest}})
    acc["secrets_hash"] = digest


async def create_codespace(acc: dict, job_id: str) -> str:
    machine, _, _ = await resolve_machine(acc)
    body = {"machine": machine, "display_name": f"worker-{job_id}"[:48],
            "idle_timeout_minutes": 240, "retention_period_minutes": 120}
    if acc.get("ref"):
        body["ref"] = acc["ref"]
    st, js = await gh(acc["token"], "POST", f"/repos/{acc['repo']}/codespaces", body)
    if st not in (201, 202):
        raise GHError(st, _msg(js))
    return js["name"]


async def cs_state(acc: dict, name: str) -> Optional[str]:
    """Codespace state ('Available', 'Shutdown', ...) or None when it no longer exists."""
    st, js = await gh(acc["token"], "GET", f"/user/codespaces/{name}")
    if st == 404:
        return None
    if st != 200:
        return "Unknown"
    return js.get("state", "Unknown")


async def cs_start(acc: dict, name: str) -> bool:
    st, _ = await gh(acc["token"], "POST", f"/user/codespaces/{name}/start")
    return st in (200, 202)


async def cs_delete(acc: dict, name: str) -> bool:
    st, _ = await gh(acc["token"], "DELETE", f"/user/codespaces/{name}")
    return st in (200, 202, 204, 404)


# ---------------------------------------------------------------- starting the worker over SSH
# GitHub only runs a Codespace's postCreate/postStart hooks once a *client* (browser/VS Code/SSH) connects, and a
# Codespace created through the API has no client. So the manager "attaches" itself with the GitHub CLI
# (`gh codespace ssh`) and runs the launcher. The same trick keeps the Codespace from idling out (see keepalive).
REMOTE_LAUNCH = ('bash -lc \'cd "${CODESPACE_VSCODE_FOLDER:-/workspaces/${GITHUB_REPOSITORY##*/}}" '
                 '&& bash .devcontainer/start_worker.sh\'')
REMOTE_KEEPALIVE = ('bash -lc \'cd "${CODESPACE_VSCODE_FOLDER:-/workspaces/${GITHUB_REPOSITORY##*/}}" '
                    '&& touch bootstrap.log worker.log && exec tail -n0 -F bootstrap.log worker.log\'')
SSH_OPTS = ["-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "BatchMode=yes",
            "-o", "LogLevel=ERROR", "-o", "ServerAliveInterval=30"]
_keepalive: Dict[str, "asyncio.subprocess.Process"] = {}
_gh_missing_notified = False


def _gh_cmd(acc: dict, name: str, command: str) -> Tuple[List[str], dict]:
    env = {**os.environ, "GH_TOKEN": acc["token"], "GH_PROMPT_DISABLED": "1", "NO_COLOR": "1",
           "GH_NO_UPDATE_NOTIFIER": "1", "GH_SPINNER_DISABLED": "1"}
    return ["gh", "codespace", "ssh", "-c", name, "--", *SSH_OPTS, command], env


async def gh_ssh(acc: dict, name: str, command: str, timeout: int = 150) -> Tuple[int, str]:
    cmd, env = _gh_cmd(acc, name, command)
    try:
        proc = await asyncio.create_subprocess_exec(*cmd, stdin=asyncio.subprocess.DEVNULL,
                                                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
                                                    env=env)
    except FileNotFoundError:
        return 127, "GitHub CLI (`gh`) is not installed on the manager"
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout)
        return proc.returncode, out.decode("utf-8", "replace")
    except asyncio.TimeoutError:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        return 124, "ssh timed out"


async def creation_log(acc: Optional[dict], name: Optional[str]) -> str:
    """GitHub's container creation log (`gh codespace logs`) — the place where a failed build says why."""
    if not acc or not name or not shutil.which("gh"):
        return ""
    env = {**os.environ, "GH_TOKEN": acc["token"], "GH_PROMPT_DISABLED": "1", "NO_COLOR": "1",
           "GH_NO_UPDATE_NOTIFIER": "1"}
    try:
        proc = await asyncio.create_subprocess_exec("gh", "codespace", "logs", "-c", name,
                                                    stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.STDOUT, env=env)
        out, _ = await asyncio.wait_for(proc.communicate(), 60)
    except Exception:
        return ""
    lines = [l.rstrip() for l in out.decode("utf-8", "replace").splitlines() if l.strip()]
    if not lines:
        return ""
    bad = [l for l in lines if re.search(r"error|fail|denied|unable|not found|invalid|exit code|recovery", l, re.I)]
    pick = (bad[-10:] + ["…"] + lines[-6:]) if bad else lines[-14:]
    return "\n\n🛠 **GitHub's creation log:**\n```\n" + "\n".join(x[:220] for x in pick)[-1500:] + "\n```"


async def start_keepalive(job: dict, acc: dict):
    """Hold one passive SSH session open for the life of the job (best effort: counts as an attached client)."""
    if os.getenv("CODESPACE_KEEPALIVE", "1") != "1" or job["_id"] in _keepalive:
        return
    cmd, env = _gh_cmd(acc, job["cs_name"], REMOTE_KEEPALIVE)
    try:
        _keepalive[job["_id"]] = await asyncio.create_subprocess_exec(
            *cmd, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL, env=env)
    except Exception as e:
        print(f"[remote] keepalive failed to start: {e}")


def stop_keepalive(job_id: str):
    p = _keepalive.pop(job_id, None)
    if p and p.returncode is None:
        try:
            p.kill()
        except ProcessLookupError:
            pass


async def ssh_launch(job: dict, acc: dict):
    """Run the launcher inside the Codespace (retrying while its SSH server comes up)."""
    global _gh_missing_notified
    jid = job["_id"]
    if not shutil.which("gh"):
        if not _gh_missing_notified:
            _gh_missing_notified = True
            await notify(job, "⚠️ The GitHub CLI (`gh`) isn't installed on the manager, so I can't start the worker "
                              "inside the Codespace. Install it (Ubuntu/Debian: `sudo apt install gh openssh-client`) and "
                              "restart the manager. Until then open the Codespace in your browser once — that triggers "
                              "its start script.")
        await ctx.db.db.remote_jobs.update_one({"_id": jid}, {"$set": {"ssh_started": False, "ssh_unavailable": True}})
        return
    last = ""
    for attempt in range(1, 9):
        rc, out = await gh_ssh(acc, job["cs_name"], REMOTE_LAUNCH)
        last = out.strip()[-300:]
        if rc == 0:
            log(f"job {jid}: launcher ran inside {job['cs_name']} over SSH (attempt {attempt}) {out.strip()[-200:]}")
            await ctx.db.db.remote_jobs.update_one({"_id": jid}, {"$set": {"ssh_launched_at": time.time()}})
            await notify(job, f"▶️ Worker process started inside the Codespace (attempt {attempt}). "
                              f"Installing anything missing, then it will connect.\n🆔 `{jid}`")
            await start_keepalive(job, acc)
            return
        log(f"ssh launch {jid} attempt {attempt} failed rc={rc}: {last}")
        if "does not have an SSH server" in out:
            # Deterministic: this Codespace was built from a .devcontainer without sshd. Fix the repo and rebuild once.
            if job.get("ssh_retry"):
                await mark(jid, "failed", "Codespace image has no SSH server")
                await notify(job, "❌ The Codespace image still has no SSH server after updating the repo. Check "
                                  "`.devcontainer/devcontainer.json` in the repo contains the `sshd` feature, then "
                                  "tap 📤 Update all repos in /github.")
                return
            try:
                await deploy_repo(acc, force=True)
            except Exception as e:
                print(f"[remote] redeploy failed: {e}")
            await cs_delete(acc, job["cs_name"])
            await ctx.db.db.remote_jobs.update_one({"_id": jid}, {
                "$set": {"status": "queued", "ssh_retry": True},
                "$unset": {"account": "", "cs_name": "", "cs_state": "", "cs_state_since": "", "launched_at": "",
                           "boot_hint_sent": "", "ssh_started": ""}})
            await notify(job, "🔧 That Codespace had no SSH server (old `.devcontainer`). I updated the repo, deleted "
                              "it and I'm starting a fresh one.")
            return
        await asyncio.sleep(20)
    await ctx.db.db.remote_jobs.update_one({"_id": jid}, {"$set": {"ssh_failed": True}})
    await notify(job, f"⚠️ Couldn't reach the Codespace over SSH after 8 tries:\n```\n{last}\n```\n"
                      f"Opening it once in the browser will also start the worker.")


# ---------------------------------------------------------------- job queue (manager side)
async def fetch_boot_text(acc: Optional[dict], job: dict) -> Optional[str]:
    if not acc or not job.get("cs_name"):
        return None
    try:
        st, js = await gh(acc["token"], "GET", f"/repos/{acc['repo']}/contents/.worker-logs/{job['cs_name']}.log")
        return base64.b64decode(js["content"]).decode("utf-8", "replace") if st == 200 else None
    except Exception:
        return None


async def boot_log(acc: Optional[dict], job: dict, lines: int = 18) -> str:
    """Tail of the log the Codespace uploaded to the repo (see report_log.py), formatted for Telegram."""
    if not acc or not job.get("cs_name"):
        return ""
    try:
        st, js = await gh(acc["token"], "GET", f"/repos/{acc['repo']}/contents/.worker-logs/{job['cs_name']}.log")
        if st != 200:
            return ("\n\n📄 The Codespace never uploaded a log — its start script (`.devcontainer/start_worker.sh`) "
                    "most likely never ran. Check the creation log on GitHub.")
        txt = base64.b64decode(js["content"]).decode("utf-8", "replace")
        tail = "\n".join(txt.strip().splitlines()[-lines:])[-1400:]
        return f"\n\n📄 **Last log from the Codespace:**\n```\n{tail}\n```"
    except Exception as e:
        return f"\n\n(couldn't read the Codespace log: {e})"


def log(msg: str):
    print(f"{time.strftime('%H:%M:%S')} [remote] {msg}", flush=True)


async def notify(job: dict, text: str):
    log(f"→ DM {job.get('requested_by')}: " + text.replace("\n", " ⏎ ")[:700])
    uid = job.get("requested_by") or ((ctx.Config.ADMIN or [None])[0])
    if not uid:
        return
    try:
        await ctx.app.send_message(uid, text)
    except Exception as e:
        print(f"[remote] couldn't DM {uid}: {e}")


async def enqueue(job: dict):
    """Called by queue_worker() instead of running the pipeline locally."""
    payload = dict(job)
    if payload.get("is_local") and payload.get("source") and os.path.exists(payload["source"]):
        with open(payload["source"], "rb") as f:
            raw = f.read()
        if len(raw) > 8 * 1024 * 1024:
            await notify(job, "❌ That .torrent file is over 8 MB — too big to hand to a worker.")
            ctx.active_jobs.pop(job["job_id"], None)
            return
        payload["torrent_b64"] = base64.b64encode(raw).decode()
        try:
            os.remove(payload["source"])
        except OSError:
            pass
        payload["source"] = None
        payload["cleanup_source"] = True
    log(f"job {job['job_id']} queued for a worker: {str(job.get('display', ''))[:80]}")
    await ctx.db.db.remote_jobs.insert_one({
        "_id": job["job_id"], "status": "queued", "job": payload, "requested_by": job.get("requested_by"),
        "display": job.get("display", "torrent"), "created_at": time.time(), "launch_attempts": 0,
        "restarts": 0, "cs_deleted": False,
    })


async def get_min_hours() -> float:
    v = (await ctx.db.get_settings()).get("gh_min_hours")
    return float(v) if v is not None else DEFAULT_MIN_HOURS


async def mark(job_id: str, status: str, reason: str = ""):
    log(f"job {job_id} → {status}" + (f" ({reason[:200]})" if reason else ""))
    await ctx.db.db.remote_jobs.update_one(
        {"_id": job_id, "status": {"$nin": list(TERMINAL)}},
        {"$set": {"status": status, "result": reason, "finished_at": time.time()}})


async def launch(job: dict, acc: dict):
    jobs = ctx.db.db.remote_jobs
    jid = job["_id"]
    try:
        machine, cores, _ = await resolve_machine(acc, force=True)
        await ensure_deployed(acc)        # repo has the current bot.py / .devcontainer
        await ensure_secrets(acc)
        await export_peers()
        name = await create_codespace(acc, jid)
        await jobs.update_one({"_id": jid}, {"$set": {"cs_name": name, "cores": cores, "launched_at": time.time(),
                                                      "heartbeat": time.time()}})
        _quota_cache.pop(acc["_id"], None)
        hrs, _ = await remaining_hours(acc)
        log(f"job {jid}: Codespace {name} created on {acc['_id']} ({machine}, {cores} cores)")
        await notify(job, f"☁️ **Worker starting** for `{job.get('display', jid)[:60]}`\n"
                          f"🐙 Account: `{acc['_id']}` • machine `{machine}` ({cores} cores)\n"
                          f"⏳ ~{hrs:.1f} h of Codespaces time left on this account\n🆔 `{jid}`")
    except Exception as e:
        attempts = job.get("launch_attempts", 0) + 1
        print(f"[remote] launch of {jid} on {acc['_id']} failed: {e}")
        status = getattr(e, "status", 0)
        if status in (401, 402, 403, 422, 429) or "limit" in str(e).lower():
            await ctx.db.db.gh_accounts.update_one({"_id": acc["_id"]},
                                                   {"$set": {"cooldown_until": time.time() + 900,
                                                             "last_error": str(e)[:200]}})
        if attempts >= MAX_LAUNCH_ATTEMPTS:
            await mark(jid, "failed", f"could not create a Codespace: {e}")
            await jobs.update_one({"_id": jid}, {"$set": {"cs_deleted": True}})
            ctx.active_jobs.pop(jid, None)
            await notify(job, f"❌ **Remote job failed** after {attempts} launch attempts.\n`{str(e)[:250]}`")
        else:
            await jobs.update_one({"_id": jid}, {"$set": {"status": "queued", "launch_attempts": attempts,
                                                          "last_error": str(e)[:200]},
                                                 "$unset": {"account": "", "cs_name": ""}})
            await notify(job, f"⚠️ Couldn't start a Codespace on `{acc['_id']}` ({str(e)[:160]}). "
                              f"Trying another account / later (attempt {attempts}/{MAX_LAUNCH_ATTEMPTS}).")


async def dispatch():
    jobs = ctx.db.db.remote_jobs
    queued = await jobs.find({"status": "queued"}).sort("created_at", 1).to_list(50)
    if not queued:
        return
    accounts = await ctx.db.db.gh_accounts.find({"enabled": True}).to_list(100)
    min_h = await get_min_hours()
    for job in queued:
        best = None
        for acc in accounts:
            if acc.get("cooldown_until", 0) > time.time() or not acc.get("repo"):
                continue
            used = await jobs.count_documents({"account": acc["_id"], "cs_deleted": {"$ne": True}})
            if used >= int(acc.get("max_concurrent", DEFAULT_MAX_CONCURRENT)):
                continue
            hrs, _ = await remaining_hours(acc)
            if hrs <= min_h:
                continue
            if best is None or hrs > best[1]:
                best = (acc, hrs)
        if not best:
            if job["_id"] not in _wait_notified:
                _wait_notified.add(job["_id"])
                await notify(job, f"⏳ **Waiting for a free GitHub account** — need one with a free Codespace slot "
                                  f"and more than {min_h:g} h left. `{job['_id']}` stays queued.")
            continue
        acc = best[0]
        claimed = await jobs.find_one_and_update(
            {"_id": job["_id"], "status": "queued"},
            {"$set": {"status": "launching", "account": acc["_id"], "launch_started": time.time()}})
        if claimed:
            log(f"job {job['_id']}: using GitHub account {acc['_id']} ({best[1]:.1f} h left), creating a Codespace…")
            asyncio.create_task(launch(claimed, acc))


async def finish(job: dict, acc: Optional[dict]):
    """Terminal job -> delete its Codespace (stops the worker), book the hours, tell the admin."""
    jobs = ctx.db.db.remote_jobs
    name = job.get("cs_name")
    stop_keepalive(job["_id"])
    if name and acc:
        if not await cs_delete(acc, name):
            n = job.get("delete_attempts", 0) + 1
            await jobs.update_one({"_id": job["_id"]}, {"$set": {"delete_attempts": n}})
            if n < 10:
                return
            await notify(job, f"⚠️ Couldn't delete Codespace `{name}` on `{acc['_id']}` — please delete it manually.")
        hours = max(0.0, (job.get("finished_at") or time.time()) - (job.get("launched_at") or time.time())) / 3600
        await ledger_add(acc["_id"], hours * int(job.get("cores") or 2))
        _quota_cache.pop(acc["_id"], None)
        left, _ = await remaining_hours(acc, force=True)
        await notify(job, f"🧹 **Codespace deleted** (`{acc['_id']}`) • ran {hours * 60:.0f} min • "
                          f"~{left:.1f} h left on that account\n🆔 `{job['_id']}` → **{job['status']}**")
    await jobs.update_one({"_id": job["_id"]}, {"$set": {"cs_deleted": True}})
    ctx.active_jobs.pop(job["_id"], None)
    getattr(ctx, "INFLIGHT", {}).pop(job.get("eg_id") or job["_id"], None)
    _wait_notified.discard(job["_id"])


def hb_guard(job: dict) -> float:
    return job.get("heartbeat") or job.get("launched_at") or time.time()


async def supervise(job: dict, acc: Optional[dict]):
    jobs = ctx.db.db.remote_jobs
    jid, now = job["_id"], time.time()
    info = ctx.active_jobs.get(jid)
    cancelled = bool(info and info["cancel"].is_set())

    if job["status"] == "queued":
        if cancelled:
            await mark(jid, "cancelled", "cancelled while queued")
            await jobs.update_one({"_id": jid}, {"$set": {"cs_deleted": True}})
            ctx.active_jobs.pop(jid, None)
            await notify(job, f"🛑 Job `{jid}` cancelled before it started.")
        return

    if cancelled and not job.get("cancel_requested"):
        await jobs.update_one({"_id": jid}, {"$set": {"cancel_requested": True, "cancel_at": now}})
        job["cancel_requested"], job["cancel_at"] = True, now
    if job.get("cancel_requested") and now - job.get("cancel_at", now) > 120:
        await mark(jid, "cancelled", "force-cancelled by manager")
        return
    if not acc:
        await mark(jid, "failed", "GitHub account was removed")
        return
    if not job.get("cs_name"):
        if now - job.get("launch_started", now) > 600:        # manager restarted mid-launch
            await jobs.update_one({"_id": jid}, {"$set": {"status": "queued"}, "$unset": {"account": ""}})
        return
    if job["status"] == "running" and not job.get("ssh_started") and job.get("restarts") and now - hb_guard(job) > 60:
        if await jobs.find_one_and_update({"_id": jid, "ssh_started": {"$ne": True}}, {"$set": {"ssh_started": True}}):
            if await cs_state(acc, job["cs_name"]) == "Available":
                asyncio.create_task(ssh_launch(job, acc))
            else:
                await jobs.update_one({"_id": jid}, {"$set": {"ssh_started": False}})
    if job["status"] == "launching":
        state = await cs_state(acc, job["cs_name"])
        if state != job.get("cs_state"):
            await jobs.update_one({"_id": jid}, {"$set": {"cs_state": state, "cs_state_since": now}})
            job["cs_state"], job["cs_state_since"] = state, now
            if state == "Available":
                await notify(job, f"✅ Codespace is up — waiting for the worker to connect.\n🆔 `{jid}`")
        since = now - job.get("cs_state_since", job.get("launched_at") or now)
        if state in BUILDING_STATES and since > CREATE_TIMEOUT:
            await mark(jid, "failed", f"Codespace stuck in {state}")
            await notify(job, f"❌ Codespace stuck in **{state}** for {int(since / 60)} min — job failed, Codespace will be "
                              f"deleted.\n{STUCK_HINT}" + await boot_log(acc, job) + await creation_log(acc, job["cs_name"]))
            return
        if state == "Available" and not job.get("ssh_started"):
            if await jobs.find_one_and_update({"_id": jid, "ssh_started": {"$ne": True}}, {"$set": {"ssh_started": True}}):
                asyncio.create_task(ssh_launch(job, acc))
        if state == "Available" and since > 45 and not job.get("heartbeat_seen"):
            text = await fetch_boot_text(acc, job)
            if text and "CONTAINER FAILED" in text:
                await mark(jid, "failed", "Codespace container failed to build (recovery mode)")
                await notify(job, "❌ GitHub couldn't build the Codespace container (it fell back to recovery mode), so "
                                  "the worker can't run. Job failed; the Codespace will be deleted."
                                  + await creation_log(acc, job["cs_name"]))
                return
            if text and "SECRETS MISSING" in text:
                if not job.get("secret_retry"):
                    await ensure_secrets(acc, force=True)
                    await cs_delete(acc, job["cs_name"])
                    await jobs.update_one({"_id": jid}, {
                        "$set": {"status": "queued", "secret_retry": True},
                        "$unset": {"account": "", "cs_name": "", "cs_state": "", "cs_state_since": "",
                                   "launched_at": "", "boot_hint_sent": ""}})
                    await notify(job, "🔑 That Codespace didn't receive its secrets. I re-pushed them, deleted it and "
                                      "I'm starting a fresh one.")
                else:
                    await mark(jid, "failed", "Codespace secrets missing")
                    await notify(job, "❌ The Codespace still has no secrets (ROLE / DB_URL / BOT_TOKEN …) after a "
                                      "re-push. Check github.com/settings/codespaces → *Codespaces secrets*: each should "
                                      "list this repo under *Repository access*. Then tap 🔑 Re-sync secrets in /github."
                                      + await boot_log(acc, job))
                return
        if state == "Available" and since > 300 and not job.get("boot_hint_sent"):
            await jobs.update_one({"_id": jid}, {"$set": {"boot_hint_sent": True}})
            await notify(job, f"⏳ Codespace has been up {int(since / 60)} min and the worker hasn't connected yet. "
                              f"Here is what it reported so far (still waiting, up to {BOOT_TIMEOUT // 60} min)."
                              + await boot_log(acc, job))
        if state == "Available" and since > BOOT_TIMEOUT:
            await mark(jid, "failed", "worker never connected")
            await notify(job, f"❌ Codespace is running but the worker never connected after {int(since / 60)} min — job "
                              f"failed. In the Codespace, check `worker.log` in the repo folder (the start script "
                              f"writes the worker's output there).\n{STUCK_HINT}" + await boot_log(acc, job)
                              + await creation_log(acc, job["cs_name"]))
            return
    if now - (job.get("launched_at") or now) > MAX_JOB_HOURS * 3600:
        await mark(jid, "failed", f"exceeded {MAX_JOB_HOURS:g} h")
        await notify(job, f"❌ Job `{jid}` ran longer than {MAX_JOB_HOURS:g} h — stopped.")
        return

    hb = job.get("heartbeat") or job.get("launched_at") or now
    limit = STALE_AFTER if job["status"] == "running" else LAUNCH_TIMEOUT
    if now - hb < min(limit, 120):
        return
    state = await cs_state(acc, job["cs_name"])
    if state is None:
        await mark(jid, "failed", "Codespace disappeared")
        await notify(job, f"❌ Codespace for `{jid}` is gone — job failed.")
    elif state in ("Shutdown", "Archived") and now - hb > 60:
        # Codespaces stops itself when nobody is connected. Disk persists, so just start it again; the
        # devcontainer's postStartCommand relaunches the worker, which re-claims this same job.
        if job.get("restarts", 0) >= MAX_RESTARTS:
            await mark(jid, "failed", "Codespace kept shutting down")
            await notify(job, f"❌ Codespace for `{jid}` kept shutting down — giving up.")
        elif await cs_start(acc, job["cs_name"]):
            stop_keepalive(jid)
            await jobs.update_one({"_id": jid}, {"$inc": {"restarts": 1}, "$set": {"heartbeat": now, "ssh_started": False}})
            await notify(job, f"🔁 Codespace had shut down — restarted it ({job.get('restarts', 0) + 1}/{MAX_RESTARTS}).")
    elif state == "Failed":
        await mark(jid, "failed", "Codespace failed to start")
        await notify(job, f"❌ Codespace for `{jid}` failed to start.")
    elif now - hb > (DEAD_AFTER if job["status"] == "running" else LAUNCH_TIMEOUT):
        await mark(jid, "failed", f"worker silent for {int(now - hb)}s (codespace state {state})")
        await notify(job, f"❌ Worker for `{jid}` went silent ({state}) — job failed and the Codespace will be deleted."
                           + await boot_log(acc, job))


async def tick():
    jobs = ctx.db.db.remote_jobs
    accs = {a["_id"]: a for a in await ctx.db.db.gh_accounts.find({}).to_list(200)}
    for job in await jobs.find({"cs_deleted": {"$ne": True}}).to_list(500):
        acc = accs.get(job.get("account"))
        seen = (job["status"], job.get("cs_state"))
        if _last_seen.get(job["_id"]) != seen:
            _last_seen[job["_id"]] = seen
            log(f"job {job['_id']}: status={job['status']} codespace={job.get('cs_state', '-')} "
                f"cs={job.get('cs_name', '-')}")
        try:
            if job["status"] in TERMINAL:
                await finish(job, acc if job.get("cs_name") else None)
            else:
                await supervise(job, acc)
        except Exception as e:
            print(f"[remote] supervise {job['_id']} error: {e}")
    await dispatch()


async def manager_loop():
    print("🛰️ Remote dispatcher: started")
    while True:
        try:
            await tick()
        except Exception as e:
            print(f"[remote] tick error: {e}")
        await asyncio.sleep(TICK)


# ---------------------------------------------------------------- peer sharing (manager -> Codespace)
# A Telegram bot can only address a channel/user it has "seen" (the access_hash). A fresh Codespace has seen nothing,
# so the manager copies its own peer table into MongoDB and the worker imports it on start. access_hash belongs to
# the bot account, not to the session, so it is valid for the worker's session too.
async def _sql(conn, sql: str, params=()):
    """Run a query on either a sync sqlite3 connection or an aiosqlite one (wzgram) and return all rows."""
    res = conn.execute(sql, params)
    if inspect.isawaitable(res):
        res = await res
    rows = res.fetchall()
    if inspect.isawaitable(rows):
        rows = await rows
    return rows


async def _put_peers(storage, rows: List[dict]):
    """Feed rows through the library's own update_peers() so its caches stay consistent (4- or 5-field tuples)."""
    if not rows:
        return
    try:
        await storage.update_peers([(r["id"], r["access_hash"], r["type"], r.get("phone_number")) for r in rows])
    except Exception:
        await storage.update_peers([(r["id"], r["access_hash"], r["type"], r.get("username"), r.get("phone_number"))
                                    for r in rows])


async def export_peers():
    try:
        conn = ctx.app.storage.conn
        cols = [r[1] for r in await _sql(conn, "PRAGMA table_info(peers)")]
        rows = await _sql(conn, "SELECT * FROM peers")
        col = ctx.db.db.worker_peers
        for r in rows:
            row = dict(zip(cols, r))
            await col.replace_one({"_id": row["id"]}, {"_id": row["id"], "row": row}, upsert=True)
    except Exception as e:
        print(f"[remote] peer export failed: {e}")


async def peer_export_loop():
    while True:
        await asyncio.sleep(300)
        await export_peers()


async def import_peers(job: dict):
    """Worker side: load the manager's peer table into this session, then make sure every id we need exists."""
    storage = ctx.app.storage
    docs = await ctx.db.db.worker_peers.find({}).to_list(10000)
    await _put_peers(storage, [d["row"] for d in docs])
    needed = set()
    s = await ctx.db.get_settings()
    for k in ("pipeline_channel", "backup_channel", "thumb_channel"):
        if s.get(k) and s[k].get("id"):
            needed.add(s[k]["id"])
    batch = await ctx.db.get_batch(job["job"]["batch_id"])
    if batch:
        for ref in (batch.get("thumbnail"), batch.get("cover_image"), batch.get("bottom_post")):
            if isinstance(ref, dict) and ref.get("chat_id"):
                needed.add(ref["chat_id"])
        if (batch.get("sub_channel") or {}).get("id"):
            needed.add(batch["sub_channel"]["id"])
        for mc in ctx.get_main_channels(batch):
            needed.add(mc["id"])
    print(f"[worker] imported {len(docs)} peers from the manager")
    for cid in needed:
        try:
            await storage.get_peer_by_id(cid)
        except Exception:
            if cid < 0:
                # Never seen: last resort, bots may address a channel they're a member of with hash 0.
                await _put_peers(storage, [{"id": cid, "access_hash": 0, "type": "channel"}])
                print(f"[worker] no cached peer for {cid}; trying access_hash=0")
    uid = job.get("requested_by")
    if uid:
        try:
            await storage.get_peer_by_id(uid)
        except Exception:
            print(f"[worker] DM target {uid} unknown to the worker — progress DMs may fail (send /start to the bot)")


# ---------------------------------------------------------------- worker side
async def worker_main(c):
    """Runs inside a Codespace. Claims the job addressed to this Codespace, runs the pipeline, reports, exits."""
    global ctx
    ctx = c
    jobs = ctx.db.db.remote_jobs
    cs = os.getenv("CODESPACE_NAME") or os.getenv("WORKER_JOB_ID_TEST", "")
    print(f"👷 Worker booting in codespace {cs!r}")
    await ctx.app.start()
    me = await ctx.app.get_me()
    print(f"✅ Worker bot @{me.username}")

    query = {"cs_name": cs, "status": {"$in": ["launching", "running"]}}
    deadline = time.time() + 900
    job = None
    while time.time() < deadline:                       # the manager writes cs_name right after creating us
        job = await jobs.find_one(query)
        if job:
            break
        await asyncio.sleep(5)
    if not job:
        print("👷 No job for this codespace — exiting.")
        await ctx.app.stop()
        return 0
    jid = job["_id"]
    await jobs.update_one({"_id": jid}, {"$set": {"status": "running", "heartbeat": time.time(),
                                                  "worker_started_at": time.time()}})
    try:
        await import_peers(job)
    except Exception as e:
        print(f"[worker] peer import failed: {e}")

    pj = dict(job["job"])
    if pj.get("torrent_b64"):
        os.makedirs("torrents", exist_ok=True)
        path = os.path.join("torrents", f"{jid}.torrent")
        with open(path, "wb") as f:
            f.write(base64.b64decode(pj["torrent_b64"]))
        pj.update(source=path, is_local=True, cleanup_source=True)
        pj.pop("torrent_b64", None)
    pj["job_id"] = jid
    ev = ctx.register_job(jid, pj.get("requested_by") or 0, pj.get("display") or "torrent")

    async def beat():
        while True:
            try:
                d = await jobs.find_one_and_update({"_id": jid}, {"$set": {"heartbeat": time.time()}},
                                                   projection={"cancel_requested": 1, "status": 1})
                if d and (d.get("cancel_requested") or d.get("status") in TERMINAL):
                    ev.set()
            except Exception as e:
                print(f"[worker] heartbeat error: {e}")
            await asyncio.sleep(20)

    hb = asyncio.create_task(beat())
    try:
        await ctx.process_torrent_job(pj)
        state, text = ctx.JOB_RESULTS.get(jid) or (None, "")
        if state != "done":
            state = "cancelled" if ev.is_set() else "failed"
            text = text or "see the worker's messages"
    except Exception as e:
        state, text = "failed", f"worker crashed: {e}"
    finally:
        hb.cancel()
    await mark(jid, state, text[:900])
    print(f"👷 Job {jid} -> {state}. Exiting; the manager will delete this codespace.")
    await ctx.app.stop()
    return 0


# ---------------------------------------------------------------- manager UI
# ---------------------------------------------------------------- deploy repos + pre-built worker image
START_SH = """#!/usr/bin/env bash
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
"""

BOOTSTRAP_SH = """#!/usr/bin/env bash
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
"""

REPORT_PY = """#!/usr/bin/env python3
# Uploads the tail of bootstrap.log + worker.log to .worker-logs/<codespace>.log in this repo (best effort,
# stdlib only) so the manager can read it through the GitHub API. Uses the Codespace's own GITHUB_TOKEN.
import base64, json, os, sys, time, urllib.request, urllib.error

def tail(path, n=60):
    try:
        with open(path, "r", errors="replace") as f:
            return "".join(f.readlines()[-n:])
    except OSError:
        return "(no file)\\n"

note = sys.argv[1] if len(sys.argv) > 1 else ""
text = (f"[{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())} UTC] {note}\\n--- launcher.log ---\\n{tail('launcher.log', 15)}"
        f"--- bootstrap.log ---\\n{tail('bootstrap.log')}--- worker.log ---\\n{tail('worker.log')}")
repo, token, name = os.getenv("GITHUB_REPOSITORY"), os.getenv("GITHUB_TOKEN"), os.getenv("CODESPACE_NAME", "unknown")
if os.getenv("REPORT_DRY"):
    print(text); sys.exit(0)
if not (repo and token):
    sys.exit(0)
url = f"https://api.github.com/repos/{repo}/contents/.worker-logs/{name}.log"
hdr = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "User-Agent": "post-bot-worker"}
for _ in range(3):
    try:
        sha = None
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=hdr), timeout=20) as r:
                sha = json.load(r).get("sha")
        except urllib.error.HTTPError:
            pass
        body = {"message": f"worker log: {note}"[:100], "content": base64.b64encode(text.encode()).decode()}
        if sha:
            body["sha"] = sha
        req = urllib.request.Request(url, data=json.dumps(body).encode(), method="PUT", headers=hdr)
        urllib.request.urlopen(req, timeout=20).read()
        break
    except Exception as e:
        print("report failed:", e)
        time.sleep(3)
"""

DOCKERFILE_WORKER = """FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 DEBIAN_FRONTEND=noninteractive
RUN apt-get update \\
 && apt-get install -y --no-install-recommends ffmpeg aria2 gcc libc6-dev git sudo curl ca-certificates \\
    openssh-server procps \\
 && mkdir -p /run/sshd && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt
"""

# Used when no pre-built image exists: Codespaces builds this itself at creation (no `features`, no lifecycle installs).
DOCKERFILE_CODESPACE = """FROM mcr.microsoft.com/devcontainers/python:1-3.11-bookworm
ENV DEBIAN_FRONTEND=noninteractive
RUN (apt-get update || true) \\
 && apt-get install -y --no-install-recommends ffmpeg aria2 openssh-server gcc libc6-dev \\
 && mkdir -p /run/sshd && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
"""

WORKFLOW_YML = """name: build-worker-image
on:
  workflow_dispatch:
  push:
    paths: [Dockerfile.worker, requirements.txt]
concurrency:
  group: build-worker-image
  cancel-in-progress: true
permissions:
  contents: read
  packages: write
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: lowercase owner
        run: echo "OWNER=${GITHUB_REPOSITORY_OWNER,,}" >> "$GITHUB_ENV"
      - uses: docker/login-action@v3
        with:
          registry: ghcr.io
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}
      - uses: docker/build-push-action@v6
        with:
          context: .
          file: Dockerfile.worker
          push: true
          tags: ghcr.io/${{ env.OWNER }}/post-bot-worker:latest
"""
WORKFLOW_FILE = "build-worker-image.yml"
HERE = os.path.dirname(os.path.abspath(__file__))
_deploy_locks: Dict[str, asyncio.Lock] = {}


def devcontainer_json(image: Optional[str]) -> str:
    # The launcher returns instantly (bootstrap.sh runs detached and logged), so these hooks can't block the Codespace.
    # Same idempotent launcher from create/start/attach, cwd-independent: whichever hook GitHub runs first wins.
    launch = 'cd "${CODESPACE_VSCODE_FOLDER:-$PWD}" && bash .devcontainer/start_worker.sh'
    dc = {"name": "post-bot-worker", "postCreateCommand": launch, "postStartCommand": launch,
          "postAttachCommand": launch}
    if image:
        dc["image"] = image                                     # pre-built: has sshd + ffmpeg + Python deps
    else:
        dc["build"] = {"dockerfile": "Dockerfile", "context": ".."}   # built by Codespaces from .devcontainer/Dockerfile
    return json.dumps(dc, indent=2) + "\n"


def project_files(image: Optional[str], builder: bool) -> Dict[str, bytes]:
    files: Dict[str, bytes] = {}
    for name in ("bot.py", "remote.py", "requirements.txt"):
        with open(os.path.join(HERE, name), "rb") as f:
            files[name] = f.read()
    files["Dockerfile.worker"] = DOCKERFILE_WORKER.encode()
    files[".devcontainer/Dockerfile"] = DOCKERFILE_CODESPACE.encode()
    files[".devcontainer/devcontainer.json"] = devcontainer_json(image).encode()
    files[".devcontainer/start_worker.sh"] = START_SH.encode()
    files[".devcontainer/bootstrap.sh"] = BOOTSTRAP_SH.encode()
    files[".devcontainer/report_log.py"] = REPORT_PY.encode()
    if builder:
        files[f".github/workflows/{WORKFLOW_FILE}"] = WORKFLOW_YML.encode()
    return files


def git_blob_sha(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


async def active_image() -> Optional[str]:
    """The shared pre-built image, but only once it is verified public (other accounts must be able to pull it)."""
    s = await ctx.db.get_settings()
    return s.get("worker_image") if s.get("worker_image") and s.get("image_public") else None


async def builder_login() -> Optional[str]:
    s = await ctx.db.get_settings()
    if s.get("image_builder"):
        return s["image_builder"]
    first = await ctx.db.db.gh_accounts.find_one({}, sort=[("added_at", 1)])
    return first["_id"] if first else None


def _ghcr_public(image: str) -> bool:
    m = re.match(r"ghcr\.io/([^/]+)/([^:]+):(.+)$", image)
    if not m:
        return False
    owner, name, tag = m.groups()
    try:
        with urllib.request.urlopen(f"https://ghcr.io/token?service=ghcr.io&scope=repository:{owner}/{name}:pull",
                                    timeout=20) as r:
            tok = json.loads(r.read())["token"]
        req = urllib.request.Request(
            f"https://ghcr.io/v2/{owner}/{name}/manifests/{tag}", method="HEAD",
            headers={"Authorization": f"Bearer {tok}", "Accept": ", ".join([
                "application/vnd.oci.image.index.v1+json", "application/vnd.oci.image.manifest.v1+json",
                "application/vnd.docker.distribution.manifest.list.v2+json",
                "application/vnd.docker.distribution.manifest.v2+json"])})
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status == 200
    except Exception:
        return False


async def deploy_repo(acc: dict, force: bool = False) -> int:
    """Create the repo if needed and push the worker files (bot.py, remote.py, .devcontainer, ...). Returns #files changed."""
    lock = _deploy_locks.setdefault(acc["_id"], asyncio.Lock())
    async with lock:
        token, repo = acc["token"], acc["repo"]
        st, info = await gh(token, "GET", f"/repos/{repo}")
        if st == 404:
            owner, name = repo.split("/", 1)
            if owner.lower() != acc["_id"].lower():
                raise GHError(404, f"repo {repo} not found, and it isn't under {acc['_id']} so I can't create it")
            st, info = await gh(token, "POST", "/user/repos", {"name": name, "private": True, "auto_init": True,
                                                              "description": "post-bot Codespaces worker"})
            if st != 201:
                raise GHError(st, f"creating {repo}: {_msg(info)}")
        elif st != 200:
            raise GHError(st, f"repo {repo}: {_msg(info)}")
        branch = info.get("default_branch", "main")
        image = await active_image()
        files = project_files(image, (await builder_login()) == acc["_id"])
        changed = 0
        for path, data in files.items():
            st, cur = await gh(token, "GET", f"/repos/{repo}/contents/{path}", params={"ref": branch})
            if st == 200 and not force and cur.get("sha") == git_blob_sha(data):
                continue
            body = {"message": f"deploy {path}", "content": base64.b64encode(data).decode(), "branch": branch}
            if st == 200:
                body["sha"] = cur["sha"]
            st2, js = await gh(token, "PUT", f"/repos/{repo}/contents/{path}", body)
            if st2 not in (200, 201):
                hint = " — the token needs the `workflow` scope" if path.startswith(".github/") else ""
                raise GHError(st2, f"{path}: {_msg(js)}{hint}")
            changed += 1
        digest = hashlib.sha256(b"".join(files[p] for p in sorted(files))).hexdigest()
        await ctx.db.db.gh_accounts.update_one({"_id": acc["_id"]}, {"$set": {"deploy_hash": digest}})
        acc["deploy_hash"] = digest
        return changed


async def ensure_deployed(acc: dict):
    image = await active_image()
    files = project_files(image, (await builder_login()) == acc["_id"])
    digest = hashlib.sha256(b"".join(files[p] for p in sorted(files))).hexdigest()
    if acc.get("deploy_hash") != digest:
        await deploy_repo(acc)


async def deploy_all(force: bool = False) -> List[str]:
    out = []
    for acc in await ctx.db.db.gh_accounts.find({}).to_list(100):
        try:
            n = await deploy_repo(acc, force)
            out.append(f"✅ {acc['_id']}: {n} file(s) updated")
        except Exception as e:
            out.append(f"❌ {acc['_id']}: {e}")
    return out


def _iso(ts: str) -> float:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


async def check_image_public() -> Tuple[Optional[str], bool]:
    image = (await ctx.db.get_settings()).get("worker_image")
    if not image:
        return None, False
    ok = await asyncio.to_thread(_ghcr_public, image)
    await ctx.db.set_setting("image_public", ok)
    return image, ok


async def build_image(login: str, progress) -> bool:
    """Push Dockerfile.worker + the workflow to the builder account, run it, wait, then publish the image name."""
    acc = await ctx.db.db.gh_accounts.find_one({"_id": login})
    if not acc:
        raise GHError(404, "account not found")
    await ctx.db.set_setting("image_builder", login)
    await progress(f"📤 Pushing build files to `{acc['repo']}`…")
    await deploy_repo(acc, force=True)
    st, info = await gh(acc["token"], "GET", f"/repos/{acc['repo']}")
    branch = info.get("default_branch", "main")
    started = time.time()
    for _ in range(6):                                  # a brand-new workflow file takes a few seconds to register
        st, js = await gh(acc["token"], "POST", f"/repos/{acc['repo']}/actions/workflows/{WORKFLOW_FILE}/dispatches",
                          {"ref": branch})
        if st == 204:
            break
        await asyncio.sleep(6)
    else:
        raise GHError(st, f"couldn't start the workflow: {_msg(js)} (token needs `workflow` scope; Actions must be enabled)")
    last = ""
    while time.time() - started < 1500:
        await asyncio.sleep(15)
        st, js = await gh(acc["token"], "GET", f"/repos/{acc['repo']}/actions/workflows/{WORKFLOW_FILE}/runs",
                          params={"per_page": 5})
        runs = [r for r in js.get("workflow_runs", []) if _iso(r["created_at"]) >= started - 60] if st == 200 else []
        if not runs:
            continue
        run = max(runs, key=lambda r: _iso(r["created_at"]))
        label = f"{run['status']}" + (f" / {run['conclusion']}" if run.get("conclusion") else "")
        if label != last:
            last = label
            await progress(f"🏗 Build: **{label}**\n{run['html_url']}")
        if run["status"] == "completed":
            if run.get("conclusion") != "success":
                raise GHError(0, f"build {run.get('conclusion')}: {run['html_url']}")
            break
    else:
        raise GHError(0, "build took longer than 25 minutes")
    image = f"ghcr.io/{login.lower()}/post-bot-worker:latest"
    await ctx.db.set_setting("worker_image", image)
    image, public = await check_image_public()
    if public:
        await progress("✅ Image built and public. Updating every repo's `.devcontainer`…")
        await deploy_all()
    return public


def _is_admin(m_or_cq) -> bool:
    u = m_or_cq.from_user
    return bool(u and ctx.is_admin(u.id))


def kb_gh_main(accs: List[dict]) -> Markup:
    rows = [[Btn(f"{'✅' if a.get('enabled') else '⏸'} {a['_id']}", callback_data=f"gh_acc:{a['_id']}")] for a in accs]
    rows.append([Btn("➕ Add GitHub account", callback_data="gh_add")])
    rows.append([Btn("⏱ Min hours required", callback_data="gh_min")])
    if accs:
        rows.append([Btn("🏗 Build worker image", callback_data="gh_build"),
                     Btn("🔍 Check image", callback_data="gh_imgcheck")])
        rows.append([Btn("📤 Update all repos", callback_data="gh_deployall")])
    return Markup(rows)


def kb_gh_acc(a: dict) -> Markup:
    n = a["_id"]
    return Markup([
        [Btn("⏸ Disable" if a.get("enabled") else "▶️ Enable", callback_data=f"gh_tog:{n}"),
         Btn("🔄 Refresh limits", callback_data=f"gh_ref:{n}")],
        [Btn("📦 Repo", callback_data=f"gh_repo:{n}"), Btn("🖥 Machine", callback_data=f"gh_mach:{n}")],
        [Btn("🔢 Max codespaces", callback_data=f"gh_max:{n}"), Btn("📊 Quota", callback_data=f"gh_quota:{n}")],
        [Btn("🔑 Re-sync secrets", callback_data=f"gh_sync:{n}"), Btn("📤 Deploy repo", callback_data=f"gh_deploy:{n}")],
        [Btn("🗑 Remove", callback_data=f"gh_del:{n}")],
        [Btn("⬅️ Back", callback_data="gh_menu")],
    ])


async def gh_main_text() -> Tuple[str, Markup]:
    accs = await ctx.db.db.gh_accounts.find({}).to_list(100)
    min_h = await get_min_hours()
    s = await ctx.db.get_settings()
    if s.get("worker_image") and s.get("image_public"):
        img = f"🖼 Worker image: `{s['worker_image']}` ✅ public (fast starts)"
    elif s.get("worker_image"):
        img = (f"🖼 Worker image: `{s['worker_image']}` ⚠️ not public yet — make the package public on GitHub, "
               f"then tap 🔍 Check image. Until then workers install everything on start (slow).")
    else:
        img = "🖼 Worker image: not built — workers install everything on start (slow). Tap 🏗 Build worker image."
    txt = (f"🐙 **GitHub accounts** ({len(accs)})\n{img}\n\n"
           f"A job only starts on an account that has a free Codespace slot and **more than {min_h:g} h** of "
           f"Codespaces time left this month.\n\n"
           + ("Tap an account to manage it." if accs else "No accounts yet — add one."))
    return txt, kb_gh_main(accs)


async def gh_acc_text(a: dict) -> str:
    used = await ctx.db.db.remote_jobs.count_documents({"account": a["_id"], "cs_deleted": {"$ne": True}})
    try:
        hrs, note = await remaining_hours(a)
        rem = f"{hrs:.1f} h ({note})"
    except Exception as e:
        rem = f"unknown ({e})"
    try:
        mname, cores, _ = await resolve_machine(a)
    except Exception:
        mname, cores = a.get("machine") or DEFAULT_MACHINE, a.get("cores") or "?"
    quota = a.get("quota_core_hours") or FREE_QUOTA_CORE_HOURS.get(a.get("plan", "free"), 120)
    cd = a.get("cooldown_until", 0)
    return (f"🐙 **{a['_id']}** — {'✅ enabled' if a.get('enabled') else '⏸ disabled'}\n\n"
            f"📦 Repo: `{a.get('repo') or 'not set'}`\n"
            f"🖥 Machine: `{mname}` ({cores} cores)" + (" — auto" if (a.get("machine") or DEFAULT_MACHINE) == "auto" else "") + "\n"
            f"📊 Plan: {a.get('plan', 'free')} • quota {quota} core-h/month\n"
            f"⏳ Remaining: {rem}\n"
            f"🔢 Codespaces in use: {used}/{a.get('max_concurrent', DEFAULT_MAX_CONCURRENT)}\n"
            + (f"⚠️ Cooling down for {int((cd - time.time()) / 60)} min: {a.get('last_error', '')[:120]}\n" if cd > time.time() else ""))


async def _show_acc(cq_or_msg, login: str, edit: bool = True):
    a = await ctx.db.db.gh_accounts.find_one({"_id": login})
    if not a:
        return
    txt = await gh_acc_text(a)
    if edit:
        await cq_or_msg.message.edit_text(txt, reply_markup=kb_gh_acc(a))
    else:
        await cq_or_msg.reply_text(txt, reply_markup=kb_gh_acc(a))


async def _run_build(message, login: str):
    msg = await message.reply_text(f"🏗 Building the worker image on `{login}`…")
    last = {"t": ""}

    async def progress(t):
        if t != last["t"]:
            last["t"] = t
            try:
                await msg.edit_text(t)
            except Exception:
                pass
    try:
        public = await build_image(login, progress)
        image = (await ctx.db.get_settings()).get("worker_image")
        if public:
            await progress(f"✅ **Worker image ready**: `{image}`\nAll repos updated — new Codespaces start from it.")
        else:
            await progress(
                f"✅ Image built: `{image}`\n\n⚠️ **One manual step:** it is private. On GitHub open your profile → "
                f"Packages → `post-bot-worker` → Package settings → Change visibility → **Public**. Then tap "
                f"🔍 Check image in /github. (It contains no secrets — only ffmpeg, aria2 and Python packages.)")
    except Exception as e:
        await progress(f"❌ Build failed: {e}")


def install(c):
    """Registers the manager-only commands and starts nothing (see start_manager)."""
    global ctx
    ctx = c
    app = c.app

    @app.on_message(filters.command("github") & filters.private & c.staff_filter)
    async def github_cmd(client, message):
        if not _is_admin(message):
            return
        txt, kb = await gh_main_text()
        await message.reply_text(txt, reply_markup=kb)

    @app.on_message(filters.command("build_image") & filters.private & c.staff_filter)
    async def build_image_cmd(client, message):
        if not _is_admin(message):
            return
        accs = await ctx.db.db.gh_accounts.find({}).to_list(50)
        if not accs:
            await message.reply_text("Add a GitHub account first (/github).")
        elif len(accs) == 1:
            asyncio.create_task(_run_build(message, accs[0]["_id"]))
        else:
            await message.reply_text("Build the image on which account?", reply_markup=Markup(
                [[Btn(a["_id"], callback_data=f"gh_build:{a['_id']}")] for a in accs]))

    @app.on_message(filters.command("worker_log") & filters.private & c.staff_filter)
    async def worker_log_cmd(client, message):
        parts = message.text.split()
        q = {"_id": parts[1]} if len(parts) > 1 else {"cs_name": {"$exists": True}}
        job = await ctx.db.db.remote_jobs.find_one(q, sort=[("created_at", -1)])
        if not job:
            await message.reply_text("No remote job found.")
            return
        acc = await ctx.db.db.gh_accounts.find_one({"_id": job.get("account")})
        txt = await boot_log(acc, job, lines=30) + await creation_log(acc, job.get("cs_name"))
        await message.reply_text(f"👷 `{job['_id']}` • {job['status']} • codespace: {job.get('cs_state', '?')}"
                                 + (txt or "\n\nNo Codespace yet."))

    @app.on_message(filters.command("workers") & filters.private & c.staff_filter)
    async def workers_cmd(client, message):
        docs = await ctx.db.db.remote_jobs.find({"cs_deleted": {"$ne": True}}).sort("created_at", 1).to_list(40)
        if not docs:
            await message.reply_text("👷 No remote jobs right now.")
            return
        icon = {"queued": "🕒", "launching": "🚀", "running": "⚙️", "done": "✅", "failed": "❌", "cancelled": "🛑"}
        lines = [f"{icon.get(d['status'], '•')} `{d['_id']}` {d['status']} — {d.get('display', '')[:40]}"
                 + (f"\n    🐙 {d['account']} • `{d.get('cs_name', '…')}` • codespace: {d.get('cs_state', '?')}"
                    if d.get("account") else "") for d in docs]
        await message.reply_text("👷 **Remote jobs**\n\n" + "\n".join(lines) + "\n\n/cancel_job <id> to abort one.")

    def gh_input(_, __, m):
        st = ctx.conversation_state.get(m.from_user.id) if m.from_user else None
        return bool(st and str(st.get("action", "")).startswith("gh_") and m.text and not m.text.startswith("/"))

    @app.on_message(filters.private & c.staff_filter & filters.text & filters.create(gh_input), group=-2)
    async def gh_text(client, message):
        uid = message.from_user.id
        st = ctx.conversation_state[uid]
        act, login = st["action"], st.get("login")
        text = message.text.strip()
        try:
            if act == "gh_add":
                try:
                    await message.delete()          # don't leave the token sitting in the chat
                except Exception:
                    pass
                parts = text.split()
                token, repo = parts[0], (parts[1] if len(parts) > 1 else None)
                who = await whoami(token)
                repo = repo or f"{who['login']}/{REPO_NAME}"
                acc = {"_id": who["login"], "token": token, "plan": who["plan"], "repo": repo,
                       "machine": DEFAULT_MACHINE, "max_concurrent": DEFAULT_MAX_CONCURRENT, "enabled": True,
                       "added_at": time.time()}
                await ctx.db.db.gh_accounts.replace_one({"_id": acc["_id"]}, acc, upsert=True)
                ctx.conversation_state.pop(uid, None)
                wait = await message.reply_text("⏳ Setting up the repo and worker secrets…")
                n = await deploy_repo(acc, force=True)           # creates the repo if missing, pushes bot + .devcontainer
                cores, machines = await machine_cores(acc, force=True)
                acc["cores"] = cores
                await ctx.db.db.gh_accounts.update_one({"_id": acc["_id"]}, {"$set": {"cores": cores}})
                await ensure_secrets(acc, force=True)
                await wait.delete()
                await message.reply_text(f"✅ Added **{acc['_id']}** → `{repo}` ({cores}-core). {n} file(s) pushed, worker "
                                         f"secrets set. Token message deleted.")
                await _show_acc(message, acc["_id"], edit=False)
                return
            acc = await ctx.db.db.gh_accounts.find_one({"_id": login})
            if not acc:
                ctx.conversation_state.pop(uid, None)
                return
            upd: dict = {}
            if act == "gh_repo":
                st_, js = await gh(acc["token"], "GET", f"/repos/{text}")
                if st_ != 200:
                    await message.reply_text(f"❌ {_msg(js)}. Send `owner/name` or /cancel.")
                    return
                upd = {"repo": text, "secrets_hash": None}
            elif act == "gh_mach":
                _, machines = await machine_cores(acc, force=True)
                m = next((x for x in machines if x["name"] == text), None)
                if text.lower() == "auto":
                    upd = {"machine": "auto"}
                elif not m:
                    await message.reply_text("❌ Not offered for that repo. Options: " +
                                             ", ".join(f"`{x['name']}` ({x['cpus']}c)" for x in machines))
                    return
                else:
                    upd = {"machine": text, "cores": int(m["cpus"])}
            elif act == "gh_max":
                n = int(text)
                if not 1 <= n <= 10:
                    raise ValueError
                upd = {"max_concurrent": n}
            elif act == "gh_quota":
                upd = {"quota_core_hours": None if text.lower() == "auto" else float(text)}
            elif act == "gh_min":
                v = float(text)
                if v < 0:
                    raise ValueError
                await ctx.db.set_setting("gh_min_hours", v)
                ctx.conversation_state.pop(uid, None)
                t, kb = await gh_main_text()
                await message.reply_text(f"✅ Minimum is now {v:g} h.\n\n" + t, reply_markup=kb)
                return
            await ctx.db.db.gh_accounts.update_one({"_id": login}, {"$set": upd})
            _quota_cache.pop(login, None)
            ctx.conversation_state.pop(uid, None)
            await message.reply_text("✅ Saved.")
            await _show_acc(message, login, edit=False)
        except GHError as e:
            await message.reply_text(f"❌ {e}\n\nTry again or /cancel.")
        except ValueError:
            await message.reply_text("❌ That value isn't valid. Try again or /cancel.")
        except Exception as e:
            await message.reply_text(f"❌ {e}\n\nTry again or /cancel.")
        raise StopPropagation

    @app.on_callback_query(filters.regex(r"^gh_"), group=-1)
    async def gh_cb(client, cq):
        if not _is_admin(cq):
            await cq.answer("Admins only.", show_alert=True)
            raise StopPropagation
        data = cq.data
        uid = cq.from_user.id
        verb, _, login = data.partition(":")
        col = ctx.db.db.gh_accounts
        try:
            if verb == "gh_menu":
                t, kb = await gh_main_text()
                await cq.message.edit_text(t, reply_markup=kb)
            elif verb == "gh_add":
                ctx.conversation_state[uid] = {"action": "gh_add"}
                await cq.message.reply_text(
                    "🔑 Send a GitHub **personal access token** (classic, scopes: `codespace`, `repo`, `workflow`, `read:user`)."
                    f"\nOptionally add the repo after it: `ghp_xxx owner/repo` (default `<login>/{REPO_NAME}`; I create it as a "
                    f"private repo and push the bot files if it doesn't exist).\n\n"
                    "I'll delete your message. /cancel to abort.")
            elif verb == "gh_min":
                ctx.conversation_state[uid] = {"action": "gh_min"}
                await cq.message.reply_text(f"⏱ Current minimum: {await get_min_hours():g} h. Send the new number of "
                                            "hours an account must have left (e.g. `1` or `2.5`).")
            elif verb == "gh_acc":
                await _show_acc(cq, login)
            elif verb == "gh_tog":
                a = await col.find_one({"_id": login})
                await col.update_one({"_id": login}, {"$set": {"enabled": not a.get("enabled")}})
                await _show_acc(cq, login)
            elif verb == "gh_ref":
                _quota_cache.pop(login, None)
                a = await col.find_one({"_id": login})
                try:
                    cores, _ = await machine_cores(a, force=True)
                    await col.update_one({"_id": login}, {"$set": {"cores": cores}})
                    who = await whoami(a["token"])
                    await col.update_one({"_id": login}, {"$set": {"plan": who["plan"]}})
                except Exception as e:
                    await cq.answer(f"Check failed: {e}"[:190], show_alert=True)
                await _show_acc(cq, login)
            elif verb == "gh_sync":
                a = await col.find_one({"_id": login})
                try:
                    await ensure_secrets(a, force=True)
                    await cq.answer("✅ Secrets pushed to the repo's Codespaces.", show_alert=True)
                except Exception as e:
                    await cq.answer(f"❌ {e}"[:190], show_alert=True)
            elif verb in ("gh_repo", "gh_mach", "gh_max", "gh_quota"):
                a = await col.find_one({"_id": login})
                ctx.conversation_state[uid] = {"action": verb, "login": login}
                if verb == "gh_repo":
                    p = f"📦 Send the repo to run workers from (`owner/name`). Now: `{a.get('repo')}`"
                elif verb == "gh_mach":
                    try:
                        _, ms = await machine_cores(a, force=True)
                        opts = ", ".join(f"`{x['name']}` ({x['cpus']} cores)" for x in ms)
                    except Exception as e:
                        opts = f"(couldn't list: {e})"
                    p = f"🖥 Send a machine name, or `auto` (4-core if offered). Options: {opts}"
                elif verb == "gh_max":
                    p = "🔢 How many Codespaces may run at once on this account (1–10)?"
                else:
                    p = ("📊 Send this account's monthly included **core-hours** (free = 120, Pro = 180), or `auto`.")
                await cq.message.reply_text(p + "\n\n/cancel to abort.")
            elif verb == "gh_deploy":
                a = await col.find_one({"_id": login})
                try:
                    n = await deploy_repo(a, force=False)
                    await cq.answer(f"✅ {n} file(s) updated.", show_alert=True)
                except Exception as e:
                    await cq.answer(f"❌ {e}"[:190], show_alert=True)
            elif verb == "gh_deployall":
                await cq.answer("Updating…")
                res = await deploy_all()
                await cq.message.reply_text("📤 **Repos**\n" + "\n".join(res))
            elif verb == "gh_imgcheck":
                image, ok = await check_image_public()
                if ok:
                    await cq.answer("✅ Image is public — updating repos.", show_alert=True)
                    await deploy_all()
                else:
                    await cq.answer("Image missing or still private. Make the package public: GitHub → your profile → "
                                    "Packages → post-bot-worker → Package settings → Change visibility.", show_alert=True)
                t, kb = await gh_main_text()
                await cq.message.edit_text(t, reply_markup=kb)
            elif verb == "gh_build":
                accs = await col.find({}).to_list(50)
                if len(accs) > 1 and not login:
                    await cq.message.reply_text("Build the image on which account?", reply_markup=Markup(
                        [[Btn(a["_id"], callback_data=f"gh_build:{a['_id']}")] for a in accs]))
                elif accs:
                    asyncio.create_task(_run_build(cq.message, login or accs[0]["_id"]))
                    await cq.answer("Build started")
            elif verb == "gh_del":
                await cq.message.edit_text(f"Remove **{login}**? Running jobs on it will fail.",
                                           reply_markup=Markup([[Btn("✅ Yes", callback_data=f"gh_delok:{login}"),
                                                                 Btn("⬅️ No", callback_data=f"gh_acc:{login}")]]))
            elif verb == "gh_delok":
                await col.delete_one({"_id": login})
                t, kb = await gh_main_text()
                await cq.message.edit_text(t, reply_markup=kb)
            await cq.answer()
        except Exception as e:
            try:
                await cq.answer(f"Error: {e}"[:190], show_alert=True)
            except Exception:
                pass
        raise StopPropagation


async def start_manager(c):
    """Called from main() once the manager's own client has started."""
    global ctx
    ctx = c
    await export_peers()
    asyncio.create_task(peer_export_loop())
    naccs = await c.db.db.gh_accounts.count_documents({"enabled": True})
    log(f"manager ready: {naccs} enabled GitHub account(s); gh CLI: {shutil.which('gh') or 'NOT FOUND (workers cannot be started!)'}; "
        f"ssh: {shutil.which('ssh') or 'NOT FOUND'}; min hours {await get_min_hours():g}")
    # Re-attach cancel buttons to jobs that survived a manager restart.
    for d in await c.db.db.remote_jobs.find({"cs_deleted": {"$ne": True}}).to_list(500):
        if d["_id"] not in c.active_jobs:
            c.register_job(d["_id"], d.get("requested_by") or 0, d.get("display", "torrent"))
    asyncio.create_task(manager_loop())