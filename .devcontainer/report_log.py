#!/usr/bin/env python3
# Uploads the tail of bootstrap.log + worker.log to .worker-logs/<codespace>.log in this repo (best effort,
# stdlib only) so the manager can read it through the GitHub API. Uses the Codespace's own GITHUB_TOKEN.
import base64, json, os, sys, time, urllib.request, urllib.error

def tail(path, n=60):
    try:
        with open(path, "r", errors="replace") as f:
            return "".join(f.readlines()[-n:])
    except OSError:
        return "(no file)\n"

note = sys.argv[1] if len(sys.argv) > 1 else ""
text = (f"[{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())} UTC] {note}\n--- launcher.log ---\n{tail('launcher.log', 15)}"
        f"--- bootstrap.log ---\n{tail('bootstrap.log')}--- worker.log ---\n{tail('worker.log')}")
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
