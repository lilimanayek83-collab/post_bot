# Batch Auto-Rename Bot

Telegram bot (Pyrogram/Pyrofork + MongoDB) that renames, tags and posts anime files per **batch**, and can turn a **magnet link / .torrent** into a multi-quality encode ladder (1080p → 720p → 480p).

## Features

- **Batches**: per-anime settings (thumbnail, cover image, metadata, autorename/autocaption formats, media type, anime names, Top/Bottom posts, Sub/Main channels, custom link).
- **Auto-detection** of Season / Episode / Quality from filenames.
- **Posting flow**: Backup Channel (single upload) → Sub Channel (server-side copy) → Main Channel(s) with a download button.
- **Sequence mode**: collect many files, sort them, queue them in order.
- **Auto Post mode**: route every file to one chosen batch, skipping name matching.
- **Torrent pipeline**: download the episode file only, encode 1080p → 720p (from 1080p) → 480p (from 720p), each rung size-capped, uploaded to the Backup Channel, then copied to the Sub Channel in 480p → 720p → 1080p order. Temp files are deleted as it goes.
- **Access control**: only `ADMIN` / `MODERATOR` IDs get any reply.

## Manager + Worker mode (GitHub Codespaces)

`ROLE=manager` (always-on, e.g. AWS) handles Telegram, matching and settings. Every **torrent job** (auto torrent
channel or manual magnet) is handed to a **worker**: one fresh GitHub Codespace per job that runs
download → encode → upload → post, reports back through MongoDB, and is then **deleted** by the manager.
Normal file renaming (files sent to the bot) still runs on the manager.

Flow: post in Torrent Channel → manager matches the batch → job queued → manager picks a GitHub account that has a
free Codespace slot **and more than N hours left** (default 1 h, change in `/github`) → pushes worker secrets,
creates the Codespace → `.devcontainer` installs deps and starts `bot.py` as `ROLE=worker` → worker claims its job
(by `CODESPACE_NAME`) → runs the pipeline → manager deletes the Codespace. Several jobs run in parallel
(one Codespace each, up to *Max codespaces* per account).

### Setup
1. Only **one bot** is used. The manager and every Codespace worker log in with the same `BOT_TOKEN` (Telegram allows
   several sessions per bot). Nothing extra to add to your channels.
2. Manager `.env`: `ROLE=manager` plus the usual values. `docker compose up -d --build` on AWS.
3. Nothing to push by hand: when you add an account the bot **creates the repo** (private, default `<login>/post_bot`)
   and pushes `bot.py`, `remote.py`, `.devcontainer/` … itself. It re-pushes automatically when the manager's code
   changes (or tap 📤 Deploy repo / Update all repos).
4. MongoDB Atlas → Network Access must allow Codespaces (changing IPs): use `0.0.0.0/0`.
5. In the manager bot: `/github` → ➕ Add account → send a **classic PAT** with scopes `codespace`, `repo`,
   `workflow`, `read:user` (optionally `owner/repo` after it). The bot deletes your message, checks the repo and pushes the
   worker secrets (`API_ID`, `API_HASH`, `BOT_TOKEN`, `DB_URL`, …) as Codespaces secrets.

### How the worker is actually started
GitHub only runs a Codespace's start hooks once a client connects, and a Codespace created through the API has none.
So the manager attaches itself with the GitHub CLI: `gh codespace ssh` runs the launcher inside the Codespace and keeps
one passive session open for the job (helps against idle shutdown). **The manager machine therefore needs `gh` and
`ssh`**: `sudo apt install gh openssh-client` (the Docker image already has them). No `gh login` is needed — the bot
passes each account's token to `gh` itself.

### Fast starts: pre-built worker image
Without it every new Codespace installs ffmpeg + Python packages (~4–6 min). With it, a Codespace only pulls an image
(~1–2 min). In the bot: `/build_image` (or /github → 🏗 Build worker image). It pushes `Dockerfile.worker` and a
GitHub Actions workflow to one account, runs it, and publishes `ghcr.io/<login>/post-bot-worker:latest`.
**One manual step:** on GitHub make that package **public** (Profile → Packages → post-bot-worker → Package settings →
Change visibility), then tap 🔍 Check image. The bot then rewrites every repo's `.devcontainer` to use it. The image
holds no secrets or bot code — rebuild it only when `requirements.txt` changes.
Machine default is `auto`: a 4-core Codespace if the account offers one (same quota per job, ~2× faster encodes),
else the largest smaller one. Override per account in /github.

### If a worker doesn't start
The Codespace starts `.devcontainer/start_worker.sh`, which launches `bootstrap.sh` in the background (installs
anything missing, then runs `python bot.py` as the worker). Everything is logged to `bootstrap.log` / `worker.log` in
the repo folder, and key steps are uploaded to `.worker-logs/` in the repo. In Telegram use **`/worker_log`** (latest
job) or `/worker_log <job_id>` to read it, and `/workers` to see the Codespace state. If the Codespace is stuck
building (15 min) or never connects (20 min) the bot fails the job, deletes the Codespace and DMs you the last log
lines. Inside a Codespace you can check by hand: `echo $ROLE`, `tail -50 bootstrap.log worker.log`.

### Pipeline Backup Channel (optional)
`/bot_settings` → 🧪 Pipeline Backup Channel. Add the bot as admin there, then pick it. When set, every torrent-job file is
**uploaded to the Pipeline Backup Channel first**, then copied (server-side, no second upload) into the normal Backup
Channel, and from there on to the Sub/Main channels as before. The Top/Bottom posts go to the pipeline channel first too.
If the pipeline upload fails the file is uploaded straight to the Backup Channel, so nothing is lost. Not set = old behaviour.

### Anime data (AniList + AnimeSchedule + MAL)
Merged from the separate "animedub" bot. Put `ANIMESCHEDULE_TOKEN` (and optionally `MAL_CLIENT_ID`) in the manager's `.env`.
- `/fetch_batches` (admin) or `/bot_settings` → 🔄 **Auto Fetch** (set how often: 1/3/6/12/24 h or custom): pulls every
  airing anime from AniList, keeps those with an English dub on AnimeSchedule, adds the MAL rating, then **creates** new
  batches (auto-download OFF until you set the Sub/Main channels) and **refreshes** existing ones. Fields you edited by hand
  are never overwritten. `/add_anime <AniList id or URL>` adds a single one.
- `/edit_batch`: manual batches first, then auto-fetched ones by MAL rating (best first), 10 per page. Opening a batch shows
  the poster with the batch data, the Sub channel id and Main channel id(s) in the caption; **🧬 Edit Anime Data** edits
  title, synopsis, genres, season, episodes, ratings, last dub/uploaded episode (📋 Variables lists everything).
- Format variables (Autorename, Autocaption, Top/Main post, Metadata): `{title}` `{synopsis}` `{synopsis_short}` `{genres}`
  `{genres_hashtags}` `{rating}` `{type}` `{status}` `{total_episodes}` `{runtime}` `{japanese_title}` `{romaji_title}`
  `{anime_season}` `{last_dub_episode}` `{last_uploaded_episode}` `{mal_url}` `{anilist_url}` … next to the old
  `{episode}` `{season}` `{quality}` `{pepisode}` etc.
- A finished torrent job raises the batch's *last uploaded episode* automatically.

### Commands (manager)
`/github` accounts, repo, machine, max codespaces, quota, min hours, deploy · `/build_image` · `/worker_log` · `/workers` live jobs · `/cancel_job <id>` works
for remote jobs too (worker stops, Codespace is deleted).

### Things to know
- Remaining hours = (monthly core-hour quota − used) ÷ cores. Used = max(GitHub billing report, the manager's own
  ledger of job runtimes). Free = 120 core-h, Pro = 180 (override per account with 📊 Quota).
- Codespaces shut down after idle time even while ffmpeg runs. The manager notices, restarts the Codespace (up to 3×)
  and the worker re-claims the job; the job restarts from the beginning.
- The bot token and DB URL are stored as Codespaces secrets in each GitHub account — only use accounts you control.
- Telegram's flood limits are per bot token, so many parallel jobs share one budget (progress edits are throttled).
- Tokens of GitHub accounts are stored in MongoDB in plain text; tokens are stored in MongoDB in plain text — keep that
  database private.

## Requirements

- Docker + Docker Compose
- Telegram `API_ID` / `API_HASH` ([my.telegram.org](https://my.telegram.org)) and a `BOT_TOKEN` ([@BotFather](https://t.me/BotFather))
- A MongoDB database (e.g. Atlas). Allow the server's IP in Atlas Network Access.

## Setup

```bash
git clone <your-repo-url>
cd <your-repo>
cp example.env .env        # fill in real values
docker compose up -d --build
docker compose logs -f bot
```

Success looks like `✅ Bot started as @yourbot`.

## Environment variables (`.env`)

| Variable | Required | Description |
|---|---|---|
| `API_ID` | yes | Telegram API ID |
| `API_HASH` | yes | Telegram API hash |
| `BOT_TOKEN` | yes | Bot token from @BotFather |
| `ADMIN` | yes | Numeric Telegram user ID(s), comma/space separated. Unlocks `/bot_settings` and `/encode_settings` |
| `MODERATOR` | no | Numeric user ID(s) allowed to use the bot |
| `DB_URL` | yes | MongoDB connection string |
| `DB_NAME` | no | Default `BatchAutoRenameBot` |
| `MAX_TORRENT_SIZE_GB` | no | Default `20` |
| `DISK_HEADROOM_FACTOR` | no | Default `2.5` |
| `TORRENT_METADATA_TIMEOUT` | no | Seconds, default `300` |
| `TORRENT_STALL_TIMEOUT` | no | Seconds, default `1800` |
| `ENCODE_TIMEOUT` | no | Seconds per rung, default `43200` |

Get your numeric user ID from [@userinfobot](https://t.me/userinfobot). If `ADMIN` is empty the bot ignores every message.

## Torrent Channel (fully automatic mode)

1. Add the bot as **admin** of the channel where releases are posted (e.g. a Nyaa feed) and `/register` it.
2. As admin, send `/torrent_channel` (or `/bot_settings` → 🧲 Torrent Channel) and pick it.
3. In `/edit_batch` → the batch → **🤖 Auto Download from Torrent** → turn **ON**. The batch needs Anime Names
   that appear in the post text (e.g. `Youjo Senki`, `Saga of Tanya the Evil`).
4. For each new post the bot matches the batch, opens the Nyaa link (the hyperlinked "View site" / "Torrent file"),
   takes the magnet (falls back to the `.torrent` file), and runs the normal pipeline: download → encode →
   Backup Channel → Sub Channel → Main Channel post. Season/Episode are read from the post title (`S02E08`).

Batches with the switch OFF are skipped. Each Nyaa ID is processed once (tracked in the `torrent_seen` collection).
Progress and errors are DM'd to the first `ADMIN`, who must have started the bot.

## First-time bot configuration

1. Add the bot as **admin** in your channels.
2. Post `/register` inside each channel (or add by link from the menus).
3. As admin, run `/bot_settings` and set:
   - **Backup Channel** (required for torrent jobs and channel posting)
   - **Thumb/Cover Channel** (required for thumbnails / cover images)
4. `/new_batch`, then configure it via `/edit_batch`.

## Commands

| Command | Purpose |
|---|---|
| `/start`, `/help` | Help |
| `/new_batch`, `/edit_batch` | Create / edit / delete batches |
| `/auto_post`, `/stop_auto_post` | Route all files (and torrents) to one batch |
| `/ssequence`, `/esequence`, `/sequence_mode` | Sequence mode |
| `/delete_channel` | Remove a channel from the registry |
| `/bot_settings` | Backup / Thumb-Cover channels (admin) |
| `/encode_settings` | Ladder, codec, CRF, preset, size targets (admin) |
| `/torrent_check` | Show installed torrent/encode tools and CPU info |
| `/cancel`, `/cancel_job` | Cancel a prompt / a running torrent job |

**Torrents**: turn on `/auto_post`, pick a batch, then send a magnet or `.torrent`. If the name has no season/episode, add it in the same message: `S02E07 magnet:?xt=...`

## Project layout

```
bot.py               # the bot
requirements.txt
Dockerfile
docker-compose.yml
.env  (copy from example.env)
data/                # session file (mounted volume, not committed)
downloads/           # scratch space (mounted volume, not committed)
```

## Docker notes

- **`network_mode: host`** is used on purpose. On some hosts (including GitHub Codespaces) Docker's bridge network times out connecting to Telegram; host networking fixes it.
- **`pyrofork`** is used instead of `pyrogram` (provides `send_video(cover=...)`). Do not install both.
- **Session file** lives in `./data` (`SESSION_DIR=/app/data`) so the peer cache survives rebuilds. This is separate from MongoDB.

## Common commands

```bash
docker compose logs -f bot                  # logs
docker compose restart bot                  # restart
git pull && docker compose up -d --build    # update
docker compose down                         # stop
```

## Troubleshooting

| Problem | Fix |
|---|---|
| Logs loop on `Unable to connect ... DC2` | Ensure `network_mode: host` is in `docker-compose.yml`, then `docker compose up -d --force-recreate` |
| Bot online but never replies | Your ID isn't in `ADMIN`/`MODERATOR`. Check the console: it prints the ID of ignored users |
| `no cover parameter on send_video()` | `pyrogram` is installed instead of `pyrofork`. Fix `requirements.txt`, `docker compose build --no-cache` |
| `CHANNEL_INVALID` / `PEER_ID_INVALID` | Session/peer cache lost. Keep the `./data` volume, or post `/register` in the channel again |
| Mongo connection error | Allow the server IP in Atlas Network Access; check `DB_URL` |
| Torrent job refuses to start | Set a Backup Channel; run `/torrent_check` |
| Codespace runs old code | `git pull`, then `docker compose up -d --build` |

## Security

- Never commit `.env` or `data/*.session*`.
- If a token or DB password was ever committed, rotate it (BotFather `/revoke`, Atlas user password).

## Notes

- Codespaces sleep when idle and the bot stops with them. Use a VPS for 24/7 uptime.
- Encoding is CPU-bound (`x264`/`x265`); speed depends on core count.



@@@@@@@@@@@@@@@@@@@@@@------------------- Developer Rajat Nayek-----------------------@@@@@@@@@@@@@@@@@@@
