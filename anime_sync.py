# ==================== ANIME DATA SYNC (AniList + AnimeSchedule.net + MyAnimeList) ====================
# Runs on the manager / standalone bot only (workers never import this; they just read the saved `anime` block of
# the batch from MongoDB, which is what makes the {title} / {synopsis} / {genres} ... variables work there).
#
# What it does, same as the separate "animedub" bot it was merged from:
#   1. AniList      -> every currently RELEASING anime (titles, genres, synopsis, episodes, runtime, status...)
#   2. AnimeSchedule-> keep only those with an English dub on the dub timetable (matched by MAL id) + last dub episode
#   3. MyAnimeList  -> MAL score (used to rank the /edit_batch list)
#   4. Each match becomes (or refreshes) a normal batch: batch["anime"] holds the data, batch["source"] == "auto".
# Manual edits are never overwritten: a field you edit is "locked" until you reset it.
import asyncio
import html
import os
import re
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

import aiohttp
from pyrogram import StopPropagation, filters
from pyrogram.types import InlineKeyboardButton as Btn, InlineKeyboardMarkup as Markup

ANILIST_API_URL = os.getenv("ANILIST_API_URL", "https://graphql.anilist.co")
ANILIST_THUMBNAIL_URL = os.getenv("ANILIST_THUMBNAIL_URL", "https://img.anili.st/media/{anilist_id}")
ANIMESCHEDULE_TOKEN = os.getenv("ANIMESCHEDULE_TOKEN", "")
ANIMESCHEDULE_API_BASE = os.getenv("ANIMESCHEDULE_API_BASE", "https://animeschedule.net/api/v3")
MAL_CLIENT_ID = os.getenv("MAL_CLIENT_ID", "")
MAL_API_BASE = "https://api.myanimelist.net/v2"
ANILIST_MAX_PAGES = int(os.getenv("ANILIST_MAX_PAGES", "5"))
ANILIST_PER_PAGE = int(os.getenv("ANILIST_PER_PAGE", "50"))
MAL_REQUEST_DELAY = float(os.getenv("MAL_REQUEST_DELAY", "0.2"))
ANIMESCHEDULE_REQUEST_DELAY = float(os.getenv("ANIMESCHEDULE_REQUEST_DELAY", "0.2"))

ctx = None
_fetch_lock = asyncio.Lock()

# field -> (label, kind)   kind: text | int | float | list | season
FIELDS: Dict[str, Tuple[str, str]] = {
    "english_title": ("Title (English)", "text"),
    "romaji_title": ("Romaji title", "text"),
    "japanese_title": ("Japanese title", "text"),
    "genres": ("Genres", "list"),
    "synopsis": ("Synopsis", "text"),
    "type": ("Type", "text"),
    "status": ("Status", "text"),
    "runtime": ("Runtime (minutes)", "int"),
    "total_episodes": ("Total episodes", "int"),
    "season": ("Season", "season"),
    "mal_rating": ("MAL rating", "float"),
    "last_dub_episode": ("Last dub episode", "int"),
    "last_uploaded_episode": ("Last uploaded episode", "int"),
}
# Fields a refresh from the websites may rewrite (unless locked). last_uploaded_episode is YOURS: never refreshed.
REFRESHABLE = ["anilist_id", "anilist_uri", "mal_id", "mal_uri", "animeschedule_route", "animeschedule_uri",
               "english_title", "romaji_title", "japanese_title", "synonyms", "type", "genres", "synopsis",
               "runtime", "total_episodes", "season", "status", "mal_rating", "audio", "last_dub_episode",
               "poster_url"]


# ---------------------------------------------------------------- tiny helpers
def md(s: Any) -> str:
    """Strip characters that would break Telegram markdown in dynamic text (titles, synopsis...)."""
    return re.sub(r"[*_`\[\]]", "", str(s)) if s is not None else ""


def clip(s: Any, n: int) -> str:
    t = " ".join(str(s or "").split())
    return t if len(t) <= n else t[:n - 1].rstrip() + "…"


def clean_synopsis(text: Optional[str]) -> Optional[str]:
    if not text:
        return None
    t = re.sub(r"<br\s*/?>", "\n", text, flags=re.I)
    t = re.sub(r"<[^>]+>", "", t)
    t = html.unescape(t)
    t = re.sub(r"\n{3,}", "\n\n", t).strip()
    return t or None


_ROMAN = {"I": 1, "II": 2, "III": 3, "IV": 4, "V": 5, "VI": 6, "VII": 7, "VIII": 8, "IX": 9, "X": 10,
          "XI": 11, "XII": 12, "XIII": 13, "XIV": 14, "XV": 15}


def season_from_title(title: str) -> Optional[int]:
    """Season number parsed out of a title (same rules as the animedub bot): 'Season 3', 'S3', '3rd Season',
    a trailing number, a trailing roman numeral."""
    if not title:
        return None
    title = title.strip()
    m = re.search(r"\bseason\s+([IVXLCDM]+|\d+)\b", title, re.I)
    if m:
        tok = m.group(1)
        return int(tok) if tok.isdigit() else _ROMAN.get(tok.upper())
    m = re.search(r"\bS(\d{1,2})\b", title)
    if m:
        return int(m.group(1))
    m = re.search(r"\b(\d{1,2})(?:st|nd|rd|th)\s+season\b", title, re.I)
    if m:
        return int(m.group(1))
    m = re.search(r"(\d{1,2})\s*$", title)
    if m:
        return int(m.group(1))
    m = re.search(r"\b([IVXLCDM]{1,6})\s*$", title, re.I)
    if m and _ROMAN.get(m.group(1).upper()):
        return _ROMAN[m.group(1).upper()]
    return None


def season_label(media: dict) -> str:
    t = media.get("title") or {}
    n = season_from_title(t.get("english") or t.get("romaji") or "") or 1
    return f"{n:02d}"


def parse_anilist_id(text: str) -> Optional[Tuple[str, Any]]:
    """('anilist', id) | ('mal', id) | ('search', text) from whatever the admin typed."""
    t = text.strip()
    if t.isdigit():
        return "anilist", int(t)
    m = re.search(r"anilist\.co/anime/(\d+)", t)
    if m:
        return "anilist", int(m.group(1))
    m = re.search(r"myanimelist\.net/anime/(\d+)", t)
    if m:
        return "mal", int(m.group(1))
    return ("search", t) if t else None


def ago(ts: Optional[float]) -> str:
    if not ts:
        return "never"
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def fmt_hours(h: float) -> str:
    return f"{int(h)} h" if float(h).is_integer() else f"{h:g} h"


# ---------------------------------------------------------------- HTTP + the three clients
async def _http_json(method: str, url: str, *, headers: Optional[dict] = None, params=None,
                     json_body: Optional[dict] = None, timeout: int = 30) -> Tuple[int, Any]:
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout), headers=headers) as s:
        async with s.request(method, url, params=params, json=json_body) as r:
            try:
                data = await r.json(content_type=None)
            except Exception:
                data = None
            return r.status, data


async def _http_bytes(url: str, timeout: int = 40) -> Optional[bytes]:
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout)) as s:
            async with s.get(url) as r:
                return await r.read() if r.status == 200 else None
    except Exception:
        return None


_MEDIA_FIELDS = """
  id idMal title { romaji english native } synonyms format genres description(asHtml: false)
  episodes duration status siteUrl coverImage { extraLarge large }
"""
RELEASING_QUERY = ("query ($page: Int, $perPage: Int) { Page(page: $page, perPage: $perPage) { pageInfo { hasNextPage } "
                   "media(type: ANIME, status: RELEASING, sort: POPULARITY_DESC) {" + _MEDIA_FIELDS + "} } }")
BY_ID_QUERY = "query ($id: Int) { Media(id: $id, type: ANIME) {" + _MEDIA_FIELDS + "} }"
BY_MAL_QUERY = "query ($id: Int) { Media(idMal: $id, type: ANIME) {" + _MEDIA_FIELDS + "} }"
SEARCH_QUERY = "query ($q: String) { Media(search: $q, type: ANIME, sort: SEARCH_MATCH) {" + _MEDIA_FIELDS + "} }"


async def anilist(query: str, variables: dict) -> dict:
    for attempt in range(2):
        st, data = await _http_json("POST", ANILIST_API_URL, json_body={"query": query, "variables": variables},
                                    headers={"Content-Type": "application/json"})
        if st == 429 and attempt == 0:
            await asyncio.sleep(20)
            continue
        if st != 200 or not isinstance(data, dict) or data.get("errors"):
            raise RuntimeError(f"AniList error ({st}): {str(data)[:160]}")
        return data["data"]
    raise RuntimeError("AniList rate limit")


async def fetch_releasing() -> List[dict]:
    out, page = [], 1
    while page <= ANILIST_MAX_PAGES:
        d = (await anilist(RELEASING_QUERY, {"page": page, "perPage": ANILIST_PER_PAGE}))["Page"]
        out.extend(d["media"])
        if not d["pageInfo"]["hasNextPage"]:
            break
        page += 1
    return out


async def fetch_media(kind: str, value: Any) -> Optional[dict]:
    q = {"anilist": (BY_ID_QUERY, {"id": value}), "mal": (BY_MAL_QUERY, {"id": value}),
         "search": (SEARCH_QUERY, {"q": value})}[kind]
    try:
        return (await anilist(*q)).get("Media")
    except RuntimeError as e:
        if "404" in str(e) or "Not Found" in str(e):
            return None
        raise


def _as_headers() -> dict:
    if not ANIMESCHEDULE_TOKEN:
        raise RuntimeError("ANIMESCHEDULE_TOKEN is not set (.env). Create one at animeschedule.net → Settings → API.")
    return {"Authorization": f"Bearer {ANIMESCHEDULE_TOKEN}"}


async def get_dub_timetable() -> list:
    st, data = await _http_json("GET", f"{ANIMESCHEDULE_API_BASE}/timetables/dub", headers=_as_headers())
    if st != 200 or not isinstance(data, list):
        raise RuntimeError(f"AnimeSchedule timetable failed (status {st}) — check ANIMESCHEDULE_TOKEN.")
    return data


async def get_route_for_mal(mal_id: int) -> Optional[str]:
    st, data = await _http_json("GET", f"{ANIMESCHEDULE_API_BASE}/anime", headers=_as_headers(),
                                params=[("mal-ids", str(mal_id))])
    if st != 200 or not isinstance(data, dict):
        return None
    lst = data.get("anime") or []
    return lst[0].get("route") if lst else None


async def find_dub_entry(mal_id: Optional[int], timetable: Optional[list] = None) -> Optional[dict]:
    """Dub-timetable entry for a MAL id, or None (not tracked / no English dub airing now)."""
    if not mal_id:
        return None
    route = await get_route_for_mal(mal_id)
    if not route:
        return None
    if timetable is None:
        timetable = await get_dub_timetable()
    return next((e for e in timetable if e.get("route") == route), None)


def last_dub_episode(entry: Optional[dict]) -> int:
    for key in ("episodeNumber", "episode", "episodes"):
        v = (entry or {}).get(key)
        if isinstance(v, int):
            return v
    return 0


async def mal_score(mal_id: Optional[int]) -> Optional[float]:
    if not mal_id or not MAL_CLIENT_ID:
        return None
    st, data = await _http_json("GET", f"{MAL_API_BASE}/anime/{mal_id}", headers={"X-MAL-CLIENT-ID": MAL_CLIENT_ID},
                                params={"fields": "mean"})
    if st != 200 or not isinstance(data, dict):
        return None
    v = data.get("mean")
    return float(v) if isinstance(v, (int, float)) else None


# ---------------------------------------------------------------- building / merging the `anime` block
def build_anime_fields(media: dict, dub_entry: Optional[dict], score: Optional[float]) -> dict:
    t = media.get("title") or {}
    aid, mid = media["id"], media.get("idMal")
    route = (dub_entry or {}).get("route")
    cover = media.get("coverImage") or {}
    f = {
        "anilist_id": aid, "anilist_uri": media.get("siteUrl") or f"https://anilist.co/anime/{aid}",
        "mal_id": mid, "mal_uri": f"https://myanimelist.net/anime/{mid}" if mid else None,
        "animeschedule_route": route,
        "animeschedule_uri": f"https://animeschedule.net/anime/{route}" if route else None,
        "english_title": t.get("english") or t.get("romaji"), "romaji_title": t.get("romaji"),
        "japanese_title": t.get("native"), "synonyms": media.get("synonyms") or [],
        "type": media.get("format"), "genres": media.get("genres") or [],
        "synopsis": clean_synopsis(media.get("description")), "runtime": media.get("duration"),
        "total_episodes": media.get("episodes"), "season": season_label(media), "status": media.get("status"),
        "mal_rating": score, "audio": "English Dub",
        "poster_url": cover.get("extraLarge") or cover.get("large"),
    }
    if dub_entry is not None:
        f["last_dub_episode"] = last_dub_episode(dub_entry)
    return f


def merge_anime(existing: dict, new: dict, locked: List[str]) -> dict:
    """Refresh from the sites, but never touch locked (manually edited) fields or last_uploaded_episode."""
    out = dict(existing or {})
    for k in REFRESHABLE:
        if k in new and k not in locked:
            if new[k] is None and out.get(k) is not None and k in ("mal_rating", "mal_id", "animeschedule_route",
                                                                 "animeschedule_uri", "synopsis", "poster_url"):
                continue                      # a missing value from a flaky call must not erase a good one
            out[k] = new[k]
    return out


def derive_names(a: dict) -> List[str]:
    """Names for the Torrent Channel matcher: English, romaji, synonyms (deduped the same way the matcher compares)."""
    seen, out = set(), []
    for n in [a.get("english_title"), a.get("romaji_title"), *(a.get("synonyms") or [])]:
        if not n or len(n.strip()) < 3:
            continue
        key = ctx.normalize_for_match(n)
        if key and key not in seen:
            seen.add(key)
            out.append(n.strip())
    return out[:8]


async def upload_poster(anilist_id: int, fallback_url: Optional[str]) -> Optional[dict]:
    """AniList poster -> Thumb/Cover Channel (as a PHOTO, so Top Posts copy it as a normal picture post)."""
    ch = (await ctx.db.get_settings()).get("thumb_channel")
    if not ch or not ch.get("id"):
        return None
    for url in (ANILIST_THUMBNAIL_URL.format(anilist_id=anilist_id), fallback_url):
        if not url:
            continue
        raw = await _http_bytes(url)
        if not raw:
            continue
        os.makedirs("downloads", exist_ok=True)
        path = os.path.join("downloads", f"poster_{anilist_id}.jpg")
        try:
            with open(path, "wb") as fh:
                fh.write(raw)
            msg = await ctx.app.send_photo(ch["id"], path, caption=f"AniList ID: {anilist_id}")
            return {"chat_id": ch["id"], "message_id": msg.id}
        except Exception as e:
            print(f"[anime] poster upload failed for {anilist_id}: {e}")
        finally:
            try:
                os.remove(path)
            except OSError:
                pass
    return None


async def upsert(media: dict, dub_entry: Optional[dict], score: Optional[float], create: bool = True) -> Tuple[str, Optional[dict]]:
    """Create or refresh the batch for one AniList entry. Returns ('created'|'updated'|'skipped', batch)."""
    fields = build_anime_fields(media, dub_entry, score)
    batches = ctx.db.batches
    existing = await batches.find_one({"anime.anilist_id": media["id"]})
    if existing:
        locked = existing.get("anime_locked") or []
        merged = merge_anime(existing.get("anime") or {}, fields, locked)
        merged.setdefault("last_uploaded_episode", merged.get("last_dub_episode") or 0)
        upd: Dict[str, Any] = {"anime": merged, "anime_synced_at": time.time()}
        if existing.get("source") == "auto":
            names = list(existing.get("anime_names") or [])
            have = {ctx.normalize_for_match(n) for n in names}
            for n in derive_names(merged):
                if ctx.normalize_for_match(n) not in have:
                    names.append(n)
            upd["anime_names"] = names
        await batches.update_one({"_id": existing["_id"]}, {"$set": upd})
        return "updated", await batches.find_one({"_id": existing["_id"]})
    if not create:
        return "skipped", None
    name = fields["english_title"] or fields["romaji_title"] or f"Anime {media['id']}"
    if await ctx.db.name_exists(name):
        name = f"{name} ({media['id']})"
    doc = ctx.db._default_batch(name)
    fields.setdefault("last_dub_episode", 0)
    fields["last_uploaded_episode"] = fields["last_dub_episode"]
    doc.update({"source": "auto", "anime": fields, "anime_locked": [], "anime_names": derive_names(fields),
                "auto_torrent": False, "anime_synced_at": time.time()})
    ref = await upload_poster(media["id"], fields.get("poster_url"))
    if ref:
        doc["thumbnail"] = ref
        doc["cover_image"] = dict(ref)
    res = await batches.insert_one(doc)
    doc["_id"] = res.inserted_id
    return "created", doc


# ---------------------------------------------------------------- the sweeps
async def fetch_all(progress: Optional[Callable[[str], Any]] = None) -> dict:
    """Full sweep (the animedub bot's /fetch_batches). Per-anime errors never abort the run."""
    if _fetch_lock.locked():
        raise RuntimeError("A fetch is already running.")
    async with _fetch_lock:
        media_list = await fetch_releasing()
        timetable = await get_dub_timetable()
        res = {"created": 0, "updated": 0, "skipped_no_dub": 0, "ended": 0, "failed": [], "new_names": [],
               "total": len(media_list)}
        seen = set()
        for i, media in enumerate(media_list, 1):
            seen.add(media["id"])
            try:
                mid = media.get("idMal")
                entry = await find_dub_entry(mid, timetable) if mid else None
                await asyncio.sleep(ANIMESCHEDULE_REQUEST_DELAY)
                if not entry:
                    # Not (or no longer) on the dub timetable: still refresh batches we already have.
                    if await ctx.db.batches.find_one({"anime.anilist_id": media["id"]}):
                        score = await mal_score(mid)
                        await upsert(media, None, score, create=False)
                        res["updated"] += 1
                    else:
                        res["skipped_no_dub"] += 1
                    continue
                score = await mal_score(mid)
                await asyncio.sleep(MAL_REQUEST_DELAY)
                action, doc = await upsert(media, entry, score)
                res[action] += 1
                if action == "created":
                    res["new_names"].append(doc["name"])
            except Exception as e:
                res["failed"].append(f"{(media.get('title') or {}).get('romaji')}: {e}")
            if progress and i % 10 == 0:
                await progress(f"⏳ {i}/{len(media_list)} checked · {res['created']} new · {res['updated']} updated")
        # Batches that dropped off the RELEASING list: refresh their status (e.g. FINISHED).
        stale = await ctx.db.batches.find({"source": "auto", "anime.anilist_id": {"$nin": list(seen)},
                                           "anime.status": {"$nin": ["FINISHED", "CANCELLED"]}}).to_list(40)
        for b in stale:
            try:
                media = await fetch_media("anilist", b["anime"]["anilist_id"])
                if media:
                    await upsert(media, None, await mal_score(media.get("idMal")), create=False)
                    res["ended"] += 1
            except Exception as e:
                res["failed"].append(f"{b['name']}: {e}")
        return res


def summarize(res: dict) -> str:
    lines = [f"✅ **Fetch finished** — {res['total']} airing anime checked",
             f"🆕 New batches: **{res['created']}**", f"🔄 Updated: **{res['updated']}**",
             f"⏭ Skipped (no English dub): {res['skipped_no_dub']}"]
    if res.get("ended"):
        lines.append(f"🏁 Status refreshed for finished shows: {res['ended']}")
    if res["new_names"]:
        lines.append("\n**New:** " + ", ".join(md(n) for n in res["new_names"][:12])
                     + (f" +{len(res['new_names']) - 12} more" if len(res["new_names"]) > 12 else ""))
        lines.append("_New batches start with auto-download OFF. Open /edit_batch → set the 📢 Sub Channel and "
                     "🏠 Main Channel(s), then switch 🟢 on._")
    if res["failed"]:
        lines.append(f"\n⚠️ {len(res['failed'])} failed: " + "; ".join(clip(x, 70) for x in res["failed"][:3]))
    return "\n".join(lines)


async def run_fetch(source: str = "auto", progress=None) -> dict:
    """Runs a sweep, stores the result for the settings screen, DMs admins when it was the scheduler."""
    await ctx.db.set_setting("auto_fetch", {**((await ctx.db.get_settings()).get("auto_fetch") or {}),
                                            "last_run": time.time()})
    try:
        res = await fetch_all(progress)
        text = summarize(res)
        ok = True
    except Exception as e:
        res, text, ok = {}, f"❌ **Fetch failed:** {e}", False
    cfg = (await ctx.db.get_settings()).get("auto_fetch") or {}
    cfg["last_result"] = clip(text.replace("\n", " · "), 400)
    cfg["last_ok"] = ok
    await ctx.db.set_setting("auto_fetch", cfg)
    if source == "auto":
        for uid in ctx.Config.ADMIN:
            try:
                await ctx.app.send_message(uid, "🔄 **Auto fetch**\n" + text)
            except Exception as e:
                print(f"[anime] couldn't DM {uid}: {e}")
    if not ok:
        raise RuntimeError(text)
    return {"result": res, "text": text}


async def auto_fetch_loop():
    print("🔄 Auto-fetch scheduler: started")
    while True:
        await asyncio.sleep(60)
        try:
            cfg = (await ctx.db.get_settings()).get("auto_fetch") or {}
            if not cfg.get("enabled") or _fetch_lock.locked():
                continue
            if time.time() - float(cfg.get("last_run") or 0) >= float(cfg.get("hours", 6)) * 3600:
                print("🔄 Auto fetch: starting")
                try:
                    await run_fetch("auto")
                except Exception as e:
                    print(f"[anime] auto fetch failed: {e}")
        except Exception as e:
            print(f"[anime] scheduler error: {e}")


async def refresh_batch(batch: dict) -> Tuple[bool, str]:
    """Refresh ONE batch from the sites (the 🔄 button). Locked fields stay."""
    a = batch.get("anime") or {}
    if not a.get("anilist_id"):
        return False, "This batch isn't linked to an anime yet."
    media = await fetch_media("anilist", a["anilist_id"])
    if not media:
        return False, "AniList no longer has that entry."
    entry = None
    try:
        entry = await find_dub_entry(media.get("idMal"))
    except Exception as e:
        print(f"[anime] animeschedule skipped: {e}")
    score = await mal_score(media.get("idMal"))
    await upsert(media, entry, score, create=False)
    return True, "Refreshed" + ("" if entry else " (no English dub entry on AnimeSchedule right now)")


async def link_batch(batch: dict, text: str) -> Tuple[bool, str]:
    """Attach AniList/MAL data to an existing (manual) batch from an id, URL or title. Name & config stay as they are."""
    parsed = parse_anilist_id(text)
    if not parsed:
        return False, "Send an AniList id/URL, a MAL URL, or the anime's title."
    media = await fetch_media(*parsed)
    if not media:
        return False, "Nothing found for that."
    entry = None
    try:
        entry = await find_dub_entry(media.get("idMal"))
    except Exception as e:
        print(f"[anime] animeschedule skipped: {e}")
    fields = build_anime_fields(media, entry, await mal_score(media.get("idMal")))
    fields.setdefault("last_dub_episode", 0)
    old = batch.get("anime") or {}
    locked = batch.get("anime_locked") or []
    merged = merge_anime(old, fields, locked)
    merged["last_uploaded_episode"] = old.get("last_uploaded_episode", fields["last_dub_episode"])
    upd: Dict[str, Any] = {"anime": merged, "anime_synced_at": time.time()}
    if not batch.get("anime_names"):
        upd["anime_names"] = derive_names(merged)
    await ctx.db.batches.update_one({"_id": batch["_id"]}, {"$set": upd})
    return True, f"Linked to **{md(merged.get('english_title'))}** (AniList {merged['anilist_id']})"


# ---------------------------------------------------------------- screens
def anime_text(batch: dict) -> str:
    a = batch.get("anime") or {}
    if not a:
        return (f"🧬 **Anime Data — {md(batch['name'])}**\n\nThis batch isn't linked to an anime yet. Link it to AniList "
                f"and the data (title, synopsis, genres, rating…) fills in — and becomes available as format "
                f"variables like `{{title}}`, `{{synopsis}}`, `{{genres}}`.")
    locked = batch.get("anime_locked") or []
    r = a.get("mal_rating")
    lines = [f"🧬 **Anime Data — {md(batch['name'])}**", "",
             f"🇬🇧 **Title:** {md(a.get('english_title')) or '—'}",
             f"🔤 **Romaji:** {md(a.get('romaji_title')) or '—'}",
             f"🇯🇵 **Japanese:** {md(a.get('japanese_title')) or '—'}",
             f"🎞 **Type:** {a.get('type') or '—'} · **Status:** {a.get('status') or '—'} · "
             f"**Runtime:** {a.get('runtime') or '—'} min",
             f"🔢 **Season:** {a.get('season') or '—'} · **Episodes:** {a.get('total_episodes') or '—'}",
             f"⭐ **MAL rating:** {f'{float(r):.2f}' if isinstance(r, (int, float)) else '—'}",
             f"🎙 **Audio:** {a.get('audio') or '—'}",
             f"📺 **Last dub episode:** {a.get('last_dub_episode', '—')} · "
             f"⬆️ **Last uploaded:** {a.get('last_uploaded_episode', '—')}",
             f"🎭 **Genres:** {md(', '.join(a.get('genres') or [])) or '—'}",
             f"📝 **Synopsis:** {md(clip(a.get('synopsis'), 450)) or '—'}", ""]
    ids = [f"AniList #{a['anilist_id']}" if a.get("anilist_id") else None,
           f"MAL #{a['mal_id']}" if a.get("mal_id") else None,
           f"AnimeSchedule: {a['animeschedule_route']}" if a.get("animeschedule_route") else None]
    ids = [x for x in ids if x]
    if ids:
        lines.append("🔗 " + " · ".join(ids))
    if locked:
        lines.append("🔒 Edited by you (kept on refresh): " + ", ".join(FIELDS[k][0] for k in locked if k in FIELDS))
    lines.append(f"🕒 Last synced: {ago(batch.get('anime_synced_at'))}")
    return "\n".join(lines)[:3900]


def anime_kb(batch: dict) -> Markup:
    bid = str(batch["_id"])
    if not batch.get("anime"):
        return Markup([[Btn("🔗 Link to AniList", callback_data=f"anime_link_{bid}")],
                       [Btn("⬅️ Back", callback_data=f"batch_open_{bid}")]])
    keys = list(FIELDS)
    rows = []
    for i in range(0, len(keys), 2):
        rows.append([Btn("✏️ " + FIELDS[k][0], callback_data=f"anime_edit_{k}_{bid}") for k in keys[i:i + 2]])
    rows += [[Btn("🔄 Refresh from sites", callback_data=f"anime_refresh_{bid}"),
              Btn("🖼 Re-fetch poster", callback_data=f"anime_poster_{bid}")],
             [Btn("🔗 Change AniList link", callback_data=f"anime_link_{bid}"),
              Btn("📋 Variables", callback_data=f"anime_vars_{bid}")]]
    if batch.get("anime_locked"):
        rows.append([Btn("🔓 Unlock all edited fields", callback_data=f"anime_unlock_{bid}")])
    rows.append([Btn("⬅️ Back", callback_data=f"batch_open_{bid}")])
    return Markup(rows)


def vars_text(batch: dict) -> str:
    vals = ctx.anime_vars(batch)
    lines = ["📋 **Variables you can use** in Autorename, Autocaption, Top Post and Metadata of this batch:\n"]
    for k, v in vals.items():
        lines.append(f"`{k}` → {md(clip(v, 60)) or '_(empty)_'}")
    lines.append("\n_Also available as before: `{filename}` `{season}` `{episode}` `{quality}` `{filesize}` "
                 "`{duration}` (files) and `{batch}` `{pseason}` `{pepisode}` `{pquality}` (posts)._")
    return "\n".join(lines)[:3900]


def parse_value(kind: str, text: str) -> Tuple[bool, Any]:
    t = text.strip()
    if kind == "text":
        return True, t
    if kind == "list":
        return True, [x.strip() for x in re.split(r"[,\n]", t) if x.strip()]
    if kind == "int":
        return (True, int(t)) if t.isdigit() else (False, "Send a whole number.")
    if kind == "float":
        try:
            v = float(t)
        except ValueError:
            return False, "Send a number like 7.9."
        return (True, v) if 0 <= v <= 10 else (False, "A MAL rating is between 0 and 10.")
    if kind == "season":
        return (True, f"{int(t):02d}") if t.isdigit() else (False, "Send the season number, e.g. 3.")
    return False, "Unsupported field."


def afetch_text(settings: dict) -> str:
    cfg = settings.get("auto_fetch") or {}
    on, hrs = bool(cfg.get("enabled")), float(cfg.get("hours", 6))
    nxt = ""
    if on:
        left = float(cfg.get("last_run") or 0) + hrs * 3600 - time.time()
        nxt = "\n⏭ Next run: " + ("any minute now" if left <= 0 else f"in ~{int(left // 3600)} h {int(left % 3600 // 60)} min")
    srcs = (f"AniList ✅ · AnimeSchedule {'✅' if ANIMESCHEDULE_TOKEN else '❌ no ANIMESCHEDULE_TOKEN'} · "
            f"MAL {'✅' if MAL_CLIENT_ID else '❌ no MAL_CLIENT_ID (ratings stay empty)'}")
    return (f"🔄 **Auto Fetch**\n\nStatus: {'🟢 ON' if on else '🔴 OFF'} — every **{fmt_hours(hrs)}**{nxt}\n"
            f"🕒 Last run: {ago(cfg.get('last_run'))}\n"
            f"{('📄 ' + cfg['last_result']) if cfg.get('last_result') else ''}\n\n"
            f"Pulls airing anime from AniList → keeps those with an English dub (AnimeSchedule) → adds the MAL rating, "
            f"then creates new batches and refreshes existing ones. Your manual edits are never overwritten.\n\n"
            f"Sources: {srcs}")


def afetch_kb(settings: dict) -> Markup:
    cfg = settings.get("auto_fetch") or {}
    on, hrs = bool(cfg.get("enabled")), float(cfg.get("hours", 6))
    presets = [1, 3, 6, 12, 24]
    return Markup([
        [Btn("🔴 Turn OFF" if on else "🟢 Turn ON", callback_data="afetch_toggle")],
        [Btn(("✅ " if hrs == h else "") + f"{h}h", callback_data=f"afetch_set_{h}") for h in presets],
        [Btn("✍️ Custom interval (hours)", callback_data="afetch_custom")],
        [Btn("▶️ Fetch now", callback_data="afetch_now")],
        [Btn("⬅️ Back", callback_data="gset_menu")],
    ])


# ---------------------------------------------------------------- handlers
def install(c):
    """Registers /fetch_batches, /add_anime, the 🧬 anime-data screens and the ⚙️ Auto Fetch settings."""
    global ctx
    ctx = c
    app = c.app

    def state_ok(_, __, m):
        st = c.conversation_state.get(m.from_user.id) if m.from_user else None
        return bool(st and str(st.get("action", "")).startswith(("anime_", "afetch_")) and m.text
                    and not m.text.startswith("/"))

    @app.on_message(filters.command("fetch_batches") & filters.private & c.staff_filter)
    async def fetch_cmd(client, message):
        if not c.is_admin(message.from_user.id):
            return
        if _fetch_lock.locked():
            await message.reply_text("⏳ A fetch is already running.")
            return
        status = await message.reply_text("⏳ Fetching airing anime from AniList → AnimeSchedule → MAL…")

        async def prog(t):
            try:
                await status.edit_text(t)
            except Exception:
                pass
        try:
            out = await run_fetch("manual", prog)
            await status.edit_text(out["text"])
        except Exception as e:
            await status.edit_text(str(e)[:3900])

    @app.on_message(filters.command("add_anime") & filters.private & c.staff_filter)
    async def add_cmd(client, message):
        if not c.is_admin(message.from_user.id):
            return
        arg = " ".join(message.command[1:]).strip()
        if not arg:
            c.conversation_state[message.from_user.id] = {"action": "anime_add"}
            await message.reply_text("Send the **AniList id or URL** (or MAL URL, or a title to search) of the anime "
                                     "to add as a batch. /cancel to abort.")
            return
        await _add_anime(message, arg)

    async def _add_anime(message, text):
        parsed = parse_anilist_id(text)
        wait = await message.reply_text("⏳ Looking it up…")
        try:
            media = await fetch_media(*parsed)
            if not media:
                await wait.edit_text("❌ Nothing found for that.")
                return
            entry = None
            try:
                entry = await find_dub_entry(media.get("idMal"))
            except Exception as e:
                print(f"[anime] animeschedule skipped: {e}")
            action, doc = await upsert(media, entry, await mal_score(media.get("idMal")))
            note = "" if entry else "\n⚠️ No English dub entry on AnimeSchedule right now — created anyway (last dub ep 0)."
            await wait.edit_text(f"{'🆕 Batch created' if action == 'created' else '🔄 Batch already existed — refreshed'}: "
                                 f"**{md(doc['name'])}**{note}\nOpen it in /edit_batch.")
        except Exception as e:
            await wait.edit_text(f"❌ Failed: {e}")

    @app.on_message(filters.private & c.staff_filter & filters.text & filters.create(state_ok), group=-2)
    async def anime_text_input(client, message):
        uid = message.from_user.id
        st = c.conversation_state[uid]
        act, text = st["action"], message.text.strip()
        try:
            if act == "anime_add":
                c.conversation_state.pop(uid, None)
                await _add_anime(message, text)
            elif act == "afetch_custom":
                try:
                    h = float(text)
                    assert 0.25 <= h <= 720
                except Exception:
                    await message.reply_text("❌ Send hours between 0.25 and 720 (e.g. `4` or `0.5`), or /cancel.")
                    raise StopPropagation
                cfg = (await c.db.get_settings()).get("auto_fetch") or {}
                cfg.update(hours=h)
                await c.db.set_setting("auto_fetch", cfg)
                c.conversation_state.pop(uid, None)
                s = await c.db.get_settings()
                await message.reply_text("✅ Interval saved.\n\n" + afetch_text(s), reply_markup=afetch_kb(s))
            else:
                batch = await c.db.get_batch(st["batch_id"])
                if not batch:
                    c.conversation_state.pop(uid, None)
                    await message.reply_text("❌ This batch no longer exists.")
                elif act == "anime_link":
                    ok, msg = await link_batch(batch, text)
                    if ok:
                        c.conversation_state.pop(uid, None)
                        batch = await c.db.get_batch(st["batch_id"])
                        await message.reply_text("✅ " + msg + "\n\n" + anime_text(batch), reply_markup=anime_kb(batch))
                    else:
                        await message.reply_text(f"❌ {msg}\nTry again or /cancel.")
                elif act == "anime_edit":
                    field = st["field"]
                    label, kind = FIELDS[field]
                    if text.lower() == "auto":
                        await c.db.batches.update_one({"_id": batch["_id"]}, {"$pull": {"anime_locked": field}})
                        await refresh_batch(batch)
                        note = f"🔓 {label} unlocked and refreshed from the sites."
                    else:
                        ok, val = parse_value(kind, text)
                        if not ok:
                            await message.reply_text(f"❌ {val} Try again, or /cancel.")
                            raise StopPropagation
                        upd: Dict[str, Any] = {f"anime.{field}": val}
                        op: Dict[str, Any] = {"$set": upd}
                        if field != "last_uploaded_episode":
                            op["$addToSet"] = {"anime_locked": field}
                        await c.db.batches.update_one({"_id": batch["_id"]}, op)
                        note = f"✅ {label} saved" + ("" if field == "last_uploaded_episode" else
                                                       " (kept on refresh — send `auto` to unlock)")
                    c.conversation_state.pop(uid, None)
                    batch = await c.db.get_batch(st["batch_id"])
                    await message.reply_text(note + "\n\n" + anime_text(batch), reply_markup=anime_kb(batch))
        except StopPropagation:
            raise
        except Exception as e:
            await message.reply_text(f"❌ {e}")
        raise StopPropagation

    @app.on_callback_query(filters.regex(r"^(anime_|afetch_)"), group=-1)
    async def anime_cb(client, cq):
        uid = cq.from_user.id if cq.from_user else None
        if not c.is_staff(uid):
            await cq.answer()
            raise StopPropagation
        data = cq.data
        try:
            if data.startswith("afetch_"):
                if not c.is_admin(uid):
                    await cq.answer("Admins only.", show_alert=True)
                    raise StopPropagation
                s = await c.db.get_settings()
                cfg = dict(s.get("auto_fetch") or {})
                if data == "afetch_menu":
                    pass
                elif data == "afetch_toggle":
                    cfg["enabled"] = not cfg.get("enabled")
                    cfg.setdefault("hours", 6)
                    if cfg["enabled"]:
                        cfg["last_run"] = 0          # first scheduled run happens within a minute
                    await c.db.set_setting("auto_fetch", cfg)
                elif data.startswith("afetch_set_"):
                    cfg["hours"] = float(data[len("afetch_set_"):])
                    await c.db.set_setting("auto_fetch", cfg)
                elif data == "afetch_custom":
                    c.conversation_state[uid] = {"action": "afetch_custom"}
                    await cq.message.reply_text("✍️ Send the interval in **hours** (e.g. `4`, or `0.5` for 30 min). /cancel to abort.")
                    await cq.answer()
                    raise StopPropagation
                elif data == "afetch_now":
                    if _fetch_lock.locked():
                        await cq.answer("A fetch is already running.", show_alert=True)
                        raise StopPropagation
                    await cq.answer("Fetch started — I'll message you the result.")
                    msg = cq.message

                    async def go():
                        try:
                            out = await run_fetch("manual")
                            await msg.reply_text(out["text"])
                        except Exception as e:
                            await msg.reply_text(str(e)[:3900])
                    asyncio.create_task(go())
                    raise StopPropagation
                s = await c.db.get_settings()
                try:
                    await cq.message.edit_text(afetch_text(s), reply_markup=afetch_kb(s))
                except Exception:
                    pass
                await cq.answer()
                raise StopPropagation

            # ---- anime_<verb>_...  (batch ids are 24-hex ObjectIds)
            m = re.match(r"^anime_(open|refresh|poster|unlock|vars|link|toggle)_([0-9a-f]{24})$", data)
            m2 = re.match(r"^anime_edit_([a-z_]+)_([0-9a-f]{24})$", data)
            if m2:
                field, bid = m2.groups()
                if field not in FIELDS:
                    await cq.answer("Unknown field.", show_alert=True)
                    raise StopPropagation
                label, kind = FIELDS[field]
                c.conversation_state[uid] = {"action": "anime_edit", "batch_id": bid, "field": field}
                hint = {"list": "comma-separated, e.g. `Action, Drama`", "int": "a whole number",
                        "float": "a number 0–10", "season": "the season number, e.g. `3`", "text": "the new text"}[kind]
                await cq.message.reply_text(f"✏️ Send the new **{label}** ({hint}).\n"
                                            f"Send `auto` to unlock it and take the website value again. /cancel to abort.")
                await cq.answer()
                raise StopPropagation
            if not m:
                await cq.answer()
                raise StopPropagation
            verb, bid = m.groups()
            batch = await c.db.get_batch(bid)
            if not batch:
                await cq.message.edit_text("❌ This batch no longer exists.")
                await cq.answer()
                raise StopPropagation
            if verb == "open":
                await cq.message.edit_text(anime_text(batch), reply_markup=anime_kb(batch))
            elif verb == "vars":
                await cq.message.edit_text(vars_text(batch), reply_markup=Markup(
                    [[Btn("⬅️ Back", callback_data=f"anime_open_{bid}")]]))
            elif verb == "toggle":
                await c.db.update_batch_field(bid, "auto_torrent", not batch.get("auto_torrent", False))
                await c.show_batch_info(cq, bid, in_place=True)
            elif verb == "unlock":
                await c.db.batches.update_one({"_id": batch["_id"]}, {"$set": {"anime_locked": []}})
                batch = await c.db.get_batch(bid)
                await cq.message.edit_text(anime_text(batch), reply_markup=anime_kb(batch))
            elif verb == "link":
                c.conversation_state[uid] = {"action": "anime_link", "batch_id": bid}
                await cq.message.reply_text("🔗 Send the **AniList id / URL**, a **MAL URL**, or the anime's **title** "
                                            "to link this batch. Its name, channels and formats stay as they are. /cancel to abort.")
            elif verb in ("refresh", "poster"):
                await cq.answer("Working…")
                if verb == "refresh":
                    ok, msg = await refresh_batch(batch)
                else:
                    a = batch.get("anime") or {}
                    ref = await upload_poster(a.get("anilist_id"), a.get("poster_url")) if a.get("anilist_id") else None
                    ok = bool(ref)
                    msg = "Poster re-fetched" if ref else "Couldn't fetch the poster (is a Thumb/Cover Channel set in /bot_settings?)"
                    if ref:
                        await c.db.batches.update_one({"_id": batch["_id"]}, {"$set": {"thumbnail": ref, "cover_image": dict(ref)}})
                batch = await c.db.get_batch(bid)
                await cq.message.edit_text(f"{'✅' if ok else '❌'} {msg}\n\n" + anime_text(batch),
                                           reply_markup=anime_kb(batch))
                raise StopPropagation
            await cq.answer()
        except StopPropagation:
            raise
        except Exception as e:
            try:
                await cq.answer(f"Error: {e}"[:190], show_alert=True)
            except Exception:
                pass
        raise StopPropagation
