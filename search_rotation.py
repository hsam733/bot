import asyncio
import json
import logging
import re
import time

from telethon.errors import FloodWaitError
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.contacts import SearchRequest as ContactsSearchRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, SearchGlobalRequest
from telethon.tl.types import (
    ChatInvite,
    ChatInviteAlready,
    InputMessagesFilterEmpty,
    InputPeerEmpty,
)

from db import get_conn
from gs_core import (
    _find_button_coords,
    _wait_for_page_change,
    build_smart_queries,
    extract_group_links_from_message,
    extract_tg_links_from_html_or_text,
    fetch_web_and_directories,
    normalize_tg_link,
)
from rotator import AccountRotator, CooldownError, NoAccountError

log = logging.getLogger("search_rotation")

MAX_BOT_PAGES = 60
MAX_CHECK_PER_SOURCE = 40
CACHE_TTL = 3600
DIALOGS_LIMIT = 80
MSGS_PER_DIALOG = 100
DIALOGS_SCAN_ALL = False
SEARCH_MAX_WAIT = 600      # أقصى انتظار للبحث إذا كل الأرقام في فترة راحة (ثانية)
BOT_LIMIT_COOLDOWN = 600   # راحة الرقم عند حد البوت إذا لم يذكر الرد مدة

LIMIT_WORDS = (
    "limit", "too many", "flood", "try again later", "try again in",
    "الحد اليومي", "الحد الأقصى", "تجاوزت", "استنفذت", "انتهت المحاولات",
    "حاول لاحق", "حاول بعد", "حد البحث",
)
GLOBAL_CHECK_CACHE: dict[str, tuple[float, bool]] = {}


# ----------------------------- التخزين -----------------------------
def init_store() -> None:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS search_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            owner_id INTEGER NOT NULL,
            query TEXT NOT NULL,
            created_at REAL NOT NULL,
            summary TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS search_links (
            run_id INTEGER NOT NULL,
            source_key TEXT NOT NULL,
            link TEXT NOT NULL,
            UNIQUE(run_id, source_key, link)
        )
        """
    )
    cur.execute("PRAGMA table_info(search_links)")
    if "quality" not in {r["name"] for r in cur.fetchall()}:
        cur.execute("ALTER TABLE search_links ADD COLUMN quality TEXT DEFAULT 'ok'")
    conn.commit()
    conn.close()


def save_run(owner_id: int, query: str, items, note, qualities=None) -> int:
    qualities = qualities or {}
    conn = get_conn()
    cur = conn.cursor()
    summary = {
        "items": [
            [k, l, len(o), raw, sum(1 for x in o if qualities.get(x, "ok") == "ok")]
            for k, l, o, raw in items
        ],
        "note": note,
    }
    cur.execute(
        "INSERT INTO search_runs (owner_id, query, created_at, summary) VALUES (?, ?, ?, ?)",
        (owner_id, query, time.time(), json.dumps(summary, ensure_ascii=False)),
    )
    run_id = cur.lastrowid
    rows = [(run_id, k, lnk, qualities.get(lnk, "ok")) for k, _, o, _ in items for lnk in o]
    cur.executemany(
        "INSERT OR IGNORE INTO search_links (run_id, source_key, link, quality) VALUES (?, ?, ?, ?)",
        rows,
    )
    keep = "SELECT id FROM search_runs WHERE owner_id = ? ORDER BY id DESC LIMIT -1 OFFSET 5"
    cur.execute(f"DELETE FROM search_links WHERE run_id IN ({keep})", (owner_id,))
    cur.execute(f"DELETE FROM search_runs WHERE id IN ({keep})", (owner_id,))
    conn.commit()
    conn.close()
    return run_id


def get_run(run_id: int, owner_id: int):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT * FROM search_runs WHERE id = ? AND owner_id = ?", (run_id, owner_id))
    row = cur.fetchone()
    if not row:
        conn.close()
        return None
    cur.execute("SELECT COUNT(DISTINCT link) AS c FROM search_links WHERE run_id = ?", (run_id,))
    total = cur.fetchone()["c"]
    cur.execute(
        "SELECT COUNT(DISTINCT link) AS c FROM search_links WHERE run_id = ? AND quality = 'ok'",
        (run_id,),
    )
    total_ok = cur.fetchone()["c"]
    conn.close()
    summary = json.loads(row["summary"])
    return {
        "id": row["id"],
        "query": row["query"],
        "created_at": row["created_at"],
        "items": summary.get("items", []),
        "note": summary.get("note"),
        "total": total,
        "total_ok": total_ok,
    }


def get_last_run(owner_id: int):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT id FROM search_runs WHERE owner_id = ? ORDER BY id DESC LIMIT 1", (owner_id,))
    row = cur.fetchone()
    conn.close()
    return get_run(row["id"], owner_id) if row else None


def get_run_links(run_id: int, owner_id: int, key: str, only_ok: bool = False) -> list[str]:
    conn = get_conn()
    cur = conn.cursor()
    qf = " AND l.quality = 'ok'" if only_ok else ""
    if key == "all_unique":
        cur.execute(
            f"""
            SELECT l.link FROM search_links l JOIN search_runs r ON r.id = l.run_id
            WHERE l.run_id = ? AND r.owner_id = ?{qf}
            GROUP BY l.link ORDER BY MIN(l.rowid)
            """,
            (run_id, owner_id),
        )
    else:
        cur.execute(
            f"""
            SELECT l.link FROM search_links l JOIN search_runs r ON r.id = l.run_id
            WHERE l.run_id = ? AND r.owner_id = ? AND l.source_key = ?{qf}
            ORDER BY l.rowid
            """,
            (run_id, owner_id, key),
        )
    rows = [r["link"] for r in cur.fetchall()]
    conn.close()
    return rows


# ----------------------------- بوتات البحث -----------------------------
def _parse_wait_seconds(text: str) -> int:
    m = re.search(r"(\d+)\s*(ساع|hour|دقيق|min|ثاني|sec)", text.lower())
    if not m:
        return BOT_LIMIT_COOLDOWN
    n, unit = int(m.group(1)), m.group(2)
    mult = 3600 if unit in ("ساع", "hour") else 60 if unit in ("دقيق", "min") else 1
    return max(30, min(n * mult, 6 * 3600))


def _is_limit_msg(m) -> bool:
    text = m.message or ""
    if len(text) > 500 or m.buttons or extract_group_links_from_message(m):
        return False
    low = text.lower()
    return any(w in low for w in LIMIT_WORDS)


async def collect_bot(client, bot_username, query, ignore_bots):
    candidates: list[str] = []
    entity = await client.get_entity(bot_username)

    queries_to_try = [query]
    if not query.startswith("قروب "):
        queries_to_try.append(f"قروب {query}")

    for q_item in queries_to_try:
        last = await client.get_messages(entity, limit=1)
        last_id = last[0].id if last else 0
        await client.send_message(entity, q_item)

        target = None
        for _ in range(16):
            await asyncio.sleep(0.5)
            msgs = await client.get_messages(entity, limit=6)
            for m in msgs:
                if m.out or m.id <= last_id or not m.message:
                    continue
                if _is_limit_msg(m):
                    raise CooldownError(_parse_wait_seconds(m.message), "bot limit")
                if extract_group_links_from_message(m, ignore_bots) or m.buttons or len(m.message) > 25:
                    target = m
                    break
            if target:
                break

        if target is None:
            continue

        grp = _find_button_coords(
            target, ["👥", "مجموعات", "قروبات", "مجموعة", "groups", "group", "supergroup"]
        )
        if grp is not None:
            prev = target.message or ""
            try:
                await target.click(grp[0], grp[1])
                refreshed = await _wait_for_page_change(client, entity, target.id, prev, max_wait=3.0)
                if refreshed is not None:
                    target = refreshed
            except FloodWaitError:
                raise
            except Exception:
                log.debug("فشل زر المجموعات", exc_info=True)

        for _ in range(MAX_BOT_PAGES):
            for lnk in extract_group_links_from_message(target, ignore_bots):
                if lnk not in candidates:
                    candidates.append(lnk)
            nxt = _find_button_coords(target, ["التالي", "next", "▶", "➡️", ">>", "›", "المزيد"])
            if nxt is None:
                break
            prev = target.message or ""
            try:
                await target.click(nxt[0], nxt[1])
                refreshed = await _wait_for_page_change(client, entity, target.id, prev, max_wait=2.6)
                if refreshed is None or (refreshed.message or "") == prev:
                    break
                target = refreshed
            except FloodWaitError:
                raise
            except Exception:
                break

        if len(candidates) >= 40:
            break

    return candidates


# ----------------------------- محرك تيليجرام والدردشات -----------------------------
async def tg_variant(client, q):
    found: list[str] = []

    def add(raw):
        n = normalize_tg_link(raw)
        if n and n not in found:
            found.append(n)

    try:
        c_res = await client(ContactsSearchRequest(q=q, limit=60))
        for ch in getattr(c_res, "chats", []) or []:
            if getattr(ch, "broadcast", False) or getattr(ch, "bot", False):
                continue
            if getattr(ch, "username", None):
                add(f"https://t.me/{ch.username}")
    except FloodWaitError:
        raise
    except Exception:
        log.debug("ContactsSearch فشل", exc_info=True)

    try:
        g_res = await client(
            SearchGlobalRequest(
                q=q,
                filter=InputMessagesFilterEmpty(),
                offset_rate=0,
                offset_peer=InputPeerEmpty(),
                offset_id=0,
                limit=60,
            )
        )
        for ch in getattr(g_res, "chats", []) or []:
            if getattr(ch, "broadcast", False) or getattr(ch, "bot", False):
                continue
            if getattr(ch, "username", None):
                add(f"https://t.me/{ch.username}")
        for msg in getattr(g_res, "messages", []) or []:
            for lnk in extract_group_links_from_message(msg):
                add(lnk)
    except FloodWaitError:
        raise
    except Exception:
        log.debug("SearchGlobal فشل", exc_info=True)

    return found


async def scan_dialogs(client, query, out: list):
    dialogs = await client.get_dialogs(limit=DIALOGS_LIMIT)
    for d in dialogs:
        try:
            kwargs = {"limit": MSGS_PER_DIALOG}
            if not DIALOGS_SCAN_ALL:
                kwargs["search"] = query
            async for msg in client.iter_messages(d.entity, **kwargs):
                for lnk in extract_group_links_from_message(msg):
                    if lnk not in out:
                        out.append(lnk)
        except FloodWaitError:
            raise
        except Exception:
            log.debug("تعذر قراءة دردشة", exc_info=True)
        if len(out) >= 120:
            break
        await asyncio.sleep(0.1)


# ----------------------------- الفحص -----------------------------
OPEN_STATES = ("ok", "limited", "unsure")
MAX_CHANNELS = 25
CHANNEL_POSTS = 40
CHANNEL_VARIANTS = 4


def _cache_get(link):
    item = GLOBAL_CHECK_CACHE.get(link)
    if not item:
        return None
    ts, value = item
    if time.time() - ts > CACHE_TTL:
        GLOBAL_CHECK_CACHE.pop(link, None)
        return None
    return value


def _cache_set(link, value):
    GLOBAL_CHECK_CACHE[link] = (time.time(), value)
    return value


def _rights_block(b) -> bool:
    return bool(b and (getattr(b, "send_messages", False) or getattr(b, "send_plain", False)))


async def check_link(client, link) -> str:
    """closed | ok (مؤكد) | limited (وضع بطيء/مواضيع) | unsure (رابط دعوة بلا صلاحيات ظاهرة)"""
    cached = _cache_get(link)
    if cached is not None:
        return cached
    try:
        inv = re.search(r"t\.me/(?:\+|joinchat/)([A-Za-z0-9_-]+)", link)
        pub = re.search(r"t\.me/([A-Za-z0-9_]+)$", link)

        if inv:
            info = await client(CheckChatInviteRequest(inv.group(1)))
            if isinstance(info, ChatInvite):
                if getattr(info, "broadcast", False) or getattr(info, "request_needed", False):
                    return _cache_set(link, "closed")
                return _cache_set(link, "unsure")
            if isinstance(info, ChatInviteAlready):
                entity = info.chat
            else:
                return _cache_set(link, "closed")
        elif pub:
            entity = await client.get_entity(pub.group(1))
        else:
            return _cache_set(link, "closed")

        if entity is None or getattr(entity, "broadcast", False) or getattr(entity, "bot", False):
            return _cache_set(link, "closed")
        if not (getattr(entity, "megagroup", False) or hasattr(entity, "title")):
            return _cache_set(link, "closed")
        if getattr(entity, "join_request", False):
            return _cache_set(link, "closed")
        if _rights_block(getattr(entity, "default_banned_rights", None)):
            return _cache_set(link, "closed")

        quality = "limited" if getattr(entity, "forum", False) else "ok"
        try:
            full = await client(GetFullChannelRequest(entity))
            fc = full.chats[0] if full.chats else entity
            for attr in ("default_banned_rights", "banned_rights"):
                if _rights_block(getattr(fc, attr, None)):
                    return _cache_set(link, "closed")
            if getattr(full.full_chat, "slowmode_seconds", 0):
                quality = "limited"
        except FloodWaitError:
            raise
        except Exception:
            log.debug("GetFullChannel غير متاح", exc_info=True)

        return _cache_set(link, quality)
    except FloodWaitError:
        raise
    except Exception:
        log.debug("فشل فحص %s", link, exc_info=True)
        return _cache_set(link, "closed")


# ----------------------------- روابط القروبات داخل القنوات -----------------------------
async def _scan_one_channel(client, ch, state):
    own = (getattr(ch, "username", "") or "").lower()

    def add(raw):
        n = normalize_tg_link(raw)
        if not n:
            return
        if own and n.lower().endswith("/" + own):
            return
        if n not in state["out"]:
            state["out"].append(n)

    try:
        full = await client(GetFullChannelRequest(ch))
        fchat = full.full_chat
        for lnk in extract_tg_links_from_html_or_text(getattr(fchat, "about", "") or ""):
            add(lnk)
        linked = getattr(fchat, "linked_chat_id", None)
        if linked:
            for c in full.chats:
                if c.id == linked and getattr(c, "username", None):
                    add(f"https://t.me/{c.username}")
    except FloodWaitError:
        raise
    except Exception:
        log.debug("تعذر قراءة وصف القناة", exc_info=True)

    try:
        async for msg in client.iter_messages(ch, limit=CHANNEL_POSTS):
            for lnk in extract_group_links_from_message(msg):
                add(lnk)
    except FloodWaitError:
        raise
    except Exception:
        log.debug("تعذر قراءة منشورات القناة", exc_info=True)


async def scan_channels(client, query, state):
    """يبحث عن قنوات بالاسم ويستخرج منها روابط القروبات. state يحفظ التقدم عند تبديل الرقم."""
    for q in build_smart_queries(query)[:CHANNEL_VARIANTS]:
        if q in state["variants_done"]:
            continue
        found = {}
        try:
            c_res = await client(ContactsSearchRequest(q=q, limit=40))
            for ch in getattr(c_res, "chats", []) or []:
                if getattr(ch, "broadcast", False) and getattr(ch, "username", None):
                    found[ch.id] = ch
        except FloodWaitError:
            raise
        except Exception:
            log.debug("ContactsSearch للقنوات فشل", exc_info=True)
        try:
            g_res = await client(
                SearchGlobalRequest(
                    q=q,
                    filter=InputMessagesFilterEmpty(),
                    offset_rate=0,
                    offset_peer=InputPeerEmpty(),
                    offset_id=0,
                    limit=40,
                )
            )
            for ch in getattr(g_res, "chats", []) or []:
                if getattr(ch, "broadcast", False) and getattr(ch, "username", None):
                    found[ch.id] = ch
        except FloodWaitError:
            raise
        except Exception:
            log.debug("SearchGlobal للقنوات فشل", exc_info=True)

        for cid, ch in found.items():
            if len(state["seen"]) >= MAX_CHANNELS:
                break
            if cid in state["seen"]:
                continue
            await _scan_one_channel(client, ch, state)
            state["seen"].add(cid)
            await asyncio.sleep(0.3)

        state["variants_done"].add(q)
        if len(state["seen"]) >= MAX_CHANNELS:
            break


async def _safe_web(query):
    try:
        return await fetch_web_and_directories(query)
    except Exception:
        return []


# ----------------------------- المحرك الرئيسي -----------------------------
async def run_search(owner_id: int, phones: list[str], query: str, bots_list: list[str], progress):
    rot = AccountRotator(owner_id, phones, progress, scope="search", max_wait=SEARCH_MAX_WAIT)
    ignore = {b.lower() for b in bots_list}
    web_task = asyncio.create_task(_safe_web(query))
    sources: list[tuple[str, str, list[str]]] = []
    results: dict[str, str] = {}
    note = None

    try:
        for i, bu in enumerate(bots_list, 1):
            await progress(f"🔎 البحث عبر @{bu} ...")
            try:
                cands = await rot.run(collect_bot, bu, query, ignore)
            except NoAccountError:
                raise
            except Exception:
                log.exception("فشل البحث عبر @%s", bu)
                cands = []
            sources.append((f"bot_{i}", f"بوت @{bu}", cands))

        await progress("🔎 البحث في محرك تيليجرام ...")
        tg: list[str] = []
        for q in build_smart_queries(query):
            try:
                part = await rot.run(tg_variant, q)
            except NoAccountError:
                raise
            except Exception:
                part = []
            for lnk in part:
                if lnk not in tg:
                    tg.append(lnk)
            if len(tg) >= 90:
                break
        sources.append(("tg_engine", "محرك بحث تيليجرام", tg))

        await progress("📡 البحث في القنوات عن روابط القروبات ...")
        ch_state = {"out": [], "seen": set(), "variants_done": set()}
        try:
            await rot.run(scan_channels, query, ch_state)
        except NoAccountError:
            raise
        except Exception:
            log.exception("فشل مسح القنوات")
        sources.append(("channels_engine", "روابط من القنوات", ch_state["out"]))

        await progress("🔎 قراءة روابط دردشات الحساب ...")
        chats: list[str] = []
        try:
            await rot.run(scan_dialogs, query, chats)
        except NoAccountError:
            raise
        except Exception:
            log.exception("فشل مسح الدردشات")
        sources.append(("chats_engine", "روابط من دردشات الحساب", chats))

        await progress("🔎 البحث في الويب ...")
        sources.append(("web_engine", "محرك الويب وأدلة القروبات", await web_task))

        check_list: list[str] = []
        seen: set[str] = set()
        for _, _, cs in sources:
            for lnk in list(dict.fromkeys(cs))[:MAX_CHECK_PER_SOURCE]:
                if lnk not in seen:
                    seen.add(lnk)
                    check_list.append(lnk)

        for n, lnk in enumerate(check_list, 1):
            cached = _cache_get(lnk)
            if cached is not None:
                results[lnk] = cached
                continue
            try:
                results[lnk] = await rot.run(check_link, lnk)
            except NoAccountError:
                raise
            except Exception:
                results[lnk] = "closed"
            if n % 8 == 0:
                await progress(f"🧪 فحص القروبات {n}/{len(check_list)} (الرقم الحالي: {rot.phone or '-'})")
            await asyncio.sleep(0.25)

    except NoAccountError as e:
        note = f"توقف البحث مبكراً: {e}"
    finally:
        await rot.close()
        if not web_task.done():
            web_task.cancel()

    items = []
    for key, label, cs in sources:
        uniq = list(dict.fromkeys(cs))[:MAX_CHECK_PER_SOURCE]
        items.append((key, label, [l for l in uniq if results.get(l) in OPEN_STATES], len(cs)))

    return save_run(owner_id, query, items, note, results)
