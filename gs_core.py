import asyncio
import logging
import os
import re
import time
import urllib.parse
import urllib.request

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    ApplicationHandlerStop,
    CallbackQueryHandler,
    MessageHandler,
    filters,
)
from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.contacts import SearchRequest as ContactsSearchRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, SearchGlobalRequest
from telethon.tl.types import (
    ChatInvite,
    ChatInviteAlready,
    InputMessagesFilterEmpty,
    InputPeerEmpty,
    MessageEntityTextUrl,
    MessageEntityUrl,
)

from config import DEFAULT_BATCH_SIZE, MAX_BATCH_REST, MIN_BATCH_REST, SESSIONS_DIR
from db import create_task, get_accounts, get_conn, set_account_status
from join_engine import execute_task_parallel, extract_and_normalize_links
from sessions_manager import _build_client

log = logging.getLogger("group_search")

# ----------------------------- الإعدادات -----------------------------
MAX_BOT_PAGES = 60
MAX_CHECK_PER_SOURCE = 40
CHECK_CONCURRENCY = 2
CACHE_TTL = 3600
MAX_FLOOD_SLEEP = 30
DIALOGS_LIMIT = 80
MSGS_PER_DIALOG = 100
DIALOGS_SCAN_ALL = False  # False: بحث بالكلمة فقط | True: كل الروابط في آخر الرسائل

LAST_RESULTS: dict[int, dict[str, dict]] = {}
SEARCH_LOCKS: dict[int, asyncio.Lock] = {}
GLOBAL_CHECK_CACHE: dict[str, tuple[float, bool]] = {}
_BG_TASKS: set = set()
_DEPS: dict = {}

RESERVED_TG_PATHS = {
    "joinchat", "s", "share", "addstickers", "addtheme", "proxy", "socks",
    "setlanguage", "iv", "bg", "login", "contact", "faq", "blog", "apps",
    "tgstat", "combot", "tlgrm", "telegram", "telemetr",
}


# ----------------------------- قاعدة البيانات -----------------------------
def init_search_tables() -> None:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS search_sources (
            owner_id INTEGER NOT NULL,
            bot_username TEXT NOT NULL COLLATE NOCASE,
            UNIQUE(owner_id, bot_username)
        )
        """
    )
    conn.commit()
    conn.close()


def get_sources(owner_id: int) -> list[str]:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT bot_username FROM search_sources WHERE owner_id = ? ORDER BY rowid",
        (owner_id,),
    )
    rows = [r["bot_username"] for r in cur.fetchall()]
    conn.close()
    return rows


def add_sources(owner_id: int, text: str) -> int:
    conn = get_conn()
    cur = conn.cursor()
    added = 0
    for item in re.split(r"[\s,]+", text):
        uname = extract_bot_username(item)
        if not uname:
            continue
        cur.execute(
            "INSERT OR IGNORE INTO search_sources (owner_id, bot_username) VALUES (?, ?)",
            (owner_id, uname),
        )
        added += cur.rowcount
    conn.commit()
    conn.close()
    return added


def clear_sources(owner_id: int) -> None:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM search_sources WHERE owner_id = ?", (owner_id,))
    conn.commit()
    conn.close()


# ----------------------------- معالجة الروابط -----------------------------
def build_smart_queries(base_query: str) -> list[str]:
    q = base_query.strip()
    variants = [
        q, f"قروب {q}", f"قروبات {q}", f"مجموعة {q}", f"تجمع {q}",
        f"سوق {q}", f"اعلانات {q}", f"دردشة {q}", f"حراج {q}", f"وظائف {q}",
    ]
    return list(dict.fromkeys(v for v in variants if v))


def extract_bot_username(link_or_user: str) -> str | None:
    text = link_or_user.strip()
    match = re.search(r"(?:https?://)?(?:t\.me|telegram\.me)/([A-Za-z0-9_]+)", text)
    if match:
        uname = match.group(1)
        if uname.lower() not in RESERVED_TG_PATHS:
            return uname
    if text.startswith("@"):
        return text[1:]
    if re.fullmatch(r"[A-Za-z0-9_]{3,}", text):
        return text
    return None


def normalize_tg_link(raw_url: str) -> str | None:
    if not raw_url:
        return None
    u = urllib.parse.unquote(raw_url.strip())
    u = re.sub(r"[\"'<>)\],.;:!؟]+$", "", u)
    u = u.split("?")[0].split("#")[0]

    if u.startswith("//"):
        u = "https:" + u
    elif u.startswith(("t.me/", "telegram.me/", "telegram.dog/")):
        u = "https://" + u

    u = u.replace("http://", "https://").replace("www.t.me/", "t.me/")
    u = u.replace("telegram.me/", "t.me/").replace("telegram.dog/", "t.me/")

    if not u.startswith("https://t.me/"):
        return None

    path = u[len("https://t.me/"):].strip("/")
    if not path:
        return None

    parts = path.split("/")
    first = parts[0]

    if first.lower() in RESERVED_TG_PATHS:
        if (
            first.lower() == "joinchat"
            and len(parts) >= 2
            and re.fullmatch(r"[A-Za-z0-9_-]{8,}", parts[1])
        ):
            return f"https://t.me/joinchat/{parts[1]}"
        return None

    if first.startswith("+") and re.fullmatch(r"\+[A-Za-z0-9_-]{8,}", first):
        return f"https://t.me/{first}"

    if re.fullmatch(r"[A-Za-z0-9_]{4,32}", first):
        if first.lower().endswith("bot"):
            return None
        return f"https://t.me/{first}"

    return None


def extract_tg_links_from_html_or_text(raw_text: str, ignore_bots=None) -> list[str]:
    ignore_bots = ignore_bots or set()
    found: list[str] = []

    def push(candidate: str):
        norm = normalize_tg_link(candidate)
        if not norm:
            return
        m = re.search(r"t\.me/([A-Za-z0-9_]+)$", norm)
        if m and m.group(1).lower() in ignore_bots:
            return
        if norm not in found:
            found.append(norm)

    decoded_once = urllib.parse.unquote(raw_text or "")
    decoded_twice = urllib.parse.unquote(decoded_once)

    for blob in (raw_text or "", decoded_once, decoded_twice):
        for m in re.findall(
            r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/(?:\+|joinchat/)?[A-Za-z0-9_/-]+",
            blob,
        ):
            push(m)
        for u in re.findall(r"(?<![A-Za-z0-9_.])@([A-Za-z0-9_]{5,32})", blob):
            push(f"https://t.me/{u}")

    return found


def extract_group_links_from_message(msg, ignore_bots=None) -> list[str]:
    ignore_bots = ignore_bots or set()
    content = getattr(msg, "message", "") or ""
    links = extract_tg_links_from_html_or_text(content, ignore_bots)

    def push(raw: str):
        norm = normalize_tg_link(raw)
        if not norm:
            return
        m = re.search(r"t\.me/([A-Za-z0-9_]+)$", norm)
        if m and m.group(1).lower() in ignore_bots:
            return
        if norm not in links:
            links.append(norm)

    if getattr(msg, "entities", None):
        for ent in msg.entities:
            if isinstance(ent, MessageEntityTextUrl) and getattr(ent, "url", None):
                push(ent.url)
            elif isinstance(ent, MessageEntityUrl):
                push(content[ent.offset: ent.offset + ent.length])

    if getattr(msg, "buttons", None):
        for row in msg.buttons:
            for btn in row:
                url = getattr(btn, "url", None)
                if url:
                    push(url)

    return links


# ----------------------------- البحث عبر بوتات البحث -----------------------------
def _find_button_coords(msg, keywords: list[str]):
    buttons = getattr(msg, "buttons", None)
    if not buttons:
        return None
    for r_idx, row in enumerate(buttons):
        for c_idx, btn in enumerate(row):
            b_text = (getattr(btn, "text", "") or "").strip().lower()
            if any(k.lower() in b_text for k in keywords):
                return r_idx, c_idx
    return None


async def _wait_for_page_change(client, entity, msg_id, prev_text, max_wait=2.8):
    steps = max(1, int(max_wait / 0.35))
    current_msg = None
    for _ in range(steps):
        await asyncio.sleep(0.35)
        refreshed = await client.get_messages(entity, ids=msg_id)
        if refreshed is not None:
            current_msg = refreshed
            if (refreshed.message or "") != prev_text:
                return refreshed
    return current_msg


async def collect_from_search_bot(client, bot_username, query, ignore_bots) -> list[str]:
    candidates: list[str] = []
    entity = await client.get_entity(bot_username)

    queries_to_try = [query]
    if not query.startswith("قروب "):
        queries_to_try.append(f"قروب {query}")

    for q_item in queries_to_try:
        last = await client.get_messages(entity, limit=1)
        last_id = last[0].id if last else 0

        await client.send_message(entity, q_item)

        target_msg = None
        for _ in range(14):
            await asyncio.sleep(0.5)
            msgs = await client.get_messages(entity, limit=6)
            newer = [
                m for m in msgs
                if not m.out
                and m.id > last_id
                and m.message
                and ("/" in m.message or "👥" in str(m.buttons) or len(m.message) > 25)
            ]
            if newer:
                target_msg = newer[0]
                break

        if target_msg is None:
            continue

        grp_coords = _find_button_coords(
            target_msg,
            ["👥", "مجموعات", "قروبات", "مجموعة", "groups", "group", "supergroup"],
        )
        if grp_coords is not None:
            prev_grp_text = target_msg.message or ""
            try:
                await target_msg.click(grp_coords[0], grp_coords[1])
                refreshed = await _wait_for_page_change(
                    client, entity, target_msg.id, prev_grp_text, max_wait=3.0
                )
                if refreshed is not None:
                    target_msg = refreshed
            except Exception:
                log.debug("فشل الضغط على زر المجموعات", exc_info=True)

        for _ in range(MAX_BOT_PAGES):
            for lnk in extract_group_links_from_message(target_msg, ignore_bots):
                if lnk not in candidates:
                    candidates.append(lnk)

            next_coords = _find_button_coords(
                target_msg, ["التالي", "next", "▶", "➡️", ">>", "›", "المزيد"]
            )
            if next_coords is None:
                break

            prev_text = target_msg.message or ""
            try:
                await target_msg.click(next_coords[0], next_coords[1])
                refreshed = await _wait_for_page_change(
                    client, entity, target_msg.id, prev_text, max_wait=2.6
                )
                if refreshed is None or (refreshed.message or "") == prev_text:
                    break
                target_msg = refreshed
            except Exception:
                break

        if len(candidates) >= 40:
            break

    return candidates


# ----------------------------- محرك تيليجرام + الدردشات + الويب -----------------------------
async def _handle_flood(fw: FloodWaitError) -> None:
    wait = min(fw.seconds + 1, MAX_FLOOD_SLEEP)
    log.warning("FloodWait: انتظار %s ثانية (المطلوب %s)", wait, fw.seconds)
    await asyncio.sleep(wait)


async def search_telegram_engine_candidates(client, base_query) -> list[str]:
    candidates: list[str] = []

    def add_cand(raw: str):
        norm = normalize_tg_link(raw)
        if norm and norm not in candidates:
            candidates.append(norm)

    for q in build_smart_queries(base_query):
        try:
            c_res = await client(ContactsSearchRequest(q=q, limit=60))
            for ch in getattr(c_res, "chats", []) or []:
                if getattr(ch, "broadcast", False) or getattr(ch, "bot", False):
                    continue
                uname = getattr(ch, "username", None)
                if uname:
                    add_cand(f"https://t.me/{uname}")
        except FloodWaitError as fw:
            await _handle_flood(fw)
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
                uname = getattr(ch, "username", None)
                if uname:
                    add_cand(f"https://t.me/{uname}")
            for msg in getattr(g_res, "messages", []) or []:
                for lnk in extract_group_links_from_message(msg):
                    add_cand(lnk)
        except FloodWaitError as fw:
            await _handle_flood(fw)
        except Exception:
            log.debug("SearchGlobal فشل", exc_info=True)

        if len(candidates) >= 90:
            break
        await asyncio.sleep(0.2)

    return candidates


async def search_dialog_candidates(client, base_query) -> list[str]:
    candidates: list[str] = []

    def add_cand(raw: str):
        norm = normalize_tg_link(raw)
        if norm and norm not in candidates:
            candidates.append(norm)

    try:
        dialogs = await client.get_dialogs(limit=DIALOGS_LIMIT)
    except FloodWaitError as fw:
        await _handle_flood(fw)
        return candidates
    except Exception:
        log.exception("فشل جلب الدردشات")
        return candidates

    for d in dialogs:
        try:
            kwargs = {"limit": MSGS_PER_DIALOG}
            if not DIALOGS_SCAN_ALL:
                kwargs["search"] = base_query
            async for msg in client.iter_messages(d.entity, **kwargs):
                for lnk in extract_group_links_from_message(msg):
                    add_cand(lnk)
        except FloodWaitError as fw:
            await _handle_flood(fw)
        except Exception:
            log.debug("تعذر قراءة دردشة", exc_info=True)

        if len(candidates) >= 120:
            break
        await asyncio.sleep(0.1)

    return candidates


def _http_get_text(url: str, timeout: int = 8) -> str:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
    }
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="ignore")


async def fetch_web_and_directories(base_query: str) -> list[str]:
    q = base_query.strip()
    smart_q = build_smart_queries(q)[:5]

    urls: list[str] = []
    for sq in smart_q:
        for dq in (
            f'site:t.me "{sq}"',
            f'site:t.me/joinchat "{q}"',
            f'site:t.me/+ "{q}"',
        ):
            urls.append(f"https://html.duckduckgo.com/html/?q={urllib.parse.quote_plus(dq)}")

    for sq in smart_q[:3]:
        enc = urllib.parse.quote_plus(sq)
        urls.extend(
            [
                f"https://tlgrm.eu/channels?q={enc}",
                f"https://combot.org/telegram/top/groups?q={enc}",
                f"https://tgstat.com/search?q={enc}",
            ]
        )

    sem = asyncio.Semaphore(4)

    async def fetch_one(url: str) -> list[str]:
        async with sem:
            try:
                html = await asyncio.to_thread(_http_get_text, url, 7)
            except Exception:
                return []
            return extract_tg_links_from_html_or_text(html)

    results = await asyncio.gather(*(fetch_one(u) for u in urls))
    found: list[str] = []
    for chunk in results:
        for lnk in chunk:
            if lnk not in found:
                found.append(lnk)
    return found[:90]


# ----------------------------- فحص القروبات المفتوحة -----------------------------
def _cache_get(link: str):
    item = GLOBAL_CHECK_CACHE.get(link)
    if not item:
        return None
    ts, value = item
    if time.time() - ts > CACHE_TTL:
        GLOBAL_CHECK_CACHE.pop(link, None)
        return None
    return value


def _cache_set(link: str, value: bool) -> None:
    GLOBAL_CHECK_CACHE[link] = (time.time(), value)


async def check_open_group_cached(client, link, sem):
    cached = _cache_get(link)
    if cached is not None:
        return cached, link

    async with sem:
        cached = _cache_get(link)
        if cached is not None:
            return cached, link
        try:
            invite_match = re.search(r"t\.me/(?:\+|joinchat/)([A-Za-z0-9_-]+)", link)
            pub_match = re.search(r"t\.me/([A-Za-z0-9_]+)$", link)

            if invite_match:
                info = await client(CheckChatInviteRequest(invite_match.group(1)))
                if isinstance(info, ChatInvite):
                    ok = not (
                        getattr(info, "broadcast", False)
                        or getattr(info, "request_needed", False)
                    )
                    _cache_set(link, ok)
                    return ok, link
                if isinstance(info, ChatInviteAlready):
                    entity = info.chat
                else:
                    _cache_set(link, False)
                    return False, link
            elif pub_match:
                entity = await client.get_entity(pub_match.group(1))
            else:
                _cache_set(link, False)
                return False, link

            if entity is None:
                _cache_set(link, False)
                return False, link

            if getattr(entity, "broadcast", False) or getattr(entity, "bot", False):
                _cache_set(link, False)
                return False, link

            if not (getattr(entity, "megagroup", False) or hasattr(entity, "title")):
                _cache_set(link, False)
                return False, link

            if getattr(entity, "join_request", False):
                _cache_set(link, False)
                return False, link

            banned = getattr(entity, "default_banned_rights", None)
            if banned and getattr(banned, "send_messages", False):
                _cache_set(link, False)
                return False, link

            try:
                full = await client(GetFullChannelRequest(entity))
                full_chat = full.chats[0] if full.chats else entity
                full_banned = getattr(full_chat, "default_banned_rights", None)
                if full_banned and getattr(full_banned, "send_messages", False):
                    _cache_set(link, False)
                    return False, link
                user_banned = getattr(full_chat, "banned_rights", None)
                if user_banned and getattr(user_banned, "send_messages", False):
                    _cache_set(link, False)
                    return False, link
            except Exception:
                log.debug("GetFullChannel غير متاح", exc_info=True)

            _cache_set(link, True)
            return True, link
        except FloodWaitError as fw:
            await _handle_flood(fw)
            return False, link
        except Exception:
            log.debug("فشل فحص %s", link, exc_info=True)
            _cache_set(link, False)
            return False, link


async def filter_open_groups_for_source(client, candidate_links, sem) -> list[str]:
    unique_candidates = list(dict.fromkeys(candidate_links))[:MAX_CHECK_PER_SOURCE]
    results = await asyncio.gather(
        *(check_open_group_cached(client, lnk, sem) for lnk in unique_candidates),
        return_exceptions=True,
    )
    open_list: list[str] = []
    for item in results:
        if isinstance(item, tuple):
            ok, clean_link = item
            if ok and clean_link not in open_list:
                open_list.append(clean_link)
    return open_list


async def run_group_search(client: TelegramClient, query: str, bots_list: list[str], progress):
    ignore_bots = {b.lower() for b in bots_list}
    sem = asyncio.Semaphore(CHECK_CONCURRENCY)
    per_source: list[tuple[str, str, list[str], int]] = []
    store_map: dict[str, dict] = {}

    bot_candidates: dict[str, list[str]] = {}
    for bu in bots_list:
        await progress(f"🔎 جاري البحث عبر @{bu} ...")
        try:
            bot_candidates[bu] = await collect_from_search_bot(client, bu, query, ignore_bots)
        except Exception:
            log.exception("فشل البحث عبر @%s", bu)
            bot_candidates[bu] = []

    await progress("🔎 جاري البحث في تيليجرام والويب ودردشات حسابك ...")
    tg_c, web_c, chat_c = await asyncio.gather(
        search_telegram_engine_candidates(client, query),
        fetch_web_and_directories(query),
        search_dialog_candidates(client, query),
    )

    await progress("🧪 جاري فحص القروبات المفتوحة (قد يستغرق عدة دقائق) ...")

    for idx, bu in enumerate(bots_list, start=1):
        key, label = f"bot_{idx}", f"بوت @{bu}"
        cands = bot_candidates.get(bu, [])
        opened = await filter_open_groups_for_source(client, cands, sem)
        per_source.append((key, label, opened, len(cands)))
        store_map[key] = {"label": label, "links": opened}

    for key, label, cands in (
        ("tg_engine", "محرك بحث تيليجرام", tg_c),
        ("chats_engine", "روابط من دردشات الحساب", chat_c),
        ("web_engine", "محرك الويب وأدلة القروبات", web_c),
    ):
        opened = await filter_open_groups_for_source(client, cands, sem)
        per_source.append((key, label, opened, len(cands)))
        store_map[key] = {"label": label, "links": opened}

    all_unique: list[str] = []
    for _, _, opened, _ in per_source:
        for lnk in opened:
            if lnk not in all_unique:
                all_unique.append(lnk)
    store_map["all_unique"] = {"label": "جميع المصادر (بدون تكرار)", "links": all_unique}

    return per_source, store_map, all_unique


# ----------------------------- واجهة تيليجرام (python-telegram-bot) -----------------------------
BACK_MAIN = [InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")]


def _gs_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🔎 بحث جديد عن قروبات", callback_data="gs_new")],
            [InlineKeyboardButton("➕ إضافة مصادر بحث (بوتات)", callback_data="gs_add_src")],
            [InlineKeyboardButton("📋 عرض / مسح المصادر", callback_data="gs_list_src")],
            BACK_MAIN,
        ]
    )


async def _edit(query, text, markup=None):
    try:
        await query.edit_message_text(text, reply_markup=markup)
    except Exception:
        pass


async def _send_links(context, user_id, label, links):
    chunk = f"روابط القروبات المفتوحة — {label} ({len(links)}):\n\n"
    for lnk in links:
        line = f"• {lnk}\n"
        if len(chunk) + len(line) > 3800:
            await context.bot.send_message(chat_id=user_id, text=chunk)
            chunk = line
        else:
            chunk += line
    if chunk.strip():
        await context.bot.send_message(chat_id=user_id, text=chunk)


async def _launch_join(context, user_id: int, links: list[str]):
    accounts = get_accounts(owner_id=user_id, only_ready=True)
    if not accounts:
        return "⚠️ لا توجد أرقام جاهزة حالياً."
    pairs = extract_and_normalize_links("\n".join(links))
    if not pairs:
        return "❌ لا توجد روابط صالحة للانضمام."

    task_id = create_task(
        user_id=user_id,
        mode="all",
        batch_size=DEFAULT_BATCH_SIZE,
        min_rest=MIN_BATCH_REST,
        max_rest=MAX_BATCH_REST,
        links=pairs,
    )
    status_msg = await context.bot.send_message(
        chat_id=user_id,
        text=f"🚀 تم بدء المهمة *#{task_id}* لعدد *{len(pairs)}* رابط عبر *{len(accounts)}* رقم...",
        parse_mode="Markdown",
        reply_markup=_DEPS["controls"](task_id),
    )

    async def notify(msg_text: str):
        try:
            await context.bot.send_message(chat_id=user_id, text=msg_text)
        except Exception:
            pass

    async def runner():
        await execute_task_parallel(
            task_id=task_id,
            owner_id=user_id,
            accounts=accounts,
            batch_size=DEFAULT_BATCH_SIZE,
            min_rest=MIN_BATCH_REST,
            max_rest=MAX_BATCH_REST,
            progress_callback=notify,
        )
        summary = _DEPS["summary"](task_id)
        try:
            await status_msg.edit_text(
                summary, parse_mode="Markdown", reply_markup=_DEPS["controls"](task_id)
            )
        except Exception:
            await context.bot.send_message(
                chat_id=user_id,
                text=summary,
                parse_mode="Markdown",
                reply_markup=_DEPS["controls"](task_id),
            )

    t = asyncio.create_task(runner())
    _BG_TASKS.add(t)
    t.add_done_callback(_BG_TASKS.discard)
    return None


async def _do_search(user_id: int, phone: str, query_text: str, status_msg):
    async def progress(text: str):
        try:
            await status_msg.edit_text(text)
        except Exception:
            pass

    lock = SEARCH_LOCKS.setdefault(user_id, asyncio.Lock())
    if lock.locked():
        await progress("⚠️ يوجد بحث جارٍ بالفعل، انتظر حتى ينتهي.")
        return

    async with lock:
        acc = next((a for a in get_accounts(owner_id=user_id) if a["phone"] == phone), None)
        if not acc:
            await progress("⚠️ الحساب المختار غير متاح.")
            return
        if acc["status"] != "ready":
            await progress("⚠️ هذا الرقم مشغول حالياً بمهمة أخرى. اختر رقماً جاهزاً.")
            return

        set_account_status(user_id, phone, "running", 0)
        client = _build_client(os.path.join(SESSIONS_DIR, acc["session_name"]))
        try:
            await client.connect()
            if not await client.is_user_authorized():
                await progress("❌ جلسة هذا الرقم منتهية. افحص جلساتك من إدارة جلساتي.")
                return

            bots_list = get_sources(user_id)
            per_source, store_map, all_unique = await run_group_search(
                client, query_text, bots_list, progress
            )
        except Exception:
            log.exception("فشل البحث")
            await progress("❌ حدث خطأ أثناء البحث، حاول مرة أخرى لاحقاً.")
            return
        finally:
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception:
                pass
            set_account_status(user_id, phone, "ready", 0)

        LAST_RESULTS[user_id] = store_map

        lines = [f"✅ نتائج القروبات المفتوحة للنشر لـ «{query_text}» (بعد الفحص):"]
        rows = [
            [InlineKeyboardButton(f"📄 إظهار الكل بدون تكرار ({len(all_unique)})", callback_data="gs_show:all_unique")]
        ]
        for key, label, opened, raw_cnt in per_source:
            lines.append(f"• {label}: {len(opened)} قروب (مرشح: {raw_cnt})")
            rows.append(
                [InlineKeyboardButton(f"{label} ({len(opened)})", callback_data=f"gs_show:{key}")]
            )
        if all_unique:
            rows.append(
                [InlineKeyboardButton(f"🚀 انضم للكل بأرقامي ({len(all_unique)})", callback_data="gs_join:all_unique")]
            )
        rows.append([InlineKeyboardButton("🔎 بحث جديد", callback_data="gs_new")])
        rows.append(BACK_MAIN)

        try:
            await status_msg.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(rows))
        except Exception:
            pass


async def _gs_dispatch(update, context):
    query = update.callback_query
    user_id = query.from_user.id
    data = query.data
    states = _DEPS["states"]
    await query.answer()

    if data == "gs_menu":
        states.pop(user_id, None)
        await _edit(query, "🔎 البحث عن القروبات المفتوحة:", _gs_menu_markup())
        return

    if data == "gs_new":
        ready = get_accounts(owner_id=user_id, only_ready=True)
        if not ready:
            await _edit(
                query,
                "⚠️ لا توجد أرقام جاهزة. أضف جلسة من «إدارة جلساتي» أولاً.",
                InlineKeyboardMarkup(
                    [[InlineKeyboardButton("🔐 إدارة جلساتي", callback_data="sessions_menu")], BACK_MAIN]
                ),
            )
            return
        if len(ready) == 1:
            states[user_id] = {"step": "gs_await_query", "phone": ready[0]["phone"]}
            await _edit(
                query,
                f"أرسل الكلمة أو اسم المدينة للبحث عنها (بالرقم {ready[0]['phone']}):",
                InlineKeyboardMarkup([[InlineKeyboardButton("❌ إلغاء", callback_data="gs_menu")]]),
            )
            return
        buttons = [
            [InlineKeyboardButton(f"{a['label'] or 'حساب'} ({a['phone']})", callback_data=f"gs_pick:{a['phone']}")]
            for a in ready
        ]
        buttons.append([InlineKeyboardButton("🔙 رجوع", callback_data="gs_menu")])
        await _edit(query, "📱 اختر الرقم الذي سيُجري البحث:", InlineKeyboardMarkup(buttons))
        return

    if data.startswith("gs_pick:"):
        phone = data.split(":", 1)[1]
        states[user_id] = {"step": "gs_await_query", "phone": phone}
        await _edit(
            query,
            f"أرسل الكلمة أو اسم المدينة للبحث عنها (بالرقم {phone}):",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ إلغاء", callback_data="gs_menu")]]),
        )
        return

    if data == "gs_add_src":
        states[user_id] = {"step": "gs_await_sources"}
        await _edit(
            query,
            "أرسل روابط أو معرفات بوتات البحث عن القروبات (كل واحد في سطر أو بمسافة):",
            InlineKeyboardMarkup([[InlineKeyboardButton("❌ إلغاء", callback_data="gs_menu")]]),
        )
        return

    if data == "gs_list_src":
        srcs = get_sources(user_id)
        if not srcs:
            await _edit(query, "لا توجد مصادر بحث مضافة حالياً.", _gs_menu_markup())
            return
        text = f"مصادر البحث المضافة ({len(srcs)}):\n" + "\n".join(f"• https://t.me/{u}" for u in srcs)
        await _edit(
            query,
            text,
            InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("🗑 مسح جميع المصادر", callback_data="gs_clear_src")],
                    [InlineKeyboardButton("🔙 رجوع", callback_data="gs_menu")],
                ]
            ),
        )
        return

    if data == "gs_clear_src":
        clear_sources(user_id)
        await _edit(query, "تم مسح جميع مصادر البحث.", _gs_menu_markup())
        return

    if data.startswith("gs_show:"):
        key = data.split(":", 1)[1]
        item = LAST_RESULTS.get(user_id, {}).get(key)
        if not item:
            await query.answer("انتهت صلاحية النتائج، أعد البحث.", show_alert=True)
            return
        if not item["links"]:
            await query.answer("لا توجد روابط مفتوحة لهذا المصدر.", show_alert=True)
            return
        await _send_links(context, user_id, item["label"], item["links"])
        return

    if data.startswith("gs_join:"):
        key = data.split(":", 1)[1]
        item = LAST_RESULTS.get(user_id, {}).get(key)
        if not item or not item["links"]:
            await query.answer("لا توجد روابط للانضمام، أعد البحث.", show_alert=True)
            return
        err = await _launch_join(context, user_id, item["links"])
        if err:
            await query.answer(err, show_alert=True)
        return


async def gs_callback(update, context):
    try:
        await _gs_dispatch(update, context)
    except ApplicationHandlerStop:
        raise
    except Exception:
        log.exception("خطأ في واجهة البحث")
    raise ApplicationHandlerStop


async def gs_message(update, context):
    user = update.effective_user
    if not user or not update.message:
        return
    states = _DEPS["states"]
    state = states.get(user.id)
    if not state or not str(state.get("step", "")).startswith("gs_"):
        return

    text = (update.message.text or "").strip()
    step = state["step"]

    if step == "gs_await_sources":
        added = add_sources(user.id, text)
        states.pop(user.id, None)
        await update.message.reply_text(
            f"تمت إضافة {added} مصدر. الإجمالي: {len(get_sources(user.id))}.",
            reply_markup=_gs_menu_markup(),
        )

    elif step == "gs_await_query":
        states.pop(user.id, None)
        if not text:
            await update.message.reply_text("أرسل كلمة البحث نصاً.")
            raise ApplicationHandlerStop
        status_msg = await update.message.reply_text(f"⏳ بدأ البحث عن «{text}» ...")
        t = asyncio.create_task(_do_search(user.id, state["phone"], text, status_msg))
        _BG_TASKS.add(t)
        t.add_done_callback(_BG_TASKS.discard)

    raise ApplicationHandlerStop


def register_group_search(app, user_states, get_task_summary, build_task_controls):
    init_search_tables()
    _DEPS["states"] = user_states
    _DEPS["summary"] = get_task_summary
    _DEPS["controls"] = build_task_controls
    app.add_handler(CallbackQueryHandler(gs_callback, pattern=r"^gs_"), group=-1)
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, gs_message), group=-1)
