import asyncio
import logging
import random
import re

from telethon.errors import FloodWaitError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest

from config import MAX_ITEM_DELAY, MIN_ITEM_DELAY
from db import get_conn, get_task_status_value, set_task_status
from rotator import AccountExhausted, AccountRotator, NoAccountError

log = logging.getLogger("join_rotation")

FAILED_NAMES = {
    "InviteHashExpiredError", "InviteHashInvalidError", "UsernameNotOccupiedError",
    "UsernameInvalidError", "ChannelPrivateError", "UserBannedInChannelError",
}


def parse_target(raw: str, norm: str):
    text = (raw or "").strip()
    m = re.search(r"(?:t\.me|telegram\.me|telegram\.dog)/(?:\+|joinchat/)([A-Za-z0-9_-]+)", text)
    if m:
        return "invite", m.group(1)
    m = re.search(r"(?:t\.me|telegram\.me|telegram\.dog)/([A-Za-z0-9_]{4,32})", text)
    if m and m.group(1).lower() not in {"joinchat", "s", "share", "addstickers", "proxy"}:
        return "public", m.group(1)
    if text.startswith("@") and len(text) > 4:
        return "public", text[1:]
    n = (norm or "").strip()
    if n.startswith("+"):
        return "invite", n[1:]
    if n:
        return "public", n.lstrip("@")
    return None, None


async def _join_one(client, row):
    kind, value = parse_target(row["raw_link"], row["normalized_target"])
    if not kind:
        return "failed", "رابط غير مفهوم"
    try:
        if kind == "invite":
            await client(ImportChatInviteRequest(value))
        else:
            entity = await client.get_entity(value)
            await client(JoinChannelRequest(entity))
        return "joined", ""
    except FloodWaitError:
        raise
    except Exception as e:
        name = type(e).__name__
        if name == "UserAlreadyParticipantError":
            return "joined", "عضو مسبقاً"
        if name == "InviteRequestSentError":
            return "request_sent", ""
        if name in {"ChannelsTooMuchError", "UserChannelsTooMuchError"}:
            raise AccountExhausted() from e
        if name in FAILED_NAMES:
            return "failed", name
        log.debug("فشل انضمام %s: %s", value, name, exc_info=True)
        return "failed", name


def _next_link(task_id: int):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT id, raw_link, normalized_target FROM task_links
        WHERE task_id = ? AND status IN ('pending', 'flood_retry')
        ORDER BY id LIMIT 1
        """,
        (task_id,),
    )
    row = cur.fetchone()
    conn.close()
    return dict(row) if row else None


def _count_pending(task_id: int) -> int:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(*) AS c FROM task_links WHERE task_id = ? AND status IN ('pending','flood_retry')",
        (task_id,),
    )
    c = cur.fetchone()["c"]
    conn.close()
    return c


def _set_link(link_id: int, status: str, note: str, phone: str):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "UPDATE task_links SET status = ?, note = ?, assigned_phone = ? WHERE id = ?",
        (status, note, phone or "", link_id),
    )
    conn.commit()
    conn.close()


async def execute_task_rotating(
    task_id, owner_id, accounts, batch_size=None, min_rest=None, max_rest=None, progress_callback=None
):
    """رقم ينضم حتى يعلق (FloodWait/حد القنوات) ثم ينتقل للتالي حتى تنتهي الروابط."""
    phones = [a["phone"] for a in accounts]
    rot = AccountRotator(
        owner_id,
        phones,
        progress_callback,
        scope="join",
        max_wait=None,
        stop_check=lambda: get_task_status_value(task_id) == "cancelled",
    )
    try:
        while True:
            status = get_task_status_value(task_id)
            if status == "cancelled":
                break
            if status == "paused":
                await asyncio.sleep(3)
                continue

            row = _next_link(task_id)
            if not row:
                break

            try:
                result, note = await rot.run(_join_one, row)
            except NoAccountError as e:
                if get_task_status_value(task_id) != "cancelled" and progress_callback:
                    try:
                        await progress_callback(f"⛔ توقفت المهمة #{task_id}: {e}")
                    except Exception:
                        pass
                break

            _set_link(row["id"], result, note, rot.phone)
            if result in ("joined", "request_sent"):
                await asyncio.sleep(random.uniform(MIN_ITEM_DELAY, MAX_ITEM_DELAY))
            else:
                await asyncio.sleep(1.5)
    finally:
        await rot.close()
        if get_task_status_value(task_id) == "running":
            set_task_status(task_id, "stopped" if _count_pending(task_id) else "finished")
