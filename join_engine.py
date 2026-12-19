import asyncio
import os
import random
import re
import time
from telethon import TelegramClient
from telethon.errors import (
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    InviteRequestSentError,
    UserAlreadyParticipantError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
    ChannelPrivateError,
)
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest

from config import (
    API_ID,
    API_HASH,
    SESSIONS_DIR,
    MIN_ITEM_DELAY,
    MAX_ITEM_DELAY,
)
from db import get_conn, set_account_status


LINK_PATTERN = re.compile(
    r"(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(\+?[A-Za-z0-9_/-]+)",
    re.IGNORECASE,
)


def _build_client(session_path: str) -> TelegramClient:
    return TelegramClient(
        session_path,
        API_ID,
        API_HASH,
        device_model="Samsung Galaxy A14",
        system_version="Android 14",
        app_version="11.4.0",
    )


def extract_and_normalize_links(text: str) -> list[tuple[str, str]]:
    seen = set()
    results = []

    for match in LINK_PATTERN.finditer(text):
        raw = match.group(0).strip()
        path = match.group(1).strip("/")

        if path.lower().startswith("joinchat/"):
            invite_hash = path.split("/", 1)[1]
            norm = f"invite:{invite_hash}"
        elif path.startswith("+"):
            invite_hash = path[1:]
            norm = f"invite:{invite_hash}"
        else:
            username = path.split("/", 1)[0].lstrip("@").lower()
            if not username or username in {"s", "c"}:
                continue
            norm = f"user:{username}"

        if norm not in seen:
            seen.add(norm)
            results.append((raw, norm))

    return results


def chunk_list(items: list, size: int) -> list[list]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def _update_link_status(link_id: int, phone: str, status: str, note: str = ""):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        UPDATE task_links
        SET assigned_phone = ?, status = ?, note = ?
        WHERE id = ?
        """,
        (phone, status, note[:120], link_id),
    )
    conn.commit()
    conn.close()


async def _wait_if_paused_or_stop(task_id: int) -> bool:
    while True:
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT status FROM tasks WHERE id = ?", (task_id,))
        row = cur.fetchone()
        conn.close()

        status = row["status"] if row else "cancelled"
        if status == "running":
            return True
        if status == "paused":
            await asyncio.sleep(2)
            continue
        return False


def _mark_task_done_if_finished(task_id: int):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT COUNT(*) AS cnt
        FROM task_links
        WHERE task_id = ? AND status IN ('pending', 'flood_retry')
        """,
        (task_id,),
    )
    remaining = cur.fetchone()["cnt"]

    cur.execute("SELECT status FROM tasks WHERE id = ?", (task_id,))
    row = cur.fetchone()
    current_status = row["status"] if row else ""

    if current_status == "running" and remaining == 0:
        cur.execute(
            "UPDATE tasks SET status = 'completed' WHERE id = ?",
            (task_id,),
        )
        conn.commit()
    conn.close()


async def _join_single_target(client: TelegramClient, normalized_target: str) -> tuple[str, str]:
    kind, value = normalized_target.split(":", 1)

    try:
        if kind == "invite":
            await client(ImportChatInviteRequest(value))
            return "joined", "تم الانضمام عبر رابط الدعوة"
        else:
            entity = await client.get_entity(value)
            await client(JoinChannelRequest(entity))
            return "joined", "تم الانضمام بنجاح"

    except UserAlreadyParticipantError:
        return "joined", "الحساب منضم مسبقاً"
    except InviteRequestSentError:
        return "request_sent", "تم إرسال طلب انضمام (بانتظار الموافقة)"
    except (InviteHashExpiredError, InviteHashInvalidError):
        return "failed", "رابط الدعوة غير صالح أو منتهي"
    except (UsernameInvalidError, UsernameNotOccupiedError):
        return "failed", "اسم المستخدم غير موجود أو غير صالح"
    except ChannelPrivateError:
        return "failed", "القناة/المجموعة خاصة"
    except FloodWaitError as e:
        raise e
    except Exception as e:
        return "failed", f"خطأ: {type(e).__name__}"


async def run_worker_for_account(
    task_id: int,
    owner_id: int,
    account: dict,
    links_rows: list[dict],
    batch_size: int,
    min_rest: int,
    max_rest: int,
    progress_callback=None,
):
    phone = account["phone"]
    session_path = os.path.join(SESSIONS_DIR, account["session_name"])
    client = _build_client(session_path)

    set_account_status(owner_id, phone, "running", 0)
    batches = chunk_list(links_rows, max(1, batch_size))

    try:
        await client.connect()
        if not await client.is_user_authorized():
            for item in links_rows:
                _update_link_status(item["id"], phone, "failed", "الجلسة غير مسجلة الدخول")
            set_account_status(owner_id, phone, "disabled", 0)
            return

        for batch_idx, batch in enumerate(batches):
            if not await _wait_if_paused_or_stop(task_id):
                break

            for item in batch:
                if not await _wait_if_paused_or_stop(task_id):
                    break

                while True:
                    if not await _wait_if_paused_or_stop(task_id):
                        return

                    try:
                        status, note = await _join_single_target(client, item["normalized_target"])
                        _update_link_status(item["id"], phone, status, note)
                        break
                    except FloodWaitError as fw:
                        wait_sec = int(fw.seconds) + 5
                        until_ts = time.time() + wait_sec
                        set_account_status(owner_id, phone, "flood_wait", until_ts)
                        _update_link_status(
                            item["id"],
                            phone,
                            "flood_retry",
                            f"انتظار FloodWait {wait_sec} ثانية",
                        )
                        if progress_callback:
                            await progress_callback(
                                f"⏳ الرقم {phone} دخل في فترة انتظار ({wait_sec} ثانية)..."
                            )

                        elapsed = 0
                        while elapsed < wait_sec:
                            if not await _wait_if_paused_or_stop(task_id):
                                return
                            step = min(2, wait_sec - elapsed)
                            await asyncio.sleep(step)
                            elapsed += step

                        set_account_status(owner_id, phone, "running", 0)

                if not await _wait_if_paused_or_stop(task_id):
                    return
                await asyncio.sleep(random.uniform(MIN_ITEM_DELAY, MAX_ITEM_DELAY))

            is_last_batch = batch_idx == len(batches) - 1
            if not is_last_batch:
                if not await _wait_if_paused_or_stop(task_id):
                    break

                rest_sec = random.randint(min_rest, max_rest)
                if progress_callback:
                    await progress_callback(
                        f"💤 أنهى الرقم {phone} الدفعة ({batch_idx + 1}/{len(batches)}) — استراحة {rest_sec // 60} د و {rest_sec % 60} ث."
                    )

                elapsed = 0
                while elapsed < rest_sec:
                    if not await _wait_if_paused_or_stop(task_id):
                        return
                    step = min(2, rest_sec - elapsed)
                    await asyncio.sleep(step)
                    elapsed += step

    finally:
        if client.is_connected():
            await client.disconnect()

        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT status FROM accounts WHERE owner_id = ? AND phone = ?",
            (owner_id, phone),
        )
        acc = cur.fetchone()
        conn.close()
        if acc and acc["status"] == "running":
            set_account_status(owner_id, phone, "ready", 0)


async def execute_task_parallel(
    task_id: int,
    owner_id: int,
    accounts: list[dict],
    batch_size: int,
    min_rest: int,
    max_rest: int,
    progress_callback=None,
):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT id, raw_link, normalized_target
        FROM task_links
        WHERE task_id = ? AND status IN ('pending', 'flood_retry')
        ORDER BY id ASC
        """,
        (task_id,),
    )
    pending_links = [dict(r) for r in cur.fetchall()]
    conn.close()

    if not pending_links or not accounts:
        _mark_task_done_if_finished(task_id)
        return

    buckets: list[list[dict]] = [[] for _ in accounts]
    for idx, link_row in enumerate(pending_links):
        buckets[idx % len(accounts)].append(link_row)

    workers = [
        run_worker_for_account(
            task_id=task_id,
            owner_id=owner_id,
            account=acc,
            links_rows=buckets[i],
            batch_size=batch_size,
            min_rest=min_rest,
            max_rest=max_rest,
            progress_callback=progress_callback,
        )
        for i, acc in enumerate(accounts)
        if buckets[i]
    ]

    await asyncio.gather(*workers)
    _mark_task_done_if_finished(task_id)
