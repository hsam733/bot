import asyncio
import logging
import os
import time

from telethon.errors import (
    AuthKeyUnregisteredError,
    FloodWaitError,
    SessionRevokedError,
    UserDeactivatedBanError,
    UserDeactivatedError,
)

from config import SESSIONS_DIR
from db import get_accounts, set_account_status
from sessions_manager import _build_client

log = logging.getLogger("rotator")

FLOOD_ROTATE_THRESHOLD = 20  # أي FloodWait أقل من هذا ينتظره Telethon تلقائياً
DEAD_ERRORS = (
    AuthKeyUnregisteredError,
    SessionRevokedError,
    UserDeactivatedBanError,
    UserDeactivatedError,
)
COOLDOWNS: dict[tuple, float] = {}  # (owner, phone, scope) -> وقت انتهاء الراحة


class NoAccountError(Exception):
    pass


class AccountExhausted(Exception):
    """الرقم بلغ حده (مثلاً أقصى عدد قنوات)."""


class CooldownError(Exception):
    def __init__(self, seconds: int, reason: str = ""):
        super().__init__(reason)
        self.seconds = seconds


class AccountRotator:
    def __init__(self, owner_id, phones, progress=None, scope="search", max_wait=None, stop_check=None):
        self.owner_id = owner_id
        self.phones = list(phones)
        self.progress = progress
        self.scope = scope
        self.max_wait = max_wait
        self.stop_check = stop_check
        self.idx = -1
        self.phone = None
        self.client = None
        self.exhausted: set[str] = set()

    async def _say(self, text: str):
        if self.progress:
            try:
                await self.progress(text)
            except Exception:
                pass

    def _available(self):
        now = time.time()
        accs = {a["phone"]: a for a in get_accounts(self.owner_id)}  # يرفع القيود المنتهية تلقائياً
        ready, waits = [], []
        for phone in self.phones:
            if phone in self.exhausted:
                continue
            a = accs.get(phone)
            if not a or a["status"] == "disabled":
                continue
            cd = COOLDOWNS.get((self.owner_id, phone, self.scope), 0)
            if a["status"] == "ready" and cd <= now:
                ready.append(phone)
            elif a["status"] == "flood_wait":
                waits.append(max(a["flood_until"] or 0, cd) - now)
            elif a["status"] == "ready" and cd > now:
                waits.append(cd - now)
        return ready, waits

    def _pick(self, ready):
        n = len(self.phones)
        for step in range(1, n + 1):
            p = self.phones[(self.idx + step) % n]
            if p in ready:
                return p
        return None

    async def _connect(self, phone) -> bool:
        acc = next((a for a in get_accounts(self.owner_id) if a["phone"] == phone), None)
        if not acc:
            self.exhausted.add(phone)
            return False
        client = _build_client(os.path.join(SESSIONS_DIR, acc["session_name"]))
        client.flood_sleep_threshold = FLOOD_ROTATE_THRESHOLD
        try:
            await client.connect()
            if not await client.is_user_authorized():
                set_account_status(self.owner_id, phone, "disabled", 0)
                self.exhausted.add(phone)
                await client.disconnect()
                await self._say(f"❌ جلسة {phone} منتهية، تم تخطيها.")
                return False
        except Exception:
            log.exception("فشل اتصال %s", phone)
            self.exhausted.add(phone)
            try:
                await client.disconnect()
            except Exception:
                pass
            return False
        set_account_status(self.owner_id, phone, "running", 0)
        self.client, self.phone, self.idx = client, phone, self.phones.index(phone)
        await self._say(f"📱 يعمل الآن الرقم {phone}")
        return True

    async def _acquire(self):
        notified = False
        while True:
            if self.stop_check and self.stop_check():
                raise NoAccountError("تم إيقاف العملية")
            ready, waits = self._available()
            if ready:
                phone = self._pick(ready)
                if phone and await self._connect(phone):
                    return
                continue
            if not waits:
                raise NoAccountError("لا توجد أرقام متاحة (كلها مشغولة أو معطلة)")
            wait = min(waits)
            if self.max_wait is not None and wait > self.max_wait:
                raise NoAccountError(f"كل الأرقام في فترة انتظار طويلة (أقربها بعد {int(wait // 60)} دقيقة)")
            if not notified:
                notified = True
                await self._say(
                    f"⏳ كل الأرقام في فترة انتظار، أقربها يتاح بعد حوالي {int(wait // 60) + 1} دقيقة. سأكمل تلقائياً..."
                )
            await asyncio.sleep(min(wait + 1, 30))

    async def _release(self, status="ready", flood_until=0):
        client, phone = self.client, self.phone
        self.client, self.phone = None, None
        if client is not None:
            try:
                await client.disconnect()
            except Exception:
                pass
        if phone:
            set_account_status(self.owner_id, phone, status, flood_until)

    async def run(self, fn, *args):
        while True:
            if self.client is None:
                await self._acquire()
            try:
                return await fn(self.client, *args)
            except FloodWaitError as fw:
                await self._say(f"⏳ الرقم {self.phone} وصل الحد ({fw.seconds}ث). التبديل للرقم التالي...")
                await self._release("flood_wait", time.time() + fw.seconds + 2)
            except CooldownError as cd:
                COOLDOWNS[(self.owner_id, self.phone, self.scope)] = time.time() + cd.seconds
                await self._say(f"⏳ الرقم {self.phone} وصل حد البوت. التبديل للرقم التالي...")
                await self._release("ready")
            except AccountExhausted:
                self.exhausted.add(self.phone)
                await self._say(f"⚠️ الرقم {self.phone} بلغ حده (أقصى عدد قنوات). التبديل...")
                await self._release("ready")
            except DEAD_ERRORS:
                self.exhausted.add(self.phone)
                await self._say(f"❌ الرقم {self.phone} لم يعد صالحاً. التبديل...")
                await self._release("disabled")

    async def close(self):
        await self._release("ready")
