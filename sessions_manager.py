import os
from telethon import TelegramClient
from telethon.errors import SessionPasswordNeededError, PhoneCodeInvalidError, FloodWaitError

from config import API_ID, API_HASH, SESSIONS_DIR
from db import add_account, set_account_status, get_conn

PENDING_LOGINS: dict[int, dict] = {}


def _build_client(session_path: str) -> TelegramClient:
    return TelegramClient(
        session_path,
        API_ID,
        API_HASH,
        device_model="Samsung Galaxy A14",
        system_version="Android 14",
        app_version="11.4.0",
    )


async def cancel_pending_login(user_id: int):
    pending = PENDING_LOGINS.pop(user_id, None)
    if pending and pending.get("client"):
        client: TelegramClient = pending["client"]
        if client.is_connected():
            await client.disconnect()


async def start_phone_login(user_id: int, phone: str, label: str) -> tuple[bool, str]:
    clean_phone = phone.strip().replace(" ", "")
    digits_only = clean_phone.lstrip("+")
    session_name = f"u{user_id}_{digits_only}"
    session_path = os.path.join(SESSIONS_DIR, session_name)

    await cancel_pending_login(user_id)

    client = _build_client(session_path)
    await client.connect()

    try:
        sent = await client.send_code_request(clean_phone)
        sent_type_name = type(sent.type).__name__ if getattr(sent, "type", None) else "Unknown"
        next_type_name = type(sent.next_type).__name__ if getattr(sent, "next_type", None) else "None"

        PENDING_LOGINS[user_id] = {
            "client": client,
            "phone": clean_phone,
            "label": label.strip() or clean_phone,
            "session_name": session_name,
            "phone_code_hash": sent.phone_code_hash,
        }
        return (
            True,
            f"✅ تم طلب الكود للرقم `{clean_phone}`.\n"
            f"• وسيلة الإرسال المبلّغ عنها: `{sent_type_name}`\n"
            f"• الوسيلة التالية إن تأخر: `{next_type_name}`\n"
            "أرسل الكود الآن فور وصوله.",
        )
    except FloodWaitError as fw:
        await client.disconnect()
        return False, f"⏳ تيليجرام يطلب الانتظار {fw.seconds} ثانية قبل إرسال كود جديد."
    except Exception as e:
        await client.disconnect()
        return False, f"❌ تعذر إرسال الكود: {type(e).__name__} — {e}"


async def submit_login_code(user_id: int, code: str) -> tuple[str, str]:
    pending = PENDING_LOGINS.get(user_id)
    if not pending:
        return "error", "⚠️ انتهت جلسة تسجيل الدخول المؤقتة. ابدأ من جديد."

    client: TelegramClient = pending["client"]
    clean_code = code.strip().replace(" ", "").replace("-", "")

    try:
        await client.sign_in(
            phone=pending["phone"],
            code=clean_code,
            phone_code_hash=pending["phone_code_hash"],
        )
        add_account(
            owner_id=user_id,
            phone=pending["phone"],
            label=pending["label"],
            session_name=pending["session_name"],
        )
        await client.disconnect()
        PENDING_LOGINS.pop(user_id, None)
        return "done", f"✅ تم تسجيل الدخول وحفظ الحساب `{pending['phone']}` بنجاح!"

    except SessionPasswordNeededError:
        return "need_2fa", "🔐 هذا الحساب محمي بكلمة مرور تحقق بخطوتين (2FA). أرسل كلمة المرور الآن."
    except PhoneCodeInvalidError:
        return "error", "❌ كود التحقق غير صحيح. حاول مرة أخرى."
    except Exception as e:
        await client.disconnect()
        PENDING_LOGINS.pop(user_id, None)
        return "error", f"❌ فشل تسجيل الدخول: {type(e).__name__} — {e}"


async def submit_2fa_password(user_id: int, password: str) -> tuple[bool, str]:
    pending = PENDING_LOGINS.get(user_id)
    if not pending:
        return False, "⚠️ انتهت جلسة تسجيل الدخول المؤقتة."

    client: TelegramClient = pending["client"]
    try:
        await client.sign_in(password=password)
        add_account(
            owner_id=user_id,
            phone=pending["phone"],
            label=pending["label"],
            session_name=pending["session_name"],
        )
        await client.disconnect()
        PENDING_LOGINS.pop(user_id, None)
        return True, f"✅ تم تأكيد 2FA وحفظ الحساب `{pending['phone']}` بنجاح!"
    except Exception as e:
        await client.disconnect()
        PENDING_LOGINS.pop(user_id, None)
        return False, f"❌ كلمة المرور غير صحيحة أو حدث خطأ: {type(e).__name__} — {e}"


async def check_user_sessions(owner_id: int) -> list[tuple[str, bool, str]]:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT phone, label, session_name, status FROM accounts WHERE owner_id = ? ORDER BY id ASC",
        (owner_id,),
    )
    rows = [dict(r) for r in cur.fetchall()]
    conn.close()

    results = []
    for acc in rows:
        phone = acc["phone"]
        session_path = os.path.join(SESSIONS_DIR, acc["session_name"])
        client = _build_client(session_path)
        try:
            await client.connect()
            authorized = await client.is_user_authorized()
            if authorized:
                me = await client.get_me()
                if acc["status"] == "disabled":
                    set_account_status(owner_id, phone, "ready", 0)
                results.append((phone, True, f"نشط ({me.first_name or acc['label']})"))
            else:
                set_account_status(owner_id, phone, "disabled", 0)
                results.append((phone, False, "الجلسة منتهية أو غير مصرح بها"))
        except Exception as e:
            set_account_status(owner_id, phone, "disabled", 0)
            results.append((phone, False, f"خطأ فحص: {type(e).__name__}"))
        finally:
            if client.is_connected():
                await client.disconnect()

    return results


def delete_session_account(owner_id: int, phone: str) -> bool:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT session_name FROM accounts WHERE owner_id = ? AND phone = ?",
        (owner_id, phone),
    )
    row = cur.fetchone()
    if not row:
        conn.close()
        return False

    session_name = row["session_name"]
    cur.execute(
        "DELETE FROM accounts WHERE owner_id = ? AND phone = ?",
        (owner_id, phone),
    )
    conn.commit()
    conn.close()

    session_file = os.path.join(SESSIONS_DIR, f"{session_name}.session")
    if os.path.exists(session_file):
        try:
            os.remove(session_file)
        except OSError:
            pass
    return True
