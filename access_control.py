import html
import logging
import time

from telegram import InlineKeyboardButton as Btn
from telegram import InlineKeyboardMarkup as Markup
from telegram import Update
from telegram.ext import (
    ApplicationHandlerStop,
    CallbackQueryHandler,
    MessageHandler,
    TypeHandler,
    filters,
)

from config import ADMIN_IDS
from db import get_conn, upsert_user

log = logging.getLogger("access")

WEEK = 7 * 86400
PENDING_WEEKS: dict[int, int] = {}  # admin_id -> user_id بانتظار إدخال عدد الأسابيع
AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "0123456789" * 2)


def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


# ----------------------------- قاعدة البيانات -----------------------------
def init_access_tables() -> None:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS access (
            user_id INTEGER PRIMARY KEY,
            status TEXT NOT NULL DEFAULT 'pending',
            expires_at REAL DEFAULT 0,
            requested_at REAL NOT NULL,
            decided_at REAL DEFAULT 0
        )
        """
    )
    conn.commit()
    conn.close()


def get_access(uid: int):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT * FROM access WHERE user_id = ?", (uid,))
    row = cur.fetchone()
    conn.close()
    return dict(row) if row else None


def request_access(uid: int) -> bool:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT OR IGNORE INTO access (user_id, status, expires_at, requested_at) VALUES (?, 'pending', 0, ?)",
        (uid, time.time()),
    )
    inserted = cur.rowcount > 0
    conn.commit()
    conn.close()
    return inserted


def set_access(uid: int, status: str, expires: float = 0.0) -> None:
    conn = get_conn()
    cur = conn.cursor()
    now = time.time()
    cur.execute(
        """
        INSERT INTO access (user_id, status, expires_at, requested_at, decided_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(user_id) DO UPDATE SET
            status = excluded.status,
            expires_at = excluded.expires_at,
            decided_at = excluded.decided_at,
            requested_at = CASE WHEN excluded.status = 'pending' THEN excluded.requested_at ELSE access.requested_at END
        """,
        (uid, status, expires, now, now),
    )
    conn.commit()
    conn.close()


def grant(uid: int, weeks: int) -> float:
    """يفعّل أو يمدّد الصلاحية: التمديد يُضاف على المدة المتبقية إن كانت سارية."""
    rec = get_access(uid)
    now = time.time()
    base = now
    if rec and rec["status"] == "approved" and rec["expires_at"] > now:
        base = rec["expires_at"]
    exp = base + weeks * WEEK
    set_access(uid, "approved", exp)
    return exp


def _name(uid: int) -> str:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT full_name, username FROM users WHERE user_id = ?", (uid,))
    row = cur.fetchone()
    conn.close()
    if not row:
        return f"مستخدم {uid}"
    return f"{row['full_name'] or 'مستخدم'} ({row['username'] or 'بدون يوزر'})"


def _fmt(ts: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(ts))


def _status_text(rec) -> str:
    if not rec:
        return "—"
    now = time.time()
    st = rec["status"]
    if st == "approved":
        if rec["expires_at"] > now:
            days = int((rec["expires_at"] - now) // 86400)
            return f"✅ نشط حتى {_fmt(rec['expires_at'])} (متبقي {days} يوم)"
        return "⌛ منتهي"
    if st == "pending":
        return "⏳ بانتظار القرار"
    return "❌ مرفوض / موقوف"


def _short_icon(rec) -> str:
    now = time.time()
    if rec["status"] == "approved":
        return "✅" if rec["expires_at"] > now else "⌛"
    return "⏳" if rec["status"] == "pending" else "❌"


# ----------------------------- الإشعارات -----------------------------
def _card(user, renewal: bool) -> str:
    uname = f"@{user.username}" if user.username else "لا يوجد"
    title = "🔁 طلب تجديد صلاحية" if renewal else "🔔 طلب انضمام جديد للبوت"
    return (
        f"{title}\n\n"
        f"👤 الاسم: {html.escape(user.full_name or 'غير معروف')}\n"
        f"🆔 المعرف: <code>{user.id}</code>\n"
        f"🔗 اليوزر: {html.escape(uname)}\n"
        f"🌐 اللغة: {html.escape(user.language_code or '-')}\n"
        f"🕒 الوقت: {_fmt(time.time())}"
    )


async def _notify_owners(context, user, renewal: bool = False) -> None:
    markup = Markup(
        [[Btn("✅ قبول", callback_data=f"acc_ok:{user.id}"), Btn("❌ رفض", callback_data=f"acc_no:{user.id}")]]
    )
    for admin_id in ADMIN_IDS:
        try:
            await context.bot.send_message(
                chat_id=admin_id, text=_card(user, renewal), parse_mode="HTML", reply_markup=markup
            )
        except Exception:
            log.warning("تعذر إرسال الإشعار للمالك %s", admin_id)


async def _tell_user(context, uid: int, text: str) -> None:
    try:
        await context.bot.send_message(chat_id=uid, text=text)
    except Exception:
        log.warning("تعذر إرسال رسالة للمستخدم %s", uid)


async def _deny(update, text: str) -> None:
    try:
        q = update.callback_query
        if q:
            await q.answer(text, show_alert=True)
        elif update.effective_message:
            await update.effective_message.reply_text(text)
    except Exception:
        pass


# ----------------------------- البوابة (تعمل قبل كل شيء) -----------------------------
async def gate(update: Update, context):
    user = update.effective_user
    if user is None or is_admin(user.id):
        return

    upsert_user(user.id, user.full_name or "غير معروف", f"@{user.username}" if user.username else "لا يوجد")
    rec = get_access(user.id)
    now = time.time()

    if rec and rec["status"] == "approved":
        if rec["expires_at"] > now:
            return
        set_access(user.id, "pending")
        await _notify_owners(context, user, renewal=True)
        await _deny(update, "⌛ انتهت مدة صلاحيتك. أُرسل طلب تجديد للمالك وسيصلك إشعار عند الموافقة.")
    elif rec is None:
        if request_access(user.id):
            await _notify_owners(context, user)
        await _deny(update, "👋 أهلاً بك. تم إرسال طلبك للمالك وسيصلك إشعار عند القبول.")
    elif rec["status"] == "pending":
        await _deny(update, "⏳ طلبك قيد المراجعة من المالك. سيصلك إشعار عند القرار.")
    else:
        await _deny(update, "❌ تم رفض طلبك أو إيقاف صلاحيتك. تواصل مع المالك.")
    raise ApplicationHandlerStop


# ----------------------------- أزرار المالك -----------------------------
def _weeks_markup(uid: int) -> Markup:
    return Markup(
        [
            [Btn(str(n), callback_data=f"acc_w:{uid}:{n}") for n in (1, 2, 4, 8, 12)],
            [Btn("❌ إلغاء", callback_data="acc_cancel")],
        ]
    )


def _back_list() -> Markup:
    return Markup([[Btn("👥 المستخدمون", callback_data="acc_list")], [Btn("🔙 القائمة الرئيسية", callback_data="back_main")]])


async def _edit(q, text, markup=None):
    try:
        await q.edit_message_text(text, parse_mode="HTML", reply_markup=markup)
    except Exception:
        pass


async def _acc_dispatch(q, context, admin: int):
    data = q.data
    parts = data.split(":")
    action = parts[0]
    uid = int(parts[1]) if len(parts) > 1 and parts[1].lstrip("-").isdigit() else None
    esc = html.escape

    if action == "acc_ok" and uid:
        rec = get_access(uid)
        if rec and rec["status"] == "approved" and rec["expires_at"] > time.time():
            await _edit(q, f"ℹ️ {esc(_name(uid))} مقبول مسبقاً\n{_status_text(rec)}", _back_list())
            return
        PENDING_WEEKS[admin] = uid
        await _edit(
            q,
            f"✅ قبول <b>{esc(_name(uid))}</b>\n\nأرسل عدد الأسابيع كرقم (مثال: 4) أو اختر من الأزرار:",
            _weeks_markup(uid),
        )

    elif action == "acc_no" and uid:
        set_access(uid, "rejected")
        if PENDING_WEEKS.get(admin) == uid:
            PENDING_WEEKS.pop(admin, None)
        await _edit(q, f"❌ تم رفض {esc(_name(uid))}.", _back_list())
        await _tell_user(context, uid, "❌ تم رفض طلبك لاستخدام البوت.")

    elif action == "acc_w" and uid and len(parts) > 2:
        weeks = int(parts[2])
        exp = grant(uid, weeks)
        if PENDING_WEEKS.get(admin) == uid:
            PENDING_WEEKS.pop(admin, None)
        await _edit(q, f"✅ تم تفعيل {esc(_name(uid))} لمدة {weeks} أسبوع.\n📅 ينتهي: {_fmt(exp)}", _back_list())
        await _tell_user(context, uid, f"✅ تم تفعيل صلاحيتك حتى {_fmt(exp)}.\nأرسل /start للبدء.")

    elif action == "acc_man" and uid:
        PENDING_WEEKS[admin] = uid
        await _edit(
            q,
            f"✍️ أرسل عدد الأسابيع لـ <b>{esc(_name(uid))}</b> كرقم:",
            Markup([[Btn("❌ إلغاء", callback_data="acc_cancel")]]),
        )

    elif action == "acc_cancel":
        PENDING_WEEKS.pop(admin, None)
        await _edit(q, "تم الإلغاء.", _back_list())

    elif action == "acc_rev" and uid:
        set_access(uid, "rejected")
        await _edit(q, f"🚫 تم إيقاف صلاحية {esc(_name(uid))}.", _back_list())
        await _tell_user(context, uid, "🚫 تم إيقاف صلاحيتك لاستخدام البوت.")

    elif action == "acc_list":
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT a.user_id, a.status, a.expires_at, u.full_name
            FROM access a LEFT JOIN users u ON u.user_id = a.user_id
            ORDER BY CASE a.status WHEN 'pending' THEN 0 ELSE 1 END, a.requested_at DESC
            LIMIT 20
            """
        )
        rows = [dict(r) for r in cur.fetchall()]
        conn.close()
        if not rows:
            await _edit(q, "لا يوجد مستخدمون مسجلون بعد.", _back_list())
            return
        buttons = [
            [Btn(f"{_short_icon(r)} {(r['full_name'] or str(r['user_id']))[:22]}", callback_data=f"acc_u:{r['user_id']}")]
            for r in rows
        ]
        buttons.append([Btn("🔙 القائمة الرئيسية", callback_data="back_main")])
        await _edit(q, "👥 <b>المستخدمون والصلاحيات</b> (آخر 20):\n✅ نشط | ⏳ بانتظار | ⌛ منتهي | ❌ مرفوض", Markup(buttons))

    elif action == "acc_u" and uid:
        rec = get_access(uid)
        await _edit(
            q,
            f"👤 <b>{esc(_name(uid))}</b>\n🆔 <code>{uid}</code>\nالحالة: {_status_text(rec)}",
            Markup(
                [
                    [Btn(f"➕ {n}", callback_data=f"acc_w:{uid}:{n}") for n in (1, 2, 4, 8)],
                    [
                        Btn("✍️ إدخال يدوي", callback_data=f"acc_man:{uid}"),
                        Btn("🚫 إلغاء الصلاحية", callback_data=f"acc_rev:{uid}"),
                    ],
                    [Btn("🔙 رجوع", callback_data="acc_list")],
                ]
            ),
        )


async def acc_callback(update, context):
    q = update.callback_query
    admin = q.from_user.id
    try:
        if not is_admin(admin):
            await q.answer("غير مصرح.", show_alert=True)
        else:
            await q.answer()
            await _acc_dispatch(q, context, admin)
    except Exception:
        log.exception("خطأ في إدارة الصلاحيات")
    raise ApplicationHandlerStop


async def acc_message(update, context):
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id) or user.id not in PENDING_WEEKS:
        return
    text = (msg.text or "").strip().translate(AR_DIGITS)
    if not text.isdigit():
        return
    weeks = int(text)
    if not 1 <= weeks <= 520:
        await msg.reply_text("أدخل عدداً بين 1 و 520.")
        raise ApplicationHandlerStop
    uid = PENDING_WEEKS.pop(user.id)
    exp = grant(uid, weeks)
    await msg.reply_text(f"✅ تم تفعيل {_name(uid)} لمدة {weeks} أسبوع.\n📅 ينتهي: {_fmt(exp)}")
    await _tell_user(context, uid, f"✅ تم تفعيل صلاحيتك حتى {_fmt(exp)}.\nأرسل /start للبدء.")
    raise ApplicationHandlerStop


def register_access(app):
    init_access_tables()
    app.add_handler(TypeHandler(Update, gate), group=-5)
    app.add_handler(CallbackQueryHandler(acc_callback, pattern=r"^acc_"), group=-4)
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, acc_message), group=-4)
