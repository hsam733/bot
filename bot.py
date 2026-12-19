import asyncio
import logging
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from config import (
    BOT_TOKEN,
    ADMIN_IDS,
    DEFAULT_BATCH_SIZE,
    MIN_BATCH_REST,
    MAX_BATCH_REST,
)
from db import (
    init_db,
    upsert_user,
    get_accounts,
    create_task,
    get_conn,
    set_task_status,
    get_task_status_value,
)
from join_engine import extract_and_normalize_links, execute_task_parallel
from group_search import register_group_search
from join_rotation import execute_task_rotating
from access_control import register_access
from sessions_manager import (
    start_phone_login,
    submit_login_code,
    submit_2fa_password,
    cancel_pending_login,
    check_user_sessions,
    delete_session_account,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

USER_STATES: dict[int, dict] = {}


def is_admin(user_id: int) -> bool:
    return bool(ADMIN_IDS and user_id in ADMIN_IDS)


async def track_and_notify_user(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return

    username_str = f"@{user.username}" if user.username else "لا يوجد"
    full_name = user.full_name or "غير معروف"
    is_new = upsert_user(user.id, full_name, username_str)

    if is_new and ADMIN_IDS:
        notice = (
            "🔔 *مستخدم جديد انضم إلى البوت:*\n"
            f"• 👤 الاسم: *{full_name}*\n"
            f"• 🆔 المعرف (ID): `{user.id}`\n"
            f"• 🔗 اليوزر: {username_str}"
        )
        for admin_id in ADMIN_IDS:
            if admin_id == user.id:
                continue
            try:
                await context.bot.send_message(
                    chat_id=admin_id,
                    text=notice,
                    parse_mode="Markdown",
                )
            except Exception:
                pass


def build_main_menu(user_id: int) -> InlineKeyboardMarkup:
    accounts = get_accounts(owner_id=user_id)
    ready_count = sum(1 for a in accounts if a["status"] == "ready")
    total_count = len(accounts)

    keyboard = [
        [
            InlineKeyboardButton(
                f"🚀 انضمام ذكي بأرقامي ({ready_count}/{total_count} جاهز)",
                callback_data="mode_all",
            )
        ],
        [
            InlineKeyboardButton("📱 اختيار جلسة / رقم محدد", callback_data="mode_single"),
        ],
        [InlineKeyboardButton("🔎 البحث عن قروبات", callback_data="gs_menu")],
        [InlineKeyboardButton("📥 انضمام لآخر نتائج البحث", callback_data="gs_join_last")],
        [
            InlineKeyboardButton("🔐 إدارة جلساتي", callback_data="sessions_menu"),
            InlineKeyboardButton("📊 حالة أرقامي ومهامي", callback_data="status_view"),
        ],
    ]

    if is_admin(user_id):
        keyboard.append([InlineKeyboardButton("👑 لوحة المشرف العام", callback_data="admin_panel")])
        keyboard.append([InlineKeyboardButton("👥 المستخدمون والصلاحيات", callback_data="acc_list")])

    return InlineKeyboardMarkup(keyboard)


def build_post_login_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("➕ إضافة جلسة أخرى", callback_data="sess_add")],
            [InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")],
        ]
    )


def build_task_controls(task_id: int) -> InlineKeyboardMarkup:
    status = get_task_status_value(task_id)
    buttons = []

    action_row = []
    if status == "running":
        action_row.append(InlineKeyboardButton("⏸ إيقاف مؤقت", callback_data=f"task_pause:{task_id}"))
    elif status == "paused":
        action_row.append(InlineKeyboardButton("▶️ استئناف", callback_data=f"task_resume:{task_id}"))

    if status in {"running", "paused"}:
        action_row.append(InlineKeyboardButton("🛑 إلغاء المهمة", callback_data=f"task_cancel:{task_id}"))

    if action_row:
        buttons.append(action_row)

    buttons.append([InlineKeyboardButton("🔄 تحديث التقرير", callback_data=f"task_refresh:{task_id}")])

    if status not in {"running", "paused"}:
        buttons.append([InlineKeyboardButton("🚀 مهمة جديدة", callback_data="mode_all")])

    buttons.append([InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")])
    return InlineKeyboardMarkup(buttons)


def get_task_summary(task_id: int) -> str:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT status, COUNT(*) AS cnt
        FROM task_links
        WHERE task_id = ?
        GROUP BY status
        """,
        (task_id,),
    )
    counts = {r["status"]: r["cnt"] for r in cur.fetchall()}
    conn.close()

    joined = counts.get("joined", 0)
    req_sent = counts.get("request_sent", 0)
    failed = counts.get("failed", 0)
    pending = counts.get("pending", 0) + counts.get("flood_retry", 0)
    task_st = get_task_status_value(task_id)

    return (
        f"📋 *تقرير المهمة #{task_id}:*\n"
        f"• 📌 الحالة: *{task_st}*\n"
        f"• ✅ تم الانضمام: *{joined}*\n"
        f"• ⏳ طلبات موافقة معلقة: *{req_sent}*\n"
        f"• ❌ فشل / منتهي: *{failed}*\n"
        f"• 🔄 متبقي: *{pending}*"
    )


async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return

    await track_and_notify_user(update, context)
    USER_STATES.pop(user.id, None)
    await cancel_pending_login(user.id)

    accounts = get_accounts(owner_id=user.id)
    ready_count = sum(1 for a in accounts if a["status"] == "ready")

    text = (
        "ℹ️ *بوت انضمام تيليجرام التلقائي بنظام الدفعات*\n\n"
        "• جلساتك ومهامك معزولة بالكامل ولا يطلع عليها غيرك.\n"
        f"• أرقامك الجاهزة حالياً: *{ready_count}* من أصل *{len(accounts)}*.\n"
        f"• النظام الافتراضي: دفعات من *{DEFAULT_BATCH_SIZE}* روابط ثم استراحة *{MIN_BATCH_REST // 60}-{MAX_BATCH_REST // 60} دقائق* عشوائياً.\n\n"
        "اختر من القائمة أدناه:"
    )
    await update.message.reply_text(text, reply_markup=build_main_menu(user.id), parse_mode="Markdown")


async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    user_id = user.id

    data = query.data

    if data == "back_main":
        USER_STATES.pop(user_id, None)
        await cancel_pending_login(user_id)
        accounts = get_accounts(owner_id=user_id)
        ready_count = sum(1 for a in accounts if a["status"] == "ready")
        text = (
            "ℹ️ *بوت انضمام تيليجرام التلقائي بنظام الدفعات*\n\n"
            f"• أرقامك الجاهزة حالياً: *{ready_count}* من أصل *{len(accounts)}*.\n"
            "اختر من القائمة أدناه:"
        )
        await query.edit_message_text(text, reply_markup=build_main_menu(user_id), parse_mode="Markdown")
        return

    if data == "admin_panel" and is_admin(user_id):
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) AS cnt FROM users")
        users_cnt = cur.fetchone()["cnt"]
        cur.execute("SELECT COUNT(*) AS cnt FROM accounts")
        acc_cnt = cur.fetchone()["cnt"]
        cur.execute("SELECT COUNT(*) AS cnt FROM tasks")
        tasks_cnt = cur.fetchone()["cnt"]
        cur.execute("SELECT user_id, full_name, username FROM users ORDER BY last_seen DESC LIMIT 10")
        recent_users = cur.fetchall()
        conn.close()

        lines = [
            "👑 *لوحة المشرف العام:*\n",
            f"• 👥 إجمالي المستخدمين: *{users_cnt}*",
            f"• 📱 إجمالي الجلسات المسجلة: *{acc_cnt}*",
            f"• 🗂 إجمالي المهام: *{tasks_cnt}*\n",
            "🕒 *آخر المستخدمين نشاطاً:*",
        ]
        for u in recent_users:
            lines.append(f"• `{u['user_id']}` — *{u['full_name'] or 'مستخدم'}* ({u['username'] or 'لا يوجد'})")

        await query.edit_message_text(
            "\n".join(lines),
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")]]
            ),
        )
        return

    if data.startswith(("task_pause:", "task_resume:", "task_cancel:", "task_refresh:")):
        action, tid_str = data.split(":", 1)
        task_id = int(tid_str)

        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT user_id FROM tasks WHERE id = ?", (task_id,))
        row = cur.fetchone()
        conn.close()

        if not row or (row["user_id"] != user_id and not is_admin(user_id)):
            return

        if action == "task_pause":
            set_task_status(task_id, "paused")
        elif action == "task_resume":
            set_task_status(task_id, "running")
        elif action == "task_cancel":
            set_task_status(task_id, "cancelled")

        try:
            await query.edit_message_text(
                get_task_summary(task_id),
                parse_mode="Markdown",
                reply_markup=build_task_controls(task_id),
            )
        except Exception:
            pass
        return

    if data == "mode_all":
        ready_accounts = get_accounts(owner_id=user_id, only_ready=True)
        if not ready_accounts:
            await query.edit_message_text(
                "⚠️ لا توجد أرقام جاهزة في حسابك حالياً. أضف جلسة أولاً من *إدارة جلساتي*.",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup(
                    [
                        [InlineKeyboardButton("🔐 إدارة جلساتي", callback_data="sessions_menu")],
                        [InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")],
                    ]
                ),
            )
            return

        USER_STATES[user_id] = {"step": "awaiting_links", "mode": "all", "phone": None}
        await query.edit_message_text(
            f"🚀 *الانضمام الذكي بجميع أرقامك الجاهزة ({len(ready_accounts)} أرقام)*\n\n"
            "أرسل الروابط في رسالة واحدة، أو ارفع ملف `.txt`.\n"
            f"⚙️ دفعات من ({DEFAULT_BATCH_SIZE}) روابط ثم استراحة ({MIN_BATCH_REST // 60}-{MAX_BATCH_REST // 60} دقائق) عشوائياً.",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ إلغاء", callback_data="back_main")]]
            ),
        )
        return

    if data == "mode_single":
        accounts = get_accounts(owner_id=user_id)
        if not accounts:
            await query.edit_message_text(
                "⚠️ لا توجد جلسات مسجلة في حسابك.",
                reply_markup=InlineKeyboardMarkup(
                    [
                        [InlineKeyboardButton("🔐 إدارة جلساتي", callback_data="sessions_menu")],
                        [InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")],
                    ]
                ),
            )
            return

        buttons = []
        for acc in accounts:
            badge = (
                "[جاهز]"
                if acc["status"] == "ready"
                else "[يعمل]"
                if acc["status"] == "running"
                else "[انتظار]"
            )
            label = f"{badge} {acc['label'] or 'حساب'} ({acc['phone']})"
            buttons.append([InlineKeyboardButton(label, callback_data=f"pick_phone:{acc['phone']}")])
        buttons.append([InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")])

        await query.edit_message_text(
            "📱 *اختر جلستك التي تريد تشغيلها للانضمام:*",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(buttons),
        )
        return

    if data.startswith("pick_phone:"):
        phone = data.split(":", 1)[1]
        USER_STATES[user_id] = {"step": "awaiting_links", "mode": "single", "phone": phone}
        await query.edit_message_text(
            f"✅ تم اختيار رقمك: *{phone}*\n\nأرسل الآن قائمة الروابط أو ارفع ملف `.txt`.",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ إلغاء", callback_data="back_main")]]
            ),
        )
        return

    if data == "sessions_menu":
        keyboard = [
            [InlineKeyboardButton("➕ إضافة جلسة جديدة", callback_data="sess_add")],
            [InlineKeyboardButton("🩺 فحص جلساتي", callback_data="sess_check")],
            [InlineKeyboardButton("🗑 حذف جلسة", callback_data="sess_delete_list")],
            [InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")],
        ]
        await query.edit_message_text(
            "🔐 *إدارة جلساتك الخاصة:*",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return

    if data == "sess_add":
        await cancel_pending_login(user_id)
        USER_STATES[user_id] = {"step": "login_phone_label"}
        await query.edit_message_text(
            "➕ *إضافة جلسة جديدة:*\n"
            "أرسل رقم الهاتف مع رمز الدولة متبوعاً باسم اختياري، مثال:\n"
            "`+201016133348 Ahmed`",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ إلغاء", callback_data="sessions_menu")]]
            ),
        )
        return

    if data == "sess_check":
        await query.edit_message_text("⏳ جاري فحص صلاحية جلساتك...")
        checks = await check_user_sessions(owner_id=user_id)
        if not checks:
            msg = "لا توجد جلسات مسجلة في حسابك لفحصها."
        else:
            lines = ["🩺 *نتيجة فحص جلساتك:*\n"]
            for phone, ok, info in checks:
                icon = "✅" if ok else "❌"
                lines.append(f"{icon} `{phone}` — {info}")
            msg = "\n".join(lines)

        await query.edit_message_text(
            msg,
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🔙 رجوع", callback_data="sessions_menu")]]
            ),
        )
        return

    if data == "sess_delete_list":
        accounts = get_accounts(owner_id=user_id)
        if not accounts:
            await query.edit_message_text(
                "لا توجد جلسات في حسابك لحذفها.",
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("🔙 رجوع", callback_data="sessions_menu")]]
                ),
            )
            return

        buttons = [
            [InlineKeyboardButton(f"🗑 {a['label']} ({a['phone']})", callback_data=f"sess_del:{a['phone']}")]
            for a in accounts
        ]
        buttons.append([InlineKeyboardButton("🔙 رجوع", callback_data="sessions_menu")])
        await query.edit_message_text(
            "اختر الجلسة التي تريد حذفها:",
            reply_markup=InlineKeyboardMarkup(buttons),
        )
        return

    if data.startswith("sess_del:"):
        phone = data.split(":", 1)[1]
        deleted = delete_session_account(owner_id=user_id, phone=phone)
        msg = f"🗑 تم حذف الجلسة `{phone}`." if deleted else "⚠️ لم يتم العثور على الجلسة."
        await query.edit_message_text(
            msg,
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🔙 رجوع", callback_data="sessions_menu")]]
            ),
        )
        return

    if data == "status_view":
        accounts = get_accounts(owner_id=user_id)
        lines = ["📊 *حالة جلساتك المسجلة:*\n"]
        if not accounts:
            lines.append("لا توجد جلسات مسجلة في حسابك.")
        else:
            for acc in accounts:
                lines.append(f"• `{acc['phone']}` ({acc['label']}) — *{acc['status']}*")

        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT id, status, mode FROM tasks WHERE user_id = ? ORDER BY id DESC LIMIT 5",
            (user_id,),
        )
        tasks = cur.fetchall()
        conn.close()

        lines.append("\n🗂 *آخر مهامك:*")
        if not tasks:
            lines.append("لا توجد مهام بعد.")
        else:
            for t in tasks:
                lines.append(f"• مهمة #{t['id']} — `{t['mode']}` — *{t['status']}*")

        await query.edit_message_text(
            "\n".join(lines),
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")]]
            ),
        )


async def handle_messages(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return
    user_id = user.id

    state = USER_STATES.get(user_id)
    if not state:
        return

    step = state.get("step")

    if step == "login_phone_label":
        parts = (update.message.text or "").strip().split(maxsplit=1)
        if not parts:
            await update.message.reply_text(
                "⚠️ أرسل رقم الهاتف بشكل صحيح، مثال: `+201016133348 Ahmed`",
                parse_mode="Markdown",
            )
            return
        phone = parts[0]
        label = parts[1] if len(parts) > 1 else phone
        ok, msg = await start_phone_login(user_id, phone, label)
        if ok:
            USER_STATES[user_id] = {"step": "login_code"}
        else:
            USER_STATES.pop(user_id, None)
        await update.message.reply_text(msg, parse_mode="Markdown")
        return

    if step == "login_code":
        status, msg = await submit_login_code(user_id, update.message.text or "")
        if status == "need_2fa":
            USER_STATES[user_id] = {"step": "login_2fa"}
            await update.message.reply_text(msg, parse_mode="Markdown")
        elif status == "done":
            USER_STATES.pop(user_id, None)
            await update.message.reply_text(
                msg,
                parse_mode="Markdown",
                reply_markup=build_post_login_menu(),
            )
        else:
            await update.message.reply_text(msg, parse_mode="Markdown")
        return

    if step == "login_2fa":
        ok, msg = await submit_2fa_password(user_id, update.message.text or "")
        USER_STATES.pop(user_id, None)
        await update.message.reply_text(
            msg,
            parse_mode="Markdown",
            reply_markup=build_post_login_menu() if ok else None,
        )
        return

    if step == "awaiting_links":
        raw_text = ""
        if update.message.document:
            doc = update.message.document
            if not doc.file_name.lower().endswith(".txt"):
                await update.message.reply_text("⚠️ يُرجى إرسال ملف بصيغة `.txt` أو إرسال الروابط كنص.")
                return
            tg_file = await doc.get_file()
            file_bytes = await tg_file.download_as_bytearray()
            raw_text = file_bytes.decode("utf-8", errors="ignore")
        elif update.message.text:
            raw_text = update.message.text

        links = extract_and_normalize_links(raw_text)
        if not links:
            await update.message.reply_text("❌ لم يتم العثور على روابط تيليجرام صالحة. أعد المحاولة.")
            return

        if state["mode"] == "all":
            selected_accounts = get_accounts(owner_id=user_id, only_ready=True)
        else:
            all_acc = get_accounts(owner_id=user_id)
            selected_accounts = [a for a in all_acc if a["phone"] == state["phone"]]

        if not selected_accounts:
            USER_STATES.pop(user_id, None)
            await update.message.reply_text("⚠️ الحساب المختار غير متاح حالياً.")
            return

        task_id = create_task(
            user_id=user_id,
            mode=state["mode"],
            batch_size=DEFAULT_BATCH_SIZE,
            min_rest=MIN_BATCH_REST,
            max_rest=MAX_BATCH_REST,
            links=links,
        )
        USER_STATES.pop(user_id, None)

        status_msg = await update.message.reply_text(
            f"🚀 تم بدء المهمة *#{task_id}* لعدد *{len(links)}* رابط عبر *{len(selected_accounts)}* رقم...",
            parse_mode="Markdown",
            reply_markup=build_task_controls(task_id),
        )

        async def notify(msg_text: str):
            try:
                await context.bot.send_message(chat_id=user_id, text=msg_text)
            except Exception:
                pass

        async def runner():
            await execute_task_rotating(
                task_id=task_id,
                owner_id=user_id,
                accounts=selected_accounts,
                batch_size=DEFAULT_BATCH_SIZE,
                min_rest=MIN_BATCH_REST,
                max_rest=MAX_BATCH_REST,
                progress_callback=notify,
            )
            summary = get_task_summary(task_id)
            try:
                await status_msg.edit_text(
                    summary,
                    parse_mode="Markdown",
                    reply_markup=build_task_controls(task_id),
                )
            except Exception:
                await context.bot.send_message(
                    chat_id=user_id,
                    text=summary,
                    parse_mode="Markdown",
                    reply_markup=build_task_controls(task_id),
                )

        asyncio.create_task(runner())


def main():
    init_db()
    app = Application.builder().token(BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", start_cmd))
    register_access(app)
    register_group_search(app, USER_STATES, get_task_summary, build_task_controls)
    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND | filters.Document.ALL, handle_messages)
    )

    logger.info("Bot started...")
    app.run_polling()


if __name__ == "__main__":
    main()
