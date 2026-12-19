import asyncio
import logging
import time

from telegram import InlineKeyboardButton as Btn
from telegram import InlineKeyboardMarkup as Markup
from telegram.ext import (
    ApplicationHandlerStop,
    CallbackQueryHandler,
    MessageHandler,
    filters,
)

from config import DEFAULT_BATCH_SIZE, MAX_BATCH_REST, MIN_BATCH_REST
from db import create_task, get_accounts
from gs_core import add_sources, clear_sources, get_sources, init_search_tables
from join_engine import extract_and_normalize_links
from join_rotation import execute_task_rotating
from search_rotation import get_last_run, get_run, get_run_links, init_store, run_search

log = logging.getLogger("group_search")

SEARCH_LOCKS: dict[int, asyncio.Lock] = {}
_BG_TASKS: set = set()
_DEPS: dict = {}
BACK_MAIN = [Btn("🔙 رجوع للقائمة الرئيسية", callback_data="back_main")]


def _menu_markup() -> Markup:
    return Markup(
        [
            [Btn("🔎 بحث جديد عن قروبات", callback_data="gs_new")],
            [Btn("📂 نتائج آخر بحث", callback_data="gs_last")],
            [Btn("📥 انضمام لآخر نتائج البحث", callback_data="gs_join_last")],
            [Btn("➕ إضافة مصادر بحث (بوتات)", callback_data="gs_add_src")],
            [Btn("📋 عرض / مسح المصادر", callback_data="gs_list_src")],
            BACK_MAIN,
        ]
    )


def _results_view(run: dict):
    when = time.strftime("%Y-%m-%d %H:%M", time.localtime(run["created_at"]))
    total, total_ok = run["total"], run.get("total_ok", run["total"])
    lines = [
        f"✅ نتائج «{run['query']}» — {when}",
        f"✅ مؤكد أنه يمكن الكتابة فيها: {total_ok}",
        f"⚠️ مشروط أو غير مؤكد (وضع بطيء/مواضيع/رابط دعوة): {total - total_ok}",
        "",
    ]
    rows = []
    if total:
        rows.append(
            [
                Btn(f"📄 الكل ({total})", callback_data=f"gs_show:{run['id']}:all_unique"),
                Btn(f"✅ المؤكدة ({total_ok})", callback_data=f"gs_showok:{run['id']}:all_unique"),
            ]
        )
    for it in run["items"]:
        key, label, opened, raw = it[:4]
        n_ok = it[4] if len(it) > 4 else opened
        lines.append(f"• {label}: {opened} قروب ({n_ok} مؤكد) — مرشح: {raw}")
        rows.append([Btn(f"{label} ({opened})", callback_data=f"gs_show:{run['id']}:{key}")])
    if run.get("note"):
        lines.append(f"\n⚠️ {run['note']}")
    if total:
        rows.append(
            [
                Btn(f"🚀 انضم للكل ({total})", callback_data=f"gs_join:{run['id']}:all_unique"),
                Btn(f"🚀 للمؤكدة ({total_ok})", callback_data=f"gs_joinok:{run['id']}:all_unique"),
            ]
        )
    rows.append([Btn("🔎 بحث جديد", callback_data="gs_new")])
    rows.append(BACK_MAIN)
    return "\n".join(lines), Markup(rows)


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
        text=f"🚀 تم بدء المهمة *#{task_id}* لعدد *{len(pairs)}* رابط عبر *{len(accounts)}* رقم (بالتناوب)...",
        parse_mode="Markdown",
        reply_markup=_DEPS["controls"](task_id),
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
            accounts=accounts,
            batch_size=DEFAULT_BATCH_SIZE,
            min_rest=MIN_BATCH_REST,
            max_rest=MAX_BATCH_REST,
            progress_callback=notify,
        )
        summary = _DEPS["summary"](task_id)
        try:
            await status_msg.edit_text(summary, parse_mode="Markdown", reply_markup=_DEPS["controls"](task_id))
        except Exception:
            await context.bot.send_message(
                chat_id=user_id, text=summary, parse_mode="Markdown", reply_markup=_DEPS["controls"](task_id)
            )

    t = asyncio.create_task(runner())
    _BG_TASKS.add(t)
    t.add_done_callback(_BG_TASKS.discard)
    return None


async def _do_search(user_id: int, query_text: str, status_msg):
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
        ready = get_accounts(owner_id=user_id, only_ready=True)
        if not ready:
            await progress("⚠️ لا توجد أرقام جاهزة حالياً.")
            return
        phones = [a["phone"] for a in ready]
        try:
            run_id = await run_search(user_id, phones, query_text, get_sources(user_id), progress)
        except Exception:
            log.exception("فشل البحث")
            await progress("❌ حدث خطأ أثناء البحث، حاول مرة أخرى لاحقاً.")
            return

        run = get_run(run_id, user_id)
        text, markup = _results_view(run)
        try:
            await status_msg.edit_text(text, reply_markup=markup)
        except Exception:
            pass


async def _dispatch(update, context):
    query = update.callback_query
    user_id = query.from_user.id
    data = query.data
    states = _DEPS["states"]
    await query.answer()

    if data == "gs_menu":
        states.pop(user_id, None)
        await _edit(query, "🔎 البحث عن القروبات المفتوحة:", _menu_markup())

    elif data == "gs_new":
        if not get_accounts(owner_id=user_id, only_ready=True):
            await _edit(
                query,
                "⚠️ لا توجد أرقام جاهزة. أضف جلسة من «إدارة جلساتي» أولاً.",
                Markup([[Btn("🔐 إدارة جلساتي", callback_data="sessions_menu")], BACK_MAIN]),
            )
            return
        states[user_id] = {"step": "gs_await_query"}
        await _edit(
            query,
            "أرسل الكلمة أو اسم المدينة للبحث عنها.\nسيعمل رقم واحد في كل لحظة، ويتبدل تلقائياً عند بلوغ الحد.",
            Markup([[Btn("❌ إلغاء", callback_data="gs_menu")]]),
        )

    elif data == "gs_last":
        run = get_last_run(user_id)
        if not run:
            await _edit(query, "لا توجد نتائج بحث محفوظة بعد.", _menu_markup())
            return
        text, markup = _results_view(run)
        await _edit(query, text, markup)

    elif data == "gs_join_last":
        run = get_last_run(user_id)
        links = get_run_links(run["id"], user_id, "all_unique") if run else []
        if not links:
            await query.answer("لا توجد نتائج بحث محفوظة للانضمام إليها.", show_alert=True)
            return
        err = await _launch_join(context, user_id, links)
        if err:
            await query.answer(err, show_alert=True)

    elif data == "gs_add_src":
        states[user_id] = {"step": "gs_await_sources"}
        await _edit(
            query,
            "أرسل روابط أو معرفات بوتات البحث عن القروبات (كل واحد في سطر أو بمسافة):",
            Markup([[Btn("❌ إلغاء", callback_data="gs_menu")]]),
        )

    elif data == "gs_list_src":
        srcs = get_sources(user_id)
        if not srcs:
            await _edit(query, "لا توجد مصادر بحث مضافة حالياً.", _menu_markup())
            return
        text = f"مصادر البحث المضافة ({len(srcs)}):\n" + "\n".join(f"• https://t.me/{u}" for u in srcs)
        await _edit(
            query,
            text,
            Markup([[Btn("🗑 مسح جميع المصادر", callback_data="gs_clear_src")], [Btn("🔙 رجوع", callback_data="gs_menu")]]),
        )

    elif data == "gs_clear_src":
        clear_sources(user_id)
        await _edit(query, "تم مسح جميع مصادر البحث.", _menu_markup())

    elif data.startswith(("gs_show:", "gs_showok:", "gs_join:", "gs_joinok:")):
        action, run_id, key = data.split(":", 2)
        only_ok = action.endswith("ok")
        links = get_run_links(int(run_id), user_id, key, only_ok)
        if not links:
            await query.answer("لا توجد روابط لهذا الاختيار.", show_alert=True)
            return
        if action.startswith("gs_show"):
            run = get_run(int(run_id), user_id)
            label = "الكل" if key == "all_unique" else next((i[1] for i in run["items"] if i[0] == key), key)
            if only_ok:
                label += " (المؤكدة فقط)"
            await _send_links(context, user_id, label, links)
        else:
            err = await _launch_join(context, user_id, links)
            if err:
                await query.answer(err, show_alert=True)


async def gs_callback(update, context):
    try:
        await _dispatch(update, context)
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
    states.pop(user.id, None)

    if step == "gs_await_sources":
        added = add_sources(user.id, text)
        await update.message.reply_text(
            f"تمت إضافة {added} مصدر. الإجمالي: {len(get_sources(user.id))}.",
            reply_markup=_menu_markup(),
        )
    elif step == "gs_await_query":
        if not text:
            await update.message.reply_text("أرسل كلمة البحث نصاً.")
        else:
            status_msg = await update.message.reply_text(f"⏳ بدأ البحث عن «{text}» ...")
            t = asyncio.create_task(_do_search(user.id, text, status_msg))
            _BG_TASKS.add(t)
            t.add_done_callback(_BG_TASKS.discard)

    raise ApplicationHandlerStop


def register_group_search(app, user_states, get_task_summary, build_task_controls):
    init_search_tables()
    init_store()
    _DEPS["states"] = user_states
    _DEPS["summary"] = get_task_summary
    _DEPS["controls"] = build_task_controls
    app.add_handler(CallbackQueryHandler(gs_callback, pattern=r"^gs_"), group=-1)
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, gs_message), group=-1)
