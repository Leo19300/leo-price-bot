import asyncio
import logging
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

import httpx
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes

# LEO CRT SCANNER — multi-timeframe implementation
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
API_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()
ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "6608171895"))
ADMIN_CHAT_ID = int(os.getenv("ADMIN_CHAT_ID", str(ADMIN_USER_ID)))
DB_PATH = os.getenv("LEO_DB_PATH", "leo_groups.sqlite3")
TD_URL = "https://api.twelvedata.com/time_series"
SCAN_SECONDS = 5 * 60
LOOKBACK = 120

SYMBOLS = {"XAU/USD": "XAUUSD", "EUR/USD": "EURUSD", "GBP/USD": "GBPUSD"}
# HTF CRT timeframe -> confirmation timeframe, API interval, display label, duration
PAIRS = [
    ("1h", "5min", "1H", "5M", timedelta(hours=1), timedelta(minutes=5)),
    ("4h", "15min", "4H", "15M", timedelta(hours=4), timedelta(minutes=15)),
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("leo-crt")

# Per-process dedupe/state. Restart clears state; scanner rebuilds recent setups.
sent = set()
active_setups = {}
# Twelve Data Basic commonly limits requests/minute. Serialize requests at ~7/min
# and back off on HTTP 429 to avoid bursts from the multi-symbol scanner.
MIN_REQUEST_GAP = float(os.getenv("TWELVE_DATA_MIN_GAP_SECONDS", "8.6"))
_last_api_request = 0.0
_api_lock = asyncio.Lock()


def db_connect():
    return sqlite3.connect(DB_PATH)


def init_db():
    with db_connect() as db:
        db.execute("CREATE TABLE IF NOT EXISTS groups (chat_id INTEGER PRIMARY KEY, title TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 0, added_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")


def registered_groups():
    with db_connect() as db:
        return db.execute("SELECT chat_id, title, enabled FROM groups ORDER BY title COLLATE NOCASE").fetchall()


def store_group(chat_id, title):
    with db_connect() as db:
        db.execute("INSERT INTO groups(chat_id,title,enabled) VALUES(?,?,0) ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title", (chat_id, title))


def set_group_enabled(chat_id, enabled):
    with db_connect() as db:
        db.execute("UPDATE groups SET enabled=? WHERE chat_id=?", (1 if enabled else 0, chat_id))


def delete_group(chat_id):
    with db_connect() as db:
        db.execute("DELETE FROM groups WHERE chat_id=?", (chat_id,))


def parse_time(value):
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    raise ValueError(f"Unrecognized Twelve Data datetime: {value}")


def candle_id(c):
    return c["datetime"].isoformat()


def body_up(c):
    return c["close"] > c["open"]


def body_down(c):
    return c["close"] < c["open"]


def inside_close(c, ref):
    return ref["low"] < c["close"] < ref["high"]


async def notify(app, key, symbol, tf, status):
    if key in sent:
        return
    sent.add(key)
    text = (
        "🔔 LEO CRT SCANNER\n\n"
        f"Symbol: {symbol}\n"
        f"Timeframe: {tf}\n"
        f"Status: {status}"
    )
    # Owner's private chat always receives every scanner alert.
    try:
        await app.bot.send_message(chat_id=ADMIN_CHAT_ID, text=text)
    except Exception as exc:
        log.warning("Private admin alert failed: %s", exc)
    # Only groups explicitly enabled from the private admin panel receive alerts.
    for chat_id, title, enabled in registered_groups():
        if not enabled:
            continue
        try:
            await app.bot.send_message(chat_id=chat_id, text=text)
        except Exception as exc:
            log.warning("Group delivery failed (%s / %s): %s", title, chat_id, exc)


async def fetch(client, symbol, interval, size=LOOKBACK):
    global _last_api_request
    params = {
        "symbol": symbol,
        "interval": interval,
        "outputsize": size,
        "timezone": "UTC",
        "apikey": API_KEY,
    }
    # One global pacing gate across every symbol/timeframe request.
    async with _api_lock:
        wait = MIN_REQUEST_GAP - (time.monotonic() - _last_api_request)
        if wait > 0:
            await asyncio.sleep(wait)
        response = None
        for attempt in range(4):
            _last_api_request = time.monotonic()
            response = await client.get(TD_URL, params=params, timeout=30)
            if response.status_code != 429:
                response.raise_for_status()
                break
            pause = min(60 * (2 ** attempt), 480)
            log.warning("Twelve Data 429 for %s %s; backing off %ss", symbol, interval, pause)
            await asyncio.sleep(pause)
        if response is None or response.status_code == 429:
            raise RuntimeError("Twelve Data rate limit persists after retries; scan deferred")
        payload = response.json()
    if "values" not in payload:
        raise RuntimeError(f"Twelve Data response: {payload.get('message', payload)}")
    rows = list(reversed(payload["values"]))
    bars = []
    for r in rows:
        bars.append({
            "datetime": parse_time(r["datetime"]),
            "open": float(r["open"]),
            "high": float(r["high"]),
            "low": float(r["low"]),
            "close": float(r["close"]),
        })
    return bars


def closed_bars(bars, duration, now):
    return [b for b in bars if b["datetime"] + duration <= now]


def detect_new_crt(htf_bars):
    """
    Strict two-candle range-return model:
    C1 is reference; C2 trades beyond one C1 boundary and closes back inside C1.
    A close outside C1 after having breached it is INVALID SETUP.
    """
    if len(htf_bars) < 2:
        return None
    c1, c2 = htf_bars[-2], htf_bars[-1]
    if c2["high"] > c1["high"] and c2["close"] <= c1["high"] and c2["close"] > c1["low"]:
        return {"side": "BEAR", "c1": c1, "c2": c2}
    if c2["low"] < c1["low"] and c2["close"] >= c1["low"] and c2["close"] < c1["high"]:
        return {"side": "BULL", "c1": c1, "c2": c2}
    if c2["high"] > c1["high"] and c2["close"] > c1["high"]:
        return {"side": "INVALID", "c1": c1, "c2": c2}
    if c2["low"] < c1["low"] and c2["close"] < c1["low"]:
        return {"side": "INVALID", "c1": c1, "c2": c2}
    return None


def standard_cisd_level(ltf, start_time, side):
    """
    Conventional body-close CISD approximation:
    Bearish: identify final consecutive bullish delivery run into the CRT high;
              level=open of first candle in that run; subsequent close below.
    Bullish: mirror using bearish run into CRT low and close above its first open.
    """
    seq = [b for b in ltf if b["datetime"] >= start_time]
    if len(seq) < 2:
        return None
    # Locate last candle that makes the relevant post-CRT extreme.
    if side == "BEAR":
        extreme_idx = max(range(len(seq)), key=lambda i: seq[i]["high"])
        run_end = extreme_idx
        if not body_up(seq[run_end]):
            # Search backwards for the last bullish candle run immediately leading to extreme.
            candidates = [i for i in range(run_end, -1, -1) if body_up(seq[i])]
            if not candidates:
                return None
            run_end = candidates[0]
        run_start = run_end
        while run_start > 0 and body_up(seq[run_start - 1]):
            run_start -= 1
        level = seq[run_start]["open"]
        extreme = max(x["high"] for x in seq[:run_end + 1])
        for b in seq[run_end + 1:]:
            if b["close"] < level and b["close"] < b["open"]:
                return level
            if b["high"] > extreme:
                return None
    else:
        extreme_idx = min(range(len(seq)), key=lambda i: seq[i]["low"])
        run_end = extreme_idx
        if not body_down(seq[run_end]):
            candidates = [i for i in range(run_end, -1, -1) if body_down(seq[i])]
            if not candidates:
                return None
            run_end = candidates[0]
        run_start = run_end
        while run_start > 0 and body_down(seq[run_start - 1]):
            run_start -= 1
        level = seq[run_start]["open"]
        extreme = min(x["low"] for x in seq[:run_end + 1])
        for b in seq[run_end + 1:]:
            if b["close"] > level and b["close"] > b["open"]:
                return level
            if b["low"] < extreme:
                return None
    return None


def process_ltf_setup(setup, ltf):
    """
    CISD 1 is Leo's custom sequence:
      bearish: confirmation-TF candle body closes above CRT C1 high;
                later candle body closes below that breakout candle low.
      bullish: body close below C1 low, later body close above breakout candle high.
    CISD 2 is conventional run-open CISD close-through approximation.
    """
    side = setup["side"]
    ref = setup["c1"]
    c2_time = setup["c2"]["datetime"]
    bars = [b for b in ltf if b["datetime"] > c2_time]
    if not bars:
        return

    # CISD 1: preserve the first qualifying breakout candle; only a later body close
    # beyond its opposite extreme completes the custom confirmation.
    if side == "BEAR" and setup.get("cisd1_break") is None:
        for b in bars:
            if b["close"] > ref["high"]:
                setup["cisd1_break"] = b
                break
    elif side == "BULL" and setup.get("cisd1_break") is None:
        for b in bars:
            if b["close"] < ref["low"]:
                setup["cisd1_break"] = b
                break

    breaker = setup.get("cisd1_break")
    if breaker and not setup.get("cisd1_done"):
        later = [b for b in bars if b["datetime"] > breaker["datetime"]]
        if side == "BEAR" and any(b["close"] < breaker["low"] for b in later):
            setup["cisd1_done"] = True
        if side == "BULL" and any(b["close"] > breaker["high"] for b in later):
            setup["cisd1_done"] = True

    if not setup.get("cisd2_done"):
        # Find a valid body-close CISD through a final same-direction delivery run.
        # This is evaluated using sequential close-only data, not wick crosses.
        result = standard_cisd_level(bars, bars[0]["datetime"], side)
        if result is not None:
            setup["cisd2_done"] = True


async def scan_pair(app, client, api_symbol, display_symbol, htf_interval, ltf_interval,
                    htf_label, ltf_label, htf_duration, ltf_duration):
    now = datetime.now(timezone.utc)
    htf = closed_bars(await fetch(client, api_symbol, htf_interval), htf_duration, now)
    ltf = closed_bars(await fetch(client, api_symbol, ltf_interval), ltf_duration, now)
    if len(htf) < 2 or not ltf:
        return

    keybase = (display_symbol, htf_label, candle_id(htf[-1]))
    setup_key = keybase
    setup = active_setups.get(setup_key)

    # Only evaluate a newly closed HTF C2 once.
    detected = detect_new_crt(htf)
    if detected and detected["c2"]["datetime"] == htf[-1]["datetime"]:
        side = detected["side"]
        if side == "INVALID":
            await notify(app, (*keybase, "INVALID"), display_symbol, htf_label, "INVALID SETUP")
            return
        if setup is None:
            setup = {
                "side": side,
                "c1": detected["c1"],
                "c2": detected["c2"],
                "cisd1_break": None,
                "cisd1_done": False,
                "cisd2_done": False,
                "forming_sent": True,
            }
            active_setups[setup_key] = setup
            await notify(app, (*keybase, "FORMING"), display_symbol, htf_label, "FORMING")

    if not setup:
        return
    process_ltf_setup(setup, ltf)

    if setup.get("cisd1_done"):
        await notify(app, (*keybase, "CISD1"), display_symbol, htf_label, "CISD 1 DONE")
    if setup.get("cisd2_done"):
        await notify(app, (*keybase, "CISD2"), display_symbol, htf_label, "CISD 2 DONE")


async def scanner_loop(app):
    log.info("LEO CRT scanner loop started")
    async with httpx.AsyncClient() as client:
        while True:
            for api_symbol, display_symbol in SYMBOLS.items():
                for pair in PAIRS:
                    htf_interval, ltf_interval, htf_label, ltf_label, htf_dur, ltf_dur = pair
                    try:
                        await scan_pair(
                            app, client, api_symbol, display_symbol,
                            htf_interval, ltf_interval, htf_label, ltf_label,
                            htf_dur, ltf_dur
                        )
                    except Exception as exc:
                        log.exception("%s %s scan failed: %s", display_symbol, htf_label, exc)
                    await asyncio.sleep(1.5)
            await asyncio.sleep(SCAN_SECONDS)


scanner_task = None


def is_owner(update: Update):
    return bool(update.effective_user and update.effective_user.id == ADMIN_USER_ID)


def panel_markup():
    groups = registered_groups()
    rows = []
    for index, (chat_id, title, enabled) in enumerate(groups, 1):
        state = "🟢" if enabled else "⚪"
        rows.append([InlineKeyboardButton(f"{index:02d}  {state}  {title[:32]}", callback_data=f"group:{chat_id}")])
    rows.append([InlineKeyboardButton("➕ How to add a group", callback_data="howto")])
    rows.append([InlineKeyboardButton("🔄 Refresh list", callback_data="refresh")])
    return InlineKeyboardMarkup(rows)


def group_detail_markup(chat_id, title, enabled):
    state = "🟢 ALERTS ON" if enabled else "⚪ ALERTS OFF"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(state + " · Tap to toggle", callback_data=f"toggle:{chat_id}")],
        [InlineKeyboardButton("🗑 Remove group", callback_data=f"remove:{chat_id}")],
        [InlineKeyboardButton("⬅️ Back to groups", callback_data="refresh")],
    ])


async def panel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update) or update.effective_chat.type != "private":
        await update.effective_message.reply_text("Admin panel is private and owner-only.")
        return
    groups = registered_groups()
    intro = (
        "✨ LEO CRT · CONTROL CENTER\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "📨 Private alerts: ALWAYS ON\n"
        "👥 Group alerts: individually controlled\n"
        "📊 CRT: 1H → 5M  |  4H → 15M\n\n"
        f"📁 Registered groups: {len(groups)}\n"
        "Tap a group below to open its ON/OFF controls.\n"
        "To add: invite bot to group and send /register there."
    )
    await update.effective_message.reply_text(intro, reply_markup=panel_markup())


async def register_group(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.effective_message.reply_text("Use /register inside the Telegram group you want to add.")
        return
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        if member.status not in ("administrator", "creator"):
            await update.effective_message.reply_text("Only a group admin can register this group.")
            return
    except Exception as exc:
        await update.effective_message.reply_text(f"Could not verify group admin: {exc}")
        return
    store_group(chat.id, chat.title or str(chat.id))
    await update.effective_message.reply_text(
        "Group registered with LEO CRT Scanner. It is OFF by default. Owner can enable it from private /panel."
    )
    try:
        await context.bot.send_message(chat_id=ADMIN_CHAT_ID, text=f"Group discovered: {chat.title} ({chat.id}). Open /panel to enable alerts.")
    except Exception:
        pass


async def panel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query:
        return
    if not is_owner(update) or update.effective_chat.type != "private":
        await query.answer("Owner only", show_alert=True)
        return
    await query.answer()
    data = query.data or ""
    if data == "howto":
        await query.edit_message_text(
            "➕ ADD A GROUP\n\n1) Add this bot to your Telegram group.\n"
            "2) In that group send /register (you must be a group admin).\n"
            "3) Return here and tap Refresh list.\n"
            "4) Tap the group name, then switch alerts ON.\n\n"
            "Your private alerts remain enabled.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to groups", callback_data="refresh")]])
        )
        return
    if data.startswith("group:"):
        chat_id = int(data.split(":", 1)[1])
        row = next((r for r in registered_groups() if r[0] == chat_id), None)
        if row:
            await query.edit_message_text(
                f"🎛 GROUP SETTINGS\n━━━━━━━━━━━━━━━━━━\n{row[1]}\nChat ID: {row[0]}\n\nChoose alert delivery:",
                reply_markup=group_detail_markup(row[0], row[1], bool(row[2]))
            )
        else:
            await query.edit_message_text("Group is no longer registered.", reply_markup=panel_markup())
        return
    if data.startswith("toggle:"):
        chat_id = int(data.split(":", 1)[1])
        rows = {row[0]: row for row in registered_groups()}
        if chat_id in rows:
            set_group_enabled(chat_id, not bool(rows[chat_id][2]))
            row = next((r for r in registered_groups() if r[0] == chat_id), None)
            if row:
                await query.edit_message_text(
                    f"🎛 GROUP SETTINGS\n━━━━━━━━━━━━━━━━━━\n{row[1]}\nChat ID: {row[0]}\n\nChoose alert delivery:",
                    reply_markup=group_detail_markup(row[0], row[1], bool(row[2]))
                )
        return
    if data.startswith("remove:"):
        chat_id = int(data.split(":", 1)[1])
        delete_group(chat_id)
    # refresh/back
    groups = registered_groups()
    intro = (
        "✨ LEO CRT · CONTROL CENTER\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "📨 Private alerts: ALWAYS ON\n"
        "👥 Group alerts: individually controlled\n"
        "📊 CRT: 1H → 5M  |  4H → 15M\n\n"
        f"📁 Registered groups: {len(groups)}\n"
        "Tap a group below to open its ON/OFF controls.\n"
        "To add: invite bot to group and send /register there."
    )
    await query.edit_message_text(intro, reply_markup=panel_markup())


async def post_init(app):
    global scanner_task
    init_db()
    await app.bot.send_message(
        chat_id=ADMIN_CHAT_ID,
        text=(
            "🟢 LEO CRT SCANNER ONLINE\n\n"
            "Markets: XAUUSD, EURUSD, GBPUSD\n"
            "CRT/Confirmation: 1H→5M | 4H→15M\n"
            "Private alerts: ON. Group delivery is controlled by /panel."
        ),
    )
    scanner_task = asyncio.create_task(scanner_loop(app))


async def post_shutdown(app):
    global scanner_task
    if scanner_task:
        scanner_task.cancel()
        try:
            await scanner_task
        except asyncio.CancelledError:
            pass


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if is_owner(update) and update.effective_chat.type == "private":
        await update.effective_message.reply_text("LEO CRT Scanner ready. Use /panel to manage registered groups.")
    else:
        await update.effective_message.reply_text("LEO CRT Scanner is active. Group admins can use /register to register this group.")


async def status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "LEO CRT SCANNER\nMarkets: XAUUSD / EURUSD / GBPUSD\n"
        "Mapping: 1H→5M | 4H→15M\nPolling: 5 minutes"
    )


def main():
    if not TOKEN or not API_KEY:
        raise RuntimeError("Missing TELEGRAM_BOT_TOKEN or TWELVE_DATA_API_KEY.")
    app = (
        Application.builder()
        .token(TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CommandHandler("status", status_command))
    app.add_handler(CommandHandler("panel", panel_command))
    app.add_handler(CommandHandler("register", register_group))
    app.add_handler(CallbackQueryHandler(panel_callback))
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
