
import asyncio
import logging
import os
from datetime import datetime, timedelta, timezone

import httpx
from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import Application, CommandHandler, ContextTypes

TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
API_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()
CHAT_ID = int(os.getenv("TELEGRAM_CHAT_ID", "6608171895"))

TD_URL = "https://api.twelvedata.com/time_series"
SCAN_SECONDS = 20 * 60

SYMBOLS = {
    "XAU/USD": "XAUUSD",
    "EUR/USD": "EURUSD",
    "GBP/USD": "GBPUSD",
}

INTERVALS = {
    "1h": ("1H", timedelta(hours=1)),
    "4h": ("4H", timedelta(hours=4)),
    "1day": ("D", timedelta(days=1)),
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

log = logging.getLogger("leo-crt")
seen = set()


def parse_time(value):
    return datetime.strptime(
        value, "%Y-%m-%d %H:%M:%S"
    ).replace(tzinfo=timezone.utc)


async def send(app, symbol, tf, headline, note=None):
    text = (
        f"🔔 LEO CRT SCANNER\n\n"
        f"{headline}\n\n"
        f"Symbol: {symbol}\n"
        f"Timeframe: {tf}"
    )

    if note:
        text += f"\n\n{note}"

    await app.bot.send_message(
        chat_id=CHAT_ID,
        text=text,
    )


async def once(app, key, symbol, tf, headline, note=None):
    if key in seen:
        return

    seen.add(key)

    await send(
        app,
        symbol,
        tf,
        headline,
        note,
    )


async def fetch(client, symbol, interval, size=100):
    params = {
        "symbol": symbol,
        "interval": interval,
        "outputsize": size,
        "timezone": "UTC",
        "apikey": API_KEY,
    }

    response = await client.get(
        TD_URL,
        params=params,
        timeout=25,
    )

    response.raise_for_status()
    payload = response.json()

    if "values" not in payload:
        raise RuntimeError(
            f"Twelve Data: {payload.get('message', payload)}"
        )

    rows = list(reversed(payload["values"]))

    return [
        {
            "datetime": parse_time(r["datetime"]),
            "open": float(r["open"]),
            "high": float(r["high"]),
            "low": float(r["low"]),
            "close": float(r["close"]),
        }
        for r in rows
    ]


async def scan(
    app,
    client,
    api_symbol,
    symbol,
    interval,
    tf,
    duration,
):
    now = datetime.now(timezone.utc)

    bars = await fetch(
        client,
        api_symbol,
        interval,
        100,
    )

    bars = [
        b for b in bars
        if b["datetime"] + duration <= now
    ]

    if len(bars) < 3:
        return

    # Latest fully closed candle and previous candle
    c2, c1 = bars[-1], bars[-2]

    event_id = c2["datetime"].isoformat()

    bear_sweep = (
        c2["high"] > c1["high"]
        and c1["low"] <= c2["close"] <= c1["high"]
    )

    bull_sweep = (
        c2["low"] < c1["low"]
        and c1["low"] <= c2["close"] <= c1["high"]
    )

    if not (bear_sweep or bull_sweep):
        return

    side = "BEARISH" if bear_sweep else "BULLISH"

    await once(
        app,
        (symbol, tf, event_id, "C2", side),
        symbol,
        tf,
        f"{'🔴' if bear_sweep else '🟢'} "
        f"{side} CRT — C2 CONFIRMED",
        "Sweep candle closed back inside the reference range.",
    )

    # CISD 1: User-defined sweep candle boundary break.
    # CISD 2: Approximation using close through reference candle open.
    ltf = await fetch(
        client,
        api_symbol,
        "1min",
        100,
    )

    ltf = [
        b for b in ltf
        if b["datetime"] + timedelta(minutes=1) <= now
        and b["datetime"] > c2["datetime"]
    ]

    if not ltf:
        return

    if bear_sweep:

        if any(x["low"] < c2["low"] for x in ltf):
            await once(
                app,
                (symbol, tf, event_id, "CISD1", "BEAR"),
                symbol,
                tf,
                "⚡ CISD 1 DONE",
                "Bearish confirmation: sweep candle low broken.",
            )

        if any(x["close"] < c1["open"] for x in ltf):
            await once(
                app,
                (symbol, tf, event_id, "CISD2", "BEAR"),
                symbol,
                tf,
                "⚡ CISD 2 DONE",
                "Bearish close-through confirmation (approximation).",
            )

    if bull_sweep:

        if any(x["high"] > c2["high"] for x in ltf):
            await once(
                app,
                (symbol, tf, event_id, "CISD1", "BULL"),
                symbol,
                tf,
                "⚡ CISD 1 DONE",
                "Bullish confirmation: sweep candle high broken.",
            )

        if any(x["close"] > c1["open"] for x in ltf):
            await once(
                app,
                (symbol, tf, event_id, "CISD2", "BULL"),
                symbol,
                tf,
                "⚡ CISD 2 DONE",
                "Bullish close-through confirmation (approximation).",
            )


async def scanner_loop(app):
    async with httpx.AsyncClient() as client:

        while True:

            for api_symbol, symbol in SYMBOLS.items():

                for interval, (tf, duration) in INTERVALS.items():

                    try:
                        await scan(
                            app,
                            client,
                            api_symbol,
                            symbol,
                            interval,
                            tf,
                            duration,
                        )

                    except Exception as exc:
                        log.warning(
                            "%s %s scan failed: %s",
                            symbol,
                            tf,
                            exc,
                        )

                    await asyncio.sleep(1.2)

            await asyncio.sleep(SCAN_SECONDS)


scanner_task = None


async def post_init(app):
    global scanner_task

    await app.bot.send_message(
        chat_id=CHAT_ID,
        text=(
            "🟢 LEO CRT SCANNER ONLINE\n\n"
            "Markets: XAUUSD, EURUSD, GBPUSD\n"
            "Timeframes: 1H, 4H, Daily\n"
            "Alerts: C2 / CISD 1 / CISD 2\n"
            "Price values hidden."
        ),
    )

    scanner_task = asyncio.create_task(
        scanner_loop(app)
    )


async def post_shutdown(app):
    global scanner_task

    if scanner_task:
        scanner_task.cancel()

        try:
            await scanner_task

        except asyncio.CancelledError:
            pass


async def start_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    await update.message.reply_text(
        "LEO CRT scanner configured: "
        "XAUUSD, EURUSD, GBPUSD (1H/4H/D)."
    )


async def status_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):

    message = (
        "🦁 <b>𝐋𝐄𝐎 𝐂𝐑𝐓 𝐒𝐂𝐀𝐍𝐍𝐄𝐑</b>\n"
        "<i>SMART MARKET SURVEILLANCE</i>\n\n"

        "━━━━━━━━━━━━━━━━━━━━\n"
        "🟢 <b>SYSTEM STATUS</b>\n"
        "   ├─ Scanner: <b>ACTIVE</b>\n"
        "   ├─ Signal Engine: <b>RUNNING</b>\n"
        "   └─ Market Feed: <b>CONNECTED</b>\n\n"

        "━━━━━━━━━━━━━━━━━━━━\n"
        "📡 <b>MARKETS UNDER WATCH</b>\n"
        "   ◈ XAUUSD\n"
        "   ◈ EURUSD\n"
        "   ◈ GBPUSD\n\n"

        "━━━━━━━━━━━━━━━━━━━━\n"
        "<i>Precision over prediction.</i>\n"
        "⚜️ <b>POWERED BY LEO</b>"
    )

    await update.message.reply_text(
        message,
        parse_mode=ParseMode.HTML,
    )


def main():

    if not TOKEN or not API_KEY:
        raise RuntimeError(
            "Missing TELEGRAM_BOT_TOKEN or "
            "TWELVE_DATA_API_KEY environment variable."
        )

    app = (
        Application.builder()
        .token(TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    app.add_handler(
        CommandHandler("start", start_command)
    )

    app.add_handler(
        CommandHandler("status", status_command)
    )

    app.run_polling(
        drop_pending_updates=True
    )


if __name__ == "__main__":
    main()
