import asyncio
import logging
import os
from datetime import datetime, timedelta, timezone

import httpx
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

# FadeHost environment variables:
# TELEGRAM_BOT_TOKEN, TWELVE_DATA_API_KEY
# Optional: TELEGRAM_CHAT_ID (defaults to the chat ID obtained in this setup)
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
API_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()
CHAT_ID = int(os.getenv("TELEGRAM_CHAT_ID", "6608171895"))

TD_URL = "https://api.twelvedata.com/time_series"
SCAN_SECONDS = 20 * 60  # 20 minutes; 9 calls/scan ~= 648 calls/day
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
log = logging.getLogger("crt-sweep")

# Dedupe keys survive for the life of this process.
sent_sweeps = set()
sent_confirmations = set()


def parse_time(value):
    # Twelve Data timestamps are requested in UTC and normally arrive as YYYY-MM-DD HH:MM:SS.
    dt = datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    return dt.replace(tzinfo=timezone.utc)


def fmt_price(value):
    value = float(value)
    return f"{value:.3f}" if value >= 100 else f"{value:.5f}"


async def send_alert(app, text):
    try:
        await app.bot.send_message(chat_id=CHAT_ID, text=text)
    except Exception:
        log.exception("Telegram send failed")


async def fetch_candles(client, symbol, interval):
    params = {
        "symbol": symbol,
        "interval": interval,
        "outputsize": 5,
        "timezone": "UTC",
        "apikey": API_KEY,
    }
    response = await client.get(TD_URL, params=params, timeout=25)
    response.raise_for_status()
    payload = response.json()
    if "values" not in payload:
        raise RuntimeError(f"Twelve Data response: {payload.get('message', payload)}")
    candles = payload["values"]
    # API returns newest first; keep normalized floats and UTC timestamps.
    return [
        {
            "datetime": parse_time(row["datetime"]),
            "open": float(row["open"]),
            "high": float(row["high"]),
            "low": float(row["low"]),
            "close": float(row["close"]),
        }
        for row in candles
    ]


async def scan_one(app, client, api_symbol, display_symbol, interval, tf_label, duration):
    candles = await fetch_candles(client, api_symbol, interval)
    if len(candles) < 3:
        return

    now = datetime.now(timezone.utc)
    newest = candles[0]
    newest_is_live = newest["datetime"] + duration > now

    # If the newest bar is currently forming, it is compared to the prior completed bar.
    if newest_is_live:
        live, reference = candles[0], candles[1]
        candle_id = live["datetime"].isoformat()
        if live["high"] > reference["high"]:
            key = (display_symbol, tf_label, candle_id, "HIGH")
            if key not in sent_sweeps:
                sent_sweeps.add(key)
                await send_alert(
                    app,
                    "🔔 CRT POTENTIAL — HIGH SWEEP\n"
                    f"Symbol: {display_symbol}\nTF: {tf_label}\n"
                    f"Previous high: {fmt_price(reference['high'])}\n"
                    f"Sweep high: {fmt_price(live['high'])}\n"
                    f"Price returned/last close: {fmt_price(live['close'])}\n"
                    "Wait for candle close back inside the prior range; not a trade signal."
                )
        if live["low"] < reference["low"]:
            key = (display_symbol, tf_label, candle_id, "LOW")
            if key not in sent_sweeps:
                sent_sweeps.add(key)
                await send_alert(
                    app,
                    "🔔 CRT POTENTIAL — LOW SWEEP\n"
                    f"Symbol: {display_symbol}\nTF: {tf_label}\n"
                    f"Previous low: {fmt_price(reference['low'])}\n"
                    f"Sweep low: {fmt_price(live['low'])}\n"
                    f"Price returned/last close: {fmt_price(live['close'])}\n"
                    "Wait for candle close back inside the prior range; not a trade signal."
                )

        # Most recently completed candle is candles[1], compared with candles[2].
        closed, prior = candles[1], candles[2]
    else:
        # Market/API may not expose a live bar while closed; newest is then completed.
        closed, prior = candles[0], candles[1]

    closed_id = closed["datetime"].isoformat()
    # Confirm only if a completed candle swept and closed back inside the reference range.
    bearish = closed["high"] > prior["high"] and closed["close"] < prior["high"]
    bullish = closed["low"] < prior["low"] and closed["close"] > prior["low"]

    if bearish:
        key = (display_symbol, tf_label, closed_id, "BEAR")
        if key not in sent_confirmations:
            sent_confirmations.add(key)
            await send_alert(
                app,
                "✅ CRT SWEEP CLOSE CONFIRMATION — BEARISH\n"
                f"Symbol: {display_symbol}\nTF: {tf_label}\n"
                f"Swept prior high: {fmt_price(prior['high'])}\n"
                f"Candle close: {fmt_price(closed['close'])}\n"
                f"Candle time (UTC): {closed['datetime'].strftime('%Y-%m-%d %H:%M')}\n"
                "Confirmation is informational; verify your own CRT rules."
            )
    if bullish:
        key = (display_symbol, tf_label, closed_id, "BULL")
        if key not in sent_confirmations:
            sent_confirmations.add(key)
            await send_alert(
                app,
                "✅ CRT SWEEP CLOSE CONFIRMATION — BULLISH\n"
                f"Symbol: {display_symbol}\nTF: {tf_label}\n"
                f"Swept prior low: {fmt_price(prior['low'])}\n"
                f"Candle close: {fmt_price(closed['close'])}\n"
                f"Candle time (UTC): {closed['datetime'].strftime('%Y-%m-%d %H:%M')}\n"
                "Confirmation is informational; verify your own CRT rules."
            )


async def scanner_loop(app):
    log.info("CRT scanner loop started")
    async with httpx.AsyncClient() as client:
        while True:
            try:
                for api_symbol, display_symbol in SYMBOLS.items():
                    for interval, (tf_label, duration) in INTERVALS.items():
                        try:
                            await scan_one(
                                app, client, api_symbol, display_symbol,
                                interval, tf_label, duration
                            )
                        except Exception as exc:
                            log.warning("%s %s scan failed: %s", display_symbol, tf_label, exc)
                        # Gentle pacing to avoid burst requests.
                        await asyncio.sleep(1.2)
            except Exception:
                log.exception("Scanner iteration failed")
            await asyncio.sleep(SCAN_SECONDS)


scanner_task = None


async def post_init(app):
    global scanner_task
    await send_alert(
        app,
        "🟢 LEO CRT scanner online\n"
        "Markets: XAUUSD, EURUSD, GBPUSD\n"
        "Timeframes: 1H, 4H, Daily\n"
        "Scan cycle: 20 minutes"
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
    await update.message.reply_text(
        "LEO CRT scanner is configured for XAUUSD, EURUSD and GBPUSD "
        "(1H/4H/D). Alerts are sent to the configured chat."
    )


async def status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Scanner configuration:\n"
        "• XAUUSD / EURUSD / GBPUSD\n"
        "• 1H / 4H / Daily\n"
        "• 20-minute polling cycle\n"
        "• Potential sweep + close-back-inside confirmation"
    )


def main():
    if not TOKEN or not API_KEY:
        raise RuntimeError(
            "Missing TELEGRAM_BOT_TOKEN or TWELVE_DATA_API_KEY environment variable."
        )
    app = (
        Application.builder()
        .token(TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CommandHandler("status", status_command))
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
