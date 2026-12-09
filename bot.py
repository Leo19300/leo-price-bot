import asyncio
import logging
import os
from datetime import datetime, timedelta, timezone

import httpx
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

# LEO CRT SCANNER — multi-timeframe implementation
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
API_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()
CHAT_ID = int(os.getenv("TELEGRAM_CHAT_ID", "-1004383626747"))
TD_URL = "https://api.twelvedata.com/time_series"
SCAN_SECONDS = 5 * 60
LOOKBACK = 120

SYMBOLS = {"XAU/USD": "XAUUSD", "EUR/USD": "EURUSD", "GBP/USD": "GBPUSD"}
# HTF CRT timeframe -> confirmation timeframe, API interval, display label, duration
PAIRS = [
    ("1h", "5min", "1H", "5M", timedelta(hours=1), timedelta(minutes=5)),
    ("4h", "15min", "4H", "15M", timedelta(hours=4), timedelta(minutes=15)),
    ("1day", "1h", "D", "1H", timedelta(days=1), timedelta(hours=1)),
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("leo-crt")

# Per-process dedupe/state. Restart clears state; scanner rebuilds recent setups.
sent = set()
active_setups = {}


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
    await app.bot.send_message(chat_id=CHAT_ID, text=text)


async def fetch(client, symbol, interval, size=LOOKBACK):
    params = {
        "symbol": symbol,
        "interval": interval,
        "outputsize": size,
        "timezone": "UTC",
        "apikey": API_KEY,
    }
    response = await client.get(TD_URL, params=params, timeout=30)
    response.raise_for_status()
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


async def post_init(app):
    global scanner_task
    await app.bot.send_message(
        chat_id=CHAT_ID,
        text=(
            "🟢 LEO CRT SCANNER ONLINE\n\n"
            "Markets: XAUUSD, EURUSD, GBPUSD\n"
            "CRT/Confirmation: 1H→5M | 4H→15M | D→1H"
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
    await update.message.reply_text(
        "LEO CRT Scanner active: XAUUSD / EURUSD / GBPUSD; 1H→5M, 4H→15M, D→1H."
    )


async def status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "LEO CRT SCANNER\nMarkets: XAUUSD / EURUSD / GBPUSD\n"
        "Mapping: 1H→5M | 4H→15M | D→1H\nPolling: 5 minutes"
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
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
