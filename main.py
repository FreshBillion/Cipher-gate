# ---- Gold CFD Bot (Bitget CFD data): 1H + 30M + 15M, ONE direction per bot ----
# Two paper streams per timeframe:
#   BASELINE = your existing rules (silent, only counted in the weekly summary)
#   MAIN     = existing rules + step rule + stop-loss block (sends Telegram messages)
# Run one copy as the SELL bot and a second copy as the BUY bot (BOT_DIRECTION).
#
# Env vars:
#   BOT_DIRECTION                 sell or buy (required)
#   BITGET_API_KEY, BITGET_API_SECRET, BITGET_API_PASSPHRASE   (READ-ONLY key)
#   TELEGRAM_BOT_TOKEN            (TELEGRAM_BOT_TOKEN_EXCHANGE also accepted)
#   TELEGRAM_CHAT_ID              (TELEGRAM_CHAT_ID_EXCHANGE also accepted)
#   DB_PATH                       (optional, e.g. /data/gold_sell.db)
#   CFD_SYMBOL                    (optional: XAUUSD, XAUUSD.s or XAUUSD.pro)
#   CANDLE_SIDE                   (optional override: sell or buy)
#   ENABLE_COMMANDS               (optional, "true" ONLY with its own Telegram bot token)
# requirements.txt: requests

import os
import time
import hmac
import hashlib
import base64
import sqlite3
import requests
from urllib.parse import urlencode
from datetime import datetime, timedelta, timezone

BASE_URL = "https://api.bitget.com"
SYMBOL_CANDIDATES = ["XAUUSD", "XAUUSD.s", "XAUUSD.pro"]

CANDLE_LOOKBACK = 30
RUNUP_WINDOW = 12
MONITOR_INTERVAL_SECONDS = 20
SUMMARY_CHECK_INTERVAL_SECONDS = 3600
DIVIDER = "━━━━━━━━━━━━"

# ---- settings for the two new rules ----
STEP_WINDOW = 5               # step rule: look at the 5 candles right before candle 1
RESET_OPEN_TOLERANCE = 0.10   # reset pair: candle 2 opens within this of candle 1's close
RESET_MIN_BACK = 0.30         # reset pair: candle 2 closes at least this far back inside candle 1

TIMEFRAMES = [
    {"name": "15M", "label": "15M SCALPING", "tf": "15m", "minutes": 15,
     "min_runup": 15, "top_lookback": 8, "tolerance": 0.30, "min_close_back": 0.30,
     "block_size": 2,
     "sl": 10, "tps": [12], "scan_window": 4, "max_age": 5},
    {"name": "30M", "label": "30M SCALPING", "tf": "30m", "minutes": 30,
     "min_runup": 20, "top_lookback": 6, "tolerance": 0.30, "min_close_back": 0.30,
     "block_size": 1,
     "sl": 10, "tps": [10, 20], "scan_window": 5, "max_age": 10},
    {"name": "1H", "label": "1H", "tf": "1h", "minutes": 60,
     "min_runup": 25, "top_lookback": 5, "tolerance": 0.30, "min_close_back": 0.30,
     "block_size": 1,
     "sl": 10, "tps": [15, 20], "scan_window": 5, "max_age": 10},
]
TF_BY_NAME = {t["name"]: t for t in TIMEFRAMES}

TOKEN = CHAT = DB_PATH = None
API_KEY = API_SECRET = API_PASS = None
SYMBOL = None
DIRECTION = None              # "sell" or "buy"
CANDLE_SIDE = None
COMMANDS_ENABLED = False
LAST_30M_MODE = None


def log(msg):
    print(f"[{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


def env(*names, default=None):
    for n in names:
        v = os.environ.get(n)
        if v and v.strip():
            return v.strip()
    if default is not None:
        return default
    raise KeyError(f"Missing environment variable: {names[0]}")


# ---------------- DATABASE ----------------
def db(sql, params=(), fetch=False):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        cur = conn.execute(sql, params)
        rows = [dict(r) for r in cur.fetchall()] if fetch else None
        conn.commit()
        return rows if fetch else cur.lastrowid
    finally:
        conn.close()


def init_db():
    db("""CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            stream TEXT DEFAULT 'MAIN', timeframe TEXT, direction TEXT,
            entry REAL, sl REAL, tp1 REAL, tp2 REAL,
            tp1_hit INTEGER DEFAULT 0, status TEXT DEFAULT 'open',
            outcome TEXT, signal_time TEXT, opened_at TEXT, closed_at TEXT,
            msg_id INTEGER)""")
    cols = [r["name"] for r in db("PRAGMA table_info(trades)", fetch=True)]
    for col, ddl in (("stream", "TEXT DEFAULT 'MAIN'"), ("direction", "TEXT"), ("msg_id", "INTEGER")):
        if col not in cols:
            db(f"ALTER TABLE trades ADD COLUMN {col} {ddl}")
    db("CREATE TABLE IF NOT EXISTS signal_log (signal_key TEXT PRIMARY KEY)")
    db("CREATE TABLE IF NOT EXISTS bot_meta (key TEXT PRIMARY KEY, value TEXT)")
    db("""CREATE TABLE IF NOT EXISTS blocks (
            timeframe TEXT PRIMARY KEY, active INTEGER, count INTEGER,
            start_ms INTEGER, last_ts INTEGER)""")
    db("""CREATE TABLE IF NOT EXISTS skips (
            timeframe TEXT, kind TEXT, candle_ts INTEGER, created_at TEXT,
            PRIMARY KEY (timeframe, kind, candle_ts))""")


def get_meta(key):
    rows = db("SELECT value FROM bot_meta WHERE key = ?", (key,), fetch=True)
    return rows[0]["value"] if rows else None


def set_meta(key, value):
    db("INSERT OR REPLACE INTO bot_meta (key, value) VALUES (?, ?)", (key, value))


def signaled(key):
    return bool(db("SELECT 1 FROM signal_log WHERE signal_key = ?", (key,), fetch=True))


def log_signal(key):
    db("INSERT OR IGNORE INTO signal_log (signal_key) VALUES (?)", (key,))


def insert_trade(stream, tf, entry, sl, tp1, tp2, signal_time):
    return db("""INSERT INTO trades (stream, timeframe, direction, entry, sl, tp1, tp2, signal_time, opened_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
              (stream, tf, DIRECTION, entry, sl, tp1, tp2, str(signal_time),
               datetime.now(timezone.utc).isoformat()))


def set_msg_id(trade_id, msg_id):
    db("UPDATE trades SET msg_id=? WHERE id=?", (msg_id, trade_id))


def open_trades(tf=None, stream=None):
    sql, params = "SELECT * FROM trades WHERE status='open'", []
    if tf:
        sql += " AND timeframe=?"
        params.append(tf)
    if stream:
        sql += " AND stream=?"
        params.append(stream)
    return db(sql, tuple(params), fetch=True)


def close_trade(trade_id, outcome):
    db("UPDATE trades SET status='closed', outcome=?, closed_at=? WHERE id=?",
       (outcome, datetime.now(timezone.utc).isoformat(), trade_id))


def tp1_hit(trade_id, new_sl):
    db("UPDATE trades SET tp1_hit=1, sl=? WHERE id=?", (new_sl, trade_id))


def stats(since, tf, stream):
    rows = db("SELECT outcome FROM trades WHERE timeframe=? AND stream=? AND closed_at>=?",
              (tf, stream, since.isoformat()), fetch=True)
    o = [r["outcome"] for r in rows]
    return {"total": len(o), "tp": o.count("TP"), "tp2": o.count("TP2"),
            "be": o.count("BREAKEVEN"), "sl": o.count("SL")}


def record_skip(tf, kind, candle_ts):
    db("INSERT OR IGNORE INTO skips (timeframe, kind, candle_ts, created_at) VALUES (?, ?, ?, ?)",
       (tf, kind, candle_ts, datetime.now(timezone.utc).isoformat()))


def count_skips(since, tf, kind):
    rows = db("SELECT COUNT(*) AS n FROM skips WHERE timeframe=? AND kind=? AND created_at>=?",
              (tf, kind, since.isoformat()), fetch=True)
    return rows[0]["n"]


# ---------------- TELEGRAM ----------------
def send_telegram(message, reply_to=None):
    """Sends a message. Returns the Telegram message id (or None). Logs any failure."""
    url = f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    payload = {"chat_id": CHAT, "text": message, "parse_mode": "Markdown"}
    if reply_to:
        payload["reply_to_message_id"] = reply_to
        payload["allow_sending_without_reply"] = True
    try:
        r = requests.post(url, data=payload, timeout=10)
        j = r.json()
    except Exception as e:
        log(f"[Telegram error] {type(e).__name__}: {e}")
        return None
    if not j.get("ok"):
        log(f"[Telegram FAILED] {j.get('error_code')}: {j.get('description')}")
        return None
    return j["result"]["message_id"]


def money(x):
    return f"{'+' if x >= 0 else '-'}${abs(x):.2f}"


def tag(t):
    """e.g. GOLD 30M · SELL · #12"""
    return f"📊 *GOLD {t['timeframe']}* · {DIRECTION.upper()} · #{t['id']}"


def result_line(t, price):
    move = (t["entry"] - price) if DIRECTION == "sell" else (price - t["entry"])
    return f"Entry `{t['entry']:.2f}` → Exit `{price:.2f}`\nResult: *{money(move)}*"


def notify(t, text):
    """Only MAIN trades send Telegram messages. BASELINE trades are silent."""
    if t["stream"] == "MAIN":
        send_telegram(text, reply_to=t.get("msg_id"))


def check_commands():
    """/close <id> in the channel. Only active when ENABLE_COMMANDS=true."""
    if not COMMANDS_ENABLED:
        return
    offset = get_meta("telegram_update_offset")
    params = {"timeout": 0}
    if offset:
        params["offset"] = int(offset)
    try:
        r = requests.get(f"https://api.telegram.org/bot{TOKEN}/getUpdates", params=params, timeout=10)
        updates = r.json().get("result", [])
    except Exception as e:
        log(f"[Telegram poll error] {e}")
        return

    for u in updates:
        set_meta("telegram_update_offset", str(u["update_id"] + 1))
        post = u.get("channel_post") or u.get("message")
        if not post or "text" not in post:
            continue
        if str(CHAT).lstrip("-").isdigit() and str(post["chat"]["id"]) != str(CHAT):
            continue
        parts = post["text"].strip().split()
        if not parts or parts[0].split("@")[0] != "/close":
            continue
        try:
            tid = int(parts[1])
        except (IndexError, ValueError):
            send_telegram("Usage: /close 12 (use the trade number)")
            continue
        rows = db("SELECT * FROM trades WHERE id=? AND status='open'", (tid,), fetch=True)
        if not rows:
            send_telegram(f"Trade #{tid} not found or already closed.")
            continue
        close_trade(tid, "MANUAL_CLOSE")
        notify(rows[0], f"⚪ *MANUALLY CLOSED*\n{tag(rows[0])}")


# ---------------- BITGET CFD DATA ----------------
def api_get(path, params):
    query = urlencode(params)
    request_path = f"{path}?{query}"
    ts = str(int(time.time() * 1000))
    msg = ts + "GET" + request_path
    sign = base64.b64encode(
        hmac.new(API_SECRET.encode(), msg.encode(), hashlib.sha256).digest()
    ).decode()
    headers = {
        "ACCESS-KEY": API_KEY, "ACCESS-SIGN": sign, "ACCESS-TIMESTAMP": ts,
        "ACCESS-PASSPHRASE": API_PASS, "Content-Type": "application/json", "locale": "en-US",
    }
    r = requests.get(BASE_URL + request_path, headers=headers, timeout=15)
    try:
        j = r.json()
    except ValueError:
        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:150]}")
    if j.get("code") != "00000":
        raise RuntimeError(f"Bitget {j.get('code')}: {j.get('msg')}")
    return j["data"]


def fetch_quote(symbol=None):
    """Returns (bid, ask)."""
    data = api_get("/api/v3/cfd/market/tickers", {"symbol": symbol or SYMBOL})
    d = data[0] if isinstance(data, list) else data
    return float(d["bid1"]), float(d["ask1"])


def raw_candles(interval, minutes, count):
    now_ms = int(time.time() * 1000)
    params = {
        "symbol": SYMBOL, "interval": interval, "side": CANDLE_SIDE,
        "startTime": str(now_ms - (count + 2) * minutes * 60000), "limit": "100",
    }
    data = api_get("/api/v3/cfd/market/history-candlestick", params)
    rows = [[int(r[0])] + [float(x) for x in r[1:5]] for r in data]   # [ts, o, h, l, c]
    return sorted(rows, key=lambda r: r[0])


def fetch_candles(tf):
    global LAST_30M_MODE
    now_ms = time.time() * 1000
    tf_ms = tf["minutes"] * 60000

    if tf["name"] == "30M":
        out = []
        mode = "native 30m"
        try:
            out = raw_candles("30m", 30, CANDLE_LOOKBACK)      # try native 30m first
        except Exception:
            out = []
        if not out:                                            # fall back: build from 15M
            mode = "built from 15m"
            rows = raw_candles("15m", 15, 90)
            by_ts = {r[0]: r for r in rows}
            for ts in sorted(by_ts):
                if ts % 1800000 == 0 and ts + 900000 in by_ts:
                    a, b = by_ts[ts], by_ts[ts + 900000]
                    out.append([ts, a[1], max(a[2], b[2]), min(a[3], b[3]), b[4]])
        if mode != LAST_30M_MODE:
            log(f"[SOURCE] 30M candles: {mode}")
            LAST_30M_MODE = mode
    else:
        out = raw_candles(tf["tf"], tf["minutes"], CANDLE_LOOKBACK)

    closed = [c for c in out if c[0] + tf_ms <= now_ms]      # drop the still-forming candle
    return closed[-CANDLE_LOOKBACK:]


def pick_source():
    global SYMBOL
    working = []
    for sym in SYMBOL_CANDIDATES:
        try:
            bid, ask = fetch_quote(sym)
            log(f"[SOURCE] {sym}: bid {bid:.2f} ask {ask:.2f} spread {ask - bid:.2f}")
            working.append(sym)
        except Exception as e:
            log(f"[SOURCE] {sym} failed: {type(e).__name__}: {str(e)[:150]}")

    SYMBOL = os.environ.get("CFD_SYMBOL") or (working[0] if working else None)
    if SYMBOL is None:
        return False
    try:
        c = fetch_candles(TF_BY_NAME["15M"])
        if not c:
            log(f"[SOURCE] {SYMBOL}: no candles returned")
            return False
        when = datetime.fromtimestamp(c[-1][0] / 1000, timezone.utc).strftime("%m-%d %H:%M")
        log(f"[SOURCE] Using {SYMBOL} ({DIRECTION} bot, '{CANDLE_SIDE}' candles). "
            f"Latest closed 15M candle {when} UTC, close {c[-1][4]:.2f}")
        return True
    except Exception as e:
        log(f"[SOURCE] candle test failed for {SYMBOL}: {type(e).__name__}: {str(e)[:150]}")
        return False


# ---------------- BASELINE RULES (your existing logic, unchanged) ----------------
def step_filter(direction, candle1, candle2, min_close_back):
    """Candle 1 colour + candle 2 closing back. Candles are [ts, open, high, low, close]."""
    open1, close1 = candle1[1], candle1[4]
    close2 = candle2[4]
    if direction == "sell":
        if close1 <= open1:
            return False, f"c1 not bullish (open {open1:.2f} close {close1:.2f})"
        back = close1 - close2
    else:
        if close1 >= open1:
            return False, f"c1 not bearish (open {open1:.2f} close {close1:.2f})"
        back = close2 - close1
    if back < min_close_back:
        return False, f"c2 closed only {back:.2f} back past c1 close, need {min_close_back}"
    return True, f"step ok, back {back:.2f}"


def check_setup(tf, candles):
    """Returns (ok, message). Candles are [ts, o, h, l, c], oldest first."""
    closes = [c[4] for c in candles]
    c1, c2 = len(candles) - 2, len(candles) - 1
    close1, open2, close2 = candles[c1][4], candles[c2][1], candles[c2][4]
    gap = abs(close1 - open2)
    lb = tf["top_lookback"]

    if DIRECTION == "sell":
        prior = max(closes[c1 - lb:c1])
        if close1 <= prior:
            return False, f"close1 {close1:.2f} not above prior {lb} ({prior:.2f})"
        move = close1 - min(closes[c1 - RUNUP_WINDOW:c1])
        word = "run-up"
    else:
        prior = min(closes[c1 - lb:c1])
        if close1 >= prior:
            return False, f"close1 {close1:.2f} not below prior {lb} ({prior:.2f})"
        move = max(closes[c1 - RUNUP_WINDOW:c1]) - close1
        word = "run-down"

    if move < tf["min_runup"]:
        return False, f"{word} {move:.2f} below {tf['min_runup']}"
    if gap > tf["tolerance"]:
        return False, f"gap {gap:.2f} above {tf['tolerance']}"

    if DIRECTION == "sell":
        lowest_prev = min(closes[c2 - RUNUP_WINDOW:c2])
        if close2 < lowest_prev:
            return False, f"candle 2 close {close2:.2f} is the lowest of the last {RUNUP_WINDOW} ({lowest_prev:.2f})"
    else:
        highest_prev = max(closes[c2 - RUNUP_WINDOW:c2])
        if close2 > highest_prev:
            return False, f"candle 2 close {close2:.2f} is the highest of the last {RUNUP_WINDOW} ({highest_prev:.2f})"

    ok, why = step_filter(DIRECTION, candles[c1], candles[c2], tf["min_close_back"])
    if not ok:
        return False, f"step filter: {why}"
    return True, f"gap {gap:.2f}, {why}"


# ---------------- NEW RULE 1: STEP RULE (MAIN stream only) ----------------
def step_rule(candles):
    """Among the STEP_WINDOW candles right before candle 1 there must be two NEIGHBOURING
    candles of the fade colour (bullish for sell, bearish for buy) where the second closes
    further in that direction than the first. Returns (ok, message)."""
    c1 = len(candles) - 2
    window = candles[c1 - STEP_WINDOW:c1]
    for i in range(len(window) - 1):
        a, b = window[i], window[i + 1]
        if DIRECTION == "sell":
            hit = a[4] > a[1] and b[4] > b[1] and b[4] > a[4]
        else:
            hit = a[4] < a[1] and b[4] < b[1] and b[4] < a[4]
        if hit:
            n = len(window) - i
            return True, f"step found (candles {n} and {n - 1} before c1)"
    colour = "bullish" if DIRECTION == "sell" else "bearish"
    return False, f"no two neighbouring {colour} candles stepping the right way in the {STEP_WINDOW} before c1"


# ---------------- NEW RULE 2: STOP-LOSS BLOCK (MAIN stream only) ----------------
def get_block(tf):
    rows = db("SELECT * FROM blocks WHERE timeframe=?", (tf,), fetch=True)
    return rows[0] if rows else None


def start_block(tf, start_ms):
    db("INSERT OR REPLACE INTO blocks (timeframe, active, count, start_ms, last_ts) VALUES (?, 1, 0, ?, NULL)",
       (tf, int(start_ms)))


def save_block(tf, active, count, last_ts):
    db("UPDATE blocks SET active=?, count=?, last_ts=? WHERE timeframe=?", (active, count, last_ts, tf))


def moves_blocked_way(c):
    """Sell block: a falling candle counts. Buy block: a rising candle counts."""
    return c[4] < c[1] if DIRECTION == "sell" else c[4] > c[1]


def is_reset_pair(c1, c2):
    """c1 in the fade colour, c2 opens within RESET_OPEN_TOLERANCE of c1's close and
    closes at least RESET_MIN_BACK back inside c1. Nothing else is checked."""
    o1, cl1, o2, cl2 = c1[1], c1[4], c2[1], c2[4]
    if round(abs(o2 - cl1), 2) > RESET_OPEN_TOLERANCE:
        return False
    if DIRECTION == "sell":
        return cl1 > o1 and round(cl1 - cl2, 2) >= RESET_MIN_BACK
    return cl1 < o1 and round(cl2 - cl1, 2) >= RESET_MIN_BACK


def update_block(tf, candles):
    """Feed the newest closed candle to an active block. Returns a log note or None."""
    name = tf["name"]
    blk = get_block(name)
    if not blk or not blk["active"]:
        return None
    tf_ms = tf["minutes"] * 60000
    c1, c2 = candles[-2], candles[-1]
    ts = c2[0]
    first_full = (blk["start_ms"] // tf_ms + 1) * tf_ms     # the next FULL candle after the stop-loss
    if ts < first_full:
        return None                                         # candle in progress at the stop-loss: not counted
    if blk["last_ts"] is not None and ts <= blk["last_ts"]:
        return None                                         # already processed
    expected = first_full if blk["last_ts"] is None else blk["last_ts"] + tf_ms
    needed = tf["block_size"]
    count = blk["count"]

    if ts > expected:
        count, note = 0, "candle missed, count reset to 0"
    elif c1[0] == ts - tf_ms and is_reset_pair(c1, c2):
        count, note = 0, "reset pair, count reset to 0 (candle not counted)"
    elif moves_blocked_way(c2):
        count += 1
        note = f"straight candle {count}/{needed}"
    else:
        count, note = 0, "candle did not move the blocked way, count reset to 0"

    active = 1
    if count >= needed:
        active = 0
        note += ", BLOCK LIFTED"
    save_block(name, active, count, ts)
    return note


# ---------------- SCAN ----------------
def scan(tf):
    """True = scan finished. False = data problem, retry inside the window."""
    name = tf["name"]
    try:
        candles = fetch_candles(tf)
    except Exception as e:
        log(f"{name} candle fetch failed: {type(e).__name__}: {str(e)[:150]}")
        return False
    if len(candles) < RUNUP_WINDOW + 4:
        log(f"{name} scan skipped: only {len(candles)} candles returned")
        return False

    tf_ms = tf["minutes"] * 60000
    ts = candles[-1][0]
    when = datetime.fromtimestamp(ts / 1000, timezone.utc).strftime("%m-%d %H:%M")
    tag_ = f"{name} [{when}]"

    note = update_block(tf, candles)          # the block counts every closed candle
    if note:
        log(f"{tag_} block: {note}")

    age = (time.time() * 1000 - (ts + tf_ms)) / 60000
    if age > tf["max_age"]:
        log(f"{tag_} skipped: candle closed {age:.0f} min ago, too old")
        return True
    if candles[-1][0] - candles[-2][0] != tf_ms:
        log(f"{tag_} skipped: candles 1 and 2 are not consecutive (market break)")
        return True

    ok, msg = check_setup(tf, candles)
    if not ok:
        log(f"{tag_} no signal: {msg}")
        return True

    try:
        bid, ask = fetch_quote()
    except Exception as e:
        log(f"{tag_} pattern matched but quote fetch failed: {e}")
        return False
    entry = bid if DIRECTION == "sell" else ask      # sell enters at bid, buy at ask

    for stream in ("BASE", "MAIN"):
        key = f"{stream}-{name}-{ts}"
        if signaled(key):
            continue
        if open_trades(name, stream):
            log(f"{tag_} {stream} skipped: trade open")
            continue
        if stream == "MAIN":
            step_ok, step_msg = step_rule(candles)
            if not step_ok:
                record_skip(name, "step", ts)
                log(f"{tag_} MAIN skipped (step rule): {step_msg}")
                continue
            blk = get_block(name)
            if blk and blk["active"]:
                record_skip(name, "block", ts)
                log(f"{tag_} MAIN skipped (stop-loss block, count {blk['count']}/{tf['block_size']})")
                continue
        open_new_trade(tf, stream, entry, ts)
        log_signal(key)
        silent = " [silent]" if stream == "BASE" else ""
        log(f"{tag_} {stream} SIGNAL FIRED @ {entry:.2f}{silent} ({msg})")
    return True


def open_new_trade(tf, stream, entry, signal_time):
    sign = 1 if DIRECTION == "buy" else -1
    sl = entry - sign * tf["sl"]
    tp1 = entry + sign * tf["tps"][0]
    tp2 = entry + sign * tf["tps"][1] if len(tf["tps"]) > 1 else None
    trade_id = insert_trade(stream, tf["name"], entry, sl, tp1, tp2, signal_time)
    if stream != "MAIN":
        return

    icon = "🟢" if DIRECTION == "buy" else "🔴"
    lines = [
        f"{icon} *{DIRECTION.upper()} SIGNAL*",
        DIVIDER,
        f"📊 *GOLD · {tf['label']}*",
        f"🆔 Trade #{trade_id}",
        "",
        f"📍 Entry: `{entry:.2f}`",
        f"🛑 SL: `{sl:.2f}`",
    ]
    if tp2 is None:
        lines.append(f"🎯 TP: `{tp1:.2f}`")
    else:
        lines += [f"🎯 TP1: `{tp1:.2f}`", f"🎯 TP2: `{tp2:.2f}`"]
    msg_id = send_telegram("\n".join(lines))
    if msg_id:
        set_msg_id(trade_id, msg_id)


# ---------------- MONITOR (silent in the log) ----------------
def after_stop_loss(t):
    """A MAIN stop-loss (not a breakeven exit) starts the block on that timeframe."""
    if t["stream"] == "MAIN":
        start_block(t["timeframe"], int(time.time() * 1000))
        log(f"{t['timeframe']} MAIN trade #{t['id']} hit stop-loss: {DIRECTION} block started")


def monitor():
    trades = open_trades()
    if not trades:
        return
    try:
        bid, ask = fetch_quote()
    except Exception as e:
        log(f"monitor quote fetch failed: {type(e).__name__}: {str(e)[:150]}")
        return

    is_sell = DIRECTION == "sell"
    price = ask if is_sell else bid                      # sell closes at ask, buy closes at bid

    for t in trades:
        tid = t["id"]
        hit_sl = price >= t["sl"] if is_sell else price <= t["sl"]
        reached = (lambda lvl: price <= lvl) if is_sell else (lambda lvl: price >= lvl)
        res = result_line(t, price)

        if t["tp2"] is None:                             # single-TP (15M)
            if hit_sl:
                notify(t, f"❌ *STOP LOSS HIT*\n{tag(t)}\n{res}")
                close_trade(tid, "SL")
                after_stop_loss(t)
            elif reached(t["tp1"]):
                notify(t, f"🏆 *TP HIT — TRADE CLOSED*\n{tag(t)}\n{res}")
                close_trade(tid, "TP")
            continue

        if hit_sl:                                       # two-TP (30M, 1H)
            if t["tp1_hit"]:
                notify(t, f"➖ *BREAKEVEN — TRADE CLOSED*\n{tag(t)}\n"
                          f"SL (moved to entry after TP1) was hit\n{res}")
                close_trade(tid, "BREAKEVEN")            # not a stop-loss: no block
            else:
                notify(t, f"❌ *STOP LOSS HIT*\n{tag(t)}\n{res}")
                close_trade(tid, "SL")
                after_stop_loss(t)
        elif (not t["tp1_hit"]) and reached(t["tp1"]):
            tp1_hit(tid, t["entry"])
            notify(t, f"✅ *TP1 HIT*\n{tag(t)}\n{res}\n\n"
                      f"🔒 SL moved to breakeven\n🎯 Next: TP2 `{t['tp2']:.2f}`")
        elif t["tp1_hit"] and reached(t["tp2"]):
            notify(t, f"🏆 *TP2 HIT — TRADE CLOSED*\n{tag(t)}\n{res}")
            close_trade(tid, "TP2")


# ---------------- WEEKLY SUMMARY ----------------
def fmt_stats(s):
    return f"Closed {s['total']} | 🏆 TP {s['tp'] + s['tp2']} | ➖ BE {s['be']} | ❌ SL {s['sl']}"


def weekly_summary():
    now = datetime.now(timezone.utc)
    last = get_meta("last_summary_sent")
    if last is None:
        set_meta("last_summary_sent", now.isoformat())
        return
    since = datetime.fromisoformat(last)
    if now - since < timedelta(days=7):
        return

    parts = [f"📊 *WEEKLY SUMMARY · {DIRECTION.upper()}*\n{DIVIDER}"]
    for tf in TIMEFRAMES:
        n = tf["name"]
        parts.append(
            f"\n*GOLD · {n}*\n"
            f"MAIN: {fmt_stats(stats(since, n, 'MAIN'))}\n"
            f"BASELINE: {fmt_stats(stats(since, n, 'BASE'))}\n"
            f"Skipped: step rule {count_skips(since, n, 'step')} | block {count_skips(since, n, 'block')}"
        )
    send_telegram("\n".join(parts))
    set_meta("last_summary_sent", now.isoformat())


# ---------------- MAIN LOOP ----------------
def prepare_db_path(default_name):
    global DB_PATH
    folder = os.path.dirname(DB_PATH)
    if not folder:
        return
    if not os.path.isdir(folder):
        log(f"[DB WARNING] folder {folder} does not exist, so the volume is not mounted there. "
            f"Using {default_name} instead (NOT saved across redeploys)")
        DB_PATH = default_name
    elif not os.access(folder, os.W_OK):
        log(f"[DB WARNING] folder {folder} exists but is not writable. "
            f"Using {default_name} instead (NOT saved across redeploys)")
        DB_PATH = default_name


def main():
    global TOKEN, CHAT, DB_PATH, COMMANDS_ENABLED, API_KEY, API_SECRET, API_PASS, DIRECTION, CANDLE_SIDE
    DIRECTION = env("BOT_DIRECTION").lower()
    if DIRECTION not in ("sell", "buy"):
        raise SystemExit("BOT_DIRECTION must be 'sell' or 'buy'")
    TOKEN = env("TELEGRAM_BOT_TOKEN", "TELEGRAM_BOT_TOKEN_EXCHANGE")
    CHAT = env("TELEGRAM_CHAT_ID", "TELEGRAM_CHAT_ID_EXCHANGE")
    DB_PATH = env("DB_PATH", default=f"gold_{DIRECTION}.db")
    API_KEY = env("BITGET_API_KEY")
    API_SECRET = env("BITGET_API_SECRET")
    API_PASS = env("BITGET_API_PASSPHRASE")
    CANDLE_SIDE = env("CANDLE_SIDE", default=DIRECTION).lower()
    COMMANDS_ENABLED = os.environ.get("ENABLE_COMMANDS", "").lower() == "true"

    prepare_db_path(f"gold_{DIRECTION}.db")
    init_db()
    log(f"Database file: {DB_PATH}")

    while not pick_source():
        log("No data source reachable, retrying in 60s")
        time.sleep(60)

    send_telegram(f"✅ *Gold CFD {DIRECTION.upper()} bot started*\n15M · 30M · 1H\nData: Bitget CFD {SYMBOL}")
    log(f"CFD {DIRECTION} bot running: scanning 15M, 30M, 1H (MAIN + BASELINE streams)")

    last_scan = {t["name"]: None for t in TIMEFRAMES}
    last_summary = 0

    while True:
        try:
            now = datetime.now(timezone.utc)
            for tf in TIMEFRAMES:
                into = (now.hour * 60 + now.minute) % tf["minutes"]
                boundary = (now - timedelta(minutes=into)).strftime("%Y-%m-%d-%H-%M")
                if boundary != last_scan[tf["name"]] and into < tf["scan_window"]:
                    if scan(tf):
                        last_scan[tf["name"]] = boundary
            monitor()
            check_commands()
            if time.time() - last_summary >= SUMMARY_CHECK_INTERVAL_SECONDS:
                weekly_summary()
                last_summary = time.time()
        except Exception as e:
            log(f"Loop error: {type(e).__name__}: {e}")
        time.sleep(MONITOR_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
