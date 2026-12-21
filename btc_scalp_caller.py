#!/usr/bin/env python3
"""
Scalp AI - btc_scalp_caller.py
==============================
Real-time scalp signal CALLER for Polymarket US 5-minute and 15-minute
Bitcoin Up/Down markets. It never places orders. It watches four spot
exchanges over WebSockets, finds short momentum bursts that the Polymarket US
book has not repriced yet, and prints a colour-coded alert (with a beep)
holding the entry cap, take-profit, stops and a max hold timer. Every call is
logged to scalp_log.csv with what happened 10/20/30/45 seconds later and at
settlement.

This file is the ENGINE. The desktop app (scalp_app.py -> ScalpAI.exe) runs
it in the background. It also runs on its own in a terminal:
  python btc_scalp_caller.py            live caller in the terminal (Q = quit)
  python btc_scalp_caller.py --stats    win rate / MFE / MAE / best hold
  python btc_scalp_caller.py --snapshots 5   also log a market snapshot every 5 s

Live order book: set Windows environment variables PM_US_KEY and PM_US_SECRET
(from polymarket.us/developer). Without them the book is polled over REST,
which is slower and shares Polymarket's rate limit with your other bots.

Settlement facts used by the model (Polymarket US crypto schema): Up = long
side, pays $1 if close >= open ("price to beat"); open and close are each the
average of the 60 one-second CF Benchmarks BRTI prints in [T-60s, T).
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import math
import os
import random
import shutil
import sys
import threading
import time
import traceback
from bisect import bisect_left, bisect_right
from collections import deque
from datetime import datetime, timezone

VERSION = "2.1.0"

# =============================================================================
# CONFIGURATION
# =============================================================================
# --- Signal thresholds (contract prices are in dollars: 0.08 = 8 cents) -----
MIN_EDGE = 0.08                 # fair value must beat best ask by >= this
MAX_SPREAD = 0.04               # max Polymarket bid-ask spread
ASK_MIN, ASK_MAX = 0.25, 0.82   # only buy contracts priced inside this band
MIN_BOOK_DEPTH = 15.0           # $ resting at the best ask we would lift
COOLDOWN_SEC = 45               # min seconds between calls on the same market

# --- Momentum triggers -----------------------------------------------------
VELOCITY_WINDOW_SEC = 5         # main burst window (also used for stale check)
BURST_WINDOWS_SEC = (3, 5, 10, 15)
BURST_Z = 2.5                   # move must be >= Z * sigma * sqrt(window)
MIN_BURST_USD = 10.0            # and at least this many dollars
BREAKOUT_RANGE_SEC = 15         # micro range used for breakouts
BREAKOUT_BUFFER_ATR = 0.05      # break the range by this * 1m ATR
SWEEP_WINDOW_SEC = 2.0          # cross-exchange sweep window
SWEEP_MIN_EXCHANGES = 3         # exchanges that must move together
DECISIVE_CROSS_ATR = 0.10       # a strike cross must clear it by this * ATR

# --- Stale-book check ------------------------------------------------------
MIN_FAIR_MOVE = 0.04            # fair value must have moved >= 4c in the window
STALE_REPRICE_RATIO = 0.35      # book repriced <= 35% of the fair move = stale

# --- Filters ---------------------------------------------------------------
TAU5_MAX, TAU5_MIN = 210, 35   # 5m: only call between 3:30 and 0:35 left
TAU15_MAX, TAU15_MIN = 600, 45 # 15m: only call between 10:00 and 0:45 left
CHOP_LOOKBACK_SEC = 90
CHOP_MAX_CROSSES = 2            # block if strike crossed more than this
PIN_ATR_MULT = 0.15             # pinned = within 0.15 * 1m ATR of strike...
PIN_FLOW_CONFIRM = 0.70         # ...unless taker flow is at least this one-sided
FLOW_WINDOW_SEC = 10
TAKER_RATIO_MIN = 0.62
MIN_FLOW_BTC = 0.25             # ignore flow ratios on tiny volume

# --- Data health kill switch -----------------------------------------------
MIN_LIVE_FEEDS = 2
MAX_FEED_DIVERGENCE = 25.0      # $ between highest and lowest live feed
MAX_BOOK_AGE_SEC = 1.5
FEED_STALE_SEC = 10.0           # a feed with no message for this long is dead
REST_POLL_FAST_SEC = 1.0        # no-API-key book polling inside a scalp window
REST_POLL_SLOW_SEC = 6.0        # ...and outside it (Polymarket rate-limits hard)

# --- Exit plan -------------------------------------------------------------
MAX_SLIPPAGE = 0.02
# v2.1 exits, chosen from the first night's 154 calls (82% -> 86% wins,
# +5.1c -> +8.6c per contract): fixed 18c target, 12c safety stop, 30 s timer,
# and the BTC snap-back level is a warning only (it cut winners short).
TP_MIN, TP_MAX, TP_GAP_FRACTION = 0.18, 0.18, 0.70
STOP_MIN, STOP_MAX = 0.12, 0.12
HOLD_MIN_SEC, HOLD_MAX_SEC = 30, 30
SPOT_INVALIDATION_ATR = 0.10    # buffer beyond the breakout level
SPOT_INVAL_EXIT = False         # True = exit when BTC snaps back past that level
SETTINGS_REV = 2                # bump to push new defaults over old settings.json

# --- Model -----------------------------------------------------------------
SETTLE_AVG_SEC = 60             # BRTI averaging window at settlement
VOL_INFLATE = 1.15              # fatten tails a little (conservative)
FAIR_CLAMP = (0.02, 0.98)
EXCHANGE_WEIGHTS = {"coinbase": 1.0, "kraken": 1.0, "bitstamp": 1.0, "binanceus": 0.5}
BASIS_EWMA = 0.3                # learning rate for composite->BRTI basis
MAX_ABS_BASIS = 40.0
TAKER_FEE_COEF = 0.11           # Polymarket US taker fee = coef * p * (1 - p)
FEE_PER_CONTRACT = 0.0          # extra per-contract cost for P&L stats

# --- Files / endpoints -----------------------------------------------------
def _data_dir() -> str:
    """Logs + settings live next to ScalpAI.exe (or next to this script)."""
    d = os.environ.get("SCALP_AI_DATA_DIR")
    if not d:
        if getattr(sys, "frozen", False):
            d = os.path.dirname(os.path.abspath(sys.executable))
        else:
            d = os.path.dirname(os.path.abspath(__file__))
    os.makedirs(d, exist_ok=True)
    return d


DATA_DIR = _data_dir()
LOG_PATH = os.path.join(DATA_DIR, "scalp_log.csv")
ERROR_LOG = os.path.join(DATA_DIR, "scalp_errors.log")
SETTINGS_PATH = os.path.join(DATA_DIR, "settings.json")
PM_GATEWAY = "https://gateway.polymarket.us"
PM_WS_URL = "wss://api.polymarket.us"
PM_WS_PATH = "/v1/ws/markets"
KEY_ENV_NAMES = ("PM_US_KEY", "POLYMARKET_KEY_ID", "POLYMARKET_US_KEY_ID", "PM_US_KEY_ID")
SECRET_ENV_NAMES = ("PM_US_SECRET", "POLYMARKET_SECRET_KEY", "POLYMARKET_US_SECRET_KEY", "PM_US_SECRET_KEY")
SERIES_KEYS = {5: "btc-updown-5m", 15: "btc-updown-15m"}

FEED_URLS = {
    "coinbase": "wss://ws-feed.exchange.coinbase.com",
    "kraken": "wss://ws.kraken.com/v2",
    "bitstamp": "wss://ws.bitstamp.net",
    "binanceus": "wss://stream.binance.us:9443/stream?streams="
                 "btcusd@trade/btcusd@bookTicker/btcusdt@trade/btcusdt@bookTicker",
}

IS_WIN = os.name == "nt"

# Settings the app can change (settings.json next to the exe overrides these).
SETTING_KEYS = [
    "MIN_EDGE", "MAX_SPREAD", "ASK_MIN", "ASK_MAX", "MIN_BOOK_DEPTH", "COOLDOWN_SEC",
    "BURST_Z", "MIN_BURST_USD", "MIN_FAIR_MOVE", "STALE_REPRICE_RATIO",
    "TAU5_MAX", "TAU5_MIN", "TAU15_MAX", "TAU15_MIN", "CHOP_MAX_CROSSES", "PIN_ATR_MULT",
    "TAKER_RATIO_MIN", "MIN_FLOW_BTC", "MIN_LIVE_FEEDS", "MAX_FEED_DIVERGENCE", "MAX_BOOK_AGE_SEC",
    "MAX_SLIPPAGE", "TP_MIN", "TP_MAX", "TP_GAP_FRACTION", "STOP_MIN", "STOP_MAX",
    "HOLD_MIN_SEC", "HOLD_MAX_SEC", "SPOT_INVAL_EXIT", "VOL_INFLATE", "TAKER_FEE_COEF", "FEE_PER_CONTRACT",
    "REST_POLL_FAST_SEC", "REST_POLL_SLOW_SEC",
]

# Shared with the desktop app
EVENTS: deque = deque(maxlen=1000)   # "[HH:MM:SS] text" activity lines
LISTENERS: list = []                 # callables(kind, title, body) for alerts
SNAPSHOT: dict = {}                  # latest state for the window
CALLS: dict = {}                     # signal_id -> merged SIGNAL/OUTCOME/SETTLE row


def event(msg: str) -> None:
    EVENTS.append(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")


def notify(kind: str, title: str, body: str) -> None:
    for fn in list(LISTENERS):
        try:
            fn(kind, title, body)
        except Exception:
            pass


def load_settings() -> None:
    """Apply settings.json over the defaults; add any missing keys to the file."""
    try:
        with open(SETTINGS_PATH, encoding="utf-8") as f:
            d = json.load(f)
        d = d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        d = {}
    g = globals()
    changed = False
    if int(d.get("SETTINGS_REV", 1) or 1) < SETTINGS_REV:
        # new exit defaults replace the old ones once
        for k in ("TP_MIN", "TP_MAX", "STOP_MIN", "STOP_MAX", "HOLD_MIN_SEC", "HOLD_MAX_SEC", "SPOT_INVAL_EXIT"):
            d.pop(k, None)
        d["SETTINGS_REV"] = SETTINGS_REV
        changed = True
    for k in SETTING_KEYS:
        if k in d:
            try:
                if isinstance(g[k], bool):
                    g[k] = d[k] if isinstance(d[k], bool) else str(d[k]).strip().lower() in ("1", "true", "yes")
                    continue
                g[k] = type(g[k])(d[k])
            except (TypeError, ValueError):
                pass
        else:
            d[k] = g[k]
            changed = True
    if changed:
        try:
            tmp = SETTINGS_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, indent=2)
            os.replace(tmp, SETTINGS_PATH)
        except OSError:
            pass


def tau_window(h: int) -> tuple[float, float]:
    return (TAU5_MIN, TAU5_MAX) if h == 5 else (TAU15_MIN, TAU15_MAX)


def taker_fee(p: float) -> float:
    p = min(max(p, 0.0), 1.0)
    return TAKER_FEE_COEF * p * (1.0 - p)


def _env(*names):
    for n in names:
        v = os.environ.get(n)
        if v and v.strip():
            return v.strip()
    return None

try:
    import aiohttp
    import websockets
except ImportError:  # pragma: no cover
    aiohttp = None
    websockets = None


# =============================================================================
# SMALL HELPERS
# =============================================================================
def now() -> float:
    return time.time()


def log_error(where: str, exc: BaseException | None = None) -> None:
    try:
        with open(ERROR_LOG, "a", encoding="utf-8") as f:
            f.write(f"{datetime.now().isoformat(timespec='seconds')} [{where}] ")
            f.write(("".join(traceback.format_exception(exc)) if exc else "") + "\n")
    except Exception:
        pass


def fnum(x, default=None):
    """Parse a number, an Amount object {'value': '0.55'} or a string."""
    if x is None:
        return default
    if isinstance(x, dict):
        x = x.get("value", x.get("px"))
        if x is None:
            return default
    try:
        v = float(x)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError):
        return default


def parse_ts(x) -> float | None:
    """Unix seconds/ms (number or string) or ISO-8601 -> unix seconds."""
    if x in (None, ""):
        return None
    v = fnum(x)
    if v is not None:
        return v / 1000.0 if v > 1e12 else v
    try:
        s = str(x).replace("Z", "+00:00")
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


def norm_cdf(z: float) -> float:
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def clamp(x, lo, hi):
    return max(lo, min(hi, x))


def mmss(sec: float) -> str:
    sec = max(0, int(sec))
    return f"{sec // 60}:{sec % 60:02d}"


def utc_iso(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts or now(), timezone.utc).isoformat(timespec="milliseconds")


class Series:
    """Append-only (ts, value) series with time trimming and bisect lookups."""

    def __init__(self, keep_sec: float):
        self.keep = keep_sec
        self.ts: list[float] = []
        self.v: list[float] = []

    def add(self, t: float, value: float) -> None:
        self.ts.append(t)
        self.v.append(value)
        if len(self.ts) > 64 and t - self.ts[0] > self.keep * 1.5:
            cut = bisect_left(self.ts, t - self.keep)
            del self.ts[:cut]
            del self.v[:cut]

    def last(self):
        return self.v[-1] if self.v else None

    def at(self, t: float):
        """Value as of time t (last sample at or before t)."""
        i = bisect_right(self.ts, t) - 1
        return self.v[i] if i >= 0 else None

    def window(self, t0: float, t1: float) -> list[float]:
        return self.v[bisect_left(self.ts, t0):bisect_right(self.ts, t1)]

    def span(self) -> float:
        return self.ts[-1] - self.ts[0] if len(self.ts) > 1 else 0.0


# =============================================================================
# SPOT FEEDS
# =============================================================================
class Feed:
    def __init__(self, name: str):
        self.name = name
        self.bid = self.ask = self.last = None
        self.book_ts = self.trade_ts = self.msg_ts = 0.0
        self.trades: deque = deque()          # (ts, qty, side +1 taker buy / -1 taker sell)
        self.prices = Series(240)
        self.connected = False
        self.reconnects = 0

    def price(self, t: float):
        if self.bid and self.ask and t - self.book_ts < 3.0:
            return (self.bid + self.ask) / 2.0
        return self.last

    def live(self, t: float) -> bool:
        return self.connected and (t - self.msg_ts) < FEED_STALE_SEC and self.price(t) is not None

    def on_book(self, bid, ask, t):
        if bid and ask and 0 < bid <= ask:
            self.bid, self.ask, self.book_ts, self.msg_ts = bid, ask, t, t
            self.prices.add(t, (bid + ask) / 2.0)

    def on_trade(self, px, qty, side, t):
        if not px or px <= 0:
            return
        self.last, self.trade_ts, self.msg_ts = px, t, t
        if qty and qty > 0:
            self.trades.append((t, qty, side))
        while self.trades and t - self.trades[0][0] > 120:
            self.trades.popleft()
        if not (self.bid and t - self.book_ts < 3.0):
            self.prices.add(t, px)

    def volume(self, t, window):
        return sum(q for ts, q, _ in self.trades if t - ts <= window)


class BinanceUSFeed(Feed):
    """Binance.US streams BTCUSD and BTCUSDT; prefer USD, fall back to USDT."""

    def __init__(self):
        super().__init__("binanceus")
        self.sub = {s: Feed(s) for s in ("btcusd", "btcusdt")}

    def _pick(self, t):
        usd, usdt = self.sub["btcusd"], self.sub["btcusdt"]
        if usd.msg_ts and t - usd.msg_ts < FEED_STALE_SEC:
            return usd
        return usdt

    def route(self, sym, kind, t, *a):
        f = self.sub.get(sym)
        if not f:
            return
        f.connected = True
        f.on_book(*a, t) if kind == "book" else f.on_trade(*a, t)
        pick = self._pick(t)
        self.msg_ts = t
        if f is pick:
            if kind == "book":
                self.on_book(*a, t)
            else:
                self.on_trade(*a, t)
        elif kind == "trade":  # still count other-symbol trades as flow
            self.trades.append((t, a[1], a[2]))


FEED_NAMES = {"coinbase": "Coinbase", "kraken": "Kraken", "bitstamp": "Bitstamp", "binanceus": "Binance.US"}


async def run_feed(feed: Feed, stop: asyncio.Event):
    url = FEED_URLS[feed.name]
    backoff = 1.0
    while not stop.is_set():
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                          open_timeout=10, close_timeout=2,
                                          max_size=2 ** 22) as ws:
                await subscribe_feed(feed, ws)
                feed.connected = True
                if backoff > 1.0 or feed.reconnects == 0:
                    event(f"{FEED_NAMES[feed.name]} feed connected")
                backoff = 1.0
                while not stop.is_set():
                    raw = await asyncio.wait_for(ws.recv(), timeout=30)
                    t = now()
                    try:
                        msg = json.loads(raw)
                    except ValueError:
                        continue
                    if handle_feed_msg(feed, msg, t) == "reconnect":
                        break
        except asyncio.CancelledError:
            raise
        except Exception as e:  # network errors, timeouts, bad frames
            log_error(f"feed {feed.name}", e)
        if feed.connected:
            event(f"{FEED_NAMES[feed.name]} feed dropped - reconnecting")
        feed.connected = False
        if isinstance(feed, BinanceUSFeed):
            for s in feed.sub.values():
                s.connected = False
        feed.reconnects += 1
        await asyncio.sleep(backoff + random.random())
        backoff = min(backoff * 2, 30)


async def subscribe_feed(feed: Feed, ws):
    if feed.name == "coinbase":
        await ws.send(json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"],
                                  "channels": ["ticker", "matches", "heartbeat"]}))
    elif feed.name == "kraken":
        await ws.send(json.dumps({"method": "subscribe", "params": {
            "channel": "ticker", "symbol": ["BTC/USD"], "event_trigger": "bbo"}}))
        await ws.send(json.dumps({"method": "subscribe", "params": {
            "channel": "trade", "symbol": ["BTC/USD"], "snapshot": False}}))
    elif feed.name == "bitstamp":
        for ch in ("live_trades_btcusd", "order_book_btcusd"):
            await ws.send(json.dumps({"event": "bts:subscribe", "data": {"channel": ch}}))
    # binance.us subscribes through the URL


def handle_feed_msg(feed: Feed, msg, t):
    n = feed.name
    if n == "coinbase":
        typ = msg.get("type")
        if typ == "ticker":
            feed.on_book(fnum(msg.get("best_bid")), fnum(msg.get("best_ask")), t)
        elif typ == "match":  # 'side' is the MAKER side
            feed.on_trade(fnum(msg.get("price")), fnum(msg.get("size")),
                          1 if msg.get("side") == "sell" else -1, t)
        elif typ in ("heartbeat", "subscriptions", "last_match"):
            feed.msg_ts = t
    elif n == "kraken":
        ch = msg.get("channel")
        if ch == "ticker":
            for d in msg.get("data", []):
                feed.on_book(fnum(d.get("bid")), fnum(d.get("ask")), t)
        elif ch == "trade" and msg.get("type") == "update":
            for d in msg.get("data", []):
                feed.on_trade(fnum(d.get("price")), fnum(d.get("qty")),
                              1 if d.get("side") == "buy" else -1, t)
        elif ch in ("heartbeat", "status"):
            feed.msg_ts = t
    elif n == "bitstamp":
        ev, ch, d = msg.get("event"), msg.get("channel", ""), msg.get("data") or {}
        if ev == "bts:request_reconnect":
            return "reconnect"
        if ev == "trade":
            feed.on_trade(fnum(d.get("price")), fnum(d.get("amount")),
                          1 if int(d.get("type", 0)) == 0 else -1, t)
        elif ev == "data" and ch.startswith("order_book"):
            bids, asks = d.get("bids") or [], d.get("asks") or []
            if bids and asks:
                feed.on_book(fnum(bids[0][0]), fnum(asks[0][0]), t)
        else:
            feed.msg_ts = t
    elif n == "binanceus":
        stream, d = msg.get("stream", ""), msg.get("data") or {}
        sym = stream.split("@")[0]
        if stream.endswith("@trade"):  # m = buyer is maker -> taker SELL
            feed.route(sym, "trade", t, fnum(d.get("p")), fnum(d.get("q")),
                       -1 if d.get("m") else 1)
        elif stream.endswith("@bookTicker"):
            feed.route(sym, "book", t, fnum(d.get("b")), fnum(d.get("a")))
    return None


# =============================================================================
# SPOT ENGINE: composite, volatility, flow, lead-lag, basis
# =============================================================================
class SpotEngine:
    def __init__(self, feeds: dict[str, Feed]):
        self.feeds = feeds
        self.fine = Series(1200)      # composite every 0.25 s
        self.sec = Series(1800)       # composite every 1 s
        self.basis = 0.0              # BRTI - composite, learned from price_to_beat
        self.basis_n = 0
        self.lead_lag = None          # + seconds = Binance.US leads
        self._last_sec = 0

    # ---- composite ----------------------------------------------------
    def live_feeds(self, t):
        return [f for f in self.feeds.values() if f.live(t)]

    def composite(self, t):
        live = self.live_feeds(t)
        if not live:
            return None
        vols = {f.name: f.volume(t, 60) for f in live}
        tot = sum(vols.values()) or 1.0
        num = den = 0.0
        for f in live:
            age = t - max(f.book_ts, f.trade_ts)
            w = EXCHANGE_WEIGHTS.get(f.name, 0.5) * (0.5 + vols[f.name] / tot) * math.exp(-age / 2.0)
            num += w * f.price(t)
            den += w
        return num / den if den > 0 else None

    def divergence(self, t):
        px = [f.price(t) for f in self.live_feeds(t)]
        return (max(px) - min(px)) if len(px) >= 2 else 0.0

    def sample(self, t):
        c = self.composite(t)
        if c is None:
            return
        self.fine.add(t, c)
        s = int(t)
        if s != self._last_sec:
            self._last_sec = s
            self.sec.add(float(s), c)

    def index_est(self, price):
        return None if price is None else price + self.basis

    # ---- volatility -----------------------------------------------------
    def sigma_1s(self, t):
        """$ per sqrt(second): blend of 1 s realized vol and 1 m ATR."""
        vals = self.sec.window(t - 300, t)
        est = []
        if len(vals) >= 60:
            d = [b - a for a, b in zip(vals, vals[1:])]
            m = sum(d) / len(d)
            est.append(math.sqrt(sum((x - m) ** 2 for x in d) / max(1, len(d) - 1)))
        atr = self.atr_1m(t)
        if atr:
            est.append(atr / (1.596 * math.sqrt(60)))  # E[range] = 1.596 sigma sqrt(T)
        if not est:
            return None
        return max(0.5, sum(est) / len(est)) * VOL_INFLATE

    def atr_1m(self, t, n=14):
        start = (int(t) // 60) * 60
        bars, prev_close = [], None
        for k in range(n + 1, 0, -1):
            v = self.sec.window(start - 60 * k, start - 60 * (k - 1) - 0.5)
            if len(v) < 20:
                prev_close = None
                continue
            hi, lo = max(v), min(v)
            tr = hi - lo if prev_close is None else max(hi, prev_close) - min(lo, prev_close)
            bars.append(tr)
            prev_close = v[-1]
        bars = bars[-n:]
        return sum(bars) / len(bars) if len(bars) >= 3 else None

    # ---- flow ---------------------------------------------------------
    def flow(self, t, window=FLOW_WINDOW_SEC):
        buy = sell = 0.0
        for f in self.feeds.values():
            for ts, q, side in f.trades:
                if t - ts <= window:
                    if side > 0:
                        buy += q
                    else:
                        sell += q
        tot = buy + sell
        return (buy / tot if tot > 0 else 0.5), tot

    # ---- lead-lag -------------------------------------------------------
    def update_lead_lag(self, t, horizon=120, max_lag=3):
        b = self.feeds.get("binanceus")
        others = [self.feeds[k] for k in ("coinbase", "kraken") if k in self.feeds]
        if not b or not others:
            return
        grid = [t - horizon + i for i in range(horizon + 1)]

        def rets(series_list):
            vals = []
            for g in grid:
                xs = [s.prices.at(g) for s in series_list]
                xs = [x for x in xs if x]
                vals.append(sum(xs) / len(xs) if xs else None)
            return [(v2 - v1) if (v1 and v2) else 0.0 for v1, v2 in zip(vals, vals[1:])]

        rb, ro = rets([b]), rets(others)
        if sum(abs(x) for x in rb) == 0 or sum(abs(x) for x in ro) == 0:
            self.lead_lag = None
            return
        best, best_c = 0, -2.0
        for lag in range(-max_lag, max_lag + 1):
            # lag > 0: Binance at time i predicts others at i+lag
            pairs = [(rb[i], ro[i + lag]) for i in range(len(rb)) if 0 <= i + lag < len(ro)]
            xs, ys = zip(*pairs)
            mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
            sxy = sum((x - mx) * (y - my) for x, y in pairs)
            sx = math.sqrt(sum((x - mx) ** 2 for x in xs))
            sy = math.sqrt(sum((y - my) ** 2 for y in ys))
            c = sxy / (sx * sy) if sx > 0 and sy > 0 else -2
            if c > best_c:
                best, best_c = lag, c
        self.lead_lag = best if best_c > 0.2 else 0

    # ---- basis calibration ----------------------------------------------
    def calibrate_basis(self, window_start, ptb):
        vals = self.sec.window(window_start - SETTLE_AVG_SEC, window_start - 0.5)
        if len(vals) < SETTLE_AVG_SEC * 0.8:
            return
        obs = ptb - sum(vals) / len(vals)
        if abs(obs) > MAX_ABS_BASIS * 2:
            return
        self.basis = obs if self.basis_n == 0 else (1 - BASIS_EWMA) * self.basis + BASIS_EWMA * obs
        self.basis = clamp(self.basis, -MAX_ABS_BASIS, MAX_ABS_BASIS)
        self.basis_n += 1


def fair_up_prob(spot_idx, ptb, tau, sigma, observed_avg=None):
    """P(close avg >= price to beat). Close = mean of BRTI over [end-60s, end)."""
    W = SETTLE_AVG_SEC
    if tau > W:
        mean = spot_idx
        var = sigma ** 2 * (tau - W) + sigma ** 2 * W / 3.0
    else:
        elapsed = W - tau
        obs = observed_avg if observed_avg is not None else spot_idx
        mean = (obs * elapsed + spot_idx * tau) / W
        var = sigma ** 2 * tau ** 3 / (3.0 * W * W)
    sd = math.sqrt(max(var, 0.25))
    return clamp(norm_cdf((mean - ptb) / sd), *FAIR_CLAMP)


# =============================================================================
# POLYMARKET US
# =============================================================================
class Market:
    def __init__(self, slug, horizon, start, end):
        self.slug, self.horizon, self.start, self.end = slug, horizon, start, end
        self.ptb = None
        self.basis_done = False
        self.yes_bid = self.yes_ask = None
        self.yes_bid_qty = self.yes_ask_qty = 0.0
        self.state = ""
        self.book_ts = 0.0
        self.book_hist = Series(120)     # (ts, (bid, ask))
        self.fair_hist = Series(120)
        self.last_signal_ts = 0.0
        self.status = "waiting"
        self.gates = ["wait"] * 6        # Data, Timing, Momentum, Tape, Book, Edge
        self.settle_price = None
        self.book_live = False           # True while fed by the live stream
        self.next_poll = 0.0

    def tau(self, t):
        return self.end - t

    def side_quote(self, direction):
        """(ask, bid, ask_depth_usd) for buying UP (yes) or DOWN (no)."""
        if self.yes_bid is None or self.yes_ask is None:
            return None, None, 0.0
        if direction > 0:
            return self.yes_ask, self.yes_bid, self.yes_ask_qty * self.yes_ask
        no_ask, no_bid = 1.0 - self.yes_bid, 1.0 - self.yes_ask
        return no_ask, no_bid, self.yes_bid_qty * no_ask

    def side_ask_at(self, direction, t):
        q = self.book_hist.at(t)
        if not q:
            return None
        bid, ask = q
        return ask if direction > 0 else (1.0 - bid if bid is not None else None)


def market_info(m: dict):
    """Return (horizon, start, end, ptb, settle) for a BTC up/down market or None."""
    slug = (m.get("slug") or "").lower()
    apt = m.get("assetPriceTerms") or {}
    meta = m.get("metadata") or {}
    horizon_s = str(apt.get("horizon") or meta.get("crypto_horizon") or "").lower()
    series = str(meta.get("event_series") or "").lower()
    asset = str(apt.get("asset") or meta.get("crypto_asset_slug") or "").lower()
    idx = str(apt.get("indexSymbol") or meta.get("crypto_index_symbol") or "").upper()
    mtype = str(apt.get("marketType") or meta.get("crypto_market_type") or "").lower()
    is_btc = asset in ("btc", "bitcoin") or idx == "BRTI" or "btc-updown" in slug or series.startswith("btc-")
    is_updown = "updown" in mtype or "updown" in slug or "updown" in series
    if not (is_btc and is_updown):
        return None
    horizon = None
    for h in (15, 5):
        if horizon_s in (f"{h}m", f"{h}min") or series == SERIES_KEYS[h] or f"updown-{h}m" in slug:
            horizon = h
            break
    if horizon is None:
        return None
    start = parse_ts(apt.get("windowStart")) or parse_ts(meta.get("interval_start"))
    end = parse_ts(apt.get("windowEnd")) or parse_ts(meta.get("interval_end"))
    if end is None:
        end = parse_ts(m.get("endDate"))
    if start is None and end is not None:
        start = end - horizon * 60
    if start is None or end is None:
        return None
    ptb = fnum(apt.get("priceToBeat")) or fnum(meta.get("price_to_beat"))
    settle = fnum(apt.get("settlementPrice")) or fnum(meta.get("asset_settlement_price"))
    return horizon, start, end, ptb, settle


class Polymarket:
    """Polymarket US: market discovery + order book.

    With PM_US_KEY / PM_US_SECRET set, books come from the live WebSocket
    stream (pushed instantly, no rate limit). Without them the book is polled
    over REST. One HTTP 429 pauses ALL REST calls (30 s, doubling to 5 min),
    because Polymarket limits per IP and your other bots share that limit.
    """

    def __init__(self, session):
        self.s = session
        self.current: dict[int, Market] = {}
        self.all: dict[str, Market] = {}
        self.discovery_note = ""
        self.key = _env(*KEY_ENV_NAMES)
        self.secret = _env(*SECRET_ENV_NAMES)
        self.authed = bool(self.key and self.secret)
        self.cool_until = 0.0
        self.cool_len = 0.0
        self.ws_connected = False
        self.ws_slugs: set[str] = set()
        self.ws_note = "" if self.authed else "no API key"
        self._noted_missing: set = set()

    # ---- rate limit ------------------------------------------------------
    def cooling(self) -> float:
        return max(0.0, self.cool_until - now())

    def _hit_429(self):
        self.cool_len = min(max(self.cool_len * 2, 30.0), 300.0)
        self.cool_until = now() + self.cool_len
        event(f"Polymarket rate limit hit - pausing Polymarket requests for {self.cool_len:.0f}s")

    async def get(self, path, params=None):
        if self.cooling():
            raise RuntimeError("cooling")
        async with self.s.get(PM_GATEWAY + path, params=params) as r:
            if r.status == 429:
                self._hit_429()
                raise RuntimeError("429")
            if r.status == 404:
                return None
            r.raise_for_status()
            if self.cool_len and not self.cooling():
                self.cool_len = max(0.0, self.cool_len / 2 - 15)
            return await r.json(content_type=None)

    # ---- discovery -------------------------------------------------------
    async def discover(self):
        t = now()
        found: dict[int, Market] = {}
        candidates = []
        iso = lambda x: datetime.fromtimestamp(x, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        try:
            data = await self.get("/v1/markets", {"active": "true", "closed": "false", "limit": "200",
                                                  "endDateMin": iso(t - 60), "endDateMax": iso(t + 20 * 60)})
            candidates = (data or {}).get("markets") or []
        except RuntimeError:
            pass
        except Exception as e:
            log_error("discover list", e)
        for m in candidates:
            info = market_info(m)
            if info:
                self._consider(found, m.get("slug"), info, t)
        # Fallback: this window's slug from the clock (format seen live:
        # cpc-btc-updown-15m-2026-12-20-2115z). Not a public contract.
        for h in (5, 15):
            if h in found or self.cooling():
                continue
            if h in self.current and self.current[h].start <= t < self.current[h].end:
                found[h] = self.current[h]
                continue
            ws = (int(t) // (h * 60)) * h * 60
            stamp = datetime.fromtimestamp(ws, timezone.utc).strftime("%Y-%m-%d-%H%M").lower()
            for slug in (f"cpc-btc-updown-{h}m-{stamp}z", f"btc-updown-{h}m-{stamp}z"):
                try:
                    data = await self.get(f"/v1/market/slug/{slug}")
                except Exception:
                    data = None
                m = (data or {}).get("market") if data else None
                info = market_info(m) if m else None
                if info:
                    self._consider(found, m.get("slug") or slug, info, t)
                    break
        for h, mk in found.items():
            if self.current.get(h) is not mk:
                event(f"Market {h}m: {mk.slug}"
                      + (f"  price to beat {mk.ptb:,.2f}" if mk.ptb else "  (price to beat not stamped yet)"))
            self.current[h] = mk
        for h in list(self.current):
            if self.current[h].end <= t:
                del self.current[h]
        missing = {5, 15} - set(self.current)
        for h in missing - self._noted_missing:
            event(f"No Polymarket US {h}m BTC market live right now - retrying")
        self._noted_missing = missing
        self.discovery_note = "" if not missing else "no live market (between rounds?)"

    def _consider(self, found, slug, info, t):
        horizon, start, end, ptb, settle = info
        if not slug or not (start - 2 <= t < end):
            return
        mk = self.all.get(slug)
        if mk is None:
            mk = Market(slug, horizon, start, end)
            self.all[slug] = mk
        if ptb and not mk.ptb:
            mk.ptb = ptb
        if settle:
            mk.settle_price = settle
        found[horizon] = mk

    async def refresh_market(self, mk: Market):
        data = await self.get(f"/v1/market/slug/{mk.slug}")
        m = (data or {}).get("market") if data else None
        if not m:
            return
        info = market_info(m)
        if info:
            _, _, _, ptb, settle = info
            if ptb and not mk.ptb:
                mk.ptb = ptb
                event(f"Price to beat {mk.horizon}m: {ptb:,.2f}")
            if settle:
                mk.settle_price = settle

    # ---- order book --------------------------------------------------------
    @staticmethod
    def apply_book(mk: Market, md: dict, live: bool):
        def levels(xs):
            out = []
            for lv in xs or []:
                if not isinstance(lv, dict):
                    continue
                px, q = fnum(lv.get("px", lv.get("price"))), fnum(lv.get("qty", lv.get("size")), 0.0)
                if px is None:
                    continue
                out.append((px / 100.0 if px > 1.0 else px, q or 0.0))
            return out
        bids, offers = levels(md.get("bids")), levels(md.get("offers") or md.get("asks"))
        t = now()
        mk.state = md.get("state") or mk.state
        if bids:
            bb = max(p for p, _ in bids)
            mk.yes_bid, mk.yes_bid_qty = bb, sum(q for p, q in bids if p == bb)
        else:
            mk.yes_bid, mk.yes_bid_qty = None, 0.0
        if offers:
            ba = min(p for p, _ in offers)
            mk.yes_ask, mk.yes_ask_qty = ba, sum(q for p, q in offers if p == ba)
        else:
            mk.yes_ask, mk.yes_ask_qty = None, 0.0
        mk.book_ts = t
        mk.book_live = live
        mk.book_hist.add(t, (mk.yes_bid, mk.yes_ask))

    async def poll_book(self, mk: Market):
        data = await self.get(f"/v1/markets/{mk.slug}/book")
        md = (data or {}).get("marketData") if data else None
        if md:
            self.apply_book(mk, md, live=False)

    async def stream_books(self, want_fn, stop: asyncio.Event):
        """Live order book over the authenticated markets WebSocket."""
        if not self.authed:
            event("No Polymarket US API key - polling the order book instead (slower). "
                  "Add PM_US_KEY / PM_US_SECRET for the live book.")
            return
        try:
            from polymarket_us.auth import create_auth_headers
        except Exception as e:
            self.ws_note = "polymarket-us package missing"
            event(f"Live order book unavailable ({e}) - polling instead")
            return
        try:
            from websockets.asyncio.client import connect as ws_connect
            hdr_kw = "additional_headers"
        except Exception:
            ws_connect, hdr_kw = websockets.connect, "extra_headers"
        backoff, n = 2.0, 0
        while not stop.is_set():
            try:
                headers = create_auth_headers(self.key, self.secret, "GET", PM_WS_PATH)
                async with ws_connect(PM_WS_URL + PM_WS_PATH, ping_interval=20, ping_timeout=20,
                                      open_timeout=15, max_size=2 ** 22, **{hdr_kw: headers}) as ws:
                    self.ws_connected, self.ws_slugs, backoff = True, set(), 2.0
                    self.ws_note = "live"
                    event("Polymarket live order book: connected (instant updates)")
                    rid = None
                    while not stop.is_set():
                        want = set(want_fn())
                        if want != self.ws_slugs and want:
                            if rid:
                                await ws.send(json.dumps({"unsubscribe": {"requestId": rid}}))
                            n += 1
                            rid = f"scalp-{n}"
                            await ws.send(json.dumps({"subscribe": {
                                "requestId": rid, "subscriptionType": "SUBSCRIPTION_TYPE_MARKET_DATA",
                                "marketSlugs": sorted(want)}}))
                            self.ws_slugs = want
                        try:
                            raw = await asyncio.wait_for(ws.recv(), 1.0)
                        except asyncio.TimeoutError:
                            continue
                        try:
                            msg = json.loads(raw)
                        except (ValueError, TypeError):
                            continue
                        md = msg.get("marketData") if isinstance(msg, dict) else None
                        if isinstance(md, dict):
                            mk = self.all.get(md.get("marketSlug") or "")
                            if mk is not None:
                                self.apply_book(mk, md, live=True)
                        elif isinstance(msg, dict) and msg.get("error"):
                            event(f"Live order book error: {str(msg.get('error'))[:120]}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                txt = f"{type(e).__name__}: {e}"
                if "401" in txt or "403" in txt:
                    self.ws_connected, self.ws_note = False, "key refused"
                    event(f"Live order book refused ({txt[:80]}) - check your API key; polling for 5 min")
                    await asyncio.sleep(300)
                    continue
                event(f"Live order book disconnected ({txt[:80]}); reconnecting in {backoff:.0f}s")
            self.ws_connected = False
            self.ws_note = "reconnecting"
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60.0)

    def book_fresh(self, mk: Market, t: float) -> float:
        """Age of the book in seconds. A live-stream book is pushed on every
        change, so it counts as current while the stream is connected."""
        if mk.book_live and self.ws_connected and mk.slug in self.ws_slugs and mk.book_ts:
            return 0.0
        return t - mk.book_ts if mk.book_ts else 1e9


# =============================================================================
# DISPLAY
# =============================================================================
class C:
    R, G, Y, B, M, CY, W, DIM, BOLD, RST = ("\033[91m", "\033[92m", "\033[93m", "\033[94m",
                                            "\033[95m", "\033[96m", "\033[97m", "\033[2m",
                                            "\033[1m", "\033[0m")


def enable_ansi() -> bool:
    if not sys.stdout.isatty():
        return False
    if not IS_WIN:
        return True
    try:
        import ctypes
        k = ctypes.windll.kernel32
        h = k.GetStdHandle(-11)
        mode = ctypes.c_uint32()
        if k.GetConsoleMode(h, ctypes.byref(mode)):
            k.SetConsoleMode(h, mode.value | 0x0004)
            return True
    except Exception:
        pass
    return False


class Display:
    def __init__(self):
        self.ansi = enable_ansi()
        if not self.ansi:
            for k in ("R", "G", "Y", "B", "M", "CY", "W", "DIM", "BOLD", "RST"):
                setattr(C, k, "")
        self.lines = 0
        self.last_plain = 0.0
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    def _clear(self):
        if self.ansi and self.lines:
            sys.stdout.write(f"\033[{self.lines}F\033[J")
        self.lines = 0

    def status(self, lines: list[str]):
        if not self.ansi:  # plain consoles: print a status block every 15 s
            if now() - self.last_plain > 15:
                self.last_plain = now()
                print("\n".join(lines), flush=True)
            return
        width = max(40, shutil.get_terminal_size((120, 30)).columns - 1)
        self._clear()
        out = []
        for ln in lines:
            visible, n, i = [], 0, 0
            while i < len(ln):  # truncate on visible width, keep ANSI codes
                if ln[i] == "\033":
                    j = ln.find("m", i)
                    visible.append(ln[i:j + 1])
                    i = j + 1
                    continue
                if n < width:
                    visible.append(ln[i])
                n += 1
                i += 1
            out.append("".join(visible) + C.RST)
        sys.stdout.write("\n".join(out) + "\n")
        sys.stdout.flush()
        self.lines = len(out)

    def alert(self, text: str, beep=True):
        self._clear()
        sys.stdout.write(text + "\n")
        if beep:
            sys.stdout.write("\a")
            if IS_WIN:
                try:
                    import winsound
                    winsound.Beep(1200, 120)
                    winsound.Beep(1600, 160)
                except Exception:
                    pass
        sys.stdout.flush()

    def info(self, text):
        self._clear()
        print(text, flush=True)


# =============================================================================
# CSV LOGGING + OUTCOME TRACKING
# =============================================================================
FIELDS = [
    "row_type", "signal_id", "logged_utc", "version", "slug", "horizon", "direction", "trigger",
    "tau_sec", "ptb", "btc_composite", "btc_index_est", "basis", "sigma_1s", "atr_1m",
    "vel_3s", "vel_5s", "vel_15s", "taker_ratio", "flow_btc", "binance_lead_sec",
    "feeds_live", "feed_divergence", "yes_bid", "yes_ask", "yes_bid_qty", "yes_ask_qty",
    "side_ask", "side_depth_usd", "fair", "edge", "max_entry", "tp", "stop",
    "spot_invalidation", "max_hold_sec", "entry", "px_10s", "px_20s", "px_30s", "px_45s",
    "mfe", "mae", "tp_hit_sec", "stop_hit_sec", "spot_inval_sec", "plan_exit",
    "plan_exit_sec", "plan_pnl", "settle_up", "settle_source", "settlement_price", "settle_pnl",
    "book_mode",
]
CHECKPOINTS = (10, 20, 30, 45)


class CsvLog:
    def __init__(self, path=LOG_PATH):
        self.path = path
        self.lock = threading.Lock()
        if os.path.exists(path):
            try:
                with open(path, newline="", encoding="utf-8") as f:
                    header = next(csv.reader(f), [])
                if header != FIELDS and header and FIELDS[:len(header)] == header:
                    # same columns plus new ones at the end: rewrite in place, keep every row
                    with open(path, newline="", encoding="utf-8") as f:
                        old = list(csv.DictReader(f))
                    tmp = path + ".tmp"
                    with open(tmp, "w", newline="", encoding="utf-8") as f:
                        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
                        w.writeheader()
                        w.writerows(old)
                    os.replace(tmp, path)
                elif header != FIELDS:
                    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                    os.replace(path, path.replace(".csv", f"_old_{stamp}.csv"))
            except Exception as e:
                log_error("csv header", e)

    def write(self, row: dict):
        with self.lock:
            for attempt in range(3):
                try:
                    new = not os.path.exists(self.path)
                    with open(self.path, "a", newline="", encoding="utf-8") as f:
                        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
                        if new:
                            w.writeheader()
                        w.writerow({k: ("" if v is None else (round(v, 5) if isinstance(v, float) else v))
                                    for k, v in row.items()})
                    return
                except PermissionError:  # file open in Excel on Windows
                    time.sleep(0.2)
                except Exception as e:
                    log_error("csv write", e)
                    return


class Tracker:
    """Follows each signal's contract price to score the plan."""

    def __init__(self, sig: dict, mk: Market):
        self.sig, self.mk = sig, mk
        self.t0 = sig["_t"]
        self.dir = sig["_dir"]
        self.entry = sig["entry"]
        self.path: list[tuple[float, float]] = []
        self.done_short = False
        self.done_settle = False
        self.cp = {}
        self.tp_hit = self.stop_hit = self.inval_hit = None
        self.cur_bid = None
        self.exit_said = ""

    def live_status(self, t):
        """(status text, done?) for the active-call panel."""
        el = t - self.t0
        hold = self.sig["max_hold_sec"]
        if self.tp_hit is not None:
            return "TARGET HIT - take profit", True
        if self.stop_hit is not None:
            return "STOP HIT - exit now", True
        if self.inval_hit is not None and SPOT_INVAL_EXIT:
            return "BTC snapped back - exit now", True
        if el >= hold:
            return "TIME UP - exit at market", True
        return f"holding · {hold - el:.0f}s left", False

    def _say_exit(self, t):
        txt, done = self.live_status(t)
        if done and not self.exit_said:
            self.exit_said = txt
            d = self.sig["direction"]
            pnl = (self.cur_bid - self.entry) if self.cur_bid is not None else None
            p = f" (bid {self.cur_bid:.2f}, {pnl * 100:+.0f}c)" if pnl is not None else ""
            event(f"EXIT {d} {self.sig['horizon']}m: {txt}{p}")
            notify("exit", f"{d} {self.sig['horizon']}m: {txt}", f"Entry {self.entry:.2f}{p}")

    def update(self, t, spot_idx):
        el = t - self.t0
        if el < 0 or self.done_short:
            return
        _, bid, _ = self.mk.side_quote(self.dir)
        if bid is not None and t - self.mk.book_ts < 3:
            self.cur_bid = bid
            self.path.append((el, bid))
            if self.tp_hit is None and bid >= self.sig["tp"]:
                self.tp_hit = el
            if self.stop_hit is None and bid <= self.sig["stop"]:
                self.stop_hit = el
        inv = self.sig["spot_invalidation"]
        if spot_idx is not None and self.inval_hit is None:
            if (self.dir > 0 and spot_idx < inv) or (self.dir < 0 and spot_idx > inv):
                self.inval_hit = el
        for c in CHECKPOINTS:
            if c not in self.cp and el >= c:
                self.cp[c] = self.path[-1][1] if self.path else None
        if el <= self.sig["max_hold_sec"] + 1:
            self._say_exit(t)

    def px_at(self, el):
        best = None
        for e, p in self.path:
            if e <= el:
                best = p
        return best

    def finish_short(self, log: CsvLog):
        self.done_short = True
        e, hold = self.entry, self.sig["max_hold_sec"]
        prices = [p for el, p in self.path if el <= max(CHECKPOINTS)]
        mfe = (max(prices) - e) if prices else None
        mae = (min(prices) - e) if prices else None
        events = [(self.tp_hit, "TP"), (self.stop_hit, "STOP"), (self.inval_hit if SPOT_INVAL_EXIT else None, "SPOT_INVAL")]
        events = sorted([x for x in events if x[0] is not None and x[0] <= hold])
        if events:
            when, kind = events[0]
            exit_px = self.sig["tp"] if kind == "TP" else self.px_at(when)
        else:
            when, kind = hold, "TIMER"
            exit_px = self.px_at(hold)
        pnl = (exit_px - e - FEE_PER_CONTRACT - taker_fee(e)) if exit_px is not None else None
        CALLS.setdefault(self.sig["signal_id"], {}).update(
            {"plan_exit": kind, "plan_pnl": pnl, "mfe": mfe, "mae": mae, "plan_exit_sec": when})
        event(f"RESULT {self.sig['direction']} {self.sig['horizon']}m: {kind} after {when:.0f}s -> "
              + (f"{pnl * 100:+.1f}c per contract" if pnl is not None else "no price"))
        notify("result", f"{self.sig['direction']} {self.sig['horizon']}m {kind}",
               f"{pnl * 100:+.1f}c per contract" if pnl is not None else "no price")
        log.write({"row_type": "OUTCOME", "signal_id": self.sig["signal_id"], "logged_utc": utc_iso(),
                   "slug": self.sig["slug"], "horizon": self.sig["horizon"],
                   "direction": self.sig["direction"], "entry": e,
                   **{f"px_{c}s": self.cp.get(c) for c in CHECKPOINTS},
                   "mfe": mfe, "mae": mae, "tp_hit_sec": self.tp_hit, "stop_hit_sec": self.stop_hit,
                   "spot_inval_sec": self.inval_hit, "plan_exit": kind, "plan_exit_sec": when,
                   "plan_pnl": pnl})

    def finish_settle(self, log: CsvLog, up_won: bool, source: str, settle_px):
        self.done_settle = True
        won = up_won if self.dir > 0 else (not up_won)
        CALLS.setdefault(self.sig["signal_id"], {}).update(
            {"settle_up": int(up_won), "settle_pnl": (1.0 if won else 0.0) - self.entry, "settle_source": source})
        log.write({"row_type": "SETTLE", "signal_id": self.sig["signal_id"], "logged_utc": utc_iso(),
                   "slug": self.sig["slug"], "horizon": self.sig["horizon"],
                   "direction": self.sig["direction"], "entry": self.entry,
                   "settle_up": int(up_won), "settle_source": source, "settlement_price": settle_px,
                   "ptb": self.mk.ptb,
                   "settle_pnl": (1.0 if won else 0.0) - self.entry - FEE_PER_CONTRACT})


# =============================================================================
# SIGNAL ENGINE
# =============================================================================
class Caller:
    def __init__(self, spot: SpotEngine, pm: Polymarket, disp: Display, log: CsvLog):
        self.spot, self.pm, self.disp, self.log = spot, pm, disp, log
        self.trackers: list[Tracker] = []
        self.signal_count = 0
        self.update_note = ""

    # ---- data health ------------------------------------------------------
    def health(self, t, mk: Market | None = None):
        live = self.spot.live_feeds(t)
        if len(live) < MIN_LIVE_FEEDS:
            return f"PAUSED: only {len(live)} spot feed(s) live"
        div = self.spot.divergence(t)
        if div > MAX_FEED_DIVERGENCE:
            return f"PAUSED: feeds diverge ${div:.0f}"
        if mk is not None:
            if self.pm.cooling():
                return f"PAUSED: Polymarket rate limit ({self.pm.cooling():.0f}s)"
            age = self.pm.book_fresh(mk, t)
            if age > MAX_BOOK_AGE_SEC:
                return "PAUSED: no order book yet" if age > 1e8 else f"PAUSED: book {age:.1f}s old"
        return None

    def velocity(self, t, w):
        p_now, p0 = self.spot.fine.last(), self.spot.fine.at(t - w)
        return (p_now - p0) if (p_now is not None and p0 is not None) else None

    def observed_avg(self, mk: Market, t):
        vals = self.spot.sec.window(mk.end - SETTLE_AVG_SEC, t)
        return (sum(vals) / len(vals) + self.spot.basis) if vals else None

    def fair(self, mk: Market, t, price=None):
        sigma = self.spot.sigma_1s(t)
        price = self.spot.fine.last() if price is None else price
        if sigma is None or price is None or mk.ptb is None:
            return None
        tau = mk.tau(t)
        obs = self.observed_avg(mk, t) if tau < SETTLE_AVG_SEC else None
        return fair_up_prob(self.spot.index_est(price), mk.ptb, tau, sigma, obs)

    def crosses(self, mk, t):
        vals = self.spot.sec.window(t - CHOP_LOOKBACK_SEC, t)
        signs = [1 if v + self.spot.basis >= mk.ptb else -1 for v in vals]
        return sum(1 for a, b in zip(signs, signs[1:]) if a != b)

    # ---- trigger detection ---------------------------------------------
    def triggers(self, t, sigma, atr):
        """Return list of (direction, label, window, breakout_level)."""
        out = []
        fine = self.spot.fine
        p = fine.last()
        if p is None:
            return out
        for w in BURST_WINDOWS_SEC:
            v = self.velocity(t, w)
            if v is None or fine.span() < w:
                continue
            z = v / (sigma * math.sqrt(w))
            if abs(z) >= BURST_Z and abs(v) >= MIN_BURST_USD:
                prior = fine.window(t - w - BREAKOUT_RANGE_SEC, t - w)
                lvl = (max(prior) if v > 0 else min(prior)) if prior else fine.at(t - w)
                out.append((1 if v > 0 else -1, f"{w}s burst {v:+.0f}$ z={z:+.1f}", w, lvl))
        # micro-range breakout: range of [t-3-15, t-3], broken now
        prior = fine.window(t - 3 - BREAKOUT_RANGE_SEC, t - 3)
        if len(prior) >= BREAKOUT_RANGE_SEC * 2 and atr:
            hi, lo, buf = max(prior), min(prior), BREAKOUT_BUFFER_ATR * atr
            if p > hi + buf:
                out.append((1, f"15s range breakout +{p - hi:.0f}$", VELOCITY_WINDOW_SEC, hi))
            elif p < lo - buf:
                out.append((-1, f"15s range breakdown -{lo - p:.0f}$", VELOCITY_WINDOW_SEC, lo))
        # cross-exchange sweep
        need = max(5.0, 1.5 * sigma * math.sqrt(SWEEP_WINDOW_SEC))
        ups = downs = 0
        for f in self.spot.feeds.values():
            if not f.live(t):
                continue
            a, b = f.prices.at(t - SWEEP_WINDOW_SEC), f.prices.last()
            if a and b:
                ups += (b - a) >= need
                downs += (a - b) >= need
        if ups >= SWEEP_MIN_EXCHANGES and downs == 0:
            out.append((1, f"sweep {ups} exchanges up", VELOCITY_WINDOW_SEC, fine.at(t - SWEEP_WINDOW_SEC)))
        elif downs >= SWEEP_MIN_EXCHANGES and ups == 0:
            out.append((-1, f"sweep {downs} exchanges down", VELOCITY_WINDOW_SEC, fine.at(t - SWEEP_WINDOW_SEC)))
        return out

    # ---- main evaluation for one market --------------------------------
    def evaluate(self, mk: Market, t):
        G = mk.gates
        for i in range(6):
            G[i] = "wait"

        def fail(i, why, state="fail"):
            G[i] = state
            return why

        h = self.health(t, mk)
        if h:
            return fail(0, h)
        if mk.ptb is None:
            return fail(0, "waiting for price to beat", "warn")
        sigma, atr = self.spot.sigma_1s(t), self.spot.atr_1m(t)
        if sigma is None or atr is None:
            return fail(0, "warming up volatility (needs ~4 min of data)", "warn")
        fair_up = self.fair(mk, t)
        if fair_up is None:
            return fail(0, "no fair value", "warn")
        G[0] = "pass"
        mk.fair_hist.add(t, fair_up)
        tau = mk.tau(t)
        lo, hi = tau_window(mk.horizon)
        if tau > hi:
            return fail(1, f"calls open at {mmss(hi)} left (in {tau - hi:.0f}s)", "wait")
        if tau < lo:
            return fail(1, "call window closed for this round", "wait")
        if t - mk.last_signal_ts < COOLDOWN_SEC:
            return fail(1, f"cooldown {COOLDOWN_SEC - (t - mk.last_signal_ts):.0f}s after last call", "warn")
        G[1] = "pass"

        trig = self.triggers(t, sigma, atr)
        if not trig:
            return fail(2, "no momentum burst", "wait")
        dirs = {d for d, *_ in trig}
        if len(dirs) > 1:
            return fail(2, "mixed triggers")
        d = dirs.pop()
        w = max(x[2] for x in trig)
        label = " + ".join(x[1] for x in trig)
        level = max(x[3] for x in trig) if d > 0 else min(x[3] for x in trig)
        idx_now = self.spot.index_est(self.spot.fine.last())
        idx_then = self.spot.index_est(self.spot.fine.at(t - w))
        dist = idx_now - mk.ptb
        away = (d > 0 and dist > 0) or (d < 0 and dist < 0)
        crossed = idx_then is not None and ((idx_then - mk.ptb) * dist < 0)
        if not away:
            return fail(2, "move is toward the strike, not away/across")
        if crossed and abs(dist) < DECISIVE_CROSS_ATR * atr:
            return fail(2, "strike cross not decisive yet")
        crosses = self.crosses(mk, t)
        if crosses > CHOP_MAX_CROSSES:
            return fail(2, f"chop: strike crossed {crosses}x in {CHOP_LOOKBACK_SEC}s")
        G[2] = "pass"

        ratio, vol = self.spot.flow(t)
        dir_ratio = ratio if d > 0 else 1.0 - ratio
        side = "buy" if d > 0 else "sell"
        if abs(dist) < PIN_ATR_MULT * atr and dir_ratio < PIN_FLOW_CONFIRM:
            return fail(3, "strike pin without volume confirmation")
        if vol < MIN_FLOW_BTC:
            return fail(3, f"thin tape ({vol:.2f} BTC in {FLOW_WINDOW_SEC}s)")
        if dir_ratio < TAKER_RATIO_MIN:
            return fail(3, f"tape {dir_ratio * 100:.0f}% taker {side} < {TAKER_RATIO_MIN * 100:.0f}%")
        G[3] = "pass"

        if mk.yes_bid is None or mk.yes_ask is None:
            return fail(4, "book empty")
        spread = mk.yes_ask - mk.yes_bid
        if spread > MAX_SPREAD + 1e-9:
            return fail(4, f"spread {spread * 100:.0f}c > {MAX_SPREAD * 100:.0f}c")
        ask, _, depth = mk.side_quote(d)
        if ask is None or not (ASK_MIN <= ask <= ASK_MAX):
            return fail(4, f"ask {'--' if ask is None else f'{ask:.2f}'} outside {ASK_MIN:.2f}-{ASK_MAX:.2f}")
        if depth < MIN_BOOK_DEPTH:
            return fail(4, f"ask depth ${depth:.0f} < ${MIN_BOOK_DEPTH:.0f}")
        G[4] = "pass"

        fair_side = fair_up if d > 0 else 1.0 - fair_up
        edge = fair_side - ask - taker_fee(ask)
        if edge < MIN_EDGE:
            return fail(5, f"edge {edge * 100:+.0f}c after fee < {MIN_EDGE * 100:.0f}c")
        f_then = mk.fair_hist.at(t - w)
        if f_then is None:
            f_then = self.fair(mk, t - w, self.spot.fine.at(t - w))
        ask_then = mk.side_ask_at(d, t - w)
        if f_then is None or ask_then is None:
            return fail(5, "not enough book history for stale check", "warn")
        fair_move = (fair_up - f_then) * d
        book_move = ask - ask_then
        if fair_move < MIN_FAIR_MOVE:
            return fail(5, f"fair moved only {fair_move * 100:.0f}c")
        if book_move > STALE_REPRICE_RATIO * fair_move:
            return fail(5, f"book already repriced ({book_move * 100:+.0f}c of {fair_move * 100:.0f}c)")
        G[5] = "pass"

        self.fire(mk, t, d, label, w, level, ask, depth, fair_side, edge, sigma, atr,
                  ratio, vol, tau, fair_move, book_move)
        return "SIGNAL"

    # ---- fire -------------------------------------------------------------
    def fire(self, mk, t, d, label, w, level, ask, depth, fair_side, edge, sigma, atr,
             ratio, vol, tau, fair_move, book_move):
        mk.last_signal_ts = t
        self.signal_count += 1
        entry = ask
        max_entry = min(0.99, ask + MAX_SLIPPAGE)
        tp_dist = clamp(TP_GAP_FRACTION * edge, TP_MIN, TP_MAX)
        tp = min(0.99, entry + tp_dist)
        stop_dist = clamp(0.5 * tp_dist + 0.03, STOP_MIN, STOP_MAX)
        stop = max(0.01, entry - stop_dist)
        buf = SPOT_INVALIDATION_ATR * atr
        inval = (level - buf) if d > 0 else (level + buf)
        idx_now = self.spot.index_est(self.spot.fine.last())
        if d > 0 and inval >= idx_now:
            inval = idx_now - max(buf, 0.5 * abs(self.velocity(t, w) or 0))
        if d < 0 and inval <= idx_now:
            inval = idx_now + max(buf, 0.5 * abs(self.velocity(t, w) or 0))
        hold = int(clamp(HOLD_MIN_SEC + (edge - MIN_EDGE) * 200, HOLD_MIN_SEC, HOLD_MAX_SEC))
        hold = int(max(10, min(hold, tau - 25)))
        lead = self.spot.lead_lag
        lead_txt = ""
        if lead and lead > 0:
            lead_txt = f" | Binance.US leading ~{lead}s"
        elif lead and lead < 0:
            lead_txt = f" | Binance.US lagging ~{-lead}s"

        sid = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}-{mk.horizon}m-{'UP' if d > 0 else 'DN'}"
        dir_txt = "UP" if d > 0 else "DOWN"
        col = C.G if d > 0 else C.R
        exit_clock = datetime.fromtimestamp(t + hold).strftime("%H:%M:%S")
        cmp = "below" if d > 0 else "above"
        text = "\n".join([
            f"{col}{C.BOLD}{'=' * 18}  SCALP {dir_txt}  {mk.horizon}m  {'=' * 18}{C.RST}",
            f"{C.W}{mk.slug}{C.RST}   {datetime.now().strftime('%H:%M:%S')}   T-left {mmss(tau)}",
            f"  Fair {fair_side:.2f} vs ask {ask:.2f}  ->  {col}{C.BOLD}edge +{edge * 100:.0f}c after fee{C.RST}"
            f"   (fair moved {fair_move * 100:+.0f}c, book {book_move * 100:+.0f}c)",
            f"  Trigger: {label}{lead_txt}",
            f"  {C.BOLD}ENTRY {C.RST} buy {dir_txt} at or below {C.BOLD}{max_entry:.2f}{C.RST}"
            f"  (ask {ask:.2f} + {MAX_SLIPPAGE * 100:.0f}c max slip, ${depth:.0f} on the ask)",
            f"  {C.G}{C.BOLD}TARGET{C.RST} limit sell at {C.BOLD}{tp:.2f}{C.RST} (+{tp_dist * 100:.0f}c)"
            f" right after you fill",
            f"  {C.R}{C.BOLD}STOP  {C.RST} contract {C.BOLD}{stop:.2f}{C.RST} (-{stop_dist * 100:.0f}c)"
            + (f"  OR BTC index {cmp} {C.BOLD}{inval:,.2f}{C.RST}" if SPOT_INVAL_EXIT
             else f"  {C.DIM}(warning only: BTC {cmp} {inval:,.2f}){C.RST}"),
            f"  {C.Y}{C.BOLD}HOLD  {C.RST} max {hold}s -> exit at market by {C.BOLD}{exit_clock}{C.RST}",
            f"  {C.DIM}PTB {mk.ptb:,.2f}  BTC idx {idx_now:,.2f} ({idx_now - mk.ptb:+.2f})  "
            f"vol {sigma:.2f}$/s^0.5  ATR1m {atr:.0f}$  tape {ratio * 100:.0f}% buy / {vol:.2f} BTC{C.RST}",
            f"{col}{'=' * 56}{C.RST}",
        ])
        self.disp.alert(text)
        bt = f" or BTC {cmp} {inval:,.0f}" if SPOT_INVAL_EXIT else ""
        event(f">>> SCALP {dir_txt} {mk.horizon}m: buy <= {max_entry:.2f} (ask {ask:.2f}), target {tp:.2f}, "
              f"stop {stop:.2f}{bt}, max hold {hold}s | edge +{edge * 100:.0f}c | {label}")
        notify("call", f"SCALP {dir_txt} {mk.horizon}m  buy <= {max_entry:.2f}",
               f"Target {tp:.2f} · stop {stop:.2f}{bt} · hold {hold}s · "
               f"edge +{edge * 100:.0f}c")

        sig = {
            "row_type": "SIGNAL", "signal_id": sid, "logged_utc": utc_iso(t), "version": VERSION,
            "slug": mk.slug, "horizon": mk.horizon, "direction": dir_txt, "trigger": label,
            "tau_sec": round(tau, 1), "ptb": mk.ptb, "btc_composite": self.spot.fine.last(),
            "btc_index_est": idx_now, "basis": self.spot.basis, "sigma_1s": sigma, "atr_1m": atr,
            "vel_3s": self.velocity(t, 3), "vel_5s": self.velocity(t, 5), "vel_15s": self.velocity(t, 15),
            "taker_ratio": ratio, "flow_btc": vol, "binance_lead_sec": lead,
            "feeds_live": len(self.spot.live_feeds(t)), "feed_divergence": self.spot.divergence(t),
            "yes_bid": mk.yes_bid, "yes_ask": mk.yes_ask, "yes_bid_qty": mk.yes_bid_qty,
            "yes_ask_qty": mk.yes_ask_qty, "side_ask": ask, "side_depth_usd": depth,
            "fair": fair_side, "edge": edge, "max_entry": max_entry, "tp": tp, "stop": stop,
            "spot_invalidation": inval, "max_hold_sec": hold, "entry": entry,
            "book_mode": "live" if mk.book_live and self.pm.ws_connected else "polled",
        }
        self.log.write(sig)
        CALLS[sid] = dict(sig)
        sig.update({"_t": t, "_dir": d})
        self.trackers.append(Tracker(sig, mk))

    # ---- trackers -------------------------------------------------------
    def update_trackers(self, t):
        idx = self.spot.index_est(self.spot.fine.last())
        for tr in self.trackers:
            if not tr.done_short:
                tr.update(t, idx)
                if t - tr.t0 >= max(max(CHECKPOINTS), tr.sig["max_hold_sec"]) + 0.5:
                    tr.finish_short(self.log)
        self.trackers = [tr for tr in self.trackers if not (tr.done_short and tr.done_settle)]

    def settle_estimate(self, mk: Market):
        vals = self.spot.sec.window(mk.end - SETTLE_AVG_SEC, mk.end - 0.5)
        if len(vals) < SETTLE_AVG_SEC * 0.7 or mk.ptb is None:
            return None
        return sum(vals) / len(vals) + self.spot.basis

    def tracked_markets(self):
        return {tr.mk.slug: tr.mk for tr in self.trackers}


# =============================================================================
# KEYBOARD (terminal mode)
# =============================================================================
class Keys:
    def __init__(self, enabled=True):
        self.q: deque = deque()
        self.enabled = enabled
        if enabled and not IS_WIN and sys.stdin and sys.stdin.isatty():
            threading.Thread(target=self._posix, daemon=True).start()

    def _posix(self):
        for line in sys.stdin:
            for ch in line.strip().lower():
                self.q.append(ch)

    def poll(self):
        if self.enabled and IS_WIN:
            try:
                import msvcrt
                while msvcrt.kbhit():
                    self.q.append(msvcrt.getwch().lower())
            except Exception:
                pass
        return self.q.popleft() if self.q else None


class NullDisplay:
    """Display used behind the desktop window (events/alerts go to the app)."""
    def status(self, lines):
        pass

    def alert(self, text, beep=True):
        pass

    def info(self, text):
        pass


def load_calls(path=None) -> None:
    """Fill CALLS from scalp_log.csv so the window shows earlier calls."""
    path = path or LOG_PATH
    if not os.path.exists(path):
        return
    try:
        with open(path, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                sid = r.get("signal_id")
                if not sid or r.get("row_type") not in ("SIGNAL", "OUTCOME", "SETTLE"):
                    continue
                row = CALLS.setdefault(sid, {})
                for k, v in r.items():
                    if v not in ("", None):
                        row[k] = v
    except Exception as e:
        log_error("load_calls", e)


# =============================================================================
# MAIN LOOPS
# =============================================================================
class App:
    def __init__(self, snapshots: float = 0.0, headless: bool = False):
        self.stop = asyncio.Event()
        self.headless = headless
        self.feeds: dict[str, Feed] = {n: Feed(n) for n in ("coinbase", "kraken", "bitstamp")}
        self.feeds["binanceus"] = BinanceUSFeed()
        self.spot = SpotEngine(self.feeds)
        self.disp = NullDisplay() if headless else Display()
        self.log = CsvLog()
        self.keys = Keys(enabled=not headless)
        self.snapshots = snapshots
        self.pm: Polymarket | None = None
        self.caller: Caller | None = None
        self.status_by_slug: dict[str, str] = {}
        self.started = now()

    async def supervise(self, name, coro_fn, *args):
        while not self.stop.is_set():
            try:
                await coro_fn(*args)
                return
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log_error(name, e)
                event(f"{name} error: {type(e).__name__}: {str(e)[:100]} (restarting)")
                await asyncio.sleep(1.0)

    def wanted_markets(self) -> dict[str, Market]:
        t = now()
        want = {mk.slug: mk for mk in self.pm.current.values()}
        for slug, mk in self.caller.tracked_markets().items():
            if t <= mk.end + 30:
                want[slug] = mk
        return want

    async def sampler(self):
        last_ll = 0.0
        while not self.stop.is_set():
            t = now()
            self.spot.sample(t)
            if t - last_ll > 5:
                last_ll = t
                self.spot.update_lead_lag(t)
            await asyncio.sleep(0.25)

    async def discovery(self):
        while not self.stop.is_set():
            t = now()
            cur = self.pm.current
            need = (len(cur) < 2 or any(mk.end - t < 3 for mk in cur.values()))
            if need and not self.pm.cooling():
                try:
                    await self.pm.discover()
                except Exception as e:
                    log_error("discovery", e)
            for mk in list(self.pm.current.values()):
                if mk.ptb is None and t > mk.start + 2 and not self.pm.cooling():
                    try:
                        await self.pm.refresh_market(mk)
                    except Exception as e:
                        if "429" not in str(e) and "cooling" not in str(e):
                            log_error("refresh ptb", e)
                if mk.ptb and not mk.basis_done:
                    self.spot.calibrate_basis(mk.start, mk.ptb)
                    mk.basis_done = True
                    if self.spot.basis_n:
                        event(f"Composite -> BRTI basis now {self.spot.basis:+.2f} (learned from {mk.horizon}m open)")
            t = now()
            cur = self.pm.current
            fast = len(cur) < 2 or any(m.ptb is None for m in cur.values())
            nxt = min([mk.end for mk in cur.values()] or [t + 3])
            await asyncio.sleep(3.0 if fast else clamp(nxt - t + 0.5, 1.0, 10.0))

    async def book_rest_loop(self):
        """Order book over REST for markets the live stream is not feeding."""
        while not self.stop.is_set():
            t = now()
            for mk in list(self.wanted_markets().values()):
                if self.pm.ws_connected and mk.slug in self.pm.ws_slugs and mk.book_live:
                    continue
                if self.pm.cooling() or t < mk.next_poll:
                    continue
                lo, hi = tau_window(mk.horizon)
                hot = (lo - 5 <= mk.tau(t) <= hi + 15) or mk.slug in self.caller.tracked_markets()
                mk.next_poll = t + (REST_POLL_FAST_SEC if hot else REST_POLL_SLOW_SEC)
                try:
                    await self.pm.poll_book(mk)
                except RuntimeError:
                    pass
                except Exception as e:
                    log_error(f"book {mk.slug}", e)
            await asyncio.sleep(0.2)

    async def stream_loop(self):
        await self.pm.stream_books(lambda: list(self.wanted_markets().keys()), self.stop)

    async def settlement_loop(self):
        while not self.stop.is_set():
            t = now()
            for tr in list(self.caller.trackers):
                if tr.done_settle or t < tr.mk.end + 5:
                    continue
                mk = tr.mk
                if mk.settle_price is None and t < mk.end + 15 * 60 and not self.pm.cooling():
                    try:
                        await self.pm.refresh_market(mk)
                    except Exception:
                        pass
                if mk.settle_price is not None and mk.ptb is not None:
                    tr.finish_settle(self.log, mk.settle_price >= mk.ptb, "polymarket", mk.settle_price)
                elif t > mk.end + 15 * 60:
                    est = self.caller.settle_estimate(mk)
                    if est is not None:
                        tr.finish_settle(self.log, est >= mk.ptb, "estimated", est)
                    else:
                        tr.done_settle = True
            await asyncio.sleep(30)

    # ---- snapshot for the desktop window -----------------------------------
    def build_snapshot(self, t) -> dict:
        sp = self.spot
        comp = sp.fine.last()
        ratio, vol = sp.flow(t)
        feeds = [{"name": FEED_NAMES[f.name], "price": f.price(t), "live": f.live(t)} for f in self.feeds.values()]
        mkts = {}
        for h, mk in self.pm.current.items():
            idx = sp.index_est(comp) if comp else None
            series = [(ts, v + sp.basis) for ts, v in zip(sp.sec.ts, sp.sec.v) if ts >= mk.start - 120]
            if len(series) > 700:
                step = len(series) / 700.0
                series = [series[int(i * step)] for i in range(700)] + [series[-1]]
            lo, hi = tau_window(h)
            up_ask, up_bid, up_depth = mk.side_quote(1)
            dn_ask, dn_bid, dn_depth = mk.side_quote(-1)
            fair = mk.fair_hist.last() if (mk.fair_hist.ts and t - mk.fair_hist.ts[-1] < 3) else None
            if fair is None and mk.ptb:
                try:
                    fair = self.caller.fair(mk, t)
                except Exception:
                    fair = None
            age = self.pm.book_fresh(mk, t)
            mkts[h] = {
                "slug": mk.slug, "start": mk.start, "end": mk.end, "ptb": mk.ptb, "idx": idx,
                "fair_up": fair, "yes_bid": mk.yes_bid, "yes_ask": mk.yes_ask,
                "up": (up_ask, up_bid, up_depth), "down": (dn_ask, dn_bid, dn_depth),
                "book_age": None if age > 1e8 else age, "book_live": mk.book_live and self.pm.ws_connected,
                "state": mk.state, "status": self.status_by_slug.get(mk.slug, ""), "gates": list(mk.gates),
                "tau_lo": lo, "tau_hi": hi, "series": series, "crosses": self.caller.crosses(mk, t) if mk.ptb else None,
                "calls": [(c.get("_t"), c.get("direction")) for c in
                          (tr.sig for tr in self.caller.trackers if tr.mk is mk)],
            }
        active = []
        for tr in self.caller.trackers:
            el = t - tr.t0
            if el > tr.sig["max_hold_sec"] + 20:
                continue
            txt, done = tr.live_status(t)
            active.append({**{k: v for k, v in tr.sig.items() if not k.startswith("_")},
                           "t0": tr.t0, "elapsed": el, "cur_bid": tr.cur_bid,
                           "pnl": (tr.cur_bid - tr.entry) if tr.cur_bid is not None else None,
                           "live_status": txt, "done": done})
        return {
            "ts": t, "started": self.started, "feeds": feeds, "composite": comp,
            "index": sp.index_est(comp) if comp else None, "basis": sp.basis, "basis_n": sp.basis_n,
            "sigma": sp.sigma_1s(t), "atr": sp.atr_1m(t), "vel3": self.caller.velocity(t, 3),
            "vel15": self.caller.velocity(t, 15), "flow_ratio": ratio, "flow_vol": vol,
            "lead": sp.lead_lag, "divergence": sp.divergence(t), "live_feeds": len(sp.live_feeds(t)),
            "health": self.caller.health(t), "authed": self.pm.authed, "ws": self.pm.ws_connected,
            "ws_note": self.pm.ws_note, "cooling": self.pm.cooling(), "markets": mkts, "active": active,
            "discovery_note": self.pm.discovery_note, "signal_count": self.caller.signal_count,
            "warm": sp.sigma_1s(t) is not None and sp.atr_1m(t) is not None,
        }

    def status_lines(self, t):
        feeds = " ".join(
            (C.G if f.live(t) else C.R) + {"coinbase": "CB", "kraken": "KR", "bitstamp": "BS",
                                           "binanceus": "BN"}[f.name] + C.RST
            for f in self.feeds.values())
        comp = self.spot.fine.last()
        sig = self.spot.sigma_1s(t)
        ratio, vol = self.spot.flow(t)
        ll = self.spot.lead_lag
        head = f"{C.CY}{C.BOLD}Scalp AI v{VERSION}{C.RST} {feeds}  BTC " + (f"{comp:,.2f}" if comp else "--")
        head += (f"  basis {self.spot.basis:+.1f}  vol {sig:.2f}" if sig else "  vol --")
        head += f"  tape {ratio * 100:.0f}%buy {vol:.1f}BTC  BN-lead {ll if ll is not None else '--'}s"
        head += f"  book {'LIVE' if self.pm.ws_connected else 'polled'}  calls {self.caller.signal_count}"
        lines = [head]
        for h in (5, 15):
            mk = self.pm.current.get(h)
            if not mk:
                lines.append(f"  {h:>2}m  {C.DIM}{self.pm.discovery_note or 'searching...'}{C.RST}")
                continue
            idx = self.spot.index_est(comp) if comp else None
            fair = mk.fair_hist.last()
            ptb = f"{mk.ptb:,.2f}" if mk.ptb else "--"
            dist = f"{idx - mk.ptb:+.1f}" if (idx and mk.ptb) else "--"
            book = (f"{mk.yes_bid:.2f}/{mk.yes_ask:.2f}" if mk.yes_bid is not None and mk.yes_ask is not None
                    else "--/--")
            st = self.status_by_slug.get(mk.slug, "")
            stc = C.G if st == "SIGNAL" else (C.R if st.startswith("PAUSED") else C.DIM)
            fair_txt = f"{fair:.2f}" if fair is not None else "--"
            lines.append(f"  {h:>2}m  T-{mmss(mk.tau(t))}  PTB {ptb} ({dist})  fair UP {fair_txt}"
                         f"  UP bid/ask {book}  {stc}{st}{C.RST}")
        lines.append(f"  {C.DIM}Q = quit   log: {os.path.basename(LOG_PATH)}{C.RST}")
        return lines

    async def engine_loop(self):
        global SNAPSHOT
        last_draw = last_snap = last_ui = 0.0
        while not self.stop.is_set():
            t = now()
            for mk in list(self.pm.current.values()):
                try:
                    self.status_by_slug[mk.slug] = self.caller.evaluate(mk, t)
                except Exception as e:
                    log_error("evaluate", e)
                    self.status_by_slug[mk.slug] = "eval error (see scalp_errors.log)"
            self.caller.update_trackers(t)
            if t - last_ui >= 0.25:
                last_ui = t
                try:
                    SNAPSHOT = self.build_snapshot(t)
                except Exception as e:
                    log_error("snapshot", e)
            if self.snapshots and t - last_snap >= self.snapshots:
                last_snap = t
                for mk in self.pm.current.values():
                    self.log.write({"row_type": "SNAPSHOT", "logged_utc": utc_iso(t), "version": VERSION,
                                    "slug": mk.slug, "horizon": mk.horizon, "tau_sec": round(mk.tau(t), 1),
                                    "ptb": mk.ptb, "btc_composite": self.spot.fine.last(),
                                    "btc_index_est": self.spot.index_est(self.spot.fine.last()),
                                    "basis": self.spot.basis, "sigma_1s": self.spot.sigma_1s(t),
                                    "vel_3s": self.caller.velocity(t, 3), "vel_5s": self.caller.velocity(t, 5),
                                    "vel_15s": self.caller.velocity(t, 15),
                                    "taker_ratio": self.spot.flow(t)[0], "flow_btc": self.spot.flow(t)[1],
                                    "feeds_live": len(self.spot.live_feeds(t)),
                                    "feed_divergence": self.spot.divergence(t),
                                    "yes_bid": mk.yes_bid, "yes_ask": mk.yes_ask, "fair": mk.fair_hist.last(),
                                    "trigger": self.status_by_slug.get(mk.slug, "")})
            if not self.headless:
                if self.keys.poll() == "q":
                    self.stop.set()
                if t - last_draw > 0.5:
                    last_draw = t
                    self.disp.status(self.status_lines(t))
            await asyncio.sleep(0.1)

    async def run(self):
        timeout = aiohttp.ClientTimeout(total=6, connect=4)
        async with aiohttp.ClientSession(timeout=timeout,
                                         headers={"User-Agent": f"ScalpAI/{VERSION}"}) as session:
            self.pm = Polymarket(session)
            self.caller = Caller(self.spot, self.pm, self.disp, self.log)
            event(f"Scalp AI engine v{VERSION} started - calls only, no orders. "
                  "Needs ~4 min of price data before the first call.")
            self.disp.info(f"{C.CY}{C.BOLD}Scalp AI v{VERSION}{C.RST} - Polymarket US BTC 5m/15m scalp caller "
                           f"(calls only, no orders). Warming up ~4 min for volatility...")
            tasks = [asyncio.create_task(self.supervise(f"feed {n}", run_feed, f, self.stop))
                     for n, f in self.feeds.items()]
            tasks += [asyncio.create_task(self.supervise(n, fn)) for n, fn in (
                ("sampler", self.sampler), ("discovery", self.discovery), ("order book", self.book_rest_loop),
                ("live book", self.stream_loop), ("settlement", self.settlement_loop))]
            try:
                await self.supervise("engine", self.engine_loop)
            finally:
                self.stop.set()
                for tk in tasks:
                    tk.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)


ENGINE: dict = {}


def run_in_background() -> threading.Thread:
    """Start the engine on its own thread + event loop (used by the desktop app)."""
    load_settings()
    load_calls()

    def go():
        while True:
            app = App(headless=True)
            ENGINE["app"] = app
            loop = asyncio.SelectorEventLoop() if IS_WIN else asyncio.new_event_loop()
            ENGINE["loop"] = loop
            try:
                asyncio.set_event_loop(loop)
                loop.run_until_complete(app.run())
            except Exception as e:
                log_error("engine thread", e)
                event(f"Engine crashed ({type(e).__name__}: {e}) - restarting in 5s")
            finally:
                try:
                    loop.close()
                except Exception:
                    pass
            if ENGINE.get("quit"):
                return
            time.sleep(5)

    th = threading.Thread(target=go, name="scalp-engine", daemon=True)
    th.start()
    return th


def stop_engine() -> None:
    ENGINE["quit"] = True
    app, loop = ENGINE.get("app"), ENGINE.get("loop")
    if app and loop and loop.is_running():
        loop.call_soon_threadsafe(app.stop.set)


# =============================================================================
# --stats
# =============================================================================
def run_stats(path=LOG_PATH):
    if not os.path.exists(path):
        print(f"No log yet at {path}")
        return
    sig, out, st = {}, {}, {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rt, sid = r.get("row_type"), r.get("signal_id")
            if rt == "SIGNAL":
                sig[sid] = r
            elif rt == "OUTCOME":
                out[sid] = r
            elif rt == "SETTLE":
                st[sid] = r
    if not sig:
        print("No signals logged yet.")
        return

    def avg(xs):
        xs = [x for x in xs if x is not None]
        return sum(xs) / len(xs) if xs else None

    def c(x):
        return "--" if x is None else f"{x * 100:+.1f}c"

    print(f"\nScalp AI stats  ({len(sig)} signals in {os.path.basename(path)})\n" + "=" * 64)
    for h in ("5", "15", "all"):
        ids = [s for s, r in sig.items() if h == "all" or r.get("horizon") == h]
        if not ids:
            continue
        o = [out[s] for s in ids if s in out]
        sts = [st[s] for s in ids if s in st]
        pnl = [fnum(r.get("plan_pnl")) for r in o]
        wins = [p for p in pnl if p is not None and p > 0]
        tp_hits = sum(1 for r in o if r.get("plan_exit") == "TP")
        print(f"\n{h + 'm' if h != 'all' else 'ALL'} markets: {len(ids)} calls, {len(o)} scored")
        if o:
            print(f"  Plan win rate      {len(wins) / max(1, len([p for p in pnl if p is not None])) * 100:5.1f}%"
                  f"   (TP hit {tp_hits}/{len(o)})")
            print(f"  Avg plan P&L       {c(avg(pnl))} per contract")
            print(f"  Avg peak gain MFE  {c(avg(fnum(r.get('mfe')) for r in o))}")
            print(f"  Avg drawdown MAE   {c(avg(fnum(r.get('mae')) for r in o))}")
            best, best_v = None, None
            for cp in CHECKPOINTS:
                v = avg((fnum(r.get(f"px_{cp}s")) - fnum(r.get("entry")))
                        for r in o if fnum(r.get(f"px_{cp}s")) is not None and fnum(r.get("entry")) is not None)
                if v is not None:
                    print(f"    exit at +{cp:>2}s     {c(v)}")
                    if best_v is None or v > best_v:
                        best, best_v = cp, v
            if best:
                print(f"  Optimal hold       ~{best}s ({c(best_v)} avg)")
            exits = {}
            for r in o:
                exits[r.get("plan_exit")] = exits.get(r.get("plan_exit"), 0) + 1
            print("  Exits              " + ", ".join(f"{k} {v}" for k, v in sorted(exits.items())))
        if sts:
            sp = [fnum(r.get("settle_pnl")) for r in sts]
            sw = sum(1 for p in sp if p is not None and p > 0)
            print(f"  Hold-to-settle     win {sw}/{len(sts)} ({sw / len(sts) * 100:.0f}%), avg {c(avg(sp))}")
        for dname in ("UP", "DOWN"):
            dp = [fnum(out[s].get("plan_pnl")) for s in ids if s in out and sig[s].get("direction") == dname]
            dp = [p for p in dp if p is not None]
            if dp:
                print(f"  {dname:<5} calls        {len(dp)}, win {sum(p > 0 for p in dp) / len(dp) * 100:.0f}%,"
                      f" avg {c(avg(dp))}")
    print()


# =============================================================================
# ENTRY POINT
# =============================================================================
def main():
    ap = argparse.ArgumentParser(description="Scalp AI engine - Polymarket US BTC scalp caller")
    ap.add_argument("--stats", action="store_true", help="report results from scalp_log.csv")
    ap.add_argument("--snapshots", type=float, default=0.0, metavar="SEC",
                    help="also log a market snapshot every SEC seconds")
    ap.add_argument("--version", action="version", version=f"Scalp AI v{VERSION}")
    args = ap.parse_args()
    if args.stats:
        run_stats()
        return 0
    if aiohttp is None or websockets is None:
        print("Missing packages. Run:  python -m pip install -r requirements.txt")
        return 1
    load_settings()
    app = App(snapshots=args.snapshots)
    try:
        if IS_WIN and sys.version_info >= (3, 12):
            with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as r:
                r.run(app.run())
        else:
            asyncio.run(app.run())
    except KeyboardInterrupt:
        pass
    print(f"\n{C.RST}Scalp AI stopped. Calls this session: "
          f"{app.caller.signal_count if app.caller else 0}. Log: {LOG_PATH}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
